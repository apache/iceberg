/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.iceberg.index;

import java.util.List;
import org.apache.iceberg.Schema;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableList;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.types.Types;

/**
 * A single row of a SCALAR index leaf file: one or more indexed key values mapped to their exact
 * source row location.
 *
 * <p>Leaf files are standard Iceberg data files (Parquet). Each row's key values keep their
 * original field IDs from the source table's schema; a key value can be a {@code String}, {@code
 * Long}, or {@code Integer}. Single-column transforms (IDENTITY, HASH) use one key column;
 * composite transforms (e.g. Hilbert) use several, in key-column order.
 */
public class LeafFileEntry {

  // IDs Integer.MAX_VALUE - (101-103) are reserved for SCALAR leaf-file synthetic columns.
  // Chosen to sit just past Iceberg's own reserved metadata-column range
  // (Integer.MAX_VALUE - (1-100), see MetadataColumns) so these never collide with either a
  // source table's real field IDs or Iceberg's own metadata columns.
  public static final int TRANSFORM_VALUE_FIELD_ID = Integer.MAX_VALUE - 101;
  public static final String TRANSFORM_VALUE_FIELD_NAME = "transform_value";
  public static final int FILE_PATH_FIELD_ID = Integer.MAX_VALUE - 102;
  public static final String FILE_PATH_FIELD_NAME = "file_path";
  public static final int POSITION_FIELD_ID = Integer.MAX_VALUE - 103;
  public static final String POSITION_FIELD_NAME = "position";
  public static final int FILE_ID_FIELD_ID = Integer.MAX_VALUE - 104;
  public static final String FILE_ID_FIELD_NAME = "file_id";

  /**
   * Build the leaf-file Parquet schema: the source table's key column (original field ID and type
   * preserved), followed by {@code transform_value}, {@code file_path}, and {@code position}.
   *
   * <p>The writer and reader must always build this schema from the same key field(s) to stay in
   * sync — the field IDs and names for the three synthetic columns are fixed constants above, not
   * derived from anything caller-supplied.
   */
  public static Schema schema(Types.NestedField keyField) {
    Preconditions.checkNotNull(keyField, "keyField is required");
    return schema(ImmutableList.of(keyField));
  }

  /**
   * Build the leaf-file Parquet schema for one or more key columns: the key columns (original field
   * IDs and types preserved, in key-column order), followed by {@code transform_value}, {@code
   * file_path}, and {@code position}.
   */
  public static Schema schema(List<Types.NestedField> keyFields) {
    return schema(keyFields, true);
  }

  /**
   * Build the leaf-file Parquet schema, with or without the {@code position} column. The position
   * is optional: nothing needs it to find the data files that may hold a key.
   */
  public static Schema schema(List<Types.NestedField> keyFields, boolean includePosition) {
    return schema(keyFields, includePosition, false);
  }

  /**
   * Returns the leaf file schema; with {@code fileIds}, entries store a data file ID (its position
   * in the snapshot's data file dictionary) instead of the data file path.
   */
  public static Schema schema(
      List<Types.NestedField> keyFields, boolean includePosition, boolean fileIds) {
    Preconditions.checkArgument(
        keyFields != null && !keyFields.isEmpty(), "at least one key field is required");
    List<Types.NestedField> fields = Lists.newArrayList(keyFields);
    fields.add(
        Types.NestedField.required(
            TRANSFORM_VALUE_FIELD_ID, TRANSFORM_VALUE_FIELD_NAME, Types.LongType.get()));
    if (fileIds) {
      fields.add(
          Types.NestedField.required(
              FILE_ID_FIELD_ID, FILE_ID_FIELD_NAME, Types.IntegerType.get()));
    } else {
      fields.add(
          Types.NestedField.required(
              FILE_PATH_FIELD_ID, FILE_PATH_FIELD_NAME, Types.StringType.get()));
    }
    if (includePosition) {
      fields.add(
          Types.NestedField.required(POSITION_FIELD_ID, POSITION_FIELD_NAME, Types.LongType.get()));
    }

    return new Schema(fields);
  }

  /**
   * The schema to read leaf files with. The position is optional here, so files that store it and
   * files that do not can both be read, and the position is null when a file does not have it.
   */
  public static Schema readSchema(List<Types.NestedField> keyFields) {
    // Path, file ID and position are all optional, so one projection reads every leaf format
    Preconditions.checkArgument(
        keyFields != null && !keyFields.isEmpty(), "at least one key field is required");
    List<Types.NestedField> fields = Lists.newArrayList(keyFields);
    fields.add(
        Types.NestedField.required(
            TRANSFORM_VALUE_FIELD_ID, TRANSFORM_VALUE_FIELD_NAME, Types.LongType.get()));
    fields.add(
        Types.NestedField.optional(
            FILE_PATH_FIELD_ID, FILE_PATH_FIELD_NAME, Types.StringType.get()));
    fields.add(
        Types.NestedField.optional(FILE_ID_FIELD_ID, FILE_ID_FIELD_NAME, Types.IntegerType.get()));
    fields.add(
        Types.NestedField.optional(POSITION_FIELD_ID, POSITION_FIELD_NAME, Types.LongType.get()));
    return new Schema(fields);
  }

  private final List<Object> keyValues;
  private final long transformValue;
  private final String filePath;
  private final Integer fileId;
  private final Long position;

  private LeafFileEntry(
      List<Object> keyValues, long transformValue, String filePath, Integer fileId, Long position) {
    this.keyValues = keyValues;
    this.transformValue = transformValue;
    this.filePath = filePath;
    this.fileId = fileId;
    this.position = position;
  }

  /**
   * The first indexed key value, in the source table's original type ({@code String}, {@code Long},
   * or {@code Integer}). Convenience for single-column indexes; see {@link #keyValues()} for
   * composite keys.
   */
  public Object keyValue() {
    return keyValues.get(0);
  }

  /** The indexed key values, in key-column order (one element per key column). */
  public List<Object> keyValues() {
    return keyValues;
  }

  /** The hash bucket (HASH), the key value itself (IDENTITY), or the composite curve value. */
  public long transformValue() {
    return transformValue;
  }

  /** The source data file this row lives in, or null when the entry stores a file ID. */
  public String filePath() {
    return filePath;
  }

  /**
   * The source data file's position in the snapshot's data file dictionary, or null when the entry
   * stores the data file path.
   */
  public Integer fileId() {
    return fileId;
  }

  /**
   * The row's ordinal position within {@link #filePath()}, matching Iceberg's position-delete
   * semantics (0-indexed, in file-scan order), or null when the leaf file does not store it.
   */
  public Long position() {
    return position;
  }

  public static Builder builder() {
    return new Builder();
  }

  public static class Builder {
    private List<Object> keyValues;
    private long transformValue;
    private String filePath;
    private Integer fileId;
    private Long position;

    /** Sets a single key value (single-column indexes). */
    public Builder keyValue(Object value) {
      this.keyValues = Lists.newArrayList(value);
      return this;
    }

    /** Sets the key values in key-column order (composite indexes). */
    public Builder keyValues(List<Object> values) {
      this.keyValues = values;
      return this;
    }

    public Builder transformValue(long value) {
      this.transformValue = value;
      return this;
    }

    public Builder filePath(String path) {
      this.filePath = path;
      return this;
    }

    public Builder fileId(int id) {
      this.fileId = id;
      return this;
    }

    public Builder position(long pos) {
      this.position = pos;
      return this;
    }

    public LeafFileEntry build() {
      Preconditions.checkArgument(
          keyValues != null && !keyValues.isEmpty(), "at least one key value is required");
      Preconditions.checkArgument(
          (filePath != null && !filePath.isEmpty()) || fileId != null,
          "filePath is required unless fileId is set");
      Preconditions.checkArgument(
          fileId == null || fileId >= 0, "fileId must be >= 0, got: %s", fileId);
      Preconditions.checkArgument(
          position == null || position >= 0, "position must be >= 0, got: %s", position);
      return new LeafFileEntry(keyValues, transformValue, filePath, fileId, position);
    }
  }
}
