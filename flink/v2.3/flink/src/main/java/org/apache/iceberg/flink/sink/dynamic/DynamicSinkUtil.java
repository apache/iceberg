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
package org.apache.iceberg.flink.sink.dynamic;

import java.io.Closeable;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.stream.IntStream;
import javax.annotation.Nullable;
import org.apache.flink.table.data.RowData;
import org.apache.flink.types.RowKind;
import org.apache.iceberg.PartitionField;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.relocated.com.google.common.collect.Sets;
import org.apache.iceberg.types.Types;

class DynamicSinkUtil {

  private DynamicSinkUtil() {}

  /**
   * Validates that a record's upsert configuration is writable, before it is shuffled to the
   * writer. Upsert requires non-empty equality fields, and every partition source column must be an
   * equality field. Throws {@link DynamicRecordException} otherwise so the convert/update stage can
   * divert the record (or fail the job) instead of letting it reach the write stage.
   */
  static void validateUpsert(
      boolean upsertMode, PartitionSpec spec, Set<Integer> equalityFieldIds) {
    if (!upsertMode) {
      return;
    }

    if (equalityFieldIds == null || equalityFieldIds.isEmpty()) {
      throw new DynamicRecordException(
          "Equality field columns shouldn't be empty when configuring to use UPSERT data.");
    }

    if (spec != null && !spec.isUnpartitioned()) {
      for (PartitionField partitionField : spec.fields()) {
        if (!equalityFieldIds.contains(partitionField.sourceId())) {
          throw new DynamicRecordException(
              String.format(
                  "In UPSERT mode, partition field '%s' should be included in equality fields: '%s'",
                  partitionField, equalityFieldIds));
        }
      }
    }
  }

  /**
   * Returns the positions of the required top-level columns of the schema. It is resolved once per
   * table schema, as {@link #validateRequiredColumns} is on the hot path.
   */
  static int[] requiredColumnPositions(Schema schema) {
    List<Types.NestedField> columns = schema.columns();
    return IntStream.range(0, columns.size()).filter(i -> columns.get(i).isRequired()).toArray();
  }

  /**
   * Validates that a converted row has a value for the required columns that its writer reads. The
   * writers read every column of a row they write, which is every row but the ones that upsert
   * ignores: an upsert {@code UPDATE_BEFORE}, and for an upsert {@code DELETE}, which is written by
   * key, the columns other than the equality fields. Only top-level columns are checked.
   *
   * @throws DynamicRecordException if the row has no value for a required column
   */
  static void validateRequiredColumns(
      RowData row,
      TableMetadataCache.ResolvedSchemaInfo schemaInfo,
      boolean upsertMode,
      Set<Integer> equalityFieldIds) {
    boolean byKey = false;
    if (upsertMode) {
      RowKind kind = row.getRowKind();
      if (kind == RowKind.UPDATE_BEFORE) {
        return;
      }

      byKey = kind == RowKind.DELETE;
    }

    for (int position : schemaInfo.requiredColumnPositions()) {
      if (row.isNullAt(position)) {
        Types.NestedField column = schemaInfo.resolvedTableSchema().columns().get(position);
        if (!byKey || equalityFieldIds.contains(column.fieldId())) {
          throw new DynamicRecordException("Null value for non-nullable field: " + column.name());
        }
      }
    }
  }

  static Set<Integer> getEqualityFieldIds(Set<String> equalityFields, Schema schema) {
    if (equalityFields == null || equalityFields.isEmpty()) {
      if (!schema.identifierFieldIds().isEmpty()) {
        return schema.identifierFieldIds();
      } else {
        return Collections.emptySet();
      }
    }

    Set<Integer> equalityFieldIds = Sets.newHashSetWithExpectedSize(equalityFields.size());
    for (String equalityField : equalityFields) {
      Types.NestedField field = schema.findField(equalityField);
      if (field == null) {
        throw new DynamicRecordException(
            String.format("Equality field %s does not exist in schema", equalityField));
      }

      equalityFieldIds.add(field.fieldId());
    }

    return equalityFieldIds;
  }

  /**
   * Resolves the effective equality field names. Returns the user-supplied set when non-empty,
   * otherwise falls back to the names of {@link Schema#identifierFieldIds()}. Mirrors {@link
   * #getEqualityFieldIds} so distribution and write-side equality-field inference stay aligned.
   */
  static Set<String> resolveEqualityFieldNames(
      @Nullable Set<String> equalityFields, Schema schema) {
    // Early return for the empty case to avoid calling identifierFieldNames(), which allocates
    // per record.
    if ((equalityFields == null || equalityFields.isEmpty())
        && schema.identifierFieldIds().isEmpty()) {
      return Collections.emptySet();
    }

    if (equalityFields != null && !equalityFields.isEmpty()) {
      return equalityFields;
    }

    return schema.identifierFieldNames();
  }

  static Set<Integer> distributionFieldIds(Set<String> distributionFields, Schema schema) {
    Set<Integer> distributionFieldIds = Sets.newHashSetWithExpectedSize(distributionFields.size());
    for (String distributionField : distributionFields) {
      Types.NestedField field = schema.findField(distributionField);
      if (field == null) {
        throw new DynamicRecordException(
            String.format(
                "Missing distribution field '%s'. Expected distribution field '%s' to exist in the table schema.",
                distributionField, distributionField));
      }

      distributionFieldIds.add(field.fieldId());
    }

    return distributionFieldIds;
  }

  @Nullable
  static Closeable closeable(@Nullable Object obj) {
    return obj instanceof Closeable closeable ? closeable : null;
  }

  static int safeAbs(int input) {
    if (input >= 0) {
      return input;
    }

    if (input == Integer.MIN_VALUE) {
      // -Integer.MIN_VALUE would be Integer.MIN_VALUE due to integer overflow. Map to
      // Integer.MAX_VALUE instead!
      return Integer.MAX_VALUE;
    }

    return -input;
  }
}
