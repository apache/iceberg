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
package org.apache.iceberg.spark.source;

import java.util.Arrays;
import org.apache.iceberg.MetadataColumns;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.types.TypeUtil;
import org.apache.iceberg.types.Types;
import org.apache.spark.sql.connector.catalog.Changelog;
import org.apache.spark.sql.connector.catalog.ChangelogContext;
import org.apache.spark.sql.connector.catalog.Column;
import org.apache.spark.sql.connector.read.ScanBuilder;
import org.apache.spark.sql.util.CaseInsensitiveStringMap;

/** Exposes Iceberg changes through Spark's native CDC API. */
public class SparkChangelog extends SparkChangelogBase implements Changelog {

  static final int COMMIT_VERSION_ID = Integer.MAX_VALUE - 109;
  static final int COMMIT_TIMESTAMP_ID = Integer.MAX_VALUE - 110;

  static final String COMMIT_VERSION = "_commit_version";
  static final String COMMIT_TIMESTAMP = "_commit_timestamp";

  private static final Schema CDC_METADATA_SCHEMA =
      new Schema(
          MetadataColumns.CHANGE_TYPE,
          Types.NestedField.required(
              COMMIT_VERSION_ID,
              COMMIT_VERSION,
              Types.LongType.get(),
              "Iceberg snapshot sequence number"),
          Types.NestedField.required(
              COMMIT_TIMESTAMP_ID,
              COMMIT_TIMESTAMP,
              Types.TimestampType.withZone(),
              "Iceberg snapshot commit timestamp"));

  public SparkChangelog(Table table, ChangelogContext context) {
    super(table);
    Preconditions.checkNotNull(context, "Changelog context cannot be null");
  }

  @Override
  Schema changelogSchema() {
    return TypeUtil.join(table().schema(), CDC_METADATA_SCHEMA);
  }

  @Override
  public Column[] columns() {
    return Arrays.stream(sparkSchema().fields())
        .map(field -> Column.create(field.name(), field.dataType(), field.nullable()))
        .toArray(Column[]::new);
  }

  @Override
  public boolean containsCarryoverRows() {
    return true;
  }

  @Override
  public boolean containsIntermediateChanges() {
    return true;
  }

  @Override
  public boolean representsUpdateAsDeleteAndInsert() {
    return true;
  }

  @Override
  public ScanBuilder newScanBuilder(CaseInsensitiveStringMap options) {
    throw new UnsupportedOperationException("Spark CDC scan is not implemented");
  }
}
