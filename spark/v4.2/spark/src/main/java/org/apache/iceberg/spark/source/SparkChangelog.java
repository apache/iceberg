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
import java.util.List;
import org.apache.iceberg.IncrementalChangelogScan;
import org.apache.iceberg.MetadataColumns;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableUtil;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.spark.Spark3Util;
import org.apache.iceberg.spark.SparkSchemaUtil;
import org.apache.spark.sql.connector.catalog.Changelog;
import org.apache.spark.sql.connector.catalog.ChangelogContext;
import org.apache.spark.sql.connector.catalog.ChangelogContext.DeduplicationMode;
import org.apache.spark.sql.connector.catalog.Column;
import org.apache.spark.sql.connector.expressions.NamedReference;
import org.apache.spark.sql.connector.read.Scan;
import org.apache.spark.sql.connector.read.ScanBuilder;
import org.apache.spark.sql.util.CaseInsensitiveStringMap;

/** Exposes Iceberg changes through Spark's native CDC API. */
public class SparkChangelog extends SparkChangelogBase implements Changelog {

  private final ChangelogContext context;
  private final boolean requiresRowLineage;
  private final Schema schema;

  public SparkChangelog(Table table, ChangelogContext context) {
    super(table);
    this.context = Preconditions.checkNotNull(context, "Changelog context cannot be null");
    Preconditions.checkArgument(
        TableUtil.formatVersion(table) >= 2,
        "Spark CDC requires format version 2 or later for commit sequence numbers");
    this.requiresRowLineage =
        context.deduplicationMode() != DeduplicationMode.NONE || context.computeUpdates();
    Preconditions.checkArgument(
        !requiresRowLineage || TableUtil.supportsRowLineage(table),
        "Spark CDC post-processing requires row lineage. "
            + "Use deduplicationMode=none with computeUpdates=false for raw changes");
    this.schema = SparkNativeChangelogUtil.changelogSchema(table.schema(), requiresRowLineage);
  }

  @Override
  Schema changelogSchema() {
    return schema;
  }

  @Override
  public Column[] columns() {
    return Arrays.stream(sparkSchema().fields())
        .map(field -> Column.create(field.name(), field.dataType(), field.nullable()))
        .toArray(Column[]::new);
  }

  /** Raw copy-on-write changes may contain identical insert and delete carry-over pairs. */
  @Override
  public boolean containsCarryoverRows() {
    return true;
  }

  /** Raw changes may include intermediate states across the requested range. */
  @Override
  public boolean containsIntermediateChanges() {
    return true;
  }

  /** Updates are emitted as delete and insert pairs. */
  @Override
  public boolean representsUpdateAsDeleteAndInsert() {
    return true;
  }

  @Override
  public NamedReference[] rowId() {
    return new NamedReference[] {Spark3Util.toNamedReference(MetadataColumns.ROW_ID.name())};
  }

  @Override
  public NamedReference rowVersion() {
    return Spark3Util.toNamedReference(MetadataColumns.LAST_UPDATED_SEQUENCE_NUMBER.name());
  }

  @Override
  public ScanBuilder newScanBuilder(CaseInsensitiveStringMap options) {
    SparkNativeChangelogUtil.validateOptions(options);
    return new SparkChangelogScanBuilder(
        spark(),
        table(),
        changelogSchema(),
        options,
        SparkChangelogSnapshotRange.fromContext(table(), context.range(), requiresRowLineage)) {
      @Override
      Scan newScan(Schema projection, List<IncrementalChangelogScan> scans) {
        return new SparkNativeChangelogScan(SparkSchemaUtil.convert(projection), scans);
      }
    };
  }
}
