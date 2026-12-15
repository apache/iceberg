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

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import org.apache.iceberg.ChangelogScanTask;
import org.apache.iceberg.IncrementalChangelogScan;
import org.apache.iceberg.ScanTaskGroup;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.relocated.com.google.common.collect.Iterables;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.spark.Spark3Util;
import org.apache.iceberg.spark.SparkReadConf;
import org.apache.iceberg.spark.SparkSchemaUtil;
import org.apache.iceberg.types.Types;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.connector.read.Batch;
import org.apache.spark.sql.connector.read.Scan;
import org.apache.spark.sql.connector.read.Statistics;
import org.apache.spark.sql.connector.read.SupportsReportStatistics;
import org.apache.spark.sql.types.StructType;

class SparkChangelogScan implements Scan, SupportsReportStatistics {

  private static final Types.StructType EMPTY_GROUPING_KEY_TYPE = Types.StructType.of();

  private final JavaSparkContext sparkContext;
  private final Table table;
  private final Map<SparkChangelogSnapshotRange, IncrementalChangelogScan> scans;
  private final SparkReadConf readConf;
  private final Schema changelogSchema;
  private final Schema projection;
  private final List<Expression> filters;
  private final boolean supportsBatchRead;

  // lazy variables
  private List<ScanTaskGroup<ChangelogScanTask>> taskGroups = null;
  private StructType expectedSparkType = null;

  SparkChangelogScan(
      SparkSession spark,
      Table table,
      Map<SparkChangelogSnapshotRange, IncrementalChangelogScan> scans,
      SparkReadConf readConf,
      Schema changelogSchema,
      Schema projection,
      List<Expression> filters,
      boolean supportsBatchRead) {

    if (supportsBatchRead) {
      SparkSchemaUtil.validateMetadataColumnReferences(table.schema(), projection);
    }

    this.sparkContext = JavaSparkContext.fromSparkContext(spark.sparkContext());
    this.table = table;
    this.scans = scans;
    this.readConf = readConf;
    this.changelogSchema = changelogSchema;
    this.projection = projection;
    this.filters = List.copyOf(filters);
    this.supportsBatchRead = supportsBatchRead;
  }

  @Override
  public Statistics estimateStatistics() {
    long rowsCount = taskGroups().stream().mapToLong(ScanTaskGroup::estimatedRowsCount).sum();
    long sizeInBytes = SparkSchemaUtil.estimateSize(readSchema(), rowsCount);
    return new Stats(sizeInBytes, rowsCount, Collections.emptyMap());
  }

  @Override
  public StructType readSchema() {
    if (expectedSparkType == null) {
      this.expectedSparkType = SparkSchemaUtil.convert(projection);
    }

    return expectedSparkType;
  }

  @Override
  public Batch toBatch() {
    if (!supportsBatchRead) {
      throw new UnsupportedOperationException("Spark CDC batch reading is not implemented");
    }

    IncrementalChangelogScan scan = Iterables.getOnlyElement(scans.values(), null);
    return new SparkBatch(
        sparkContext,
        table,
        null != scan ? scan.fileIO() : table::io,
        readConf,
        EMPTY_GROUPING_KEY_TYPE,
        taskGroups(),
        projection,
        identity());
  }

  private List<ScanTaskGroup<ChangelogScanTask>> taskGroups() {
    if (taskGroups == null) {
      List<ScanTaskGroup<ChangelogScanTask>> planned = Lists.newArrayList();
      for (IncrementalChangelogScan scan : scans.values()) {
        try (CloseableIterable<ScanTaskGroup<ChangelogScanTask>> groups = scan.planTasks()) {
          groups.forEach(planned::add);
        } catch (IOException e) {
          throw new UncheckedIOException("Failed to close changelog scan: " + scan, e);
        }
      }

      this.taskGroups = planned;
    }

    return taskGroups;
  }

  @Override
  public String description() {
    return String.format(
        Locale.ROOT,
        "IcebergChangelogScan(table=%s, ranges=%s, filters=%s)",
        table,
        scans.keySet(),
        filtersDesc());
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) {
      return true;
    }

    if (o == null || getClass() != o.getClass()) {
      return false;
    }

    SparkChangelogScan that = (SparkChangelogScan) o;
    return identity().equals(that.identity());
  }

  @Override
  public int hashCode() {
    return identity().hashCode();
  }

  private ScanIdentity identity() {
    return new ScanIdentity.Changelog(
        table.name(),
        table.uuid(),
        changelogSchema.asStruct(),
        readSchema(),
        filtersDesc(),
        scans.keySet());
  }

  private String filtersDesc() {
    return Spark3Util.describe(filters);
  }
}
