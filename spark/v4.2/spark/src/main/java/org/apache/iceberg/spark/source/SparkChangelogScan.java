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
import org.apache.spark.sql.connector.catalog.SupportsMetadataColumns;
import org.apache.spark.sql.connector.catalog.TableCapability;
import org.apache.spark.sql.connector.read.Batch;
import org.apache.spark.sql.connector.read.Scan;
import org.apache.spark.sql.connector.read.Statistics;
import org.apache.spark.sql.connector.read.SupportsReportStatistics;
import org.apache.spark.sql.types.StructType;

class SparkChangelogScan implements Scan, SupportsReportStatistics {

  private static final Types.StructType EMPTY_GROUPING_KEY_TYPE = Types.StructType.of();

  private final SparkChangelogBase changelog;
  private final Map<SparkChangelogSnapshotRange, IncrementalChangelogScan> scans;
  private final SparkReadConf readConf;
  private final Schema projection;
  private final List<Expression> filters;

  // lazy variables
  private List<ScanTaskGroup<ChangelogScanTask>> taskGroups = null;
  private StructType expectedSparkType = null;

  SparkChangelogScan(
      SparkChangelogBase changelog,
      Map<SparkChangelogSnapshotRange, IncrementalChangelogScan> scans,
      SparkReadConf readConf,
      Schema projection,
      List<Expression> filters) {

    if (changelog instanceof SupportsMetadataColumns) {
      SparkSchemaUtil.validateMetadataColumnReferences(changelog.table().schema(), projection);
    }

    this.changelog = changelog;
    this.scans = scans;
    this.readConf = readConf;
    this.projection = projection;
    this.filters = List.copyOf(filters);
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
    if (!changelog.capabilities().contains(TableCapability.BATCH_READ)) {
      throw new UnsupportedOperationException("Spark CDC batch reading is not implemented");
    }

    Table table = changelog.table();
    IncrementalChangelogScan scan = Iterables.getOnlyElement(scans.values(), null);
    return new SparkBatch(
        JavaSparkContext.fromSparkContext(changelog.spark().sparkContext()),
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
        changelog.table(),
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
    Table table = changelog.table();
    return new ScanIdentity.Changelog(
        table.name(),
        table.uuid(),
        changelog.getClass(),
        readSchema(),
        filtersDesc(),
        scans.keySet());
  }

  private String filtersDesc() {
    return Spark3Util.describe(filters);
  }
}
