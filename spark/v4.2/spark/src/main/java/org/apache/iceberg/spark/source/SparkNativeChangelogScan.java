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
import java.util.List;
import java.util.Map;
import org.apache.iceberg.ChangelogScanTask;
import org.apache.iceberg.IncrementalChangelogScan;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.spark.SparkSchemaUtil;
import org.apache.spark.sql.connector.read.Batch;
import org.apache.spark.sql.connector.read.Scan;
import org.apache.spark.sql.connector.read.Statistics;
import org.apache.spark.sql.connector.read.SupportsReportStatistics;
import org.apache.spark.sql.types.StructType;

final class SparkNativeChangelogScan implements Scan, SupportsReportStatistics {
  private final StructType readSchema;
  private final List<IncrementalChangelogScan> scans;

  SparkNativeChangelogScan(StructType readSchema, List<IncrementalChangelogScan> scans) {
    this.readSchema = readSchema;
    this.scans = List.copyOf(scans);
  }

  @Override
  public StructType readSchema() {
    return readSchema;
  }

  @Override
  public Statistics estimateStatistics() {
    long rows = 0;
    for (IncrementalChangelogScan scan : scans) {
      try (CloseableIterable<ChangelogScanTask> tasks = scan.planFiles()) {
        for (ChangelogScanTask task : tasks) {
          rows += task.estimatedRowsCount();
        }
      } catch (IOException e) {
        throw new UncheckedIOException("Failed to close changelog scan: " + scan, e);
      }
    }

    return new Stats(SparkSchemaUtil.estimateSize(readSchema, rows), rows, Map.of());
  }

  @Override
  public Batch toBatch() {
    throw new UnsupportedOperationException("Spark CDC batch reading is not implemented");
  }
}
