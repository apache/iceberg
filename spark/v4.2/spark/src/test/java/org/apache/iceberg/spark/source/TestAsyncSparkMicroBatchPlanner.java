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

import static org.apache.iceberg.types.Types.NestedField.required;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.io.File;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.hadoop.HadoopTables;
import org.apache.iceberg.spark.SparkReadConf;
import org.apache.iceberg.types.Types;
import org.apache.spark.sql.connector.read.streaming.ReadLimit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class TestAsyncSparkMicroBatchPlanner {

  private static final Schema SCHEMA = new Schema(required(1, "id", Types.LongType.get()));

  @TempDir private File tempDir;

  @Test
  void preloadStopsAtFileLimitBeforeQueueingLaterSnapshots() {
    Table table =
        new HadoopTables(new Configuration())
            .create(SCHEMA, PartitionSpec.unpartitioned(), tempDir.getAbsolutePath());
    SparkReadConf readConf = mock(SparkReadConf.class);
    when(readConf.asyncQueuePreloadFileLimit()).thenReturn(1L);
    when(readConf.asyncQueuePreloadRowLimit()).thenReturn(1000L);
    when(readConf.streamingSnapshotPollingIntervalMs()).thenReturn(60000L);
    when(readConf.caseSensitive()).thenReturn(true);
    when(readConf.streamFromTimestamp()).thenReturn(0L);
    when(readConf.maxFilesPerMicroBatch()).thenReturn(0);
    when(readConf.maxRecordsPerMicroBatch()).thenReturn(0);

    long firstSnapshotId = -1L;
    for (int i = 0; i < 5; i++) {
      table
          .newAppend()
          .appendFile(
              DataFiles.builder(PartitionSpec.unpartitioned())
                  .withPath(new File(tempDir, "file-" + i + ".parquet").toURI().toString())
                  .withFileSizeInBytes(10)
                  .withRecordCount(1)
                  .build())
          .commit();
      if (i == 0) {
        firstSnapshotId = table.currentSnapshot().snapshotId();
      }
    }

    AsyncSparkMicroBatchPlanner planner =
        new AsyncSparkMicroBatchPlanner(table, readConf, StreamingOffset.START_OFFSET, null, null);
    try {
      StreamingOffset offset =
          planner.latestOffset(StreamingOffset.START_OFFSET, ReadLimit.maxFiles(100));

      assertThat(offset).isNotNull();
      assertThat(offset.snapshotId())
          .as("should only queue the first snapshot when the file limit is reached")
          .isEqualTo(firstSnapshotId);
      assertThat(offset.position()).isEqualTo(1L);
    } finally {
      planner.stop();
    }
  }

  @Test
  void reachedAvailableNowCapReturnsTrueOnlyForExactCapSnapshot() {
    Snapshot capSnapshot = mockSnapshot(10L);
    Snapshot laterSnapshotWithHigherId = mockSnapshot(20L);
    Snapshot laterSnapshotWithLowerId = mockSnapshot(5L);
    StreamingOffset capOffset = new StreamingOffset(10L, 3L, false);

    assertThat(AsyncSparkMicroBatchPlanner.reachedAvailableNowCap(capSnapshot, capOffset)).isTrue();
    assertThat(
            AsyncSparkMicroBatchPlanner.reachedAvailableNowCap(
                laterSnapshotWithHigherId, capOffset))
        .isFalse();
    assertThat(
            AsyncSparkMicroBatchPlanner.reachedAvailableNowCap(laterSnapshotWithLowerId, capOffset))
        .isFalse();
  }

  @Test
  void reachedAvailableNowCapReturnsFalseWhenCapOrSnapshotIsMissing() {
    Snapshot readFrom = mockSnapshot(10L);
    StreamingOffset capOffset = new StreamingOffset(10L, 1L, false);

    assertThat(AsyncSparkMicroBatchPlanner.reachedAvailableNowCap(readFrom, null)).isFalse();
    assertThat(AsyncSparkMicroBatchPlanner.reachedAvailableNowCap(null, capOffset)).isFalse();
  }

  @Test
  void stoppingTwiceIncludesTableNameInError() {
    Table table = mock(Table.class);
    SparkReadConf readConf = mock(SparkReadConf.class);
    when(table.name()).thenReturn("test_table");
    when(readConf.streamingSnapshotPollingIntervalMs()).thenReturn(1000L);

    AsyncSparkMicroBatchPlanner planner =
        new AsyncSparkMicroBatchPlanner(table, readConf, StreamingOffset.START_OFFSET, null, null);
    planner.stop();

    assertThatThrownBy(planner::stop)
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("AsyncSparkMicroBatchPlanner for test_table was already stopped");
  }

  private Snapshot mockSnapshot(long snapshotId) {
    Snapshot snapshot = mock(Snapshot.class);
    when(snapshot.snapshotId()).thenReturn(snapshotId);
    return snapshot;
  }
}
