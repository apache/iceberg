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

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.List;
import java.util.Map;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SnapshotSummary;
import org.apache.iceberg.Table;
import org.apache.iceberg.spark.SparkReadConf;
import org.apache.spark.sql.connector.read.streaming.ReadLimit;
import org.junit.jupiter.api.Test;

class TestSyncSparkMicroBatchPlanner {

  @Test
  void latestOffsetAdvancesPastSkippedSnapshots() {
    Table table = mock(Table.class);
    SparkReadConf readConf = mockReadConf();
    Snapshot appendSnapshot = mockSnapshot(1L, null, "append", 1L);
    Snapshot replaceSnapshot = mockSnapshot(2L, 1L, "replace", 0L);

    when(table.name()).thenReturn("test_table");
    when(table.currentSnapshot()).thenReturn(replaceSnapshot);
    when(table.snapshot(1L)).thenReturn(appendSnapshot);
    when(table.snapshot(2L)).thenReturn(replaceSnapshot);
    when(table.specs()).thenReturn(Map.of());
    when(table.io()).thenReturn(null);

    SyncSparkMicroBatchPlanner planner =
        new SyncSparkMicroBatchPlanner(table, readConf, null);

    StreamingOffset offset =
        planner.latestOffset(new StreamingOffset(1L, 1L, false), ReadLimit.allAvailable());

    assertThat(offset).isEqualTo(new StreamingOffset(2L, 0L, false));
  }

  @Test
  void latestOffsetReachesCurrentSnapshotWithoutSkippedTail() {
    Table table = mock(Table.class);
    SparkReadConf readConf = mockReadConf();
    Snapshot firstSnapshot = mockSnapshot(1L, null, "append", 1L);
    Snapshot secondSnapshot = mockSnapshot(2L, 1L, "append", 1L);

    when(table.name()).thenReturn("test_table");
    when(table.currentSnapshot()).thenReturn(secondSnapshot);
    when(table.snapshot(1L)).thenReturn(firstSnapshot);
    when(table.snapshot(2L)).thenReturn(secondSnapshot);
    when(table.specs()).thenReturn(Map.of());
    when(table.io()).thenReturn(null);

    SyncSparkMicroBatchPlanner planner =
        new SyncSparkMicroBatchPlanner(table, readConf, null);

    StreamingOffset offset =
        planner.latestOffset(new StreamingOffset(1L, 1L, false), ReadLimit.allAvailable());

    assertThat(offset).isEqualTo(new StreamingOffset(2L, 0L, false));
  }

  private SparkReadConf mockReadConf() {
    SparkReadConf readConf = mock(SparkReadConf.class);
    when(readConf.streamingSnapshotPollingIntervalMs()).thenReturn(1000L);
    when(readConf.maxFilesPerMicroBatch()).thenReturn(Integer.MAX_VALUE);
    when(readConf.maxRecordsPerMicroBatch()).thenReturn(Integer.MAX_VALUE);
    when(readConf.caseSensitive()).thenReturn(true);
    return readConf;
  }

  private Snapshot mockSnapshot(long snapshotId, Long parentId, String operation, long addedFiles) {
    Snapshot snapshot = mock(Snapshot.class);
    when(snapshot.snapshotId()).thenReturn(snapshotId);
    when(snapshot.parentId()).thenReturn(parentId);
    when(snapshot.operation()).thenReturn(operation);
    when(snapshot.summary())
        .thenReturn(Map.of(SnapshotSummary.ADDED_FILES_PROP, Long.toString(addedFiles)));
    when(snapshot.dataManifests(any())).thenReturn(List.of());
    return snapshot;
  }
}
