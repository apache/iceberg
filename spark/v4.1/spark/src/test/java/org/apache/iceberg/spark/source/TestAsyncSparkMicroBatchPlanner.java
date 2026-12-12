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
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SnapshotSummary;
import org.apache.iceberg.Table;
import org.apache.iceberg.spark.SparkReadConf;
import org.apache.spark.sql.connector.read.streaming.ReadLimit;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.Test;

class TestAsyncSparkMicroBatchPlanner {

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

  @Test
  void latestOffsetAdvancesPastSkippedSnapshots() {
    Table table = mock(Table.class);
    SparkReadConf readConf = mockReadConf();
    Snapshot appendSnapshot = mockSnapshotWithHistory(1L, null, "append", 1L);
    Snapshot replaceSnapshot = mockSnapshotWithHistory(2L, 1L, "replace", 0L);

    when(table.name()).thenReturn("test_table");
    when(table.currentSnapshot()).thenReturn(replaceSnapshot);
    when(table.snapshot(1L)).thenReturn(appendSnapshot);
    when(table.snapshot(2L)).thenReturn(replaceSnapshot);
    when(table.specs()).thenReturn(Map.of());
    when(table.io()).thenReturn(null);

    AsyncSparkMicroBatchPlanner planner =
        new AsyncSparkMicroBatchPlanner(
            table, readConf, new StreamingOffset(1L, 1L, false), null, null);

    StreamingOffset offset =
        planner.latestOffset(new StreamingOffset(1L, 1L, false), ReadLimit.allAvailable());

    assertThat(offset).isEqualTo(new StreamingOffset(2L, 0L, false));
    planner.stop();
  }

  @Test
  void latestOffsetReachesCurrentSnapshotWithoutSkippedTail() {
    Table table = mock(Table.class);
    SparkReadConf readConf = mockReadConf();
    Snapshot firstSnapshot = mockSnapshotWithHistory(1L, null, "append", 1L);
    Snapshot secondSnapshot = mockSnapshotWithHistory(2L, 1L, "append", 1L);

    when(table.name()).thenReturn("test_table");
    when(table.currentSnapshot()).thenReturn(secondSnapshot);
    when(table.snapshot(1L)).thenReturn(firstSnapshot);
    when(table.snapshot(2L)).thenReturn(secondSnapshot);
    when(table.specs()).thenReturn(Map.of());
    when(table.io()).thenReturn(null);

    AsyncSparkMicroBatchPlanner planner =
        new AsyncSparkMicroBatchPlanner(
            table, readConf, new StreamingOffset(1L, 1L, false), null, null);

    StreamingOffset offset =
        planner.latestOffset(new StreamingOffset(1L, 1L, false), ReadLimit.allAvailable());

    assertThat(offset).isEqualTo(new StreamingOffset(2L, 1L, false));
    planner.stop();
  }

  @Test
  void planFilesReturnsEmptyBatchForRangeWithoutValidSnapshots() {
    Table table = mock(Table.class);
    SparkReadConf readConf = mockReadConf();
    Snapshot appendSnapshot = mockSnapshotWithHistory(1L, null, "append", 1L);
    Snapshot replaceSnapshot = mockSnapshotWithHistory(2L, 1L, "replace", 0L);

    when(table.name()).thenReturn("test_table");
    when(table.currentSnapshot()).thenReturn(replaceSnapshot);
    when(table.snapshot(1L)).thenReturn(appendSnapshot);
    when(table.snapshot(2L)).thenReturn(replaceSnapshot);
    when(table.specs()).thenReturn(Map.of());
    when(table.io()).thenReturn(null);

    AsyncSparkMicroBatchPlanner planner =
        new AsyncSparkMicroBatchPlanner(
            table, readConf, new StreamingOffset(1L, 1L, false), null, null);

    Awaitility.await()
        .atMost(Duration.ofSeconds(10))
        .untilAsserted(
            () ->
                assertThat(
                        planner.planFiles(
                            new StreamingOffset(1L, 1L, false), new StreamingOffset(2L, 0L, false)))
                    .isEmpty());
    planner.stop();
  }

  @Test
  void noMoreElementsInRangeTracksProcessedAndSkippedSnapshots() {
    Table table = mock(Table.class);
    SparkReadConf readConf = mockReadConf();
    Snapshot firstSnapshot = mockSnapshotWithHistory(1L, null, "append", 1L);
    Snapshot secondSnapshot = mockSnapshotWithHistory(2L, 1L, "append", 1L);
    Snapshot replaceSnapshot = mockSnapshotWithHistory(3L, 2L, "replace", 0L);

    when(table.name()).thenReturn("test_table");
    when(table.currentSnapshot()).thenReturn(replaceSnapshot);
    when(table.snapshot(1L)).thenReturn(firstSnapshot);
    when(table.snapshot(2L)).thenReturn(secondSnapshot);
    when(table.snapshot(3L)).thenReturn(replaceSnapshot);
    when(table.specs()).thenReturn(Map.of());
    when(table.io()).thenReturn(null);

    AsyncSparkMicroBatchPlanner planner =
        new AsyncSparkMicroBatchPlanner(
            table, readConf, new StreamingOffset(1L, 1L, false), null, null);

    // a batch within one snapshot still expects that snapshot's elements
    assertThat(
            planner.noMoreElementsInRange(
                new StreamingOffset(1L, 0L, false), new StreamingOffset(1L, 1L, false)))
        .isFalse();

    // the processed snapshot in the range entered the queue, the skipped one cannot deliver
    assertThat(
            planner.noMoreElementsInRange(
                new StreamingOffset(1L, 1L, false), new StreamingOffset(3L, 0L, false)))
        .isTrue();

    planner.stop();
  }

  @Test
  void noMoreElementsInRangeWaitsForProcessedSnapshotsBeyondTheLastQueuedOne() {
    Table table = mock(Table.class);
    SparkReadConf readConf = mockReadConfWithoutPreload();
    Snapshot firstSnapshot = mockSnapshotWithHistory(1L, null, "append", 1L);
    Snapshot secondSnapshot = mockSnapshotWithHistory(2L, 1L, "append", 1L);

    when(table.name()).thenReturn("test_table");
    when(table.currentSnapshot()).thenReturn(secondSnapshot);
    when(table.snapshot(1L)).thenReturn(firstSnapshot);
    when(table.snapshot(2L)).thenReturn(secondSnapshot);
    when(table.specs()).thenReturn(Map.of());
    when(table.io()).thenReturn(null);

    AsyncSparkMicroBatchPlanner planner =
        new AsyncSparkMicroBatchPlanner(
            table, readConf, new StreamingOffset(1L, 0L, false), null, null);

    // the append snapshot in the range has not entered the queue yet and can still deliver files
    assertThat(
            planner.noMoreElementsInRange(
                new StreamingOffset(1L, 0L, false), new StreamingOffset(2L, 0L, false)))
        .isFalse();

    planner.stop();
  }

  private SparkReadConf mockReadConfWithoutPreload() {
    SparkReadConf readConf = mockReadConf();
    when(readConf.asyncQueuePreloadRowLimit()).thenReturn(0L);
    when(readConf.asyncQueuePreloadFileLimit()).thenReturn(0L);
    return readConf;
  }

  private SparkReadConf mockReadConf() {
    SparkReadConf readConf = mock(SparkReadConf.class);
    when(readConf.streamingSnapshotPollingIntervalMs()).thenReturn(1000L);
    when(readConf.maxFilesPerMicroBatch()).thenReturn(Integer.MAX_VALUE);
    when(readConf.maxRecordsPerMicroBatch()).thenReturn(Integer.MAX_VALUE);
    when(readConf.asyncQueuePreloadRowLimit()).thenReturn(Long.MAX_VALUE);
    when(readConf.asyncQueuePreloadFileLimit()).thenReturn(Long.MAX_VALUE);
    when(readConf.caseSensitive()).thenReturn(true);
    return readConf;
  }

  private Snapshot mockSnapshotWithHistory(
      long snapshotId, Long parentId, String operation, long addedFiles) {
    Snapshot snapshot = mockSnapshot(snapshotId);
    when(snapshot.parentId()).thenReturn(parentId);
    when(snapshot.operation()).thenReturn(operation);
    when(snapshot.summary())
        .thenReturn(Map.of(SnapshotSummary.ADDED_FILES_PROP, Long.toString(addedFiles)));
    when(snapshot.dataManifests(any())).thenReturn(List.of());
    return snapshot;
  }
}
