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

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.apache.iceberg.DataOperations;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.spark.CatalogTestBase;
import org.apache.iceberg.spark.SparkReadConf;
import org.apache.iceberg.spark.SparkReadOptions;
import org.apache.spark.sql.connector.read.streaming.ReadLimit;
import org.apache.spark.sql.util.CaseInsensitiveStringMap;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

public class TestMicroBatchPlannerSkippedSnapshots extends CatalogTestBase {

  private static final long PLAN_TIMEOUT_SECONDS = 60;

  private Table table;

  @BeforeEach
  public void setupTable() {
    sql("DROP TABLE IF EXISTS %s", tableName);
    sql("CREATE TABLE %s (id INT, data STRING) USING iceberg", tableName);
    this.table = validationCatalog.loadTable(tableIdent);
  }

  @AfterEach
  public void dropTable() {
    sql("DROP TABLE IF EXISTS %s", tableName);
  }

  @Test
  public void testLatestOffsetMovesPastTrailingSkippedSnapshots() {
    append(1);
    Snapshot lastAppend = append(2);
    Snapshot replace = replace();

    for (boolean async : new boolean[] {false, true}) {
      SparkMicroBatchPlanner planner = planner(async, endOf(lastAppend), null);
      try {
        assertThat(planner.latestOffset(endOf(lastAppend), ReadLimit.allAvailable()))
            .as("async = %s", async)
            .isEqualTo(endOf(replace));
      } finally {
        planner.stop();
      }
    }
  }

  @Test
  public void testLatestOffsetReadsAppendBetweenSkippedSnapshots() throws Exception {
    Snapshot firstAppend = append(1);
    replace();
    Snapshot secondAppend = append(2);
    Snapshot lastReplace = replace();

    for (boolean async : new boolean[] {false, true}) {
      SparkMicroBatchPlanner planner = planner(async, endOf(firstAppend), null);
      try {
        StreamingOffset end = planner.latestOffset(endOf(firstAppend), ReadLimit.allAvailable());
        assertThat(end).as("async = %s", async).isEqualTo(endOf(lastReplace));
        assertThat(planFiles(planner, endOf(firstAppend), end))
            .as("async = %s", async)
            .containsExactlyElementsOf(dataFiles(secondAppend));
      } finally {
        planner.stop();
      }
    }
  }

  @Test
  public void testPlanFilesIsEmptyWhenOnlySkippedSnapshotsAreInRange() throws Exception {
    Snapshot lastAppend = append(1);
    replace();
    Snapshot lastReplace = replace();

    for (boolean async : new boolean[] {false, true}) {
      SparkMicroBatchPlanner planner = planner(async, endOf(lastAppend), null);
      try {
        assertThat(planFiles(planner, endOf(lastAppend), endOf(lastReplace)))
            .as("async = %s", async)
            .isEmpty();
      } finally {
        planner.stop();
      }
    }
  }

  @Test
  public void testLatestOffsetHasNoNewDataAtEndOfSkippedSnapshot() {
    append(1);
    Snapshot replace = replace();

    for (boolean async : new boolean[] {false, true}) {
      SparkMicroBatchPlanner planner = planner(async, endOf(replace), null);
      try {
        StreamingOffset end = planner.latestOffset(endOf(replace), ReadLimit.allAvailable());
        // the sync planner returns null for no new data, the async planner the same offset
        assertThat(end == null || end.equals(endOf(replace))).as("async = %s", async).isTrue();
      } finally {
        planner.stop();
      }
    }
  }

  @Test
  public void testLatestOffsetStopsAtAvailableNowCapOnSkippedSnapshot() throws Exception {
    Snapshot lastAppend = append(1);
    Snapshot replace = replace();
    StreamingOffset cap = endOf(replace);
    // committed after Trigger.AvailableNow started, so it must not be read in this run
    append(2);

    for (boolean async : new boolean[] {false, true}) {
      SparkMicroBatchPlanner planner = planner(async, endOf(lastAppend), cap);
      try {
        assertThat(planner.latestOffset(endOf(lastAppend), ReadLimit.allAvailable()))
            .as("async = %s", async)
            .isEqualTo(cap);
        assertThat(planFiles(planner, endOf(lastAppend), cap)).as("async = %s", async).isEmpty();
      } finally {
        planner.stop();
      }
    }
  }

  @Test
  public void testAsyncLatestOffsetWhenStartSnapshotIsExpired() {
    Snapshot firstAppend = append(1);
    Snapshot lastAppend = append(2);
    Snapshot replace = replace();
    table.expireSnapshots().expireSnapshotId(firstAppend.snapshotId()).commit();
    table.expireSnapshots().expireSnapshotId(lastAppend.snapshotId()).commit();
    table.refresh();

    SparkMicroBatchPlanner planner = planner(true, endOf(lastAppend), null);
    try {
      assertThat(planner.latestOffset(endOf(lastAppend), ReadLimit.allAvailable()))
          .isEqualTo(endOf(replace));
    } finally {
      planner.stop();
    }
  }

  private Snapshot append(int id) {
    sql("INSERT INTO %s VALUES (%d, 'data-%d')", tableName, id, id);
    table.refresh();
    assertThat(table.currentSnapshot().operation()).isEqualTo(DataOperations.APPEND);
    return table.currentSnapshot();
  }

  private Snapshot replace() {
    table.rewriteManifests().clusterBy(file -> 1).commit();
    table.refresh();
    assertThat(table.currentSnapshot().operation()).isEqualTo(DataOperations.REPLACE);
    return table.currentSnapshot();
  }

  private StreamingOffset endOf(Snapshot snapshot) {
    return new StreamingOffset(
        snapshot.snapshotId(), MicroBatchUtils.addedFilesCount(table, snapshot), false);
  }

  private List<String> dataFiles(Snapshot snapshot) {
    List<String> paths = Lists.newArrayList();
    snapshot.addedDataFiles(table.io()).forEach(file -> paths.add(file.location()));
    return paths;
  }

  private List<String> planFiles(
      SparkMicroBatchPlanner planner, StreamingOffset start, StreamingOffset end) throws Exception {
    // fails with a TimeoutException if planning waits for a snapshot that is never queued
    List<FileScanTask> tasks =
        CompletableFuture.supplyAsync(() -> planner.planFiles(start, end))
            .get(PLAN_TIMEOUT_SECONDS, TimeUnit.SECONDS);
    List<String> paths = Lists.newArrayList();
    tasks.forEach(task -> paths.add(task.file().location()));
    return paths;
  }

  private SparkMicroBatchPlanner planner(
      boolean async, StreamingOffset initialOffset, StreamingOffset availableNowCap) {
    SparkReadConf readConf =
        new SparkReadConf(
            spark,
            table,
            new CaseInsensitiveStringMap(
                ImmutableMap.of(
                    SparkReadOptions.ASYNC_MICRO_BATCH_PLANNING_ENABLED,
                    Boolean.toString(async),
                    SparkReadOptions.STREAMING_SNAPSHOT_POLLING_INTERVAL_MS,
                    "1")));
    return async
        ? new AsyncSparkMicroBatchPlanner(table, readConf, initialOffset, null, availableNowCap)
        : new SyncSparkMicroBatchPlanner(table, readConf, availableNowCap);
  }
}
