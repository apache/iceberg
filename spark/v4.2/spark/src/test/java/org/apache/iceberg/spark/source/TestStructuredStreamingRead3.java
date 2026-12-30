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

import static org.apache.iceberg.expressions.Expressions.ref;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.File;
import java.io.IOException;
import java.time.Duration;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.DataOperations;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.Files;
import org.apache.iceberg.RewriteFiles;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SnapshotChanges;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableOperations;
import org.apache.iceberg.TestHelpers;
import org.apache.iceberg.data.FileHelpers;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.relocated.com.google.common.collect.Iterables;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.spark.CatalogTestBase;
import org.apache.iceberg.spark.SparkCatalogConfig;
import org.apache.iceberg.spark.SparkReadConf;
import org.apache.iceberg.spark.SparkReadOptions;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.api.java.function.VoidFunction2;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.connector.read.InputPartition;
import org.apache.spark.sql.connector.read.streaming.Offset;
import org.apache.spark.sql.internal.SQLConf;
import org.apache.spark.sql.streaming.DataStreamWriter;
import org.apache.spark.sql.streaming.OutputMode;
import org.apache.spark.sql.streaming.StreamingQuery;
import org.apache.spark.sql.streaming.Trigger;
import org.apache.spark.sql.util.CaseInsensitiveStringMap;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.Parameter;
import org.junit.jupiter.params.ParameterizedClass;

@ParameterizedClass(name = "catalogName = {0}, implementation = {1}, config = {2}, async = {3}")
public final class TestStructuredStreamingRead3 extends CatalogTestBase {

  public static Object[][] parameters() {
    return new Object[][] {
      {
        SparkCatalogConfig.HIVE.catalogName(),
        SparkCatalogConfig.HIVE.implementation(),
        SparkCatalogConfig.HIVE.properties(),
        true
      },
      {
        SparkCatalogConfig.REST.catalogName(),
        SparkCatalogConfig.REST.implementation(),
        ImmutableMap.builder()
            .putAll(SparkCatalogConfig.REST.properties())
            .put(CatalogProperties.URI, restCatalog.properties().get(CatalogProperties.URI))
            .build(),
        false
      }
    };
  }

  private Table table;

  private final AtomicInteger microBatches = new AtomicInteger();

  private final List<SimpleRecord> recordsReadByStream =
      Collections.synchronizedList(Lists.newArrayList());

  @Parameter(3)
  private Boolean async;

  /**
   * test data to be used by multiple writes each write creates a snapshot and writes a list of
   * records
   */
  private static final List<List<SimpleRecord>> TEST_DATA_MULTIPLE_SNAPSHOTS =
      Lists.newArrayList(
          Lists.newArrayList(
              new SimpleRecord(1, "one"), new SimpleRecord(2, "two"), new SimpleRecord(3, "three")),
          Lists.newArrayList(new SimpleRecord(4, "four"), new SimpleRecord(5, "five")),
          Lists.newArrayList(new SimpleRecord(6, "six"), new SimpleRecord(7, "seven")));

  /**
   * test data - to be used for multiple write batches each batch inturn will have multiple
   * snapshots
   */
  private static final List<List<List<SimpleRecord>>> TEST_DATA_MULTIPLE_WRITES_MULTIPLE_SNAPSHOTS =
      Lists.newArrayList(
          Lists.newArrayList(
              Lists.newArrayList(
                  new SimpleRecord(1, "one"),
                  new SimpleRecord(2, "two"),
                  new SimpleRecord(3, "three")),
              Lists.newArrayList(new SimpleRecord(4, "four"), new SimpleRecord(5, "five"))),
          Lists.newArrayList(
              Lists.newArrayList(new SimpleRecord(6, "six"), new SimpleRecord(7, "seven")),
              Lists.newArrayList(new SimpleRecord(8, "eight"), new SimpleRecord(9, "nine"))),
          Lists.newArrayList(
              Lists.newArrayList(
                  new SimpleRecord(10, "ten"),
                  new SimpleRecord(11, "eleven"),
                  new SimpleRecord(12, "twelve")),
              Lists.newArrayList(
                  new SimpleRecord(13, "thirteen"), new SimpleRecord(14, "fourteen")),
              Lists.newArrayList(
                  new SimpleRecord(15, "fifteen"), new SimpleRecord(16, "sixteen"))));

  @BeforeAll
  public static void setupSpark() {
    // disable AQE as tests assume that writes generate a particular number of files
    spark.conf().set(SQLConf.ADAPTIVE_EXECUTION_ENABLED().key(), "false");
  }

  @BeforeEach
  public void setupTable() {
    sql(
        "CREATE TABLE %s "
            + "(id INT, data STRING) "
            + "USING iceberg "
            + "PARTITIONED BY (bucket(3, id)) "
            + "TBLPROPERTIES ('commit.manifest.min-count-to-merge'='3', 'commit.manifest-merge.enabled'='true')",
        tableName);
    this.table = validationCatalog.loadTable(tableIdent);
    microBatches.set(0);
  }

  @AfterEach
  public void stopStreamsAndRemoveTables() throws TimeoutException {
    // stop streams first, or the async planner's metastore polling can block DROP TABLE
    stopStreams();
    sql("DROP TABLE IF EXISTS %s", tableName);
  }

  private void stopStreams() throws TimeoutException {
    for (StreamingQuery query : spark.streams().active()) {
      query.stop();
    }
  }

  @Test
  public void testReadStreamOnIcebergTableWithMultipleSnapshots() throws Exception {
    List<List<SimpleRecord>> expected = TEST_DATA_MULTIPLE_SNAPSHOTS;
    appendDataAsMultipleSnapshots(expected);

    StreamingQuery query = startStream();

    List<SimpleRecord> actual = rowsAvailable(query);
    assertThat(actual).containsExactlyInAnyOrderElementsOf(Iterables.concat(expected));
  }

  @Test
  public void testReadStreamWithMaxFiles1() throws Exception {
    appendDataAsMultipleSnapshots(TEST_DATA_MULTIPLE_SNAPSHOTS);

    assertMicroBatchRecordSizes(
        ImmutableMap.of(SparkReadOptions.STREAMING_MAX_FILES_PER_MICRO_BATCH, "1"),
        List.of(1L, 2L, 1L, 1L, 1L, 1L));

    assertMicroBatchRecordSizes(
        ImmutableMap.of(SparkReadOptions.STREAMING_MAX_FILES_PER_MICRO_BATCH, "1"),
        List.of(1L, 2L, 1L, 1L, 1L, 1L),
        Trigger.AvailableNow());
  }

  @Test
  public void testReadStreamWithMaxFiles2() throws Exception {
    appendDataAsMultipleSnapshots(TEST_DATA_MULTIPLE_SNAPSHOTS);

    assertMicroBatchRecordSizes(
        ImmutableMap.of(SparkReadOptions.STREAMING_MAX_FILES_PER_MICRO_BATCH, "2"),
        List.of(3L, 2L, 2L));

    assertMicroBatchRecordSizes(
        ImmutableMap.of(SparkReadOptions.STREAMING_MAX_FILES_PER_MICRO_BATCH, "2"),
        List.of(3L, 2L, 2L),
        Trigger.AvailableNow());
  }

  @Test
  public void testReadStreamWithMaxRows1() throws Exception {
    appendDataAsMultipleSnapshots(TEST_DATA_MULTIPLE_SNAPSHOTS);

    assertMicroBatchRecordSizes(
        ImmutableMap.of(SparkReadOptions.STREAMING_MAX_ROWS_PER_MICRO_BATCH, "1"),
        List.of(1L, 2L, 1L, 1L, 1L, 1L));

    assertMicroBatchRecordSizes(
        ImmutableMap.of(SparkReadOptions.STREAMING_MAX_ROWS_PER_MICRO_BATCH, "1"),
        List.of(1L, 2L, 1L, 1L, 1L, 1L),
        Trigger.AvailableNow());

    // soft limit of 1 is being enforced, the stream is not blocked.
    StreamingQuery query = startStream(SparkReadOptions.STREAMING_MAX_ROWS_PER_MICRO_BATCH, "1");

    // check answer correctness only 1 record read the micro-batch will be stuck
    List<SimpleRecord> actual = rowsAvailable(query);
    assertThat(actual)
        .containsExactlyInAnyOrderElementsOf(Iterables.concat(TEST_DATA_MULTIPLE_SNAPSHOTS));
  }

  @Test
  public void testReadStreamWithMaxRows2() throws Exception {
    appendDataAsMultipleSnapshots(TEST_DATA_MULTIPLE_SNAPSHOTS);

    assertMicroBatchRecordSizes(
        ImmutableMap.of(SparkReadOptions.STREAMING_MAX_ROWS_PER_MICRO_BATCH, "2"),
        List.of(3L, 2L, 2L));

    assertMicroBatchRecordSizes(
        ImmutableMap.of(SparkReadOptions.STREAMING_MAX_ROWS_PER_MICRO_BATCH, "2"),
        List.of(3L, 2L, 2L),
        Trigger.AvailableNow());

    StreamingQuery query =
        startStream(ImmutableMap.of(SparkReadOptions.STREAMING_MAX_ROWS_PER_MICRO_BATCH, "2"));

    List<SimpleRecord> actual = rowsAvailable(query);
    assertThat(actual)
        .containsExactlyInAnyOrderElementsOf(Iterables.concat(TEST_DATA_MULTIPLE_SNAPSHOTS));
  }

  @Test
  public void testReadStreamWithMaxRows4() throws Exception {
    appendDataAsMultipleSnapshots(TEST_DATA_MULTIPLE_SNAPSHOTS);

    assertMicroBatchRecordSizes(
        ImmutableMap.of(SparkReadOptions.STREAMING_MAX_ROWS_PER_MICRO_BATCH, "4"), List.of(4L, 3L));

    assertMicroBatchRecordSizes(
        ImmutableMap.of(SparkReadOptions.STREAMING_MAX_ROWS_PER_MICRO_BATCH, "4"),
        List.of(4L, 3L),
        Trigger.AvailableNow());
  }

  @Test
  public void testReadStreamWithCompositeReadLimit() throws Exception {
    appendDataAsMultipleSnapshots(TEST_DATA_MULTIPLE_SNAPSHOTS);

    assertMicroBatchRecordSizes(
        ImmutableMap.of(
            SparkReadOptions.STREAMING_MAX_FILES_PER_MICRO_BATCH, "1",
            SparkReadOptions.STREAMING_MAX_ROWS_PER_MICRO_BATCH, "2"),
        List.of(1L, 2L, 1L, 1L, 1L, 1L));

    assertMicroBatchRecordSizes(
        ImmutableMap.of(
            SparkReadOptions.STREAMING_MAX_FILES_PER_MICRO_BATCH, "1",
            SparkReadOptions.STREAMING_MAX_ROWS_PER_MICRO_BATCH, "2"),
        List.of(1L, 2L, 1L, 1L, 1L, 1L),
        Trigger.AvailableNow());
  }

  @Test
  public void testReadStreamWithLowAsyncQueuePreload() throws Exception {
    appendDataAsMultipleSnapshots(TEST_DATA_MULTIPLE_SNAPSHOTS);
    // Set low preload limits to test async queue behavior - background thread should load
    // remaining data
    StreamingQuery query =
        startStream(
            ImmutableMap.of(
                SparkReadOptions.ASYNC_QUEUE_PRELOAD_ROW_LIMIT,
                "5",
                SparkReadOptions.ASYNC_QUEUE_PRELOAD_FILE_LIMIT,
                "5"));

    List<SimpleRecord> actual = rowsAvailable(query);
    assertThat(actual)
        .containsExactlyInAnyOrderElementsOf(Iterables.concat(TEST_DATA_MULTIPLE_SNAPSHOTS));
  }

  @Test
  public void testAvailableNowStreamReadShouldNotHangOrReprocessData() throws Exception {
    File writerCheckpointFolder = temp.resolve("writer-checkpoint-folder").toFile();
    File writerCheckpoint = new File(writerCheckpointFolder, "writer-checkpoint");
    File output = temp.resolve("junit").toFile();

    Map<String, String> options = Maps.newHashMap();
    options.put(SparkReadOptions.ASYNC_MICRO_BATCH_PLANNING_ENABLED, async.toString());
    if (async) {
      options.put(SparkReadOptions.STREAMING_SNAPSHOT_POLLING_INTERVAL_MS, "1");
    }

    DataStreamWriter querySource =
        spark
            .readStream()
            .options(options)
            .format("iceberg")
            .load(tableName)
            .writeStream()
            .option("checkpointLocation", writerCheckpoint.toString())
            .format("parquet")
            .trigger(Trigger.AvailableNow())
            .option("path", output.getPath());

    List<SimpleRecord> expected = Lists.newArrayList();
    for (List<List<SimpleRecord>> expectedCheckpoint :
        TEST_DATA_MULTIPLE_WRITES_MULTIPLE_SNAPSHOTS) {

      // New data was added while the stream was not running
      appendDataAsMultipleSnapshots(expectedCheckpoint);
      expected.addAll(Lists.newArrayList(Iterables.concat(Iterables.concat(expectedCheckpoint))));

      try {
        StreamingQuery query = querySource.start();

        // Query should terminate on its own after processing all available data
        assertThat(query.awaitTermination(60000)).isTrue();

        // Check output
        List<SimpleRecord> actual =
            spark
                .read()
                .load(output.getPath())
                .as(Encoders.bean(SimpleRecord.class))
                .collectAsList();
        assertThat(actual).containsExactlyInAnyOrderElementsOf(Iterables.concat(expected));

        // Restarting immediately should not reprocess data
        query = querySource.start();
        assertThat(query.awaitTermination(60000)).isTrue();
        assertThat(query.recentProgress().length).isEqualTo(1);
        assertThat(query.recentProgress()[0].sources()[0].startOffset())
            .isEqualTo(query.recentProgress()[0].sources()[0].endOffset());
      } finally {
        stopStreams();
      }
    }
  }

  @Test
  public void testTriggerAvailableNowDoesNotProcessNewDataWhileRunning() throws Exception {
    List<List<SimpleRecord>> expectedData = TEST_DATA_MULTIPLE_SNAPSHOTS;
    appendDataAsMultipleSnapshots(expectedData);

    long expectedRecordCount = expectedData.stream().mapToLong(List::size).sum();

    table.refresh();
    long expectedSnapshotId = table.currentSnapshot().snapshotId();

    String sinkTable = "availablenow_sink";
    Map<String, String> options = Maps.newHashMap();
    options.put(SparkReadOptions.STREAMING_MAX_FILES_PER_MICRO_BATCH, "1");
    options.put(SparkReadOptions.ASYNC_MICRO_BATCH_PLANNING_ENABLED, async.toString());
    if (async) {
      options.put(SparkReadOptions.STREAMING_SNAPSHOT_POLLING_INTERVAL_MS, "1");
    }

    StreamingQuery query =
        spark
            .readStream()
            .options(options)
            .format("iceberg")
            .load(tableName)
            .writeStream()
            .format("memory")
            .queryName(sinkTable)
            .trigger(Trigger.AvailableNow())
            .start();

    assertThat(query.isActive()).isTrue();

    // Add new data while the stream is running
    List<SimpleRecord> newDataDuringStreamSnap1 =
        Lists.newArrayList(
            new SimpleRecord(100, "hundred"),
            new SimpleRecord(101, "hundred-one"),
            new SimpleRecord(102, "hundred-two"));
    List<SimpleRecord> newDataDuringStreamSnap2 =
        Lists.newArrayList(
            new SimpleRecord(200, "two-hundred"), new SimpleRecord(201, "two-hundred-one"));
    appendData(newDataDuringStreamSnap1);
    appendData(newDataDuringStreamSnap2);

    // Query should terminate on its own after processing all available data till expectedSnapshotId
    assertThat(query.awaitTermination(60000)).isTrue();

    List<SimpleRecord> actualResults =
        spark
            .sql("SELECT * FROM " + sinkTable)
            .as(Encoders.bean(SimpleRecord.class))
            .collectAsList();
    long endOffsetSnapshotId =
        StreamingOffset.fromJson(query.lastProgress().sources()[0].endOffset()).snapshotId();

    // Verify the stream processed only up to the snapshot present when started
    assertThat(expectedSnapshotId).isEqualTo(endOffsetSnapshotId);

    // Verify only the initial data was processed
    assertThat(actualResults.size()).isEqualTo(expectedRecordCount);
    assertThat(actualResults).containsExactlyInAnyOrderElementsOf(Iterables.concat(expectedData));
  }

  @Test
  public void testTriggerAvailableNowCapsAsyncPreloadAfterPrepare() {
    List<List<SimpleRecord>> initialData =
        List.of(List.of(new SimpleRecord(1, "one")), List.of(new SimpleRecord(2, "two")));
    appendDataAsMultipleSnapshots(initialData);

    table.refresh();
    long expectedCapSnapshotId = table.currentSnapshot().snapshotId();

    SparkMicroBatchStream stream =
        new SparkMicroBatchStream(
            JavaSparkContext.fromSparkContext(spark.sparkContext()),
            table,
            table::io,
            new SparkReadConf(
                spark,
                table,
                new CaseInsensitiveStringMap(
                    ImmutableMap.of(
                        SparkReadOptions.ASYNC_MICRO_BATCH_PLANNING_ENABLED,
                        async.toString(),
                        SparkReadOptions.STREAMING_MAX_FILES_PER_MICRO_BATCH,
                        "1",
                        SparkReadOptions.STREAMING_SNAPSHOT_POLLING_INTERVAL_MS,
                        "1",
                        SparkReadOptions.ASYNC_QUEUE_PRELOAD_FILE_LIMIT,
                        "10",
                        SparkReadOptions.ASYNC_QUEUE_PRELOAD_ROW_LIMIT,
                        "10"))),
            table.schema(),
            temp.resolve("available-now-cap-checkpoint").toString());

    try {
      stream.prepareForTriggerAvailableNow();

      appendData(List.of(new SimpleRecord(3, "three")));

      Offset startOffset = stream.initialOffset();
      Offset firstEndOffset = stream.latestOffset(startOffset, stream.getDefaultReadLimit());
      assertThat(firstEndOffset).isNotNull();
      stream.planInputPartitions(startOffset, firstEndOffset);

      Offset secondEndOffset = stream.latestOffset(firstEndOffset, stream.getDefaultReadLimit());
      assertThat(secondEndOffset).isNotNull();
      stream.planInputPartitions(firstEndOffset, secondEndOffset);

      assertThat(stream.latestOffset(secondEndOffset, stream.getDefaultReadLimit())).isNull();
      assertThat(((StreamingOffset) secondEndOffset).snapshotId()).isEqualTo(expectedCapSnapshotId);
    } finally {
      stream.stop();
    }
  }

  @Test
  public void testLatestOffsetReturnsNullAfterFinalBatchIsConsumed() throws Exception {
    appendDataAsMultipleSnapshots(TEST_DATA_MULTIPLE_SNAPSHOTS);

    table.refresh();
    int expectedBatchCount;
    try (CloseableIterable<FileScanTask> tasks = table.newScan().planFiles()) {
      expectedBatchCount = Iterables.size(tasks);
    }

    SparkMicroBatchStream stream =
        newMicroBatchStream(
            ImmutableMap.of(SparkReadOptions.STREAMING_MAX_FILES_PER_MICRO_BATCH, "1"),
            "drain-to-null-checkpoint");

    try {
      int plannedBatchCount = 0;
      Offset startOffset = stream.initialOffset();
      Offset endOffset = stream.latestOffset(startOffset, stream.getDefaultReadLimit());
      while (endOffset != null) {
        InputPartition[] partitions = stream.planInputPartitions(startOffset, endOffset);
        assertThat(partitions).isNotEmpty();
        plannedBatchCount += 1;
        startOffset = endOffset;
        endOffset = stream.latestOffset(startOffset, stream.getDefaultReadLimit());
      }

      assertThat(endOffset).isNull();
      assertThat(plannedBatchCount).isEqualTo(expectedBatchCount);
    } finally {
      stream.stop();
    }
  }

  @Test
  public void testPlanInputPartitionsIsIdempotentForSameOffsets() {
    appendDataAsMultipleSnapshots(TEST_DATA_MULTIPLE_SNAPSHOTS);

    SparkMicroBatchStream stream =
        newMicroBatchStream(
            ImmutableMap.of(SparkReadOptions.STREAMING_MAX_FILES_PER_MICRO_BATCH, "1"),
            "idempotent-plan-files-checkpoint");

    try {
      Offset startOffset = stream.initialOffset();
      Offset endOffset = stream.latestOffset(startOffset, stream.getDefaultReadLimit());

      assertThat(endOffset).isNotNull();

      InputPartition[] firstPartitions = stream.planInputPartitions(startOffset, endOffset);
      InputPartition[] secondPartitions = stream.planInputPartitions(startOffset, endOffset);

      List<String> firstFileLocations = Lists.newArrayList();
      for (InputPartition partition : firstPartitions) {
        SparkInputPartition sparkInputPartition = (SparkInputPartition) partition;
        for (FileScanTask task : sparkInputPartition.<FileScanTask>taskGroup().tasks()) {
          firstFileLocations.add(task.file().location());
        }
      }

      List<String> secondFileLocations = Lists.newArrayList();
      for (InputPartition partition : secondPartitions) {
        SparkInputPartition sparkInputPartition = (SparkInputPartition) partition;
        for (FileScanTask task : sparkInputPartition.<FileScanTask>taskGroup().tasks()) {
          secondFileLocations.add(task.file().location());
        }
      }

      assertThat(firstFileLocations).containsExactlyInAnyOrderElementsOf(secondFileLocations);

      startOffset = endOffset;
      endOffset = stream.latestOffset(startOffset, stream.getDefaultReadLimit());
      while (endOffset != null) {
        assertThat(stream.planInputPartitions(startOffset, endOffset)).isNotEmpty();
        startOffset = endOffset;
        endOffset = stream.latestOffset(startOffset, stream.getDefaultReadLimit());
      }

      assertThat(endOffset).isNull();
    } finally {
      stream.stop();
    }
  }

  @Test
  void latestOffsetIgnoresStreamFromTimestampWhenResuming() {
    appendData(List.of(new SimpleRecord(1, "one")));
    table.refresh();
    Snapshot resumedSnapshot = table.currentSnapshot();
    appendData(List.of(new SimpleRecord(2, "two")));
    table.refresh();
    long latestSnapshotId = table.currentSnapshot().snapshotId();

    SparkMicroBatchStream stream =
        newMicroBatchStream(
            ImmutableMap.of(
                SparkReadOptions.STREAM_FROM_TIMESTAMP,
                Long.toString(timestampAfterCurrentSnapshot())),
            "resumed-stream-checkpoint");

    try {
      StreamingOffset resumedOffset =
          new StreamingOffset(
              resumedSnapshot.snapshotId(),
              MicroBatchUtils.addedFilesCount(table, resumedSnapshot),
              false);
      StreamingOffset endOffset =
          (StreamingOffset) stream.latestOffset(resumedOffset, stream.getDefaultReadLimit());

      assertThat(endOffset.snapshotId()).isEqualTo(latestSnapshotId);
    } finally {
      stream.stop();
    }
  }

  @Test
  void availableNowResumeStopsAtSnapshotsAvailableAtStart() {
    appendData(List.of(new SimpleRecord(1, "one")));
    table.refresh();
    Snapshot committed = table.currentSnapshot();
    appendData(List.of(new SimpleRecord(2, "two")));
    table.refresh();
    Snapshot latest = table.currentSnapshot();
    // A timestamp after the newest snapshot stores START_OFFSET as the initial offset
    SparkMicroBatchStream stream =
        newMicroBatchStream(
            ImmutableMap.of(
                SparkReadOptions.STREAM_FROM_TIMESTAMP,
                Long.toString(timestampAfterCurrentSnapshot())),
            "available-now-resume-checkpoint");

    try {
      stream.prepareForTriggerAvailableNow();
      appendData(List.of(new SimpleRecord(3, "three")));
      StreamingOffset committedOffset =
          new StreamingOffset(
              committed.snapshotId(), MicroBatchUtils.addedFilesCount(table, committed), false);

      assertThat(stream.latestOffset(committedOffset, stream.getDefaultReadLimit()))
          .isEqualTo(
              new StreamingOffset(
                  latest.snapshotId(), MicroBatchUtils.addedFilesCount(table, latest), false));
    } finally {
      stream.stop();
    }
  }

  @Test
  void availableNowResumeStopsAtLatestAppendSnapshot() {
    appendData(List.of(new SimpleRecord(1, "one")));
    table.refresh();
    Snapshot committed = table.currentSnapshot();
    appendData(List.of(new SimpleRecord(2, "two")));
    table.refresh();
    Snapshot latestAppend = table.currentSnapshot();
    table.rewriteManifests().clusterBy(file -> 1).commit();
    table.refresh();
    assertThat(table.currentSnapshot().operation()).isEqualTo(DataOperations.REPLACE);
    SparkMicroBatchStream stream =
        newMicroBatchStream(
            ImmutableMap.of(
                SparkReadOptions.STREAM_FROM_TIMESTAMP,
                Long.toString(timestampAfterCurrentSnapshot())),
            "available-now-resume-replace-checkpoint");

    try {
      stream.prepareForTriggerAvailableNow();
      appendData(List.of(new SimpleRecord(3, "three")));
      StreamingOffset committedOffset =
          new StreamingOffset(
              committed.snapshotId(), MicroBatchUtils.addedFilesCount(table, committed), false);

      assertThat(stream.latestOffset(committedOffset, stream.getDefaultReadLimit()))
          .isEqualTo(
              new StreamingOffset(
                  latestAppend.snapshotId(),
                  MicroBatchUtils.addedFilesCount(table, latestAppend),
                  false));
    } finally {
      stream.stop();
    }
  }

  @Test
  void availableNowIgnoresAppendsAfterStartWhenCurrentSnapshotIsSkipped() {
    appendData(List.of(new SimpleRecord(1, "one")));
    table.refresh();
    Snapshot committed = table.currentSnapshot();
    table.rewriteManifests().clusterBy(file -> 1).commit();
    table.refresh();
    Snapshot replace = table.currentSnapshot();
    assertThat(replace.operation()).isEqualTo(DataOperations.REPLACE);
    SparkMicroBatchStream stream =
        newMicroBatchStream(ImmutableMap.of(), "available-now-skipped-cap");

    try {
      stream.prepareForTriggerAvailableNow();
      appendData(List.of(new SimpleRecord(2, "two")));
      table.refresh();
      long appendAfterStart = table.currentSnapshot().snapshotId();
      StreamingOffset committedOffset =
          new StreamingOffset(
              committed.snapshotId(), MicroBatchUtils.addedFilesCount(table, committed), false);

      StreamingOffset end =
          (StreamingOffset) stream.latestOffset(committedOffset, stream.getDefaultReadLimit());
      assertThat(end == null ? committed.snapshotId() : end.snapshotId())
          .isNotEqualTo(appendAfterStart);
      if (end != null) {
        assertThat(stream.latestOffset(end, stream.getDefaultReadLimit())).isIn(null, end);
      }
    } finally {
      stream.stop();
    }
  }

  @Test
  void availableNowIgnoresSnapshotsCommittedAfterStart() {
    appendData(List.of(new SimpleRecord(1, "one")));
    SparkMicroBatchStream stream =
        newMicroBatchStream(
            ImmutableMap.of(
                SparkReadOptions.STREAM_FROM_TIMESTAMP,
                Long.toString(timestampAfterCurrentSnapshot())),
            "available-now-new-stream-checkpoint");

    try {
      stream.prepareForTriggerAvailableNow();
      appendData(List.of(new SimpleRecord(2, "two")));

      assertThat(stream.latestOffset(stream.initialOffset(), stream.getDefaultReadLimit()))
          .isEqualTo(StreamingOffset.START_OFFSET);
    } finally {
      stream.stop();
    }
  }

  @Test
  void availableNowReadsNothingFromEmptyTable() {
    SparkMicroBatchStream stream =
        newMicroBatchStream(ImmutableMap.of(), "available-now-empty-table-checkpoint");

    try {
      stream.prepareForTriggerAvailableNow();

      assertThat(stream.latestOffset(stream.initialOffset(), stream.getDefaultReadLimit()))
          .isEqualTo(StreamingOffset.START_OFFSET);
    } finally {
      stream.stop();
    }
  }

  @Test
  void availableNowCapRejectsDeleteSnapshotWithoutSkipOption() {
    table.updateSpec().removeField("id_bucket").addField(ref("id")).commit();
    appendData(List.of(new SimpleRecord(1, "one")));
    table.newDelete().deleteFromRowFilter(Expressions.equal("id", 1)).commit();
    assertThat(table.currentSnapshot().operation()).isEqualTo(DataOperations.DELETE);
    SparkMicroBatchStream stream =
        newMicroBatchStream(
            ImmutableMap.of(
                SparkReadOptions.STREAM_FROM_TIMESTAMP,
                Long.toString(timestampAfterCurrentSnapshot())),
            "available-now-delete-checkpoint");

    try {
      assertThatThrownBy(stream::prepareForTriggerAvailableNow)
          .isInstanceOf(IllegalStateException.class)
          .hasMessageStartingWith("Cannot process delete snapshot");
    } finally {
      stream.stop();
    }
  }

  @Test
  public void testReadStreamOnIcebergThenAddData() throws Exception {
    List<List<SimpleRecord>> expected = TEST_DATA_MULTIPLE_SNAPSHOTS;

    StreamingQuery query = startStream();

    appendDataAsMultipleSnapshots(expected);

    List<SimpleRecord> actual = rowsAvailable(query);
    assertThat(actual).containsExactlyInAnyOrderElementsOf(Iterables.concat(expected));
  }

  @Test
  public void testReadingStreamFromTimestamp() throws Exception {
    List<SimpleRecord> dataBeforeTimestamp =
        Lists.newArrayList(
            new SimpleRecord(-2, "minustwo"),
            new SimpleRecord(-1, "minusone"),
            new SimpleRecord(0, "zero"));

    appendData(dataBeforeTimestamp);

    table.refresh();
    long streamStartTimestamp = table.currentSnapshot().timestampMillis() + 1;

    StreamingQuery query =
        startStream(SparkReadOptions.STREAM_FROM_TIMESTAMP, Long.toString(streamStartTimestamp));

    List<SimpleRecord> empty = rowsAvailable(query);
    assertThat(empty).isEmpty();

    List<List<SimpleRecord>> expected = TEST_DATA_MULTIPLE_SNAPSHOTS;
    appendDataAsMultipleSnapshots(expected);

    List<SimpleRecord> actual = rowsAvailable(query);

    assertThat(actual).containsExactlyInAnyOrderElementsOf(Iterables.concat(expected));
  }

  @Test
  public void testReadingStreamFromFutureTimestamp() throws Exception {
    long futureTimestamp = System.currentTimeMillis() + 10000;

    StreamingQuery query =
        startStream(SparkReadOptions.STREAM_FROM_TIMESTAMP, Long.toString(futureTimestamp));

    List<SimpleRecord> actual = rowsAvailable(query);
    assertThat(actual).isEmpty();

    List<SimpleRecord> data =
        Lists.newArrayList(
            new SimpleRecord(-2, "minustwo"),
            new SimpleRecord(-1, "minusone"),
            new SimpleRecord(0, "zero"));

    // Perform several inserts that should not show up because the fromTimestamp has not elapsed
    IntStream.range(0, 3)
        .forEach(
            x -> {
              appendData(data);
              assertThat(rowsAvailable(query)).isEmpty();
            });

    waitUntilAfter(futureTimestamp);

    // With async planning the new snapshot is discovered by a background thread, so poll until
    // the appended data becomes visible.
    appendData(data);
    Awaitility.await("data appended after fromTimestamp becomes visible")
        .atMost(Duration.ofSeconds(10))
        .pollInterval(Duration.ofMillis(10))
        .untilAsserted(
            () -> assertThat(rowsAvailable(query)).containsExactlyInAnyOrderElementsOf(data));
  }

  @Test
  public void testReadingStreamFromTimestampFutureWithExistingSnapshots() throws Exception {
    List<SimpleRecord> dataBeforeTimestamp =
        Lists.newArrayList(
            new SimpleRecord(1, "one"), new SimpleRecord(2, "two"), new SimpleRecord(3, "three"));
    appendData(dataBeforeTimestamp);

    long streamStartTimestamp = System.currentTimeMillis() + 2000;

    // Start the stream with a future timestamp after the current snapshot
    StreamingQuery query =
        startStream(SparkReadOptions.STREAM_FROM_TIMESTAMP, Long.toString(streamStartTimestamp));
    List<SimpleRecord> actual = rowsAvailable(query);
    assertThat(actual).isEmpty();

    // Stream should contain data added after the timestamp elapses
    waitUntilAfter(streamStartTimestamp);
    List<List<SimpleRecord>> expected = TEST_DATA_MULTIPLE_SNAPSHOTS;
    appendDataAsMultipleSnapshots(expected);
    assertThat(rowsAvailable(query))
        .containsExactlyInAnyOrderElementsOf(Iterables.concat(expected));
  }

  @Test
  public void testReadingStreamFromTimestampOfExistingSnapshot() throws Exception {
    List<List<SimpleRecord>> expected = TEST_DATA_MULTIPLE_SNAPSHOTS;

    // Create an existing snapshot with some data
    appendData(expected.get(0));
    table.refresh();
    long firstSnapshotTime = table.currentSnapshot().timestampMillis();

    // Start stream giving the first Snapshot's time as the start point
    StreamingQuery stream =
        startStream(SparkReadOptions.STREAM_FROM_TIMESTAMP, Long.toString(firstSnapshotTime));

    // Append rest of expected data
    for (int i = 1; i < expected.size(); i++) {
      appendData(expected.get(i));
    }

    List<SimpleRecord> actual = rowsAvailable(stream);
    assertThat(actual).containsExactlyInAnyOrderElementsOf(Iterables.concat(expected));
  }

  @Test
  public void testReadingStreamWithExpiredSnapshotFromTimestamp() throws TimeoutException {
    List<SimpleRecord> firstSnapshotRecordList = Lists.newArrayList(new SimpleRecord(1, "one"));

    List<SimpleRecord> secondSnapshotRecordList = Lists.newArrayList(new SimpleRecord(2, "two"));

    List<SimpleRecord> thirdSnapshotRecordList = Lists.newArrayList(new SimpleRecord(3, "three"));

    List<SimpleRecord> expectedRecordList = Lists.newArrayList();
    expectedRecordList.addAll(secondSnapshotRecordList);
    expectedRecordList.addAll(thirdSnapshotRecordList);

    appendData(firstSnapshotRecordList);
    table.refresh();
    long firstSnapshotid = table.currentSnapshot().snapshotId();
    long firstSnapshotCommitTime = table.currentSnapshot().timestampMillis();

    appendData(secondSnapshotRecordList);
    appendData(thirdSnapshotRecordList);

    table.expireSnapshots().expireSnapshotId(firstSnapshotid).commit();

    StreamingQuery query =
        startStream(
            SparkReadOptions.STREAM_FROM_TIMESTAMP, String.valueOf(firstSnapshotCommitTime));
    List<SimpleRecord> actual = rowsAvailable(query);
    assertThat(actual).containsExactlyInAnyOrderElementsOf(expectedRecordList);
  }

  @Test
  void resumeIgnoresLaterStreamFromTimestamp() throws Exception {
    File checkpoint = temp.resolve("checkpoint").toFile();
    appendData(List.of(new SimpleRecord(1, "one")));
    StreamingQuery query = startStreamFromTimestamp(checkpoint, timestampAfterCurrentSnapshot());
    query.processAllAvailable();
    List<SimpleRecord> expected = Lists.newArrayList(new SimpleRecord(2, "two"));
    appendData(expected);
    awaitRecordsReadByStream(query, expected);
    query.stop();

    List<SimpleRecord> appendedWhileStopped = List.of(new SimpleRecord(3, "three"));
    appendData(appendedWhileStopped);
    expected.addAll(appendedWhileStopped);

    StreamingQuery restarted =
        startStreamFromTimestamp(checkpoint, timestampAfterCurrentSnapshot());
    awaitRecordsReadByStream(restarted, expected);
  }

  @Test
  void availableNowResumeIgnoresLaterStreamFromTimestamp() throws Exception {
    File checkpoint = temp.resolve("checkpoint").toFile();
    appendData(List.of(new SimpleRecord(1, "one")));
    StreamingQuery query = startStreamFromTimestamp(checkpoint, timestampAfterCurrentSnapshot());
    query.processAllAvailable();
    List<SimpleRecord> expected = Lists.newArrayList(new SimpleRecord(2, "two"));
    appendData(expected);
    awaitRecordsReadByStream(query, expected);
    query.stop();

    List<SimpleRecord> appendedWhileStopped = List.of(new SimpleRecord(3, "three"));
    appendData(appendedWhileStopped);
    expected.addAll(appendedWhileStopped);

    StreamingQuery rerun =
        startStreamFromTimestamp(
            checkpoint, timestampAfterCurrentSnapshot(), Trigger.AvailableNow());
    assertThat(rerun.awaitTermination(Duration.ofMinutes(1).toMillis())).isTrue();
    assertThat(recordsReadByStream).containsExactlyInAnyOrderElementsOf(expected);
  }

  @Test
  public void testResumingStreamReadFromCheckpoint() throws Exception {
    File writerCheckpointFolder = temp.resolve("writer-checkpoint-folder").toFile();
    File writerCheckpoint = new File(writerCheckpointFolder, "writer-checkpoint");
    File output = temp.resolve("junit").toFile();

    DataStreamWriter querySource =
        spark
            .readStream()
            .format("iceberg")
            .load(tableName)
            .writeStream()
            .option("checkpointLocation", writerCheckpoint.toString())
            .format("parquet")
            .queryName("checkpoint_test")
            .option("path", output.getPath());

    StreamingQuery startQuery = querySource.start();
    startQuery.processAllAvailable();
    startQuery.stop();

    List<SimpleRecord> expected = Lists.newArrayList();
    for (List<List<SimpleRecord>> expectedCheckpoint :
        TEST_DATA_MULTIPLE_WRITES_MULTIPLE_SNAPSHOTS) {
      // New data was added while the stream was down
      appendDataAsMultipleSnapshots(expectedCheckpoint);
      expected.addAll(Lists.newArrayList(Iterables.concat(Iterables.concat(expectedCheckpoint))));

      // Stream starts up again from checkpoint read the newly added data and shut down
      StreamingQuery restartedQuery = querySource.start();
      restartedQuery.processAllAvailable();
      restartedQuery.stop();

      // Read data added by the stream
      List<SimpleRecord> actual =
          spark.read().load(output.getPath()).as(Encoders.bean(SimpleRecord.class)).collectAsList();
      assertThat(actual).containsExactlyInAnyOrderElementsOf(Iterables.concat(expected));
    }
  }

  @Test
  public void testFailReadingCheckpointInvalidSnapshot() throws IOException, TimeoutException {
    File writerCheckpointFolder = temp.resolve("writer-checkpoint-folder").toFile();
    File writerCheckpoint = new File(writerCheckpointFolder, "writer-checkpoint");
    File output = temp.resolve("junit").toFile();

    DataStreamWriter querySource =
        spark
            .readStream()
            .format("iceberg")
            .load(tableName)
            .writeStream()
            .option("checkpointLocation", writerCheckpoint.toString())
            .format("parquet")
            .queryName("checkpoint_test")
            .option("path", output.getPath());

    List<SimpleRecord> firstSnapshotRecordList = Lists.newArrayList(new SimpleRecord(1, "one"));
    List<SimpleRecord> secondSnapshotRecordList = Lists.newArrayList(new SimpleRecord(2, "two"));
    StreamingQuery startQuery = querySource.start();

    appendData(firstSnapshotRecordList);
    table.refresh();
    long firstSnapshotid = table.currentSnapshot().snapshotId();
    startQuery.processAllAvailable();
    startQuery.stop();

    appendData(secondSnapshotRecordList);

    table.expireSnapshots().expireSnapshotId(firstSnapshotid).commit();

    StreamingQuery restartedQuery = querySource.start();
    assertThatThrownBy(restartedQuery::processAllAvailable)
        .hasCauseInstanceOf(IllegalStateException.class)
        .hasMessageContaining(
            "Cannot load current offset at snapshot %d, the snapshot was expired or removed",
            firstSnapshotid);
  }

  @Test
  public void testResumeFromCheckpointWhenOnlySkippedSnapshotsFollowExpiredSnapshot()
      throws Exception {
    table.updateSpec().removeField("id_bucket").addField(ref("id")).commit();

    File writerCheckpointFolder = temp.resolve("writer-checkpoint-folder").toFile();
    File writerCheckpoint = new File(writerCheckpointFolder, "writer-checkpoint");
    File output = temp.resolve("junit").toFile();

    Map<String, String> options =
        Maps.newHashMap(
            ImmutableMap.of(
                SparkReadOptions.STREAMING_SKIP_DELETE_SNAPSHOTS,
                "true",
                SparkReadOptions.ASYNC_MICRO_BATCH_PLANNING_ENABLED,
                async.toString()));
    if (async) {
      options.put(SparkReadOptions.STREAMING_SNAPSHOT_POLLING_INTERVAL_MS, "1");
    }

    DataStreamWriter querySource =
        spark
            .readStream()
            .options(options)
            .format("iceberg")
            .load(tableName)
            .writeStream()
            .option("checkpointLocation", writerCheckpoint.toString())
            .format("parquet")
            .queryName("checkpoint_test")
            .option("path", output.getPath());

    List<SimpleRecord> firstRecords =
        Lists.newArrayList(new SimpleRecord(1, "one"), new SimpleRecord(2, "two"));
    appendData(firstRecords);
    table.refresh();
    long firstSnapshotId = table.currentSnapshot().snapshotId();

    StreamingQuery firstRun = querySource.start();
    firstRun.processAllAvailable();
    firstRun.stop();

    // only snapshots that the stream skips follow the one recorded in the checkpoint
    table.newDelete().deleteFromRowFilter(Expressions.equal("id", 1)).commit();
    assertThat(table.currentSnapshot().operation()).isEqualTo(DataOperations.DELETE);

    StreamingQuery secondRun = querySource.start();
    secondRun.processAllAvailable();
    secondRun.stop();

    table.expireSnapshots().expireSnapshotId(firstSnapshotId).commit();
    assertThat(table.snapshot(firstSnapshotId)).isNull();

    // nothing is left to read, so resuming must not depend on the expired snapshot
    StreamingQuery thirdRun = querySource.start();
    thirdRun.processAllAvailable();
    thirdRun.stop();

    List<SimpleRecord> secondRecords = Lists.newArrayList(new SimpleRecord(3, "three"));
    appendData(secondRecords);

    StreamingQuery fourthRun = querySource.start();
    fourthRun.processAllAvailable();
    fourthRun.stop();

    List<SimpleRecord> actual =
        spark.read().load(output.getPath()).as(Encoders.bean(SimpleRecord.class)).collectAsList();
    assertThat(actual)
        .containsExactlyInAnyOrderElementsOf(Iterables.concat(firstRecords, secondRecords));
  }

  @Test
  public void testResumeWhenSeveralSkippedSnapshotsFollowExpiredSnapshot() throws Exception {
    File output = temp.resolve("junit").toFile();
    DataStreamWriter<Row> querySource = skipDeleteQuery(output);

    List<SimpleRecord> firstRecords =
        Lists.newArrayList(
            new SimpleRecord(1, "one"), new SimpleRecord(2, "two"), new SimpleRecord(3, "three"));
    List<Long> dataSnapshotIds = appendEachRecord(firstRecords);

    runToCompletion(querySource);

    // each record is in its own file, so each delete removes a whole file
    for (SimpleRecord record : firstRecords) {
      table.newDelete().deleteFromRowFilter(Expressions.equal("id", record.getId())).commit();
    }

    StreamingQuery secondRun = querySource.start();
    secondRun.processAllAvailable();
    long emptyBatches =
        Arrays.stream(secondRun.recentProgress()).filter(p -> p.numInputRows() == 0).count();
    secondRun.stop();
    // moving the offset past the skipped snapshots takes at most one empty micro-batch
    assertThat(emptyBatches).isLessThanOrEqualTo(1);

    expireSnapshots(dataSnapshotIds);
    runToCompletion(querySource);

    List<SimpleRecord> secondRecords = Lists.newArrayList(new SimpleRecord(4, "four"));
    appendEachRecord(secondRecords);
    runToCompletion(querySource);

    assertThat(readOutput(output))
        .containsExactlyInAnyOrderElementsOf(Iterables.concat(firstRecords, secondRecords));
  }

  @Test
  public void testResumeWhenDataSnapshotIsBetweenSkippedSnapshots() throws Exception {
    File output = temp.resolve("junit").toFile();
    DataStreamWriter<Row> querySource = skipDeleteQuery(output);

    List<SimpleRecord> firstRecords =
        Lists.newArrayList(new SimpleRecord(1, "one"), new SimpleRecord(2, "two"));
    List<Long> dataSnapshotIds = Lists.newArrayList(appendEachRecord(firstRecords));

    runToCompletion(querySource);

    table.newDelete().deleteFromRowFilter(Expressions.equal("id", 1)).commit();
    List<SimpleRecord> secondRecords = Lists.newArrayList(new SimpleRecord(3, "three"));
    dataSnapshotIds.addAll(appendEachRecord(secondRecords));
    table.newDelete().deleteFromRowFilter(Expressions.equal("id", 2)).commit();

    runToCompletion(querySource);

    expireSnapshots(dataSnapshotIds);
    runToCompletion(querySource);

    List<SimpleRecord> thirdRecords = Lists.newArrayList(new SimpleRecord(4, "four"));
    appendEachRecord(thirdRecords);
    runToCompletion(querySource);

    assertThat(readOutput(output))
        .containsExactlyInAnyOrderElementsOf(
            Iterables.concat(firstRecords, secondRecords, thirdRecords));
  }

  @Test
  public void testResumeWhenOnlyReplaceSnapshotsFollowExpiredSnapshot() throws Exception {
    // no skip options: REPLACE snapshots are always skipped by the reader
    File output = temp.resolve("junit").toFile();
    DataStreamWriter<Row> querySource = streamingQuery(output, ImmutableMap.of());

    List<SimpleRecord> firstRecords =
        Lists.newArrayList(new SimpleRecord(1, "one"), new SimpleRecord(2, "two"));
    List<Long> dataSnapshotIds = appendEachRecord(firstRecords);

    runToCompletion(querySource);

    table.rewriteManifests().clusterBy(file -> 1).commit();
    assertThat(table.currentSnapshot().operation()).isEqualTo(DataOperations.REPLACE);

    runToCompletion(querySource);

    expireSnapshots(dataSnapshotIds);
    runToCompletion(querySource);

    List<SimpleRecord> secondRecords = Lists.newArrayList(new SimpleRecord(3, "three"));
    appendEachRecord(secondRecords);
    runToCompletion(querySource);

    assertThat(readOutput(output))
        .containsExactlyInAnyOrderElementsOf(Iterables.concat(firstRecords, secondRecords));
  }

  @Test
  public void testAvailableNowMovesOffsetPastSkippedSnapshots() throws Exception {
    // expiry is not covered here: Trigger.AvailableNow walks from the initial offset, see #18000
    File output = temp.resolve("junit").toFile();
    DataStreamWriter<Row> querySource =
        streamingQuery(output, ImmutableMap.of()).trigger(Trigger.AvailableNow());

    List<SimpleRecord> records =
        Lists.newArrayList(new SimpleRecord(1, "one"), new SimpleRecord(2, "two"));
    appendEachRecord(records);
    runUntilDone(querySource);

    table.rewriteManifests().clusterBy(file -> 1).commit();
    assertThat(table.currentSnapshot().operation()).isEqualTo(DataOperations.REPLACE);
    long replaceSnapshotId = table.currentSnapshot().snapshotId();

    StreamingQuery query = querySource.start();
    assertThat(query.awaitTermination(TimeUnit.MINUTES.toMillis(2))).isTrue();
    assertThat(query.lastProgress()).isNotNull();
    assertThat(StreamingOffset.fromJson(query.lastProgress().sources()[0].endOffset()).snapshotId())
        .isEqualTo(replaceSnapshotId);

    assertThat(readOutput(output)).containsExactlyInAnyOrderElementsOf(records);
  }

  @Test
  public void testResumeWithRateLimitWhenOnlySkippedSnapshotsFollowExpiredSnapshot()
      throws Exception {
    File output = temp.resolve("junit").toFile();
    DataStreamWriter<Row> querySource =
        streamingQuery(
            output, ImmutableMap.of(SparkReadOptions.STREAMING_MAX_FILES_PER_MICRO_BATCH, "1"));
    List<SimpleRecord> firstRecords =
        Lists.newArrayList(new SimpleRecord(1, "one"), new SimpleRecord(2, "two"));
    List<Long> dataSnapshotIds = appendEachRecord(firstRecords);

    runToCompletion(querySource);

    table.rewriteManifests().clusterBy(file -> 1).commit();
    assertThat(table.currentSnapshot().operation()).isEqualTo(DataOperations.REPLACE);

    runToCompletion(querySource);

    expireSnapshots(dataSnapshotIds);
    runToCompletion(querySource);

    List<SimpleRecord> secondRecords = Lists.newArrayList(new SimpleRecord(3, "three"));
    appendEachRecord(secondRecords);
    runToCompletion(querySource);

    assertThat(readOutput(output))
        .containsExactlyInAnyOrderElementsOf(Iterables.concat(firstRecords, secondRecords));
  }

  private void runUntilDone(DataStreamWriter<Row> availableNowQuery) throws Exception {
    // throws if the query failed
    assertThat(availableNowQuery.start().awaitTermination(TimeUnit.MINUTES.toMillis(2))).isTrue();
  }

  private List<Long> appendEachRecord(List<SimpleRecord> records) {
    List<Long> snapshotIds = Lists.newArrayList();
    for (SimpleRecord record : records) {
      appendData(Lists.newArrayList(record));
      table.refresh();
      snapshotIds.add(table.currentSnapshot().snapshotId());
    }

    return snapshotIds;
  }

  private void expireSnapshots(List<Long> snapshotIds) {
    for (long snapshotId : snapshotIds) {
      table.expireSnapshots().expireSnapshotId(snapshotId).commit();
      assertThat(table.snapshot(snapshotId)).isNull();
    }
  }

  private DataStreamWriter<Row> skipDeleteQuery(File output) {
    return streamingQuery(
        output, ImmutableMap.of(SparkReadOptions.STREAMING_SKIP_DELETE_SNAPSHOTS, "true"));
  }

  private DataStreamWriter<Row> streamingQuery(File output, Map<String, String> readOptions) {
    File checkpoint =
        temp.resolve("writer-checkpoint-folder").resolve("writer-checkpoint").toFile();
    Map<String, String> options = Maps.newHashMap(readOptions);
    options.put(SparkReadOptions.ASYNC_MICRO_BATCH_PLANNING_ENABLED, async.toString());
    if (async) {
      options.put(SparkReadOptions.STREAMING_SNAPSHOT_POLLING_INTERVAL_MS, "1");
    }

    return spark
        .readStream()
        .options(options)
        .format("iceberg")
        .load(tableName)
        .writeStream()
        .option("checkpointLocation", checkpoint.toString())
        .format("parquet")
        .queryName("checkpoint_test")
        .option("path", output.getPath());
  }

  private void runToCompletion(DataStreamWriter<Row> querySource) throws Exception {
    StreamingQuery query = querySource.start();
    query.processAllAvailable();
    query.stop();
  }

  private List<SimpleRecord> readOutput(File output) {
    return spark
        .read()
        .load(output.getPath())
        .as(Encoders.bean(SimpleRecord.class))
        .collectAsList();
  }

  @Test
  public void testParquetOrcAvroDataInOneTable() throws Exception {
    List<SimpleRecord> parquetFileRecords =
        Lists.newArrayList(
            new SimpleRecord(1, "one"), new SimpleRecord(2, "two"), new SimpleRecord(3, "three"));

    List<SimpleRecord> orcFileRecords =
        Lists.newArrayList(new SimpleRecord(4, "four"), new SimpleRecord(5, "five"));

    List<SimpleRecord> avroFileRecords =
        Lists.newArrayList(new SimpleRecord(6, "six"), new SimpleRecord(7, "seven"));

    appendData(parquetFileRecords);
    appendData(orcFileRecords, "orc");
    appendData(avroFileRecords, "avro");

    StreamingQuery query = startStream();
    assertThat(rowsAvailable(query))
        .containsExactlyInAnyOrderElementsOf(
            Iterables.concat(parquetFileRecords, orcFileRecords, avroFileRecords));
  }

  @Test
  public void testReadStreamFromEmptyTable() throws Exception {
    StreamingQuery stream = startStream();
    List<SimpleRecord> actual = rowsAvailable(stream);
    assertThat(actual).isEmpty();
  }

  @Test
  public void testReadStreamWithSnapshotTypeOverwriteErrorsOut() throws Exception {
    // upgrade table to version 2 - to facilitate creation of Snapshot of type OVERWRITE.
    TableOperations ops = ((BaseTable) table).operations();
    TableMetadata meta = ops.current();
    ops.commit(meta, meta.upgradeToFormatVersion(2));

    // fill table with some initial data
    List<List<SimpleRecord>> dataAcrossSnapshots = TEST_DATA_MULTIPLE_SNAPSHOTS;
    appendDataAsMultipleSnapshots(dataAcrossSnapshots);

    Schema deleteRowSchema = table.schema().select("data");
    Record dataDelete = GenericRecord.create(deleteRowSchema);
    List<Record> dataDeletes =
        Lists.newArrayList(
            dataDelete.copy("data", "one") // id = 1
            );

    DeleteFile eqDeletes =
        FileHelpers.writeDeleteFile(
            table,
            Files.localOutput(File.createTempFile("junit", null, temp.toFile())),
            TestHelpers.Row.of(0),
            dataDeletes,
            deleteRowSchema);

    DataFile dataFile =
        DataFiles.builder(table.spec())
            .withPath(File.createTempFile("junit", null, temp.toFile()).getPath())
            .withFileSizeInBytes(10)
            .withRecordCount(1)
            .withFormat(FileFormat.PARQUET)
            .build();

    table.newRowDelta().addRows(dataFile).addDeletes(eqDeletes).commit();

    // check pre-condition - that the above Delete file write - actually resulted in snapshot of
    // type OVERWRITE
    assertThat(table.currentSnapshot().operation()).isEqualTo(DataOperations.OVERWRITE);

    StreamingQuery query = startStream();

    assertThatThrownBy(query::processAllAvailable)
        .cause()
        .isInstanceOf(IllegalStateException.class)
        .hasMessageStartingWith("Cannot process overwrite snapshot");
  }

  @Test
  public void testReadStreamWithSnapshotTypeRewriteDataFilesIgnoresReplace() throws Exception {
    // fill table with some data
    List<List<SimpleRecord>> expected = TEST_DATA_MULTIPLE_SNAPSHOTS;
    appendDataAsMultipleSnapshots(expected);

    makeRewriteDataFiles();

    assertMicroBatchRecordSizes(
        ImmutableMap.of(SparkReadOptions.STREAMING_MAX_FILES_PER_MICRO_BATCH, "1"),
        List.of(1L, 2L, 1L, 1L, 1L, 1L));
  }

  @Test
  public void testReadStreamWithSnapshotTypeRewriteDataFilesIgnoresReplaceMaxRows()
      throws Exception {
    // fill table with some data
    List<List<SimpleRecord>> expected = TEST_DATA_MULTIPLE_SNAPSHOTS;
    appendDataAsMultipleSnapshots(expected);

    makeRewriteDataFiles();

    assertMicroBatchRecordSizes(
        ImmutableMap.of(SparkReadOptions.STREAMING_MAX_ROWS_PER_MICRO_BATCH, "4"), List.of(4L, 3L));
  }

  @Test
  public void testReadStreamWithSnapshotTypeRewriteDataFilesIgnoresReplaceMaxFilesAndRows()
      throws Exception {
    // fill table with some data
    List<List<SimpleRecord>> expected = TEST_DATA_MULTIPLE_SNAPSHOTS;
    appendDataAsMultipleSnapshots(expected);

    makeRewriteDataFiles();

    assertMicroBatchRecordSizes(
        ImmutableMap.of(
            SparkReadOptions.STREAMING_MAX_ROWS_PER_MICRO_BATCH,
            "4",
            SparkReadOptions.STREAMING_MAX_FILES_PER_MICRO_BATCH,
            "1"),
        List.of(1L, 2L, 1L, 1L, 1L, 1L));
  }

  @Test
  public void testReadStreamWithSnapshotType2RewriteDataFilesIgnoresReplace() throws Exception {
    // fill table with some data
    List<List<SimpleRecord>> expected = TEST_DATA_MULTIPLE_SNAPSHOTS;
    appendDataAsMultipleSnapshots(expected);

    makeRewriteDataFiles();
    makeRewriteDataFiles();

    assertMicroBatchRecordSizes(
        ImmutableMap.of(SparkReadOptions.STREAMING_MAX_FILES_PER_MICRO_BATCH, "1"),
        List.of(1L, 2L, 1L, 1L, 1L, 1L));
  }

  @Test
  public void testReadStreamWithSnapshotTypeRewriteDataFilesIgnoresReplaceFollowedByAppend()
      throws Exception {
    // fill table with some data
    List<List<SimpleRecord>> expected = TEST_DATA_MULTIPLE_SNAPSHOTS;
    appendDataAsMultipleSnapshots(expected);

    makeRewriteDataFiles();

    appendDataAsMultipleSnapshots(expected);

    assertMicroBatchRecordSizes(
        ImmutableMap.of(SparkReadOptions.STREAMING_MAX_FILES_PER_MICRO_BATCH, "1"),
        List.of(1L, 2L, 1L, 1L, 1L, 1L, 1L, 2L, 1L, 1L, 1L, 1L));
  }

  @Test
  public void testReadStreamWithSnapshotTypeReplaceIgnoresReplace() throws Exception {
    // fill table with some data
    List<List<SimpleRecord>> expected = TEST_DATA_MULTIPLE_SNAPSHOTS;
    appendDataAsMultipleSnapshots(expected);

    // this should create a snapshot with type Replace.
    table.rewriteManifests().clusterBy(f -> 1).commit();

    // check pre-condition
    assertThat(table.currentSnapshot().operation()).isEqualTo(DataOperations.REPLACE);

    StreamingQuery query = startStream();
    List<SimpleRecord> actual = rowsAvailable(query);
    assertThat(actual).containsExactlyInAnyOrderElementsOf(Iterables.concat(expected));
  }

  @Test
  public void testReadStreamWithSnapshotTypeDeleteErrorsOut() throws Exception {
    table.updateSpec().removeField("id_bucket").addField(ref("id")).commit();

    // fill table with some data
    List<List<SimpleRecord>> dataAcrossSnapshots = TEST_DATA_MULTIPLE_SNAPSHOTS;
    appendDataAsMultipleSnapshots(dataAcrossSnapshots);

    // this should create a snapshot with type delete.
    table.newDelete().deleteFromRowFilter(Expressions.equal("id", 4)).commit();

    // check pre-condition - that the above delete operation on table resulted in Snapshot of Type
    // DELETE.
    assertThat(table.currentSnapshot().operation()).isEqualTo(DataOperations.DELETE);

    StreamingQuery query = startStream();

    assertThatThrownBy(query::processAllAvailable)
        .cause()
        .isInstanceOf(IllegalStateException.class)
        .hasMessageStartingWith("Cannot process delete snapshot");
  }

  @Test
  public void testReadStreamWithSnapshotTypeDeleteAndSkipDeleteOption() throws Exception {
    table.updateSpec().removeField("id_bucket").addField(ref("id")).commit();

    // fill table with some data
    List<List<SimpleRecord>> dataAcrossSnapshots = TEST_DATA_MULTIPLE_SNAPSHOTS;
    appendDataAsMultipleSnapshots(dataAcrossSnapshots);

    // this should create a snapshot with type delete.
    table.newDelete().deleteFromRowFilter(Expressions.equal("id", 4)).commit();

    // check pre-condition - that the above delete operation on table resulted in Snapshot of Type
    // DELETE.
    assertThat(table.currentSnapshot().operation()).isEqualTo(DataOperations.DELETE);

    StreamingQuery query = startStream(SparkReadOptions.STREAMING_SKIP_DELETE_SNAPSHOTS, "true");
    assertThat(rowsAvailable(query))
        .containsExactlyInAnyOrderElementsOf(Iterables.concat(dataAcrossSnapshots));
  }

  @Test
  public void testReadStreamWithSnapshotTypeDeleteAndSkipOverwriteOption() throws Exception {
    table.updateSpec().removeField("id_bucket").addField(ref("id")).commit();

    // fill table with some data
    List<List<SimpleRecord>> dataAcrossSnapshots = TEST_DATA_MULTIPLE_SNAPSHOTS;
    appendDataAsMultipleSnapshots(dataAcrossSnapshots);

    DataFile dataFile =
        DataFiles.builder(table.spec())
            .withPath(File.createTempFile("junit", null, temp.toFile()).getPath())
            .withFileSizeInBytes(10)
            .withRecordCount(1)
            .withFormat(FileFormat.PARQUET)
            .build();

    // this should create a snapshot with type overwrite.
    table
        .newOverwrite()
        .addFile(dataFile)
        .overwriteByRowFilter(Expressions.greaterThan("id", 4))
        .commit();

    // check pre-condition - that the above delete operation on table resulted in Snapshot of Type
    // OVERWRITE.
    assertThat(table.currentSnapshot().operation()).isEqualTo(DataOperations.OVERWRITE);

    StreamingQuery query = startStream(SparkReadOptions.STREAMING_SKIP_OVERWRITE_SNAPSHOTS, "true");
    assertThat(rowsAvailable(query))
        .containsExactlyInAnyOrderElementsOf(Iterables.concat(dataAcrossSnapshots));
  }

  /**
   * We are testing that all the files in a rewrite snapshot are skipped Create a rewrite data files
   * snapshot using existing files.
   */
  public void makeRewriteDataFiles() {
    table.refresh();

    // we are testing that all the files in a rewrite snapshot are skipped
    // create a rewrite data files snapshot using existing files
    RewriteFiles rewrite = table.newRewrite();
    Iterable<Snapshot> it = table.snapshots();
    for (Snapshot snapshot : it) {
      if (snapshot.operation().equals(DataOperations.APPEND)) {
        Iterable<DataFile> datafiles =
            SnapshotChanges.builderFor(table).snapshot(snapshot).build().addedDataFiles();
        for (DataFile datafile : datafiles) {
          rewrite.addFile(datafile);
          rewrite.deleteFile(datafile);
        }
      }
    }
    rewrite.commit();
  }

  /**
   * appends each list as a Snapshot on the iceberg table at the given location. accepts a list of
   * lists - each list representing data per snapshot.
   */
  private void appendDataAsMultipleSnapshots(List<List<SimpleRecord>> data) {
    for (List<SimpleRecord> l : data) {
      appendData(l);
    }
  }

  private void appendData(List<SimpleRecord> data) {
    appendData(data, "parquet");
  }

  private void appendData(List<SimpleRecord> data, String format) {
    Dataset<Row> df = spark.createDataFrame(data, SimpleRecord.class);
    df.select("id", "data")
        .write()
        .format("iceberg")
        .option("write-format", format)
        .mode("append")
        .save(tableName);
  }

  private static final String MEMORY_TABLE = "_stream_view_mem";

  private StreamingQuery startStream(Map<String, String> options) throws TimeoutException {
    Map<String, String> allOptions = Maps.newHashMap(options);
    allOptions.put(SparkReadOptions.ASYNC_MICRO_BATCH_PLANNING_ENABLED, async.toString());
    if (async) {
      allOptions.putIfAbsent(SparkReadOptions.STREAMING_SNAPSHOT_POLLING_INTERVAL_MS, "1");
    }
    return spark
        .readStream()
        .options(allOptions)
        .format("iceberg")
        .load(tableName)
        .writeStream()
        .options(allOptions)
        .format("memory")
        .queryName(MEMORY_TABLE)
        .outputMode(OutputMode.Append())
        .start();
  }

  private StreamingQuery startStream() throws TimeoutException {
    return startStream(Collections.emptyMap());
  }

  private StreamingQuery startStream(String key, String value) throws TimeoutException {
    return startStream(
        ImmutableMap.of(key, value, SparkReadOptions.STREAMING_MAX_FILES_PER_MICRO_BATCH, "1"));
  }

  private void assertMicroBatchRecordSizes(
      Map<String, String> options, List<Long> expectedMicroBatchRecordSize)
      throws TimeoutException {
    assertMicroBatchRecordSizes(options, expectedMicroBatchRecordSize, Trigger.ProcessingTime(0L));
  }

  private void assertMicroBatchRecordSizes(
      Map<String, String> options, List<Long> expectedMicroBatchRecordSize, Trigger trigger)
      throws TimeoutException {
    Map<String, String> allOptions = Maps.newHashMap(options);
    allOptions.put(SparkReadOptions.ASYNC_MICRO_BATCH_PLANNING_ENABLED, async.toString());
    if (async) {
      allOptions.putIfAbsent(SparkReadOptions.STREAMING_SNAPSHOT_POLLING_INTERVAL_MS, "1");
    }

    Dataset<Row> ds = spark.readStream().options(allOptions).format("iceberg").load(tableName);

    List<Long> syncList = Collections.synchronizedList(Lists.newArrayList());
    ds.writeStream()
        .options(allOptions)
        .trigger(trigger)
        .foreachBatch(
            (VoidFunction2<Dataset<Row>, Long>)
                (dataset, batchId) -> {
                  syncList.add(dataset.count());
                })
        .start()
        .processAllAvailable();

    stopStreams();
    assertThat(syncList).containsExactlyInAnyOrderElementsOf(expectedMicroBatchRecordSize);
  }

  private List<SimpleRecord> rowsAvailable(StreamingQuery query) {
    query.processAllAvailable();
    return spark
        .sql("select * from " + MEMORY_TABLE)
        .as(Encoders.bean(SimpleRecord.class))
        .collectAsList();
  }

  private StreamingQuery startStreamFromTimestamp(File checkpoint, long fromTimestamp)
      throws TimeoutException {
    return startStreamFromTimestamp(checkpoint, fromTimestamp, Trigger.ProcessingTime(0L));
  }

  private StreamingQuery startStreamFromTimestamp(
      File checkpoint, long fromTimestamp, Trigger trigger) throws TimeoutException {
    Map<String, String> options = Maps.newHashMap();
    options.put(SparkReadOptions.STREAM_FROM_TIMESTAMP, Long.toString(fromTimestamp));
    options.put(SparkReadOptions.ASYNC_MICRO_BATCH_PLANNING_ENABLED, async.toString());
    if (async) {
      options.put(SparkReadOptions.STREAMING_SNAPSHOT_POLLING_INTERVAL_MS, "1");
    }

    return spark
        .readStream()
        .options(options)
        .format("iceberg")
        .load(tableName)
        .writeStream()
        .option("checkpointLocation", checkpoint.toString())
        .trigger(trigger)
        .foreachBatch(
            (VoidFunction2<Dataset<Row>, Long>)
                (batch, batchId) -> {
                  List<SimpleRecord> records =
                      batch.as(Encoders.bean(SimpleRecord.class)).collectAsList();
                  recordsReadByStream.addAll(records);
                })
        .start();
  }

  private void awaitRecordsReadByStream(StreamingQuery query, List<SimpleRecord> expected) {
    Awaitility.await()
        .atMost(Duration.ofSeconds(30))
        .untilAsserted(
            () -> {
              query.processAllAvailable();
              assertThat(recordsReadByStream).containsExactlyInAnyOrderElementsOf(expected);
            });
  }

  private long timestampAfterCurrentSnapshot() {
    table.refresh();
    return waitUntilAfter(table.currentSnapshot().timestampMillis());
  }

  private SparkMicroBatchStream newMicroBatchStream(
      Map<String, String> options, String checkpointDirName) {
    Map<String, String> allOptions = Maps.newHashMap(options);
    allOptions.put(SparkReadOptions.ASYNC_MICRO_BATCH_PLANNING_ENABLED, async.toString());
    if (async) {
      allOptions.putIfAbsent(SparkReadOptions.STREAMING_SNAPSHOT_POLLING_INTERVAL_MS, "1");
    }

    return new SparkMicroBatchStream(
        JavaSparkContext.fromSparkContext(spark.sparkContext()),
        table,
        table::io,
        new SparkReadConf(spark, table, new CaseInsensitiveStringMap(allOptions)),
        table.schema(),
        temp.resolve(checkpointDirName).toString());
  }
}
