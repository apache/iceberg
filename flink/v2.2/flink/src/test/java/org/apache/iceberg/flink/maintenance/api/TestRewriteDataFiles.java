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
package org.apache.iceberg.flink.maintenance.api;

import static org.apache.iceberg.flink.SimpleDataUtil.createRecord;
import static org.apache.iceberg.flink.maintenance.api.RewriteDataFiles.COMMIT_TASK_NAME;
import static org.apache.iceberg.flink.maintenance.api.RewriteDataFiles.PLANNER_TASK_NAME;
import static org.apache.iceberg.flink.maintenance.api.RewriteDataFiles.REWRITE_TASK_NAME;
import static org.apache.iceberg.flink.maintenance.api.TableMaintenance.LOCK_REMOVER_OPERATOR_NAME;
import static org.apache.iceberg.flink.maintenance.operator.TableMaintenanceMetrics.ADDED_DATA_FILE_NUM_METRIC;
import static org.apache.iceberg.flink.maintenance.operator.TableMaintenanceMetrics.ADDED_DATA_FILE_SIZE_METRIC;
import static org.apache.iceberg.flink.maintenance.operator.TableMaintenanceMetrics.ERROR_COUNTER;
import static org.apache.iceberg.flink.maintenance.operator.TableMaintenanceMetrics.PLANNED_GROUPS_COUNTER;
import static org.apache.iceberg.flink.maintenance.operator.TableMaintenanceMetrics.REMOVED_DATA_FILE_NUM_METRIC;
import static org.apache.iceberg.flink.maintenance.operator.TableMaintenanceMetrics.REMOVED_DATA_FILE_SIZE_METRIC;
import static org.apache.iceberg.flink.maintenance.operator.TableMaintenanceMetrics.SUCCEEDED_TASK_COUNTER;
import static org.assertj.core.api.Assertions.assertThat;

import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.stream.IntStream;
import java.util.stream.StreamSupport;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.core.execution.JobClient;
import org.apache.flink.streaming.api.graph.StreamGraphGenerator;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.ManifestFiles;
import org.apache.iceberg.ManifestReader;
import org.apache.iceberg.MetadataColumns;
import org.apache.iceberg.PartitionData;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SnapshotRef;
import org.apache.iceberg.Table;
import org.apache.iceberg.data.FileHelpers;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.flink.SimpleDataUtil;
import org.apache.iceberg.flink.maintenance.operator.ManualSource;
import org.apache.iceberg.flink.maintenance.operator.MetricsReporterFactoryForTests;
import org.apache.iceberg.flink.maintenance.operator.TableChange;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableList;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.FieldSource;
import org.junit.jupiter.params.provider.ValueSource;

class TestRewriteDataFiles extends MaintenanceTaskTestBase {
  private static final String TEST_BRANCH = "test-branch";

  private static final FileFormat[] FILE_FORMATS =
      new FileFormat[] {FileFormat.AVRO, FileFormat.PARQUET, FileFormat.ORC};

  @Test
  void testRewriteUnpartitioned() throws Exception {
    Table table = createTable();
    insert(table, 1, "a");
    insert(table, 2, "b");
    insert(table, 3, "c");
    insert(table, 4, "d");

    assertFileNum(table, 4, 0);

    appendRewriteDataFiles(
        RewriteDataFiles.builder()
            .parallelism(2)
            .deleteFileThreshold(10)
            .targetFileSizeBytes(1_000_000L)
            .maxFileGroupSizeBytes(10_000_000L)
            .maxFileSizeBytes(2_000_000L)
            .minFileSizeBytes(500_000L)
            .minInputFiles(2)
            .partialProgressEnabled(true)
            .partialProgressMaxCommits(1)
            .maxRewriteBytes(100_000L)
            .rewriteAll(false));

    runAndWaitForSuccess(infra.env(), infra.source(), infra.sink());

    assertFileNum(table, 1, 0);

    SimpleDataUtil.assertTableRecords(
        table,
        ImmutableList.of(
            createRecord(1, "a"),
            createRecord(2, "b"),
            createRecord(3, "c"),
            createRecord(4, "d")));
  }

  @ParameterizedTest
  @FieldSource("FILE_FORMATS")
  void testRewriteUnpartitionedPreserveLineage(FileFormat fileFormat) throws Exception {
    Table table = createTable(3, fileFormat);
    insert(table, 1, "a", fileFormat);
    insert(table, 2, "b", fileFormat);
    insert(table, 3, "c", fileFormat);
    insert(table, 4, "d", fileFormat);

    assertFileNum(table, 4, 0);

    appendRewriteDataFiles(
        RewriteDataFiles.builder()
            .parallelism(2)
            .deleteFileThreshold(10)
            .targetFileSizeBytes(1_000_000L)
            .maxFileGroupSizeBytes(10_000_000L)
            .maxFileSizeBytes(2_000_000L)
            .minFileSizeBytes(500_000L)
            .minInputFiles(2)
            .partialProgressEnabled(true)
            .partialProgressMaxCommits(1)
            .maxRewriteBytes(100_000L)
            .rewriteAll(false));

    runAndWaitForSuccess(infra.env(), infra.source(), infra.sink());

    assertFileNum(table, 1, 0);

    Schema schema = MetadataColumns.schemaWithRowLineage(table.schema());
    SimpleDataUtil.assertTableRecords(
        table,
        ImmutableList.of(
            SimpleDataUtil.createRecordWithRowId(1, "a", 0L, 1L),
            SimpleDataUtil.createRecordWithRowId(2, "b", 1L, 2L),
            SimpleDataUtil.createRecordWithRowId(3, "c", 2L, 3L),
            SimpleDataUtil.createRecordWithRowId(4, "d", 3L, 4L)),
        SnapshotRef.MAIN_BRANCH,
        schema);
  }

  @ParameterizedTest
  @FieldSource("FILE_FORMATS")
  void testRewriteTheSameFilePreserveLineage(FileFormat fileFormat) throws Exception {
    Table table = createTable(3, fileFormat);
    insert(table, 1, "a", fileFormat);
    insert(table, 2, "b", fileFormat);
    // Create a file with two lines of data to verify that the rowid is read correctly.
    insert(
        table,
        ImmutableList.of(SimpleDataUtil.createRecord(3, "c"), SimpleDataUtil.createRecord(4, "d")),
        fileFormat);

    assertFileNum(table, 3, 0);

    appendRewriteDataFiles(
        RewriteDataFiles.builder()
            .parallelism(2)
            .deleteFileThreshold(10)
            .targetFileSizeBytes(1_000_000L)
            .maxFileGroupSizeBytes(10_000_000L)
            .maxFileSizeBytes(2_000_000L)
            .minFileSizeBytes(500_000L)
            .minInputFiles(2)
            .partialProgressEnabled(true)
            .partialProgressMaxCommits(1)
            .maxRewriteBytes(100_000L)
            .rewriteAll(false));

    runAndWaitForSuccess(infra.env(), infra.source(), infra.sink());

    assertFileNum(table, 1, 0);

    Schema schema = MetadataColumns.schemaWithRowLineage(table.schema());
    SimpleDataUtil.assertTableRecords(
        table,
        ImmutableList.of(
            SimpleDataUtil.createRecordWithRowId(1, "a", 0L, 1L),
            SimpleDataUtil.createRecordWithRowId(2, "b", 1L, 2L),
            // The Ids 3 and 4 come from the same file, so the last updated sequence number should
            // be the same.
            SimpleDataUtil.createRecordWithRowId(3, "c", 2L, 3L),
            SimpleDataUtil.createRecordWithRowId(4, "d", 3L, 3L)),
        SnapshotRef.MAIN_BRANCH,
        schema);
  }

  @ParameterizedTest
  @FieldSource("FILE_FORMATS")
  void testRewritePartitionedPreserveLineage(FileFormat fileFormat) throws Exception {
    Table table = createPartitionedTable(3, fileFormat);
    insertPartitioned(table, 1, "p1", fileFormat);
    insertPartitioned(table, 2, "p1", fileFormat);
    insertPartitioned(table, 3, "p2", fileFormat);
    insertPartitioned(table, 4, "p2", fileFormat);

    assertFileNum(table, 4, 0);

    appendRewriteDataFiles();

    runAndWaitForSuccess(infra.env(), infra.source(), infra.sink());

    assertFileNum(table, 2, 0);

    Schema schema = MetadataColumns.schemaWithRowLineage(table.schema());
    SimpleDataUtil.assertTableRecords(
        table,
        ImmutableList.of(
            SimpleDataUtil.createRecordWithRowId(1, "p1", 0L, 1L),
            SimpleDataUtil.createRecordWithRowId(2, "p1", 1L, 2L),
            SimpleDataUtil.createRecordWithRowId(3, "p2", 2L, 3L),
            SimpleDataUtil.createRecordWithRowId(4, "p2", 3L, 4L)),
        SnapshotRef.MAIN_BRANCH,
        schema);
  }

  @Test
  void testRewritePartitioned() throws Exception {
    Table table = createPartitionedTable();
    insertPartitioned(table, 1, "p1");
    insertPartitioned(table, 2, "p1");
    insertPartitioned(table, 3, "p2");
    insertPartitioned(table, 4, "p2");

    assertFileNum(table, 4, 0);

    appendRewriteDataFiles();

    runAndWaitForSuccess(infra.env(), infra.source(), infra.sink());

    assertFileNum(table, 2, 0);

    SimpleDataUtil.assertTableRecords(
        table,
        ImmutableList.of(
            createRecord(1, "p1"),
            createRecord(2, "p1"),
            createRecord(3, "p2"),
            createRecord(4, "p2")));
  }

  @ParameterizedTest
  @CsvSource({
    "2,default,false",
    "2,false,false",
    "2,true,false",
    "2,true,true",
    "3,default,false",
    "3,false,false",
    "3,true,false",
    "3,true,true"
  })
  void removeDanglingDeletesWithUntouchedPartition(
      int formatVersion, String cleanup, boolean partialProgress) throws Exception {
    Table table = createPartitionedTable(formatVersion, FileFormat.PARQUET);
    List<Record> untouchedRows =
        IntStream.range(0, 10).mapToObj(id -> createRecord(id, "a")).toList();
    insertPartitioned(table, untouchedRows, "a");
    DataFile untouchedFile =
        SimpleDataUtil.partitionDataFiles(table, Map.of("data", "a")).get(0).copy();

    insertPartitioned(table, 10, "b");
    insertPartitioned(table, 11, "b");
    List<DataFile> originalFiles = SimpleDataUtil.partitionDataFiles(table, Map.of("data", "b"));
    assertThat(originalFiles)
        .hasSize(2)
        .allSatisfy(
            file -> assertThat(file.fileSizeInBytes()).isLessThan(untouchedFile.fileSizeInBytes()));

    PartitionData partition = new PartitionData(table.spec().partitionType());
    partition.set(0, "b");
    DeleteFile deleteFile =
        FileHelpers.writeDeleteFile(
            table,
            table.io().newOutputFile(table.location() + "/delete-b.parquet"),
            partition,
            List.of(createRecord(10, "b")),
            table.schema());
    table.newRowDelta().addDeletes(deleteFile).commit();
    long deleteSequenceNumber = table.currentSnapshot().sequenceNumber();
    assertThat(untouchedFile.dataSequenceNumber()).isLessThan(deleteSequenceNumber);
    assertFileNum(table, 3, 1);

    List<Record> expectedRows = Lists.newArrayList(untouchedRows);
    expectedRows.add(createRecord(11, "b"));
    SimpleDataUtil.assertRecordsEqual(
        expectedRows, SimpleDataUtil.tableRecords(table), table.schema());

    RewriteDataFiles.Builder builder =
        RewriteDataFiles.builder()
            .minFileSizeBytes(untouchedFile.fileSizeInBytes())
            .targetFileSizeBytes(untouchedFile.fileSizeInBytes() * 2)
            .maxFileSizeBytes(untouchedFile.fileSizeInBytes() * 4)
            .minInputFiles(2)
            .partialProgressEnabled(partialProgress)
            .parallelism(3)
            .rewriteAll(false);
    if (!cleanup.equals("default")) {
      builder.removeDanglingDeletes(Boolean.parseBoolean(cleanup));
    }

    appendRewriteDataFiles(builder);
    runAndWaitForSuccess(infra.env(), infra.source(), infra.sink());

    SimpleDataUtil.assertRecordsEqual(
        expectedRows, SimpleDataUtil.tableRecords(table), table.schema());
    assertThat(SimpleDataUtil.partitionDataFiles(table, Map.of("data", "a")))
        .singleElement()
        .satisfies(
            file -> {
              assertThat(file.location()).isEqualTo(untouchedFile.location());
              assertThat(file.dataSequenceNumber()).isEqualTo(untouchedFile.dataSequenceNumber());
            });
    assertThat(SimpleDataUtil.partitionDataFiles(table, Map.of("data", "b")))
        .singleElement()
        .satisfies(
            file -> {
              assertThat(file.location())
                  .isNotIn(originalFiles.stream().map(DataFile::location).toList());
              assertThat(file.dataSequenceNumber()).isGreaterThanOrEqualTo(deleteSequenceNumber);
            });

    try (CloseableIterable<FileScanTask> tasks = table.newScan().planFiles()) {
      assertThat(tasks).allSatisfy(task -> assertThat(task.deletes()).isEmpty());
    }

    if (Boolean.parseBoolean(cleanup)) {
      assertThat(liveDeletePaths(table, SnapshotRef.MAIN_BRANCH))
          .doesNotContain(deleteFile.location());
    } else {
      assertThat(liveDeletePaths(table, SnapshotRef.MAIN_BRANCH))
          .containsExactly(deleteFile.location());
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void cleanupAfterPartialRewriteFailure(boolean cleanup) throws Exception {
    Table table = createPartitionedTable();
    insertPartitioned(
        table, IntStream.range(0, 10).mapToObj(id -> createRecord(id, "a")).toList(), "a");
    DataFile anchor = SimpleDataUtil.partitionDataFiles(table, Map.of("data", "a")).get(0).copy();
    insertPartitioned(table, 10, "b");
    insertPartitioned(table, 11, "b");
    insertPartitioned(table, 20, "c");
    insertPartitioned(table, 21, "c");
    List<DataFile> bFiles = SimpleDataUtil.partitionDataFiles(table, Map.of("data", "b"));
    List<DataFile> cFiles = SimpleDataUtil.partitionDataFiles(table, Map.of("data", "c"));
    DeleteFile bDelete = writePartitionedEqualityDelete(table, 10, "b");
    DeleteFile cDelete = writePartitionedEqualityDelete(table, 20, "c");
    table.newRowDelta().addDeletes(bDelete).addDeletes(cDelete).commit();
    List<Record> expectedRows = SimpleDataUtil.tableRecords(table);
    String unreadableFile = cFiles.get(0).location();
    Path unreadablePath = Path.of(URI.create(unreadableFile).getPath());
    byte[] originalBytes = Files.readAllBytes(unreadablePath);

    appendRewriteDataFiles(
        RewriteDataFiles.builder()
            .minFileSizeBytes(anchor.fileSizeInBytes())
            .targetFileSizeBytes(anchor.fileSizeInBytes() * 2)
            .maxFileSizeBytes(anchor.fileSizeInBytes() * 4)
            .minInputFiles(2)
            .partialProgressEnabled(true)
            .partialProgressMaxCommits(2)
            .parallelism(2)
            .removeDanglingDeletes(cleanup));

    JobClient jobClient = null;
    try {
      Files.write(unreadablePath, new byte[] {0});
      jobClient = infra.env().executeAsync();
      long epoch = System.currentTimeMillis();
      infra.source().sendRecord(Trigger.create(epoch, 0), epoch);
      TaskResult result = infra.sink().poll(Duration.ofSeconds(30));
      assertThat(result.success()).isFalse();
      assertThat(result.exceptions()).isNotEmpty();
      assertThat(result.startEpoch()).isEqualTo(epoch);
    } finally {
      try {
        closeJobClient(jobClient);
      } finally {
        Files.write(unreadablePath, originalBytes);
      }
    }

    table.refresh();
    assertThat(SimpleDataUtil.partitionDataFiles(table, Map.of("data", "b")))
        .singleElement()
        .satisfies(
            file ->
                assertThat(file.location())
                    .isNotIn(bFiles.stream().map(DataFile::location).toList()));
    assertThat(SimpleDataUtil.partitionDataFiles(table, Map.of("data", "c")))
        .extracting(DataFile::location)
        .containsExactlyInAnyOrderElementsOf(cFiles.stream().map(DataFile::location).toList());
    assertThat(SimpleDataUtil.partitionDataFiles(table, Map.of("data", "a")))
        .singleElement()
        .satisfies(
            file -> {
              assertThat(file.location()).isEqualTo(anchor.location());
              assertThat(file.dataSequenceNumber()).isEqualTo(anchor.dataSequenceNumber());
            });
    assertThat(liveDeletePaths(table, SnapshotRef.MAIN_BRANCH))
        .containsExactlyInAnyOrderElementsOf(
            cleanup
                ? List.of(cDelete.location())
                : List.of(bDelete.location(), cDelete.location()));
    SimpleDataUtil.assertRecordsEqual(
        expectedRows, SimpleDataUtil.tableRecords(table), table.schema());
    assertThat(table.io().newInputFile(bDelete.location()).exists()).isTrue();
  }

  @ParameterizedTest
  @ValueSource(strings = {SnapshotRef.MAIN_BRANCH, "cleanup-branch"})
  void removeOnlyDanglingDeletesWithoutRewriting(String branch) throws Exception {
    Table table = createPartitionedTable();
    insertPartitioned(table, List.of(createRecord(1, "a"), createRecord(2, "a")), "a");
    String originalFile =
        SimpleDataUtil.partitionDataFiles(table, Map.of("data", "a")).get(0).location();
    DeleteFile liveDelete = writePartitionedEqualityDelete(table, 1, "a");
    DeleteFile danglingDelete = writePartitionedEqualityDelete(table, 3, "b");
    table.newRowDelta().addDeletes(liveDelete).addDeletes(danglingDelete).commit();
    long originalSnapshot = table.currentSnapshot().snapshotId();
    if (!branch.equals(SnapshotRef.MAIN_BRANCH)) {
      table.manageSnapshots().createBranch(branch).commit();
    }

    assertThat(liveDeletePaths(table, branch))
        .containsExactlyInAnyOrder(liveDelete.location(), danglingDelete.location());
    appendRewriteDataFiles(
        RewriteDataFiles.builder()
            .config(
                new RewriteDataFilesConfig(
                    table,
                    Map.of(RewriteDataFilesConfig.REMOVE_DANGLING_DELETES_OPTION.key(), "true"),
                    new Configuration()))
            .maxRewriteBytes(0)
            .parallelism(3)
            .branch(branch));
    runAndWaitForSuccess(infra.env(), infra.source(), infra.sink());

    assertThat(liveDeletePaths(table, branch)).containsExactly(liveDelete.location());
    SimpleDataUtil.assertTableRecords(table, List.of(createRecord(2, "a")), branch);
    try (CloseableIterable<FileScanTask> tasks = table.newScan().useRef(branch).planFiles()) {
      assertThat(tasks)
          .singleElement()
          .satisfies(task -> assertThat(task.file().location()).isEqualTo(originalFile));
    }
    if (!branch.equals(SnapshotRef.MAIN_BRANCH)) {
      assertThat(table.currentSnapshot().snapshotId()).isEqualTo(originalSnapshot);
      assertThat(liveDeletePaths(table, SnapshotRef.MAIN_BRANCH))
          .containsExactlyInAnyOrder(liveDelete.location(), danglingDelete.location());
    }
  }

  @Test
  void cleanupCanRunAgainAfterReleasingLock() throws Exception {
    Table table = createPartitionedTable();
    insertPartitioned(table, 1, "a");
    DeleteFile danglingDelete = writePartitionedEqualityDelete(table, 2, "b");
    table.newRowDelta().addDeletes(danglingDelete).commit();
    ManualSource<TableChange> source =
        new ManualSource<>(infra.env(), TypeInformation.of(TableChange.class));
    TableMaintenance.forChangeStream(source.dataStream(), tableLoader(), LOCK_FACTORY)
        .rateLimit(Duration.ofMillis(10))
        .add(
            RewriteDataFiles.builder()
                .scheduleOnCommitCount(1)
                .parallelism(1)
                .maxRewriteBytes(0)
                .removeDanglingDeletes(true))
        .append();

    List<String> successCounter =
        List.of(
            LOCK_REMOVER_OPERATOR_NAME,
            table.name(),
            "RewriteDataFiles [0]",
            "0",
            SUCCEEDED_TASK_COUNTER);
    JobClient job = null;
    try {
      job = infra.env().executeAsync();
      source.sendRecord(TableChange.builder().commitCount(1).build());
      Awaitility.await()
          .untilAsserted(
              () ->
                  assertThat(MetricsReporterFactoryForTests.counter(successCounter)).isEqualTo(1L));
      assertThat(LOCK_FACTORY.createLock().isHeld()).isFalse();
      assertThat(liveDeletePaths(table, SnapshotRef.MAIN_BRANCH)).isEmpty();
      long cleanedSnapshot = table.currentSnapshot().snapshotId();

      source.sendRecord(TableChange.builder().commitCount(1).build());
      Awaitility.await()
          .untilAsserted(
              () ->
                  assertThat(MetricsReporterFactoryForTests.counter(successCounter)).isEqualTo(2L));
      assertThat(LOCK_FACTORY.createLock().isHeld()).isFalse();
      table.refresh();
      assertThat(table.currentSnapshot().snapshotId()).isEqualTo(cleanedSnapshot);
      SimpleDataUtil.assertTableRecords(table, List.of(createRecord(1, "a")));
    } finally {
      closeJobClient(job);
    }
  }

  @Test
  void cleanupOnEmptyTableDoesNotCommit() throws Exception {
    Table table = createTable();
    appendRewriteDataFiles(RewriteDataFiles.builder().removeDanglingDeletes(true));
    runAndWaitForSuccess(infra.env(), infra.source(), infra.sink());
    table.refresh();
    assertThat(table.currentSnapshot()).isNull();
  }

  @Test
  void cleanupReadsManifestsOnMultipleSubtasks() throws Exception {
    Table table = createPartitionedTable();
    insertPartitioned(table, 1, "a");
    for (int i = 0; i < 12; i++) {
      DeleteFile delete = writePartitionedEqualityDelete(table, i, "empty-" + i);
      table.newRowDelta().addDeletes(delete).commit();
    }
    appendRewriteDataFiles(
        RewriteDataFiles.builder().parallelism(3).maxRewriteBytes(0).removeDanglingDeletes(true));
    runAndWaitForSuccess(infra.env(), infra.source(), infra.sink());
    assertThat(liveDeletePaths(table, SnapshotRef.MAIN_BRANCH)).isEmpty();
    SimpleDataUtil.assertTableRecords(table, List.of(createRecord(1, "a")));
    assertThat(MetricsReporterFactoryForTests.activeCleanupReaders()).isGreaterThan(1L);
  }

  @Test
  void cleanupPreservesGlobalDeletesAcrossPartitionEvolution() throws Exception {
    Table table = createTable();
    insert(table, 1, "a");
    insert(table, 2, "b");
    DeleteFile needed =
        FileHelpers.writeDeleteFile(
            table,
            table.io().newOutputFile(table.location() + "/needed.parquet"),
            List.of(createRecord(1, "a")),
            table.schema());
    DeleteFile dangling =
        FileHelpers.writeDeleteFile(
            table,
            table.io().newOutputFile(table.location() + "/dangling.parquet"),
            List.of(createRecord(99, "z")),
            table.schema());
    table.newRowDelta().addDeletes(needed).addDeletes(dangling).commit();
    table.updateSpec().addField("data").commit();
    insertPartitioned(table, 3, "c");
    appendRewriteDataFiles(
        RewriteDataFiles.builder().parallelism(3).maxRewriteBytes(0).removeDanglingDeletes(true));
    runAndWaitForSuccess(infra.env(), infra.source(), infra.sink());
    assertThat(liveDeletePaths(table, SnapshotRef.MAIN_BRANCH)).containsExactly(needed.location());
    SimpleDataUtil.assertTableRecords(table, List.of(createRecord(2, "b"), createRecord(3, "c")));
  }

  @Test
  void cleanupWithNoDeletesDoesNotCommit() throws Exception {
    Table table = createTable();
    insert(table, 1, "a");
    long snapshot = table.currentSnapshot().snapshotId();
    appendRewriteDataFiles(
        RewriteDataFiles.builder().removeDanglingDeletes(true).maxRewriteBytes(0));
    runAndWaitForSuccess(infra.env(), infra.source(), infra.sink());
    table.refresh();
    assertThat(table.currentSnapshot().snapshotId()).isEqualTo(snapshot);
  }

  private DeleteFile writePartitionedEqualityDelete(Table table, int id, String data)
      throws Exception {
    PartitionData partition = new PartitionData(table.spec().partitionType());
    partition.set(0, data);
    return FileHelpers.writeDeleteFile(
        table,
        table.io().newOutputFile(table.location() + "/delete-" + data + ".parquet"),
        partition,
        List.of(createRecord(id, data)),
        table.schema());
  }

  private static List<String> liveDeletePaths(Table table, String branch) throws Exception {
    table.refresh();
    List<String> paths = Lists.newArrayList();
    for (ManifestFile manifest : table.snapshot(branch).deleteManifests(table.io())) {
      try (ManifestReader<DeleteFile> reader =
          ManifestFiles.readDeleteManifest(manifest, table.io(), table.specs())) {
        reader.forEach(file -> paths.add(file.location()));
      }
    }
    return paths;
  }

  @Test
  void testPlannerFailure() throws Exception {
    Table table = createTable();
    insert(table, 1, "a");
    insert(table, 2, "b");

    assertFileNum(table, 2, 0);

    appendRewriteDataFiles();

    runAndWaitForFailure(infra.env(), infra.source(), infra.sink());

    // Check the metrics. The first task should be successful, but the second one should fail. This
    // should be represented in the counters.
    MetricsReporterFactoryForTests.assertCounters(
        new ImmutableMap.Builder<List<String>, Long>()
            .put(
                ImmutableList.of(
                    PLANNER_TASK_NAME + "[0]",
                    DUMMY_TABLE_NAME,
                    DUMMY_TASK_NAME,
                    "0",
                    ERROR_COUNTER),
                1L)
            .put(
                ImmutableList.of(
                    PLANNER_TASK_NAME + "[0]",
                    DUMMY_TABLE_NAME,
                    DUMMY_TASK_NAME,
                    "0",
                    PLANNED_GROUPS_COUNTER),
                1L)
            .put(
                ImmutableList.of(
                    REWRITE_TASK_NAME + "[0]",
                    DUMMY_TABLE_NAME,
                    DUMMY_TASK_NAME,
                    "0",
                    ERROR_COUNTER),
                0L)
            .put(
                ImmutableList.of(
                    COMMIT_TASK_NAME + "[0]",
                    DUMMY_TABLE_NAME,
                    DUMMY_TASK_NAME,
                    "0",
                    ERROR_COUNTER),
                0L)
            .put(
                ImmutableList.of(
                    COMMIT_TASK_NAME + "[0]",
                    DUMMY_TABLE_NAME,
                    DUMMY_TASK_NAME,
                    "0",
                    ADDED_DATA_FILE_NUM_METRIC),
                1L)
            .put(
                ImmutableList.of(
                    COMMIT_TASK_NAME + "[0]",
                    DUMMY_TABLE_NAME,
                    DUMMY_TASK_NAME,
                    "0",
                    ADDED_DATA_FILE_SIZE_METRIC),
                -1L)
            .put(
                ImmutableList.of(
                    COMMIT_TASK_NAME + "[0]",
                    DUMMY_TABLE_NAME,
                    DUMMY_TASK_NAME,
                    "0",
                    REMOVED_DATA_FILE_NUM_METRIC),
                2L)
            .put(
                ImmutableList.of(
                    COMMIT_TASK_NAME + "[0]",
                    DUMMY_TABLE_NAME,
                    DUMMY_TASK_NAME,
                    "0",
                    REMOVED_DATA_FILE_SIZE_METRIC),
                -1L)
            .build());
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void testUidAndSlotSharingGroup(boolean cleanup) {
    createTable();

    RewriteDataFiles.builder()
        .removeDanglingDeletes(cleanup)
        .slotSharingGroup(SLOT_SHARING_GROUP)
        .uidSuffix(UID_SUFFIX)
        .append(
            infra.triggerStream(),
            DUMMY_TABLE_NAME,
            DUMMY_TASK_NAME,
            0,
            tableLoader(),
            "OTHER",
            "OTHER",
            1)
        .sinkTo(infra.sink());

    checkUidsAreSet(infra.env(), UID_SUFFIX);
    checkSlotSharingGroupsAreSet(infra.env(), SLOT_SHARING_GROUP);
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void testUidAndSlotSharingGroupUnset(boolean cleanup) {
    createTable();

    RewriteDataFiles.builder()
        .removeDanglingDeletes(cleanup)
        .append(
            infra.triggerStream(),
            DUMMY_TABLE_NAME,
            DUMMY_TASK_NAME,
            0,
            tableLoader(),
            UID_SUFFIX,
            null,
            1)
        .sinkTo(infra.sink());

    checkUidsAreSet(infra.env(), null);
    checkSlotSharingGroupsAreSet(infra.env(), null);
  }

  @Test
  void testMetrics() throws Exception {
    Table table = createTable();
    insert(table, 1, "a");
    insert(table, 2, "b");

    assertFileNum(table, 2, 0);

    appendRewriteDataFiles();

    runAndWaitForSuccess(infra.env(), infra.source(), infra.sink());

    // Check the metrics
    MetricsReporterFactoryForTests.assertCounters(
        new ImmutableMap.Builder<List<String>, Long>()
            .put(
                ImmutableList.of(
                    PLANNER_TASK_NAME + "[0]",
                    DUMMY_TABLE_NAME,
                    DUMMY_TASK_NAME,
                    "0",
                    ERROR_COUNTER),
                0L)
            .put(
                ImmutableList.of(
                    PLANNER_TASK_NAME + "[0]",
                    DUMMY_TABLE_NAME,
                    DUMMY_TASK_NAME,
                    "0",
                    PLANNED_GROUPS_COUNTER),
                1L)
            .put(
                ImmutableList.of(
                    REWRITE_TASK_NAME + "[0]",
                    DUMMY_TABLE_NAME,
                    DUMMY_TASK_NAME,
                    "0",
                    ERROR_COUNTER),
                0L)
            .put(
                ImmutableList.of(
                    COMMIT_TASK_NAME + "[0]",
                    DUMMY_TABLE_NAME,
                    DUMMY_TASK_NAME,
                    "0",
                    ERROR_COUNTER),
                0L)
            .put(
                ImmutableList.of(
                    COMMIT_TASK_NAME + "[0]",
                    DUMMY_TABLE_NAME,
                    DUMMY_TASK_NAME,
                    "0",
                    ADDED_DATA_FILE_NUM_METRIC),
                1L)
            .put(
                ImmutableList.of(
                    COMMIT_TASK_NAME + "[0]",
                    DUMMY_TABLE_NAME,
                    DUMMY_TASK_NAME,
                    "0",
                    ADDED_DATA_FILE_SIZE_METRIC),
                -1L)
            .put(
                ImmutableList.of(
                    COMMIT_TASK_NAME + "[0]",
                    DUMMY_TABLE_NAME,
                    DUMMY_TASK_NAME,
                    "0",
                    REMOVED_DATA_FILE_NUM_METRIC),
                2L)
            .put(
                ImmutableList.of(
                    COMMIT_TASK_NAME + "[0]",
                    DUMMY_TABLE_NAME,
                    DUMMY_TASK_NAME,
                    "0",
                    REMOVED_DATA_FILE_SIZE_METRIC),
                -1L)
            .build());
  }

  @Test
  void testV2Table() throws Exception {
    Table table = createTableWithDelete();
    update(table, 1, null, "a", "b");
    update(table, 1, "b", "c");

    assertFileNum(table, 2, 3);
    SimpleDataUtil.assertTableRecords(table, ImmutableList.of(createRecord(1, "c")));

    appendRewriteDataFiles();

    runAndWaitForSuccess(infra.env(), infra.source(), infra.sink());

    assertFileNum(table, 1, 1);

    SimpleDataUtil.assertTableRecords(table, ImmutableList.of(createRecord(1, "c")));

    // Check the metrics
    MetricsReporterFactoryForTests.assertCounters(
        new ImmutableMap.Builder<List<String>, Long>()
            .put(
                ImmutableList.of(
                    PLANNER_TASK_NAME + "[0]",
                    DUMMY_TABLE_NAME,
                    DUMMY_TASK_NAME,
                    "0",
                    ERROR_COUNTER),
                0L)
            .put(
                ImmutableList.of(
                    PLANNER_TASK_NAME + "[0]",
                    DUMMY_TABLE_NAME,
                    DUMMY_TASK_NAME,
                    "0",
                    PLANNED_GROUPS_COUNTER),
                1L)
            .put(
                ImmutableList.of(
                    REWRITE_TASK_NAME + "[0]",
                    DUMMY_TABLE_NAME,
                    DUMMY_TASK_NAME,
                    "0",
                    ERROR_COUNTER),
                0L)
            .put(
                ImmutableList.of(
                    COMMIT_TASK_NAME + "[0]",
                    DUMMY_TABLE_NAME,
                    DUMMY_TASK_NAME,
                    "0",
                    ERROR_COUNTER),
                0L)
            .put(
                ImmutableList.of(
                    COMMIT_TASK_NAME + "[0]",
                    DUMMY_TABLE_NAME,
                    DUMMY_TASK_NAME,
                    "0",
                    ADDED_DATA_FILE_NUM_METRIC),
                1L)
            .put(
                ImmutableList.of(
                    COMMIT_TASK_NAME + "[0]",
                    DUMMY_TABLE_NAME,
                    DUMMY_TASK_NAME,
                    "0",
                    ADDED_DATA_FILE_SIZE_METRIC),
                -1L)
            .put(
                ImmutableList.of(
                    COMMIT_TASK_NAME + "[0]",
                    DUMMY_TABLE_NAME,
                    DUMMY_TASK_NAME,
                    "0",
                    REMOVED_DATA_FILE_NUM_METRIC),
                2L)
            .put(
                ImmutableList.of(
                    COMMIT_TASK_NAME + "[0]",
                    DUMMY_TABLE_NAME,
                    DUMMY_TASK_NAME,
                    "0",
                    REMOVED_DATA_FILE_SIZE_METRIC),
                -1L)
            .build());
  }

  @Test
  void testRewriteWithFilter() throws Exception {
    Table table = createTable();
    insert(table, 1, "a");
    insert(table, 2, "b");
    insert(table, 3, "c");
    insert(table, 4, "d");

    assertFileNum(table, 4, 0);

    appendRewriteDataFiles(
        RewriteDataFiles.builder()
            .parallelism(2)
            .deleteFileThreshold(10)
            .targetFileSizeBytes(1_000_000L)
            .maxFileGroupSizeBytes(10_000_000L)
            .maxFileSizeBytes(2_000_000L)
            .minFileSizeBytes(500_000L)
            .minInputFiles(2)
            // Only rewrite data files where id is 1 or 2 for testing rewrite
            .filter(() -> Expressions.in("id", 1, 2))
            .partialProgressEnabled(true)
            .partialProgressMaxCommits(1)
            .maxRewriteBytes(100_000L)
            .rewriteAll(false));

    runAndWaitForSuccess(infra.env(), infra.source(), infra.sink());

    // There is four files, only id is 1 and 2 will be rewritten. so expect 3 files.
    assertFileNum(table, 3, 0);

    SimpleDataUtil.assertTableRecords(
        table,
        ImmutableList.of(
            createRecord(1, "a"),
            createRecord(2, "b"),
            createRecord(3, "c"),
            createRecord(4, "d")));
  }

  /**
   * By verifying that the creation time of the data content in the builder is later than the
   * creation time of the filter condition — if the filter condition is actually created in the
   * planner, then all files can be compacted; otherwise, not all files can be compacted — we can
   * confirm whether the filter condition is actually created in the planner.
   */
  @Test
  void testRewriteWithFilterSupplier() throws Exception {
    Table table = createTable();

    appendRewriteDataFiles(
        RewriteDataFiles.builder()
            .parallelism(2)
            .deleteFileThreshold(10)
            .targetFileSizeBytes(1_000_000L)
            .maxFileGroupSizeBytes(10_000_000L)
            .maxFileSizeBytes(2_000_000L)
            .minFileSizeBytes(500_000L)
            .minInputFiles(2)
            // Rewrite data files where id is less than current timestamp in planner
            .filter(() -> Expressions.lessThan("id", (int) Instant.now().getEpochSecond()))
            .partialProgressEnabled(true)
            .partialProgressMaxCommits(1)
            .maxRewriteBytes(100_000L)
            .rewriteAll(false));

    insert(table, 1, "a");
    insert(table, 2, "b");
    insert(table, 3, "c");

    int epochSecond = (int) Instant.now().getEpochSecond();
    insert(table, epochSecond, "d");

    assertFileNum(table, 4, 0);

    Thread.sleep(1_000L);
    runAndWaitForSuccess(infra.env(), infra.source(), infra.sink());

    // There is four files, only id is less than current timestamp will be rewritten. so expect 2
    // files.
    assertFileNum(table, 1, 0);

    SimpleDataUtil.assertTableRecords(
        table,
        ImmutableList.of(
            createRecord(1, "a"),
            createRecord(2, "b"),
            createRecord(3, "c"),
            createRecord(epochSecond, "d")));
  }

  @Test
  void testBranch() throws Exception {
    Table table = createTableWithBranch(TEST_BRANCH);

    rewriteAndAssertBranchCompacted(
        table, RewriteDataFiles.builder().rewriteAll(true).branch(TEST_BRANCH));
  }

  @Test
  void testRewriteOnCustomBranch() throws Exception {
    Table table = createTableWithBranch(TEST_BRANCH);
    RewriteDataFilesConfig config =
        new RewriteDataFilesConfig(
            table,
            ImmutableMap.of(RewriteDataFilesConfig.BRANCH, TEST_BRANCH),
            new Configuration());

    rewriteAndAssertBranchCompacted(
        table,
        RewriteDataFiles.builder().rewriteAll(true).branch(SnapshotRef.MAIN_BRANCH).config(config));
  }

  /** Creates a table with a branch at two data files, while main gets a third one. */
  private Table createTableWithBranch(String branchName) throws Exception {
    Table table = createTable();
    insert(table, 1, "a");
    insert(table, 2, "b");

    // Create branch based on above inserts
    table.manageSnapshots().createBranch(branchName).commit();

    // Insert another file on main only (main has 3 files, branch stays at 2)
    insert(table, 3, "c");
    return table;
  }

  private void rewriteAndAssertBranchCompacted(Table table, RewriteDataFiles.Builder builder)
      throws Exception {
    appendRewriteDataFiles(builder);

    runAndWaitForSuccess(infra.env(), infra.source(), infra.sink());

    table.refresh();

    // Branch should be compacted from 2 files to 1
    assertThat(
            table.snapshot(TEST_BRANCH).dataManifests(table.io()).stream()
                .flatMap(
                    m ->
                        StreamSupport.stream(
                            ManifestFiles.read(m, table.io(), table.specs()).spliterator(), false))
                .count())
        .isEqualTo(1);
    SimpleDataUtil.assertTableRecords(
        table, ImmutableList.of(createRecord(1, "a"), createRecord(2, "b")), TEST_BRANCH);

    // Main should be untouched with 3 files
    assertFileNum(table, 3, 0);
  }

  private void appendRewriteDataFiles() {
    appendRewriteDataFiles(RewriteDataFiles.builder().rewriteAll(true));
  }

  private void appendRewriteDataFiles(RewriteDataFiles.Builder builder) {
    builder
        .append(
            infra.triggerStream(),
            DUMMY_TABLE_NAME,
            DUMMY_TASK_NAME,
            0,
            tableLoader(),
            UID_SUFFIX,
            StreamGraphGenerator.DEFAULT_SLOT_SHARING_GROUP,
            1)
        .sinkTo(infra.sink());
  }

  private static void assertFileNum(
      Table table, int expectedDataFileNum, int expectedDeleteFileNum) {
    table.refresh();
    assertThat(
            table.currentSnapshot().dataManifests(table.io()).stream()
                .flatMap(
                    m ->
                        StreamSupport.stream(
                            ManifestFiles.read(m, table.io(), table.specs()).spliterator(), false))
                .count())
        .isEqualTo(expectedDataFileNum);
    assertThat(
            table.currentSnapshot().deleteManifests(table.io()).stream()
                .flatMap(
                    m ->
                        StreamSupport.stream(
                            ManifestFiles.readDeleteManifest(m, table.io(), table.specs())
                                .spliterator(),
                            false))
                .count())
        .isEqualTo(expectedDeleteFileNum);
  }
}
