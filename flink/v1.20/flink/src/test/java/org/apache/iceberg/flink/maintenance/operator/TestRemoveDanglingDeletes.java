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
package org.apache.iceberg.flink.maintenance.operator;

import static org.apache.iceberg.flink.SimpleDataUtil.createRecord;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.ArrayDeque;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeHint;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.dag.Transformation;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.runtime.checkpoint.OperatorSubtaskState;
import org.apache.flink.runtime.checkpoint.StateObjectCollection;
import org.apache.flink.runtime.checkpoint.channel.InputChannelInfo;
import org.apache.flink.runtime.checkpoint.channel.ResultSubpartitionInfo;
import org.apache.flink.runtime.state.InputChannelStateHandle;
import org.apache.flink.runtime.state.ResultSubpartitionStateHandle;
import org.apache.flink.runtime.state.StateInitializationContext;
import org.apache.flink.runtime.state.memory.ByteStreamStateHandle;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.operators.AbstractStreamOperator;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.api.transformations.PartitionTransformation;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.util.KeyedTwoInputStreamOperatorTestHarness;
import org.apache.flink.streaming.util.OneInputStreamOperatorTestHarness;
import org.apache.flink.streaming.util.TwoInputStreamOperatorTestHarness;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileMetadata;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.ManifestFiles;
import org.apache.iceberg.ManifestReader;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.SnapshotRef;
import org.apache.iceberg.Table;
import org.apache.iceberg.data.FileHelpers;
import org.apache.iceberg.flink.TableLoader;
import org.apache.iceberg.flink.maintenance.api.TaskResult;
import org.apache.iceberg.flink.maintenance.operator.RemoveDanglingDeletes.AntiJoin;
import org.apache.iceberg.flink.maintenance.operator.RemoveDanglingDeletes.Candidate;
import org.apache.iceberg.flink.maintenance.operator.RemoveDanglingDeletes.Committer;
import org.apache.iceberg.flink.maintenance.operator.RemoveDanglingDeletes.Plan;
import org.apache.iceberg.flink.maintenance.operator.RemoveDanglingDeletes.Planner;
import org.apache.iceberg.flink.maintenance.operator.RemoveDanglingDeletes.Reader;
import org.apache.iceberg.flink.maintenance.operator.RemoveDanglingDeletes.ReferenceScanner;
import org.apache.iceberg.flink.maintenance.operator.RemoveDanglingDeletes.Work;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.collect.Sets;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

class TestRemoveDanglingDeletes extends OperatorTestBase {
  private static final long EPOCH = 10L;
  private static final TypeInformation<Tuple3<String, Long, Long>> DELETE_KEY =
      TypeInformation.of(new TypeHint<Tuple3<String, Long, Long>>() {});

  @Test
  void failedRewriteStillPlansCleanup() throws Exception {
    Table table = createTable();
    danglingDelete(table);
    TableLoader loader = spy(tableLoader());
    RuntimeException rewriteError = new RuntimeException("rewrite failed");
    try (OneInputStreamOperatorTestHarness<TaskResult, Plan> harness =
        new OneInputStreamOperatorTestHarness<>(
            new Planner(DUMMY_TABLE_NAME, DUMMY_TASK_NAME, loader, SnapshotRef.MAIN_BRANCH))) {
      harness.open();
      harness.processElement(
          new TaskResult(0, EPOCH, false, Lists.newArrayList(rewriteError)), EPOCH);
      assertThat(harness.extractOutputValues()).hasSize(1);
      assertThat(harness.getSideOutput(RemoveDanglingDeletes.MANIFESTS)).hasSize(1);
      assertThat(harness.getSideOutput(RemoveDanglingDeletes.PLAN))
          .singleElement()
          .satisfies(
              record -> {
                assertThat(record.getValue().result().success()).isFalse();
                assertThat(record.getValue().result().exceptions())
                    .singleElement()
                    .satisfies(
                        error ->
                            assertThat(error)
                                .isInstanceOf(RuntimeException.class)
                                .hasMessage(rewriteError.getMessage()));
              });
      verify(loader).loadTable();
    }
    verify(loader).close();
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void missingBranchBecomesFailedTask(boolean emptyTable) throws Exception {
    Table table = createTable();
    if (!emptyTable) {
      insert(table, 1, "a");
    }
    try (OneInputStreamOperatorTestHarness<TaskResult, Plan> harness =
        new OneInputStreamOperatorTestHarness<>(
            new Planner(DUMMY_TABLE_NAME, DUMMY_TASK_NAME, tableLoader(), "missing-branch"))) {
      harness.open();
      harness.processElement(success(), EPOCH);
      assertThat(harness.extractOutputValues()).isEmpty();
      assertThat(harness.getSideOutput(RemoveDanglingDeletes.PLAN))
          .singleElement()
          .satisfies(
              record -> {
                assertThat(record.getValue().result().success()).isFalse();
                assertThat(record.getValue().result().exceptions())
                    .singleElement()
                    .satisfies(
                        error ->
                            assertThat(error)
                                .isInstanceOf(IllegalArgumentException.class)
                                .hasMessage(
                                    "Cannot remove dangling delete files from branch missing-branch: branch does not exist"));
              });
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void planningFailureBecomesFailedTask(boolean rewriteFailure) throws Exception {
    TableLoader loader = mock(TableLoader.class);
    when(loader.loadTable()).thenThrow(new RuntimeException("load failed"));
    try (OneInputStreamOperatorTestHarness<TaskResult, Plan> harness =
        new OneInputStreamOperatorTestHarness<>(
            new Planner(DUMMY_TABLE_NAME, DUMMY_TASK_NAME, loader, SnapshotRef.MAIN_BRANCH))) {
      harness.open();
      harness.processElement(rewriteResult(rewriteFailure), EPOCH);
      assertThat(harness.getSideOutput(RemoveDanglingDeletes.PLAN))
          .singleElement()
          .satisfies(
              record -> {
                assertThat(record.getValue().result().success()).isFalse();
                assertThat(record.getValue().result().exceptions())
                    .extracting(Throwable::getMessage)
                    .containsExactlyElementsOf(
                        rewriteFailure
                            ? List.of("rewrite failed", "load failed")
                            : List.of("load failed"));
              });
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void referencesProtectDeletesInEitherOrder(boolean referenceFirst) throws Exception {
    DeleteFile file = delete("delete.parquet");
    try (var harness = join()) {
      harness.open();
      if (referenceFirst) {
        harness.processElement2(RemoveDanglingDeletes.key(file), EPOCH);
        harness.processElement1(file, EPOCH);
      } else {
        harness.processElement1(file, EPOCH);
        harness.processWatermark1(new Watermark(EPOCH));
        assertThat(harness.extractOutputValues()).isEmpty();
        harness.processElement2(RemoveDanglingDeletes.key(file), EPOCH);
      }
      harness.processElement2(RemoveDanglingDeletes.key(file), EPOCH);
      harness.processWatermark1(new Watermark(EPOCH));
      harness.processWatermark2(new Watermark(EPOCH));
      assertThat(harness.extractOutputValues()).isEmpty();
      assertThat(harness.numKeyedStateEntries()).isZero();
    }
  }

  @Test
  void emptyReferenceInputCompletesAndDoesNotLeakStateIntoNextCycle() throws Exception {
    DeleteFile file = delete("delete.parquet");
    try (var harness = join()) {
      harness.open();
      harness.processElement1(file, EPOCH);
      harness.processWatermark1(new Watermark(EPOCH));
      assertThat(harness.extractOutputValues()).isEmpty();
      harness.processWatermark2(new Watermark(EPOCH));
      assertThat(harness.extractOutputValues())
          .singleElement()
          .satisfies(
              candidate -> assertThat(candidate.delete().location()).isEqualTo(file.location()));
      assertThat(harness.numKeyedStateEntries()).isZero();
      harness.getOutput().clear();
      harness.processElement1(file, EPOCH + 1);
      harness.processElement2(RemoveDanglingDeletes.key(file), EPOCH + 1);
      harness.processWatermark1(new Watermark(EPOCH + 1));
      harness.processWatermark2(new Watermark(EPOCH + 1));
      assertThat(harness.extractOutputValues()).isEmpty();
    }
  }

  @ParameterizedTest
  @ValueSource(ints = {1, 4})
  void cleanupExchangesUseAlignedCheckpoints(int parallelism) {
    var env = StreamExecutionEnvironment.getExecutionEnvironment();
    env.setParallelism(parallelism);
    env.enableCheckpointing(1000);
    env.getCheckpointConfig().enableUnalignedCheckpoints();
    var input = env.fromData(success()).rebalance();
    var output =
        RemoveDanglingDeletes.append(
            input,
            DUMMY_TABLE_NAME,
            DUMMY_TASK_NAME,
            tableLoader(),
            SnapshotRef.MAIN_BRANCH,
            parallelism,
            UID_SUFFIX,
            SLOT_SHARING_GROUP,
            0);
    var pending = new ArrayDeque<Transformation<?>>();
    Set<Integer> seen = Sets.newHashSet();
    pending.add(output.getTransformation());
    int exchanges = 0;
    while (!pending.isEmpty()) {
      var transformation = pending.remove();
      if (transformation.getId() == input.getTransformation().getId()
          || !seen.add(transformation.getId())) {
        continue;
      }
      if (transformation instanceof PartitionTransformation<?> partition) {
        assertThat(partition.getPartitioner().isSupportsUnalignedCheckpoint()).isFalse();
        exchanges++;
      }
      pending.addAll(transformation.getInputs());
    }
    assertThat(exchanges).isPositive();
    assertThat(
            ((PartitionTransformation<?>) input.getTransformation())
                .getPartitioner()
                .isSupportsUnalignedCheckpoint())
        .isTrue();
  }

  @Test
  void checkpointLeavesRunningCycleIntactAndWatermarkPreservesFutureCandidates() throws Exception {
    DeleteFile current = delete("current.parquet");
    DeleteFile future = delete("future.parquet");
    try (var harness = join()) {
      harness.open();
      harness.processElement1(current, EPOCH);
      harness.processElement1(future, EPOCH + 1);
      assertNoCleanupState(harness.snapshot(1L, EPOCH));
      harness.processWatermark1(new Watermark(EPOCH));
      harness.processWatermark2(new Watermark(EPOCH));
      assertThat(harness.extractOutputValues())
          .singleElement()
          .satisfies(
              candidate -> assertThat(candidate.delete().location()).isEqualTo(current.location()));
      harness.getOutput().clear();
      harness.processElement2(RemoveDanglingDeletes.key(future), EPOCH + 1);
      harness.processWatermark1(new Watermark(EPOCH + 1));
      harness.processWatermark2(new Watermark(EPOCH + 1));
      assertThat(harness.extractOutputValues()).isEmpty();
    }
  }

  @Test
  void joinBuffersAreDiscardedAfterRecovery() throws Exception {
    DeleteFile file = delete("delete.parquet");
    OperatorSubtaskState checkpoint;
    try (var harness = join()) {
      harness.open();
      harness.processElement1(file, EPOCH);
      harness.processElement2(RemoveDanglingDeletes.key(file), EPOCH);
      checkpoint = harness.snapshot(1L, EPOCH);
      assertNoCleanupState(checkpoint);
    }
    try (var restored = join()) {
      restored.initializeState(checkpoint);
      restored.open();
      restored.processWatermark1(new Watermark(EPOCH + 1));
      restored.processWatermark2(new Watermark(EPOCH + 1));
      assertThat(restored.extractOutputValues()).isEmpty();
      assertThat(restored.numKeyedStateEntries()).isZero();
    }
  }

  @Test
  void deletionVectorsInOnePuffinFileHaveDistinctKeys() throws Exception {
    DeleteFile live = vector("vectors.puffin", 0L);
    DeleteFile dangling = vector("vectors.puffin", 10L);
    try (var harness = join()) {
      harness.open();
      harness.processElement1(live, EPOCH);
      harness.processElement1(dangling, EPOCH);
      harness.processElement2(RemoveDanglingDeletes.key(live), EPOCH);
      harness.processWatermark1(new Watermark(EPOCH));
      harness.processWatermark2(new Watermark(EPOCH));
      assertThat(harness.extractOutputValues())
          .singleElement()
          .satisfies(candidate -> assertThat(candidate.delete().contentOffset()).isEqualTo(10L));
    }
  }

  @Test
  void readerFailureIsNotAnEmptySuccessfulScan() throws Exception {
    Table table = createTable();
    insert(table, 1, "a");
    danglingDelete(table);
    var manifest = table.currentSnapshot().deleteManifests(table.io()).get(0);
    Table broken = mock(Table.class);
    when(broken.io()).thenThrow(new RuntimeException("read failed"));
    TableLoader loader = mock(TableLoader.class);
    when(loader.loadTable()).thenReturn(broken);
    try (var harness =
        new OneInputStreamOperatorTestHarness<>(
            new Reader(DUMMY_TABLE_NAME, DUMMY_TASK_NAME, 0, loader))) {
      harness.open();
      harness.processElement(new Work(manifest, EPOCH), EPOCH);
      assertThat(harness.getSideOutput(RemoveDanglingDeletes.ERRORS))
          .singleElement()
          .satisfies(error -> assertThat(error.getValue()).hasMessage("read failed"));
    }
    verify(loader).close();
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void readerClosesStorageClientAfterSuccessfulOrFailedRead(boolean readFailure) throws Exception {
    Table table = createTable();
    insert(table, 1, "a");
    danglingDelete(table);
    var manifest = table.currentSnapshot().deleteManifests(table.io()).get(0);
    FileIO io = spy(table.io());
    Table readerTable = mock(Table.class);
    when(readerTable.io()).thenReturn(io);
    when(readerTable.specs()).thenReturn(table.specs());
    TableLoader loader = mock(TableLoader.class);
    when(loader.loadTable()).thenReturn(readerTable);
    if (readFailure) {
      doThrow(new RuntimeException("manifest read failed"))
          .when(io)
          .newInputFile(anyString(), anyLong());
    }
    try (var harness =
        new OneInputStreamOperatorTestHarness<>(
            new Reader(DUMMY_TABLE_NAME, DUMMY_TASK_NAME, 0, loader))) {
      harness.open();
      harness.processElement(new Work(manifest, EPOCH), EPOCH);
      if (readFailure) {
        assertThat(harness.getSideOutput(RemoveDanglingDeletes.ERRORS)).hasSize(1);
      } else {
        assertThat(harness.extractOutputValues()).isNotEmpty();
      }
      verify(io, never()).close();
    }
    verify(io).close();
    verify(loader).close();
  }

  @Test
  void readerReusesStorageClientAcrossManifestsAndCycles() throws Exception {
    Table table = createTable();
    insert(table, 1, "a");
    insert(table, 2, "b");
    equalityDelete(table, 1);
    danglingDelete(table);
    var manifests = table.currentSnapshot().deleteManifests(table.io());
    FileIO io = spy(table.io());
    Table readerTable = mock(Table.class);
    when(readerTable.io()).thenReturn(io);
    when(readerTable.specs()).thenReturn(table.specs());
    TableLoader loader = mock(TableLoader.class);
    when(loader.loadTable()).thenReturn(readerTable);
    try (var harness =
        new OneInputStreamOperatorTestHarness<>(
            new Reader(DUMMY_TABLE_NAME, DUMMY_TASK_NAME, 0, loader))) {
      harness.open();
      for (var manifest : manifests) {
        harness.processElement(new Work(manifest, EPOCH), EPOCH);
      }
      harness.processElement(new Work(manifests.get(0), EPOCH + 1), EPOCH + 1);
      assertThat(harness.extractOutputValues()).isNotEmpty();
      assertThat(harness.getSideOutput(RemoveDanglingDeletes.ERRORS)).isNullOrEmpty();
      verify(loader).loadTable();
      verify(readerTable).io();
      verify(readerTable, times(2)).refresh();
      verify(io, never()).close();
    }
    verify(io).close();
    verify(loader).close();
  }

  @Test
  void idleReaderClosesLoaderWithoutLoadingTable() throws Exception {
    TableLoader loader = mock(TableLoader.class);
    try (var harness =
        new OneInputStreamOperatorTestHarness<>(
            new Reader(DUMMY_TABLE_NAME, DUMMY_TASK_NAME, 0, loader))) {
      harness.open();
      assertThat(harness.extractOutputValues()).isEmpty();
    }
    verify(loader).open();
    verify(loader, never()).loadTable();
    verify(loader).close();
  }

  @Test
  void referenceScanUsesPinnedSnapshotAndDeduplicatesReferences() throws Exception {
    Table table = createTable();
    insert(table, 1, "a");
    insert(table, 1, "a");
    DeleteFile needed = equalityDelete(table, 1);
    equalityDelete(table, 99);
    long snapshotId = table.currentSnapshot().snapshotId();
    List<DataFile> data = Lists.newArrayList();
    Set<Tuple3<String, Long, Long>> expected = Sets.newHashSet();
    try (CloseableIterable<FileScanTask> tasks =
        table.newScan().useSnapshot(snapshotId).planFiles()) {
      for (FileScanTask task : tasks) {
        data.add(task.file().copy());
        task.deletes().forEach(file -> expected.add(RemoveDanglingDeletes.key(file)));
      }
    }
    assertThat(data).hasSize(2);
    assertThat(expected).containsExactly(RemoveDanglingDeletes.key(needed));
    var removal = table.newDelete();
    data.forEach(removal::deleteFile);
    removal.commit();
    TableLoader loader = spy(tableLoader());
    try (var harness = new OneInputStreamOperatorTestHarness<>(new ReferenceScanner(loader))) {
      harness.open();
      harness.processElement(new Plan(success(), snapshotId), EPOCH);
      assertThat(harness.extractOutputValues()).containsExactlyElementsOf(expected);
      assertNoCleanupState(harness.snapshot(1L, EPOCH));
      harness.getOutput().clear();
      harness.processElement(
          new Plan(
              new TaskResult(0, EPOCH + 1, true, Lists.newArrayList()),
              table.currentSnapshot().snapshotId()),
          EPOCH + 1);
      assertThat(harness.extractOutputValues()).isEmpty();
      assertThat(harness.getSideOutput(RemoveDanglingDeletes.ERRORS)).isNullOrEmpty();
      verify(loader).loadTable();
    }
    verify(loader).close();
  }

  @Test
  void referenceScanFailureBlocksCleanupAndClosesResources() throws Exception {
    FileIO io = mock(FileIO.class);
    Table table = mock(Table.class);
    when(table.io()).thenReturn(io);
    when(table.newScan()).thenThrow(new RuntimeException("reference scan failed"));
    TableLoader loader = mock(TableLoader.class);
    when(loader.loadTable()).thenReturn(table);
    try (var harness = new OneInputStreamOperatorTestHarness<>(new ReferenceScanner(loader))) {
      harness.open();
      harness.processElement(new Plan(success(), 1L), EPOCH);
      assertThat(harness.extractOutputValues()).isEmpty();
      assertThat(harness.getSideOutput(RemoveDanglingDeletes.ERRORS))
          .singleElement()
          .satisfies(error -> assertThat(error.getValue()).hasMessage("reference scan failed"));
      verify(io, never()).close();
    }
    verify(io).close();
    verify(loader).close();
  }

  @Test
  void watermarkBeforeTheCycleDoesNotCommitItsCandidates() throws Exception {
    Table table = createTable();
    DeleteFile file = danglingDelete(table);
    long snapshot = table.currentSnapshot().snapshotId();
    try (var harness = committer()) {
      harness.open();
      harness.processElement2(new Plan(success(), snapshot), EPOCH);
      harness.processElement1(new Candidate(file, null), EPOCH);
      harness.processWatermark1(new Watermark(EPOCH - 1));
      harness.processWatermark2(new Watermark(EPOCH - 1));
      assertThat(harness.extractOutputValues()).isEmpty();
      table.refresh();
      assertThat(table.currentSnapshot().snapshotId()).isEqualTo(snapshot);
      harness.getOutput().clear();
      harness.processWatermark1(new Watermark(EPOCH));
      harness.processWatermark2(new Watermark(EPOCH));
      assertResult(harness, true);
    }
  }

  @ParameterizedTest
  @CsvSource({"false,false", "false,true", "true,false", "true,true"})
  void commitWaitsForAllInputsAndSkipsWorkerErrors(boolean rewriteFailure, boolean workerFailure)
      throws Exception {
    Table table = createTable();
    DeleteFile file = danglingDelete(table);
    long snapshot = table.currentSnapshot().snapshotId();
    try (var harness = committer()) {
      harness.open();
      harness.processElement2(new Plan(rewriteResult(rewriteFailure), snapshot), EPOCH);
      harness.processWatermark2(new Watermark(EPOCH));
      harness.processElement1(new Candidate(file, null), EPOCH);
      if (workerFailure) {
        harness.processElement1(Candidate.failure(new RuntimeException("worker failed")), EPOCH);
      }
      table.refresh();
      assertThat(table.currentSnapshot().snapshotId()).isEqualTo(snapshot);
      assertThat(harness.extractOutputValues()).isEmpty();
      harness.processWatermark1(new Watermark(EPOCH));
      assertResult(harness, !rewriteFailure && !workerFailure);
      List<String> expectedErrors = Lists.newArrayList();
      if (rewriteFailure) {
        expectedErrors.add("rewrite failed");
      }
      if (workerFailure) {
        expectedErrors.add("worker failed");
      }
      assertThat(harness.extractOutputValues().get(0).exceptions())
          .extracting(Throwable::getMessage)
          .containsExactlyElementsOf(expectedErrors);
    }
    table.refresh();
    if (workerFailure) {
      assertThat(table.currentSnapshot().snapshotId()).isEqualTo(snapshot);
    } else {
      assertThat(table.currentSnapshot().snapshotId()).isNotEqualTo(snapshot);
    }
    assertThat(table.io().newInputFile(file.location()).exists()).isTrue();
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void changedSnapshotRejectsPreviouslyDiscoveredCandidates(boolean rewriteFailure)
      throws Exception {
    Table table = createTable();
    DeleteFile file = danglingDelete(table);
    long plannedSnapshot = table.currentSnapshot().snapshotId();
    insert(table, 1, "a");
    long updatedSnapshot = table.currentSnapshot().snapshotId();
    try (var harness = committer()) {
      harness.open();
      harness.processElement2(new Plan(rewriteResult(rewriteFailure), plannedSnapshot), EPOCH);
      harness.processElement1(new Candidate(file, null), EPOCH);
      harness.processWatermark1(new Watermark(EPOCH));
      harness.processWatermark2(new Watermark(EPOCH));
      assertResult(harness, false);
      List<Exception> errors = harness.extractOutputValues().get(0).exceptions();
      assertThat(errors).hasSize(rewriteFailure ? 2 : 1);
      if (rewriteFailure) {
        assertThat(errors.get(0)).hasMessage("rewrite failed");
      }
      assertThat(errors.get(errors.size() - 1))
          .hasMessage(
              "Cannot remove dangling deletes: snapshot for branch %s changed from %s to %s",
              SnapshotRef.MAIN_BRANCH, plannedSnapshot, updatedSnapshot);
    }
    table.refresh();
    assertThat(table.currentSnapshot().snapshotId()).isEqualTo(updatedSnapshot);
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void unfinishedCommitIsDiscardedAndNextCycleReplans(boolean rewriteFailure) throws Exception {
    Table table = createTable();
    DeleteFile file = danglingDelete(table);
    long snapshot = table.currentSnapshot().snapshotId();
    OperatorSubtaskState checkpoint;
    try (var harness = committer()) {
      harness.open();
      harness.processElement2(new Plan(rewriteResult(rewriteFailure), snapshot), EPOCH);
      harness.processElement1(new Candidate(file, null), EPOCH);
      checkpoint = harness.snapshot(1L, EPOCH);
      assertNoCleanupState(checkpoint);
    }
    try (var restored = committer()) {
      restored.initializeState(checkpoint);
      restored.open();
      restored.processWatermark1(new Watermark(EPOCH));
      restored.processWatermark2(new Watermark(EPOCH));
      assertThat(restored.extractOutputValues()).isEmpty();
      table.refresh();
      assertThat(table.currentSnapshot().snapshotId()).isEqualTo(snapshot);
      restored.getOutput().clear();
      TaskResult original = rewriteResult(rewriteFailure);
      TaskResult next = new TaskResult(0, EPOCH + 1, original.success(), original.exceptions());
      restored.processElement2(new Plan(next, snapshot), EPOCH + 1);
      restored.processElement1(new Candidate(file, null), EPOCH + 1);
      restored.processWatermark1(new Watermark(EPOCH + 1));
      restored.processWatermark2(new Watermark(EPOCH + 1));
      assertThat(restored.extractOutputValues())
          .singleElement()
          .satisfies(
              result -> {
                assertThat(result.success()).isEqualTo(!rewriteFailure);
                assertThat(result.startEpoch()).isEqualTo(EPOCH + 1);
                assertThat(result.exceptions())
                    .extracting(Throwable::getMessage)
                    .containsExactlyElementsOf(
                        rewriteFailure ? List.of("rewrite failed") : List.of());
              });
    }
    table.refresh();
    long committedSnapshot = table.currentSnapshot().snapshotId();
    assertThat(committedSnapshot).isNotEqualTo(snapshot);
    try (var replay = committer()) {
      replay.initializeState(checkpoint);
      replay.open();
      replay.processWatermark1(new Watermark(EPOCH));
      replay.processWatermark2(new Watermark(EPOCH));
      assertThat(replay.extractOutputValues()).isEmpty();
    }
    table.refresh();
    assertThat(table.currentSnapshot().snapshotId()).isEqualTo(committedSnapshot);
  }

  @ParameterizedTest
  @ValueSource(ints = {1, 100_000})
  void pendingCandidatesDoNotIncreaseCheckpointState(int fileCount) throws Exception {
    try (var harness = committer()) {
      harness.open();
      for (int i = 0; i < fileCount; i++) {
        harness.processElement1(new Candidate(delete("pending-" + i + ".parquet"), null), EPOCH);
      }
      assertNoCleanupState(harness.snapshot(1L, EPOCH));
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void savedNetworkFragmentsAreRejected(boolean inputChannel) throws Exception {
    ByteStreamStateHandle bytes = new ByteStreamStateHandle("old-channel", new byte[] {1});
    OperatorSubtaskState.Builder checkpoint = OperatorSubtaskState.builder();
    if (inputChannel) {
      checkpoint.setInputChannelState(
          StateObjectCollection.singleton(
              new InputChannelStateHandle(new InputChannelInfo(0, 0), bytes, List.of(0L))));
    } else {
      checkpoint.setResultSubpartitionState(
          StateObjectCollection.singleton(
              new ResultSubpartitionStateHandle(
                  new ResultSubpartitionInfo(0, 0), bytes, List.of(0L))));
    }
    try (var restored = committer()) {
      assertThatThrownBy(() -> restored.initializeState(checkpoint.build()))
          .isInstanceOf(IllegalStateException.class)
          .hasMessageContaining("aligned checkpoint or savepoint");
    }
  }

  @Test
  void earlierManagedBuffersAreDiscardedAndNotCheckpointedAgain() throws Exception {
    OperatorSubtaskState checkpoint;
    try (var earlier = new OneInputStreamOperatorTestHarness<>(new EarlierCommitBuffer())) {
      earlier.open();
      earlier.processElement(delete("earlier.parquet"), EPOCH);
      checkpoint = earlier.snapshot(1L, EPOCH);
      assertThat(checkpoint.getManagedOperatorState()).isNotEmpty();
    }
    try (var restored = committer()) {
      restored.initializeState(checkpoint);
      restored.open();
      restored.processWatermark1(new Watermark(EPOCH));
      restored.processWatermark2(new Watermark(EPOCH));
      assertThat(restored.extractOutputValues()).isEmpty();
      assertNoCleanupState(restored.snapshot(2L, EPOCH));
    }
  }

  private static class EarlierCommitBuffer extends AbstractStreamOperator<Candidate>
      implements OneInputStreamOperator<DeleteFile, Candidate> {
    private transient ListState<DeleteFile> deletes;

    @Override
    public void initializeState(StateInitializationContext context) throws Exception {
      super.initializeState(context);
      deletes =
          context
              .getOperatorStateStore()
              .getListState(
                  new ListStateDescriptor<>(
                      "cleanup-commit-deletes", TypeInformation.of(DeleteFile.class)));
    }

    @Override
    public void processElement(StreamRecord<DeleteFile> record) throws Exception {
      deletes.add(record.getValue());
    }
  }

  private static void assertNoCleanupState(OperatorSubtaskState checkpoint) {
    assertThat(checkpoint.getManagedKeyedState()).isEmpty();
    assertThat(checkpoint.getRawKeyedState()).isEmpty();
    assertThat(checkpoint.getManagedOperatorState()).isEmpty();
    assertThat(checkpoint.getRawOperatorState()).isEmpty();
    assertThat(checkpoint.getStateSize()).isZero();
  }

  private static TaskResult success() {
    return new TaskResult(0, EPOCH, true, Lists.newArrayList());
  }

  private static TaskResult rewriteResult(boolean failed) {
    return failed
        ? new TaskResult(
            0, EPOCH, false, Lists.newArrayList(new RuntimeException("rewrite failed")))
        : success();
  }

  private static DeleteFile delete(String path) {
    return FileMetadata.deleteFileBuilder(PartitionSpec.unpartitioned())
        .ofEqualityDeletes(1)
        .withPath(path)
        .withFileSizeInBytes(10)
        .withRecordCount(1)
        .build();
  }

  private static DeleteFile vector(String path, long offset) {
    return FileMetadata.deleteFileBuilder(PartitionSpec.unpartitioned())
        .ofPositionDeletes()
        .withPath(path)
        .withFormat(FileFormat.PUFFIN)
        .withFileSizeInBytes(100)
        .withRecordCount(1)
        .withReferencedDataFile("data")
        .withContentOffset(offset)
        .withContentSizeInBytes(10)
        .build();
  }

  private DeleteFile danglingDelete(Table table) throws Exception {
    return equalityDelete(table, 9);
  }

  private DeleteFile equalityDelete(Table table, int id) throws Exception {
    DeleteFile file =
        FileHelpers.writeDeleteFile(
            table,
            table
                .io()
                .newOutputFile(table.location() + "/delete-" + UUID.randomUUID() + ".parquet"),
            List.of(createRecord(id, "a")),
            table.schema());
    table.newRowDelta().addDeletes(file).commit();
    for (var manifest : table.currentSnapshot().deleteManifests(table.io())) {
      try (ManifestReader<DeleteFile> reader =
          ManifestFiles.readDeleteManifest(manifest, table.io(), table.specs())) {
        for (DeleteFile entry : reader) {
          if (entry.location().equals(file.location())) {
            return entry.copy();
          }
        }
      }
    }
    throw new IllegalStateException("Created delete was not found: " + file.location());
  }

  private static KeyedTwoInputStreamOperatorTestHarness<
          Tuple3<String, Long, Long>, DeleteFile, Tuple3<String, Long, Long>, Candidate>
      join() throws Exception {
    return new KeyedTwoInputStreamOperatorTestHarness<>(
        new AntiJoin(), RemoveDanglingDeletes::key, key -> key, DELETE_KEY, 1, 1, 0);
  }

  private TwoInputStreamOperatorTestHarness<Candidate, Plan, TaskResult> committer()
      throws Exception {
    return new TwoInputStreamOperatorTestHarness<>(
        new Committer(DUMMY_TABLE_NAME, DUMMY_TASK_NAME, tableLoader(), SnapshotRef.MAIN_BRANCH));
  }

  private static void assertResult(
      TwoInputStreamOperatorTestHarness<Candidate, Plan, TaskResult> harness, boolean success) {
    assertThat(harness.extractOutputValues())
        .singleElement()
        .satisfies(
            result -> {
              assertThat(result.success()).isEqualTo(success);
              assertThat(result.startEpoch()).isEqualTo(EPOCH);
              assertThat(result.taskIndex()).isZero();
            });
    assertThat(harness.getOutput().peek()).isInstanceOf(StreamRecord.class);
    assertThat(harness.getOutput()).hasSize(2);
  }
}
