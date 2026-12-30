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
import static org.assertj.core.api.Assertions.tuple;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.state.OperatorStateStore;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.runtime.checkpoint.OperatorSubtaskState;
import org.apache.flink.runtime.checkpoint.StateObjectCollection;
import org.apache.flink.runtime.state.OperatorStateHandle;
import org.apache.flink.runtime.state.OperatorStreamStateHandle;
import org.apache.flink.runtime.state.StateInitializationContext;
import org.apache.flink.streaming.api.operators.AbstractStreamOperator;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.util.OneInputStreamOperatorTestHarness;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.Files;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.ManifestFiles;
import org.apache.iceberg.ManifestReader;
import org.apache.iceberg.PartitionData;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.RewriteFiles;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SnapshotRef;
import org.apache.iceberg.SnapshotSummary;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadataParser;
import org.apache.iceberg.TestHelpers;
import org.apache.iceberg.data.FileHelpers;
import org.apache.iceberg.data.GenericAppenderHelper;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.deletes.PositionDelete;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.flink.maintenance.api.Trigger;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.relocated.com.google.common.collect.Sets;
import org.apache.iceberg.util.JsonUtil;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class TestEqualityConvertPlanner extends OperatorTestBase {

  private static final String STAGING_BRANCH = "__flink_staging_test";
  private static final long IDLE_TIMEOUT_MS = 1000L;

  @TempDir private Path tempDir;

  @Test
  void bootstrapsIndexFromBuilderEqualityFieldIds() throws Exception {
    Table table = createTableWithDelete(3);
    insert(table, 1, "a");
    insert(table, 2, "b");

    // Staging branch exists but contains no eq-delete files yet. The planner still populates the
    // worker index from main using the builder-configured equality field set so the index is ready
    // when the first delete arrives.
    table.manageSnapshots().createBranch(STAGING_BRANCH).commit();
    table.refresh();

    try (OneInputStreamOperatorTestHarness<Trigger, ReadCommand> harness =
        createHarness(STAGING_BRANCH, Lists.newArrayList(1, 2))) {
      harness.open();
      sendTrigger(harness);

      List<ReadCommand> commands = harness.extractOutputValues();
      assertThat(countDataFileTasks(commands)).isEqualTo(2);
      assertThat(countEqDeleteTasks(commands)).isZero();

      assertThat(harness.getSideOutput(EqualityConvertPlanner.METADATA_STREAM)).hasSize(2);
    }
  }

  @Test
  void failsWhenStagingEqDeleteFieldIdsMismatchBuilder() throws Exception {
    Table table = createTableWithDelete(3);
    insert(table, 1, "a");

    table.manageSnapshots().createBranch(STAGING_BRANCH).commit();
    table.refresh();

    // Builder configured for [1, 2], but writer produces an eq delete with [1] only.
    DeleteFile mismatched = writeIdOnlyEqualityDelete(table, 1);
    table.newRowDelta().addDeletes(mismatched).toBranch(STAGING_BRANCH).commit();
    table.refresh();

    try (OneInputStreamOperatorTestHarness<Trigger, ReadCommand> harness =
        createHarness(STAGING_BRANCH, Lists.newArrayList(1, 2))) {
      harness.open();
      sendTrigger(harness);

      assertThat(harness.getSideOutput(TaskResultAggregator.ERROR_STREAM)).hasSize(1);
    }
  }

  @Test
  void failsWhenStagingEqDeleteSpecPartitionsByNonEqualityColumn() throws Exception {
    Table table = createPartitionedTableWithDelete(3);
    insertPartitioned(table, 1, "a");

    table.manageSnapshots().createBranch(STAGING_BRANCH).commit();
    table.refresh();

    DeleteFile eqDelete = writeIdOnlyPartitionedEqualityDelete(table, 1, "a");
    table.newRowDelta().addDeletes(eqDelete).toBranch(STAGING_BRANCH).commit();
    table.refresh();

    try (OneInputStreamOperatorTestHarness<Trigger, ReadCommand> harness =
        createHarness(STAGING_BRANCH, Lists.newArrayList(1))) {
      harness.open();
      sendTrigger(harness);

      List<StreamRecord<Exception>> errOutput =
          Lists.newArrayList(harness.getSideOutput(TaskResultAggregator.ERROR_STREAM));

      assertThat(errOutput).hasSize(1);
      assertThat(errOutput.get(0).getValue())
          .isInstanceOf(IllegalStateException.class)
          .hasMessageContaining("Partition columns must be a subset of the equality fields.");
    }
  }

  @Test
  void doesNotDuplicateNewDataFilesWhenStagingEqualsTarget() throws Exception {
    // When stagingBranch == targetBranch, the writer commits new data files directly to main.
    // Bootstrap scans the main snapshot (which already includes those files) and indexes them.
    // The planner must NOT also emit the staging-data phase for the same files — that would
    // duplicate ADD_DATA_ROW commands for the same (PK, file, position) in the worker's index.
    Table table = createTableWithDelete(3);
    insert(table, 1, "a");
    insert(table, 2, "b");

    // Writer commits (new-data id=3) + (eq-delete id=1) in one RowDelta directly to main.
    DataFile newDataFile = writeDataFile(table, createRecord(3, "c"));
    DeleteFile eqDelete = writeEqualityDelete(table, 1, "a");
    table.newRowDelta().addRows(newDataFile).addDeletes(eqDelete).commit();
    table.refresh();

    try (OneInputStreamOperatorTestHarness<Trigger, ReadCommand> harness =
        createHarness(SnapshotRef.MAIN_BRANCH)) {
      harness.open();
      sendTrigger(harness);

      List<ReadCommand> commands = harness.extractOutputValues();

      // Bootstrap from main emits one data-file command per file (id=1, id=2, id=3) = 3.
      // Without the same-branch guard, emitSnapshotDataPhase would also emit newDataFile → 4.
      assertThat(countDataFileTasks(commands)).isEqualTo(3);
      assertThat(countEqDeleteTasks(commands)).isEqualTo(1);

      long newDataFileCount =
          commands.stream()
              .filter(c -> c.task() instanceof FileScanTask)
              .filter(c -> c.task().file().location().equals(newDataFile.location()))
              .count();
      assertThat(newDataFileCount).isEqualTo(1);
    }
  }

  @Test
  void emitsReadCommandsForEqualityDeletes() throws Exception {
    Table table = createTableWithDelete(3);
    insert(table, 1, "a");
    insert(table, 2, "b");
    insert(table, 3, "c");

    table.manageSnapshots().createBranch(STAGING_BRANCH).commit();
    table.refresh();

    DeleteFile eqDelete = writeEqualityDelete(table, 2, "b");
    table.newRowDelta().addDeletes(eqDelete).toBranch(STAGING_BRANCH).commit();
    table.refresh();

    try (OneInputStreamOperatorTestHarness<Trigger, ReadCommand> harness =
        createHarness(STAGING_BRANCH)) {
      harness.open();
      sendTrigger(harness);

      List<ReadCommand> commands = harness.extractOutputValues();
      // 3 DATA_FILE (from main) + 1 EQ_DELETE_FILE
      assertThat(countDataFileTasks(commands)).isEqualTo(3);
      assertThat(countEqDeleteTasks(commands)).isEqualTo(1);
      assertThat(planner(harness).processedStagingSnapshotNum()).isEqualTo(1);
      assertThat(planner(harness).processedEqDeleteFileNum()).isEqualTo(1);

      List<StreamRecord<EqualityConvertPlan>> metadata =
          Lists.newArrayList(harness.getSideOutput(EqualityConvertPlanner.METADATA_STREAM));
      assertThat(metadata).hasSize(2);
      assertThat(metadata.get(0).getValue().doneTimestamp()).isEqualTo(Long.MAX_VALUE);
      assertThat(metadata.get(1).getValue().dataFiles()).isEmpty();
    }
  }

  @Test
  void emitsDataFileFromInsertOnlyStagingSnapshot() throws Exception {
    Table table = createTableWithDelete(3);
    insert(table, 1, "a");

    table.manageSnapshots().createBranch(STAGING_BRANCH).commit();
    table.refresh();

    // S1: eq delete targeting main data
    DeleteFile eqDelete = writeEqualityDelete(table, 1, "a");
    table.newRowDelta().addDeletes(eqDelete).toBranch(STAGING_BRANCH).commit();
    table.refresh();
    long s1SnapshotId = table.snapshot(STAGING_BRANCH).snapshotId();

    // S2: insert-only (no eq deletes), but its data must still be indexed for the configured
    // equality fields
    DataFile insertS2 = writeDataFile(table, createRecord(2, "b"));
    table.newAppend().appendFile(insertS2).toBranch(STAGING_BRANCH).commit();
    table.refresh();

    try (OneInputStreamOperatorTestHarness<Trigger, ReadCommand> harness =
        createHarness(STAGING_BRANCH)) {
      harness.open();

      // Trigger 1: processes S1 (eq delete)
      sendTrigger(harness);
      int afterFirst = harness.extractOutputValues().size();
      assertThat(countEqDeleteTasks(harness.extractOutputValues())).isEqualTo(1);

      // Record S1's conversion on main, so the planner walks past S1 before processing S2.
      simulateConvertCommit(table, s1SnapshotId);

      // Trigger 2: processes S2 (insert-only). Must emit its data file so the configured equality
      // fields stay indexed.
      sendTrigger(harness);
      List<ReadCommand> allCommands = harness.extractOutputValues();
      List<ReadCommand> trigger2Commands = allCommands.subList(afterFirst, allCommands.size());

      Set<String> dataFilePaths =
          trigger2Commands.stream()
              .filter(c -> c.task() instanceof FileScanTask)
              .map(TestEqualityConvertPlanner::filePath)
              .collect(Collectors.toSet());

      assertThat(dataFilePaths).contains(insertS2.location());
    }
  }

  @Test
  void includesNewDataFilesFromStaging() throws Exception {
    Table table = createTableWithDelete(3);
    insert(table, 1, "a");

    table.manageSnapshots().createBranch(STAGING_BRANCH).commit();
    table.refresh();

    DataFile newDataFile = writeDataFile(table, createRecord(2, "b"));
    DeleteFile eqDelete = writeEqualityDelete(table, 1, "a");
    table.newRowDelta().addRows(newDataFile).addDeletes(eqDelete).toBranch(STAGING_BRANCH).commit();
    table.refresh();

    try (OneInputStreamOperatorTestHarness<Trigger, ReadCommand> harness =
        createHarness(STAGING_BRANCH)) {
      harness.open();
      sendTrigger(harness);

      List<ReadCommand> commands = harness.extractOutputValues();
      // 1 main data file + 1 eq delete + 1 staging data file
      assertThat(countDataFileTasks(commands)).isEqualTo(2);
      assertThat(countEqDeleteTasks(commands)).isEqualTo(1);

      List<StreamRecord<EqualityConvertPlan>> metadata =
          Lists.newArrayList(harness.getSideOutput(EqualityConvertPlanner.METADATA_STREAM));
      assertThat(metadata).hasSize(2);
      assertThat(metadata.get(0).getValue().doneTimestamp()).isEqualTo(Long.MAX_VALUE);
      assertThat(metadata.get(1).getValue().dataFiles()).hasSize(1);
    }
  }

  @Test
  void attachesWriterDVToItsStagingDataFile() throws Exception {
    Table table = createTableWithDelete(3);
    table.manageSnapshots().createBranch(STAGING_BRANCH).commit();
    table.refresh();

    // The writer upserts id=1 twice within one checkpoint and deletes the first row with a DV.
    DataFile deletedByWriter = writeDataFile(table, createRecord(1, "a"));
    DataFile live = writeDataFile(table, createRecord(1, "a"));
    DeleteFile writerDV = writeStagingDV(table, deletedByWriter.location(), 0L);
    table
        .newRowDelta()
        .addRows(deletedByWriter)
        .addRows(live)
        .addDeletes(writerDV)
        .toBranch(STAGING_BRANCH)
        .commit();
    table.refresh();

    try (OneInputStreamOperatorTestHarness<Trigger, ReadCommand> harness =
        createHarness(STAGING_BRANCH)) {
      harness.open();
      sendTrigger(harness);

      assertThat(harness.extractOutputValues())
          .filteredOn(cmd -> cmd.type() == ReadCommand.Type.STAGING_DATA_FILE)
          .extracting(
              TestEqualityConvertPlanner::filePath, TestEqualityConvertPlanner::deleteFileLocations)
          .containsExactlyInAnyOrder(
              tuple(deletedByWriter.location(), List.of(writerDV.location())),
              tuple(live.location(), List.of()));
    }
  }

  @Test
  void findsIntersectionWhenMainAdvancedAfterStagingFork() throws Exception {
    Table table = createTableWithDelete(3);
    // Pre-fork main: two snapshots.
    insert(table, 1, "a");
    insert(table, 2, "b");

    // Fork staging from current main head.
    table.manageSnapshots().createBranch(STAGING_BRANCH).commit();
    table.refresh();

    // Main advances with two more snapshots after the fork. These are on main's
    // lineage but not on staging's.
    insert(table, 3, "c");
    insert(table, 4, "d");

    // Staging gets one new snapshot containing an equality delete.
    DeleteFile eqDelete = writeEqualityDelete(table, 1, "a");
    table.newRowDelta().addDeletes(eqDelete).toBranch(STAGING_BRANCH).commit();
    table.refresh();

    try (OneInputStreamOperatorTestHarness<Trigger, ReadCommand> harness =
        createHarness(STAGING_BRANCH)) {
      harness.open();
      sendTrigger(harness);

      // Planner identifies the fork point and processes only the staging-only
      // commit (the eq delete), and emits all four current main data files
      // for the index refresh.
      List<ReadCommand> commands = harness.extractOutputValues();
      assertThat(countEqDeleteTasks(commands)).isEqualTo(1);
      assertThat(countDataFileTasks(commands)).isEqualTo(4);
    }
  }

  @Test
  void skipsAlreadyProcessedStagingSnapshot() throws Exception {
    Table table = createTableWithDelete(3);
    insert(table, 1, "a");
    insert(table, 2, "b");

    table.manageSnapshots().createBranch(STAGING_BRANCH).commit();
    table.refresh();

    DeleteFile eqDelete = writeEqualityDelete(table, 1, "a");
    table.newRowDelta().addDeletes(eqDelete).toBranch(STAGING_BRANCH).commit();
    table.refresh();

    long stagingSnapshotId = table.snapshot(STAGING_BRANCH).snapshotId();

    try (OneInputStreamOperatorTestHarness<Trigger, ReadCommand> harness =
        createHarness(STAGING_BRANCH)) {
      harness.open();

      sendTrigger(harness);
      int firstTriggerCount = harness.extractOutputValues().size();
      assertThat(firstTriggerCount).isGreaterThan(0);
      assertThat(planner(harness).skippedNoOpCycles()).isZero();

      // Simulate the committer committing to main with the staging snapshot property
      // (the planner promotes pending only after confirming the commit landed on main).
      simulateConvertCommit(table, stagingSnapshotId);

      sendTrigger(harness);
      assertThat(harness.extractOutputValues()).hasSize(firstTriggerCount);
      assertThat(planner(harness).skippedNoOpCycles()).isEqualTo(1);

      // Each trigger emits a cycle start marker followed by the plan. The bootstrap built
      // generation 1, and the second trigger reused it.
      List<StreamRecord<EqualityConvertPlan>> metadata =
          Lists.newArrayList(harness.getSideOutput(EqualityConvertPlanner.METADATA_STREAM));
      assertThat(metadata.get(1).getValue().indexGeneration()).isEqualTo(1L);
      assertThat(metadata.get(3).getValue().indexGeneration()).isEqualTo(1L);
    }
  }

  @Test
  void noOutputWhenStagingBranchEmpty() throws Exception {
    Table table = createTableWithDelete(3);
    insert(table, 1, "a");

    table.manageSnapshots().createBranch(STAGING_BRANCH).commit();
    table.refresh();

    try (OneInputStreamOperatorTestHarness<Trigger, ReadCommand> harness =
        createHarness(STAGING_BRANCH)) {
      harness.open();
      sendTrigger(harness);

      // Bootstrap from main for the configured field set: 1 main DATA_FILE; no-op metadata still
      // emitted because there's nothing on staging to convert.
      assertThat(countDataFileTasks(harness.extractOutputValues())).isEqualTo(1);
      assertThat(countEqDeleteTasks(harness.extractOutputValues())).isZero();
      assertThat(harness.getSideOutput(EqualityConvertPlanner.METADATA_STREAM)).hasSize(2);
      assertThat(planner(harness).skippedNoOpCycles()).isEqualTo(1);
      assertThat(planner(harness).reindexCount()).isEqualTo(1);
    }
  }

  @Test
  void propagatesStagingOnlyPositionalDeletes() throws Exception {
    Table table = createTableWithDelete(3);
    DataFile mainData = writeDataFile(table, createRecord(1, "a"));
    table.newAppend().appendFile(mainData).commit();
    table.refresh();

    table.manageSnapshots().createBranch(STAGING_BRANCH).commit();
    table.refresh();

    // Staging snapshot has only a DV (no eq deletes, no new data files). Without the
    // planner forwarding stagingDVFiles in this case, the committer would never
    // see the DV and it would be lost.
    DeleteFile stagingDV = writeStagingDV(table, mainData.location(), 0L);
    table.newRowDelta().addDeletes(stagingDV).toBranch(STAGING_BRANCH).commit();
    table.refresh();

    try (OneInputStreamOperatorTestHarness<Trigger, ReadCommand> harness =
        createHarness(STAGING_BRANCH)) {
      harness.open();
      sendTrigger(harness);

      List<ReadCommand> commands = harness.extractOutputValues();
      assertThat(countDataFileTasks(commands)).isEqualTo(1);
      assertThat(countEqDeleteTasks(commands)).isZero();

      List<StreamRecord<EqualityConvertPlan>> metadata =
          Lists.newArrayList(harness.getSideOutput(EqualityConvertPlanner.METADATA_STREAM));
      assertThat(metadata).hasSize(2);
      assertThat(metadata.get(0).getValue().doneTimestamp()).isEqualTo(Long.MAX_VALUE);
      EqualityConvertPlan result = metadata.get(1).getValue();
      assertThat(result.dataFiles()).isEmpty();
      assertThat(result.stagingDVFiles()).hasSize(1);
      assertThat(result.stagingDVFiles().get(0).location()).isEqualTo(stagingDV.location());
    }
  }

  @Test
  void phaseTimestampsAreMonotonicallyIncreasing() throws Exception {
    Table table = createTableWithDelete(3);
    insert(table, 1, "a");

    table.manageSnapshots().createBranch(STAGING_BRANCH).commit();
    table.refresh();

    // Staging: eq delete + new data file (triggers 3 phases: main data, eq delete, staging data)
    DataFile newDataFile = writeDataFile(table, createRecord(2, "b"));
    DeleteFile eqDelete = writeEqualityDelete(table, 1, "a");
    table.newRowDelta().addRows(newDataFile).addDeletes(eqDelete).toBranch(STAGING_BRANCH).commit();
    table.refresh();

    try (OneInputStreamOperatorTestHarness<Trigger, ReadCommand> harness =
        createHarness(STAGING_BRANCH)) {
      harness.open();
      long triggerTs = 100L;
      sendTrigger(harness, triggerTs);

      List<Object> output = Lists.newArrayList(harness.getOutput());
      assertThat(((StreamRecord<ReadCommand>) output.get(1)).getValue().task())
          .isInstanceOf(FileScanTask.class);
      assertThat(output.get(2)).isEqualTo(new Watermark(triggerTs));

      assertThat(((StreamRecord<ReadCommand>) output.get(3)).getValue().task())
          .isInstanceOf(EqualityDeleteFileScanTask.class);
      assertThat(output.get(4)).isEqualTo(new Watermark(triggerTs + 1));

      assertThat(((StreamRecord<ReadCommand>) output.get(5)).getValue().task())
          .isInstanceOf(FileScanTask.class);
      assertThat(output.get(6)).isEqualTo(new Watermark(triggerTs + 2));
    }
  }

  @Test
  void emitsCycleStartWatermarkBeforeFirstCommand() throws Exception {
    Table table = createTableWithDelete(3);
    insert(table, 1, "a");

    table.manageSnapshots().createBranch(STAGING_BRANCH).commit();
    DeleteFile eqDelete = writeEqualityDelete(table, 1, "a");
    table.newRowDelta().addDeletes(eqDelete).toBranch(STAGING_BRANCH).commit();
    table.refresh();

    try (OneInputStreamOperatorTestHarness<Trigger, ReadCommand> harness =
        createHarness(STAGING_BRANCH)) {
      harness.open();
      long triggerTs = 100L;
      sendTrigger(harness, triggerTs);

      assertThat(harness.getSideOutput(EqualityConvertPlanner.METADATA_STREAM).peek().getValue())
          .isEqualTo(EqualityConvertPlan.cycleStart(triggerTs));
      // Every record of the cycle has a higher timestamp, so the watermark only completes the
      // earlier cycles.
      List<Object> output = Lists.newArrayList(harness.getOutput());
      assertThat(output.get(0)).isEqualTo(new Watermark(triggerTs - 1));
      assertThat(((StreamRecord<?>) output.get(1)).getTimestamp()).isEqualTo(triggerTs);
    }
  }

  @Test
  void phaseTimestampsStayAboveForwardedWatermark() throws Exception {
    Table table = createTableWithDelete(3);
    insert(table, 1, "a");

    table.manageSnapshots().createBranch(STAGING_BRANCH).commit();
    DeleteFile eqDelete = writeEqualityDelete(table, 1, "a");
    table.newRowDelta().addDeletes(eqDelete).toBranch(STAGING_BRANCH).commit();
    table.refresh();

    try (OneInputStreamOperatorTestHarness<Trigger, ReadCommand> harness =
        createHarness(STAGING_BRANCH)) {
      harness.open();
      // The watermark of another task's trigger, followed by a trigger whose timestamp is lower, as
      // after a clock adjustment.
      long forwardedWatermark = 200L;
      harness.processWatermark(forwardedWatermark);
      sendTrigger(harness, 100L);

      assertThat(harness.getOutput())
          .filteredOn(StreamRecord.class::isInstance)
          .extracting(record -> ((StreamRecord<?>) record).getTimestamp())
          .isNotEmpty()
          .allSatisfy(timestamp -> assertThat(timestamp).isGreaterThan(forwardedWatermark));
    }
  }

  @Test
  void phaseTimestampsStayMonotonicAcrossRestore() throws Exception {
    createTableWithDelete(3);

    OperatorSubtaskState state;
    long lastWatermarkBeforeSnapshot;
    try (OneInputStreamOperatorTestHarness<Trigger, ReadCommand> harness =
        createHarness(STAGING_BRANCH)) {
      harness.open();
      sendTrigger(harness, 100L);
      sendTrigger(harness, 100L);
      lastWatermarkBeforeSnapshot =
          watermarks(harness).stream().mapToLong(Watermark::getTimestamp).max().getAsLong();
      state = harness.snapshot(1, System.currentTimeMillis());
    }

    try (OneInputStreamOperatorTestHarness<Trigger, ReadCommand> harness =
        createHarness(STAGING_BRANCH)) {
      harness.initializeState(state);
      harness.open();

      // A trigger timestamp below the restored phase timestamps, as after a clock adjustment.
      sendTrigger(harness, 50L);

      assertThat(watermarks(harness))
          .isNotEmpty()
          .allSatisfy(
              watermark ->
                  assertThat(watermark.getTimestamp()).isGreaterThan(lastWatermarkBeforeSnapshot));
    }
  }

  @Test
  void routesExceptionToErrorStream() throws Exception {
    createTableWithDelete(3);

    try (OneInputStreamOperatorTestHarness<Trigger, ReadCommand> harness =
        createHarness(STAGING_BRANCH)) {
      harness.open();

      dropTable();

      assertThat(harness.getSideOutput(TaskResultAggregator.ERROR_STREAM)).isNull();
      sendTrigger(harness);
      assertThat(harness.getSideOutput(TaskResultAggregator.ERROR_STREAM)).hasSize(1);
    }
  }

  @Test
  void failsOnRemovedDataFilesOnStagingBranch() throws Exception {
    Table table = createTableWithDelete(3);
    insert(table, 1, "a");
    insert(table, 2, "b");

    table.manageSnapshots().createBranch(STAGING_BRANCH).commit();
    table.refresh();

    Set<DataFile> oldDataFiles = Sets.newHashSet();
    for (ManifestFile manifest : table.currentSnapshot().dataManifests(table.io())) {
      try (ManifestReader<DataFile> reader =
          ManifestFiles.read(manifest, table.io(), table.specs())) {
        for (DataFile df : reader) {
          oldDataFiles.add(df.copy());
        }
      }
    }

    assertThat(oldDataFiles).hasSize(2);

    // Rewrite on the staging branch (not main). Equality delete conversion does not support
    // rewrites on staging; the planner must fail the cycle instead of silently dropping the
    // removed files.
    DataFile compactedFile =
        new GenericAppenderHelper(table, FileFormat.PARQUET, tempDir)
            .writeFile(Lists.newArrayList(createRecord(1, "a"), createRecord(2, "b")));
    RewriteFiles rewrite = table.newRewrite();
    for (DataFile old : oldDataFiles) {
      rewrite.deleteFile(old);
    }

    rewrite.addFile(compactedFile);
    rewrite.toBranch(STAGING_BRANCH).commit();
    table.refresh();

    try (OneInputStreamOperatorTestHarness<Trigger, ReadCommand> harness =
        createHarness(STAGING_BRANCH)) {
      harness.open();
      sendTrigger(harness);

      assertThat(harness.getSideOutput(TaskResultAggregator.ERROR_STREAM)).hasSize(1);
      // Bootstrap runs before processCycle's failure, so the main data commands are already on
      // the wire. Only the cycle itself fails.
      assertThat(countDataFileTasks(harness.extractOutputValues())).isEqualTo(2);
      assertThat(countEqDeleteTasks(harness.extractOutputValues())).isZero();
    }
  }

  @Test
  void incrementallyReindexesAfterCompaction() throws Exception {
    Table table = createTableWithDelete(3);
    insert(table, 1, "a");
    insert(table, 2, "b");

    Set<DataFile> oldDataFiles = Sets.newHashSet();
    for (ManifestFile manifest : table.currentSnapshot().dataManifests(table.io())) {
      try (ManifestReader<DataFile> reader =
          ManifestFiles.read(manifest, table.io(), table.specs())) {
        for (DataFile df : reader) {
          oldDataFiles.add(df.copy());
        }
      }
    }

    assertThat(oldDataFiles).hasSize(2);

    // The compaction leaves these files alone, so its delta stays below a rebuild of main.
    insert(table, 3, "c");
    insert(table, 4, "d");

    table.manageSnapshots().createBranch(STAGING_BRANCH).commit();
    table.refresh();

    DeleteFile eqDelete1 = writeEqualityDelete(table, 1, "a");
    table.newRowDelta().addDeletes(eqDelete1).toBranch(STAGING_BRANCH).commit();
    table.refresh();

    try (OneInputStreamOperatorTestHarness<Trigger, ReadCommand> harness =
        createHarness(STAGING_BRANCH)) {
      harness.open();

      sendTrigger(harness);
      int firstTriggerCount = harness.extractOutputValues().size();
      // 4 DATA_FILE (main) + 1 EQ_DELETE_FILE
      assertThat(firstTriggerCount).isEqualTo(5);
      simulateConvertCommit(table, table.snapshot(STAGING_BRANCH).snapshotId());

      // Compact the two inserted data files on main into one.
      DataFile compactedFile =
          new GenericAppenderHelper(table, FileFormat.PARQUET, tempDir)
              .writeFile(Lists.newArrayList(createRecord(1, "a"), createRecord(2, "b")));
      RewriteFiles rewrite = table.newRewrite();
      for (DataFile old : oldDataFiles) {
        rewrite.deleteFile(old);
      }

      rewrite.addFile(compactedFile);
      rewrite.commit();
      table.refresh();

      DeleteFile eqDelete2 = writeEqualityDelete(table, 2, "b");
      table.newRowDelta().addDeletes(eqDelete2).toBranch(STAGING_BRANCH).commit();
      table.refresh();

      sendTrigger(harness);
      List<ReadCommand> allCommands = harness.extractOutputValues();
      List<ReadCommand> trigger2Commands =
          allCommands.subList(firstTriggerCount, allCommands.size());

      // The compaction's delta, not a scan of main.
      Set<String> added =
          trigger2Commands.stream()
              .filter(c -> c.type() == ReadCommand.Type.DATA_FILE)
              .map(TestEqualityConvertPlanner::filePath)
              .collect(Collectors.toSet());
      Set<String> removed =
          trigger2Commands.stream()
              .filter(c -> c.type() == ReadCommand.Type.REMOVED_DATA_FILE)
              .map(TestEqualityConvertPlanner::filePath)
              .collect(Collectors.toSet());
      assertThat(added).containsExactly(compactedFile.location());
      assertThat(removed)
          .isEqualTo(oldDataFiles.stream().map(DataFile::location).collect(Collectors.toSet()));
      assertThat(countDataFileTasks(trigger2Commands)).isEqualTo(3);
      assertThat(countEqDeleteTasks(trigger2Commands)).isEqualTo(1);
      // The first build broadcasts the only CLEAR_INDEX, the delta none.
      assertThat(harness.getSideOutput(EqualityConvertPlanner.CLEAR_BROADCAST_STREAM)).hasSize(1);
      assertThat(planner(harness).reindexCount()).isEqualTo(1);
      assertThat(planner(harness).incrementalReindexCount()).isEqualTo(1);
    }
  }

  @Test
  void rebuildsIndexWhenDeltaReadsMoreRowsThanRebuild() throws Exception {
    Table table = createTableWithDelete(3);
    insert(table, 1, "a");
    DataFile first = table.currentSnapshot().addedDataFiles(table.io()).iterator().next();
    insert(table, 2, "b");
    DataFile second = table.currentSnapshot().addedDataFiles(table.io()).iterator().next();

    table.manageSnapshots().createBranch(STAGING_BRANCH).commit();
    table.refresh();

    DeleteFile eqDelete1 = writeEqualityDelete(table, 1, "a");
    table.newRowDelta().addDeletes(eqDelete1).toBranch(STAGING_BRANCH).commit();
    table.refresh();

    try (OneInputStreamOperatorTestHarness<Trigger, ReadCommand> harness =
        createHarness(STAGING_BRANCH)) {
      harness.open();

      sendTrigger(harness);
      int afterFirst = harness.extractOutputValues().size();
      simulateConvertCommit(table, table.snapshot(STAGING_BRANCH).snapshotId());

      // The compaction rewrites all of main: removing and adding its rows reads more than a scan.
      DataFile compactedFile =
          new GenericAppenderHelper(table, FileFormat.PARQUET, tempDir)
              .writeFile(Lists.newArrayList(createRecord(1, "a"), createRecord(2, "b")));
      table.newRewrite().deleteFile(first).deleteFile(second).addFile(compactedFile).commit();
      table.refresh();

      DeleteFile eqDelete2 = writeEqualityDelete(table, 2, "b");
      table.newRowDelta().addDeletes(eqDelete2).toBranch(STAGING_BRANCH).commit();
      table.refresh();

      sendTrigger(harness);

      assertThat(harness.getSideOutput(TaskResultAggregator.ERROR_STREAM)).isNullOrEmpty();
      // The first build and the rebuild.
      assertThat(harness.getSideOutput(EqualityConvertPlanner.CLEAR_BROADCAST_STREAM)).hasSize(2);
      assertThat(planner(harness).reindexCount()).isEqualTo(2);
      assertThat(planner(harness).incrementalReindexCount()).isZero();

      List<ReadCommand> all = harness.extractOutputValues();
      List<ReadCommand> trigger2 = all.subList(afterFirst, all.size());
      assertThat(trigger2).noneMatch(c -> c.type() == ReadCommand.Type.REMOVED_DATA_FILE);
      assertThat(
              trigger2.stream()
                  .filter(c -> c.task() instanceof FileScanTask)
                  .map(TestEqualityConvertPlanner::filePath)
                  .collect(Collectors.toSet()))
          .isEqualTo(liveDataFiles(table));
    }
  }

  @Test
  void reindexDoesNotAddFileAddedAndRemovedInRange() throws Exception {
    Table table = createTableWithDelete(3);
    insert(table, 1, "a");
    insert(table, 3, "c");

    table.manageSnapshots().createBranch(STAGING_BRANCH).commit();
    table.refresh();

    DeleteFile eqDelete1 = writeEqualityDelete(table, 1, "a");
    table.newRowDelta().addDeletes(eqDelete1).toBranch(STAGING_BRANCH).commit();
    table.refresh();

    try (OneInputStreamOperatorTestHarness<Trigger, ReadCommand> harness =
        createHarness(STAGING_BRANCH)) {
      harness.open();

      sendTrigger(harness);
      int afterFirst = harness.extractOutputValues().size();
      simulateConvertCommit(table, table.snapshot(STAGING_BRANCH).snapshotId());

      // An append, then a rewrite replacing the appended file. The appended file was never indexed
      // and is no longer on main, so it is not added.
      DataFile appended = writeDataFile(table, createRecord(2, "b"));
      table.newAppend().appendFile(appended).commit();
      DataFile rewritten = writeDataFile(table, createRecord(2, "b"));
      table.newRewrite().deleteFile(appended).addFile(rewritten).commit();
      table.refresh();

      DeleteFile eqDelete2 = writeEqualityDelete(table, 2, "b");
      table.newRowDelta().addDeletes(eqDelete2).toBranch(STAGING_BRANCH).commit();
      table.refresh();

      sendTrigger(harness);
      List<ReadCommand> all = harness.extractOutputValues();
      List<ReadCommand> dataCommands =
          all.subList(afterFirst, all.size()).stream()
              .filter(c -> c.type() == ReadCommand.Type.DATA_FILE)
              .collect(Collectors.toList());

      assertThat(dataCommands).hasSize(1);
      assertThat(filePath(dataCommands.get(0))).isEqualTo(rewritten.location());
    }
  }

  @Test
  void reindexesExternalCommitBeforeConversionCommit() throws Exception {
    Table table = createTableWithDelete(3);
    insert(table, 1, "a");
    insert(table, 2, "b");
    DataFile removedFile = table.currentSnapshot().addedDataFiles(table.io()).iterator().next();

    table.manageSnapshots().createBranch(STAGING_BRANCH).commit();
    table.refresh();

    DeleteFile eqDelete1 = writeEqualityDelete(table, 1, "a");
    table.newRowDelta().addDeletes(eqDelete1).toBranch(STAGING_BRANCH).commit();
    table.refresh();
    long s1SnapshotId = table.snapshot(STAGING_BRANCH).snapshotId();

    try (OneInputStreamOperatorTestHarness<Trigger, ReadCommand> harness =
        createHarness(STAGING_BRANCH)) {
      harness.open();

      sendTrigger(harness);
      int afterFirst = harness.extractOutputValues().size();

      // An external commit lands during the cycle and does not conflict with it: it removes a data
      // file the cycle's DVs do not reference. The conversion commit lands on top.
      table.newDelete().deleteFile(removedFile).commit();
      simulateConvertCommit(table, s1SnapshotId);

      DeleteFile eqDelete2 = writeEqualityDelete(table, 2, "b");
      table.newRowDelta().addDeletes(eqDelete2).toBranch(STAGING_BRANCH).commit();
      table.refresh();

      sendTrigger(harness);
      List<ReadCommand> all = harness.extractOutputValues();
      List<ReadCommand> dataCommands =
          all.subList(afterFirst, all.size()).stream()
              .filter(c -> c.task() instanceof FileScanTask)
              .collect(Collectors.toList());

      assertThat(dataCommands).hasSize(1);
      assertThat(dataCommands.get(0).type()).isEqualTo(ReadCommand.Type.REMOVED_DATA_FILE);
      assertThat(filePath(dataCommands.get(0))).isEqualTo(removedFile.location());
    }
  }

  @Test
  void reindexesCompactionWithoutSummaryFileCounts() throws Exception {
    Table table = createTableWithDelete(3);
    insert(table, 1, "a");
    insert(table, 2, "b");
    DataFile replaced = table.currentSnapshot().addedDataFiles(table.io()).iterator().next();
    insert(table, 3, "c");

    table.manageSnapshots().createBranch(STAGING_BRANCH).commit();
    table.refresh();

    try (OneInputStreamOperatorTestHarness<Trigger, ReadCommand> harness =
        createHarness(STAGING_BRANCH)) {
      harness.open();

      sendTrigger(harness);
      int afterFirst = harness.extractOutputValues().size();

      DataFile compacted = writeDataFile(table, createRecord(2, "b"));
      table.newRewrite().deleteFile(replaced).addFile(compacted).commit();
      table.refresh();
      dropSummaryFileCounts(table, table.currentSnapshot().snapshotId());

      sendTrigger(harness);
      List<ReadCommand> all = harness.extractOutputValues();
      assertThat(all.subList(afterFirst, all.size()))
          .filteredOn(c -> c.task() instanceof FileScanTask)
          .extracting(ReadCommand::type, TestEqualityConvertPlanner::filePath)
          .containsExactlyInAnyOrder(
              tuple(ReadCommand.Type.DATA_FILE, compacted.location()),
              tuple(ReadCommand.Type.REMOVED_DATA_FILE, replaced.location()));
      assertThat(planner(harness).incrementalReindexCount()).isEqualTo(1);
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void convertsEqualityDeleteWithoutSummaryFileCounts(boolean sharedBranch) throws Exception {
    Table table = createTableWithDelete(3);
    insert(table, 1, "a");

    String branch = sharedBranch ? SnapshotRef.MAIN_BRANCH : STAGING_BRANCH;
    if (!sharedBranch) {
      table.manageSnapshots().createBranch(STAGING_BRANCH).commit();
      table.refresh();
    }

    DeleteFile eqDelete = writeEqualityDelete(table, 1, "a");
    table.newRowDelta().addDeletes(eqDelete).toBranch(branch).commit();
    table.refresh();
    dropSummaryFileCounts(table, table.snapshot(branch).snapshotId());

    try (OneInputStreamOperatorTestHarness<Trigger, ReadCommand> harness = createHarness(branch)) {
      harness.open();
      sendTrigger(harness);

      assertThat(countEqDeleteTasks(harness.extractOutputValues())).isEqualTo(1);
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void skipsSnapshotThatReportsNoAddedFiles(boolean sharedBranch) throws Exception {
    Table table = createTableWithDelete(3);
    insert(table, 1, "a");

    String branch = sharedBranch ? SnapshotRef.MAIN_BRANCH : STAGING_BRANCH;
    if (!sharedBranch) {
      table.manageSnapshots().createBranch(STAGING_BRANCH).commit();
      table.refresh();
    }

    DeleteFile eqDelete = writeEqualityDelete(table, 1, "a");
    table.newRowDelta().addDeletes(eqDelete).toBranch(branch).commit();
    table.refresh();
    // The summary reports all its counts, so it decides without reading the manifest list.
    setSummaryFileCounts(
        table,
        table.snapshot(branch).snapshotId(),
        ImmutableMap.of(
            SnapshotSummary.ADDED_FILES_PROP, "0", SnapshotSummary.ADDED_DELETE_FILES_PROP, "0"));

    try (OneInputStreamOperatorTestHarness<Trigger, ReadCommand> harness = createHarness(branch)) {
      harness.open();
      sendTrigger(harness);

      assertThat(countEqDeleteTasks(harness.extractOutputValues())).isZero();
      assertThat(planner(harness).skippedNoOpCycles()).isEqualTo(1);
    }
  }

  @Test
  void skipsSharedBranchSnapshotThatReportsNoEqualityDeletes() throws Exception {
    Table table = createTableWithDelete(3);
    insert(table, 1, "a");

    DeleteFile eqDelete = writeEqualityDelete(table, 1, "a");
    table.newRowDelta().addDeletes(eqDelete).commit();
    table.refresh();
    setSummaryFileCounts(
        table,
        table.currentSnapshot().snapshotId(),
        ImmutableMap.of(
            SnapshotSummary.ADDED_DELETE_FILES_PROP,
            "1",
            SnapshotSummary.ADD_EQ_DELETE_FILES_PROP,
            "0"));

    try (OneInputStreamOperatorTestHarness<Trigger, ReadCommand> harness =
        createHarness(SnapshotRef.MAIN_BRANCH)) {
      harness.open();
      sendTrigger(harness);

      assertThat(countEqDeleteTasks(harness.extractOutputValues())).isZero();
    }
  }

  @Test
  void skipsExternalCommitThatReportsNoFileChanges() throws Exception {
    Table table = createTableWithDelete(3);
    insert(table, 1, "a");
    insert(table, 2, "b");
    DataFile replaced = table.currentSnapshot().addedDataFiles(table.io()).iterator().next();
    insert(table, 3, "c");

    table.manageSnapshots().createBranch(STAGING_BRANCH).commit();
    table.refresh();

    try (OneInputStreamOperatorTestHarness<Trigger, ReadCommand> harness =
        createHarness(STAGING_BRANCH)) {
      harness.open();

      sendTrigger(harness);
      int afterFirst = harness.extractOutputValues().size();

      DataFile compacted = writeDataFile(table, createRecord(2, "b"));
      table.newRewrite().deleteFile(replaced).addFile(compacted).commit();
      table.refresh();
      setSummaryFileCounts(
          table,
          table.currentSnapshot().snapshotId(),
          ImmutableMap.of(
              SnapshotSummary.ADDED_FILES_PROP,
              "0",
              SnapshotSummary.ADDED_DELETE_FILES_PROP,
              "0",
              SnapshotSummary.DELETED_FILES_PROP,
              "0"));

      sendTrigger(harness);

      assertThat(harness.extractOutputValues()).hasSize(afterFirst);
      assertThat(planner(harness).incrementalReindexCount()).isZero();
    }
  }

  @Test
  void failsOnEqualityDeleteLeakedOntoTargetBranch() throws Exception {
    Table table = createTableWithDelete(3);
    insert(table, 1, "a");

    table.manageSnapshots().createBranch(STAGING_BRANCH).commit();
    table.refresh();

    DeleteFile eqDelete1 = writeEqualityDelete(table, 1, "a");
    table.newRowDelta().addDeletes(eqDelete1).toBranch(STAGING_BRANCH).commit();
    table.refresh();

    try (OneInputStreamOperatorTestHarness<Trigger, ReadCommand> harness =
        createHarness(STAGING_BRANCH)) {
      harness.open();

      sendTrigger(harness);
      simulateConvertCommit(table, table.snapshot(STAGING_BRANCH).snapshotId());

      // An unconverted equality delete on a separate target branch.
      table.newRowDelta().addDeletes(writeEqualityDelete(table, 1, "a")).commit();

      DeleteFile eqDelete2 = writeEqualityDelete(table, 2, "b");
      table.newRowDelta().addDeletes(eqDelete2).toBranch(STAGING_BRANCH).commit();
      table.refresh();

      sendTrigger(harness);

      List<StreamRecord<Exception>> errOutput =
          Lists.newArrayList(harness.getSideOutput(TaskResultAggregator.ERROR_STREAM));
      assertThat(errOutput).hasSize(1);
      assertThat(errOutput.get(0).getValue())
          .isInstanceOf(IllegalStateException.class)
          .hasMessageContaining("adds an equality delete file");
    }
  }

  @Test
  void rebuildsIndexWhenIndexedSnapshotExpired() throws Exception {
    Table table = createTableWithDelete(3);
    insert(table, 1, "a");
    DataFile insertedFile = table.currentSnapshot().addedDataFiles(table.io()).iterator().next();

    table.manageSnapshots().createBranch(STAGING_BRANCH).commit();
    table.refresh();

    DeleteFile eqDelete1 = writeEqualityDelete(table, 1, "a");
    table.newRowDelta().addDeletes(eqDelete1).toBranch(STAGING_BRANCH).commit();
    table.refresh();

    try (OneInputStreamOperatorTestHarness<Trigger, ReadCommand> harness =
        createHarness(STAGING_BRANCH)) {
      harness.open();

      sendTrigger(harness);
      long indexedSnapshot = table.currentSnapshot().snapshotId();
      int afterFirst = harness.extractOutputValues().size();
      simulateConvertCommit(table, table.snapshot(STAGING_BRANCH).snapshotId());

      // A compaction, then expiration of the indexed snapshot. The conversion commit on top of it
      // survives, but the commits after the indexed snapshot can no longer be walked.
      DataFile compactedFile = writeDataFile(table, createRecord(1, "a"));
      table.newRewrite().deleteFile(insertedFile).addFile(compactedFile).commit();
      table.expireSnapshots().expireSnapshotId(indexedSnapshot).commit();
      table.refresh();
      assertThat(table.snapshot(indexedSnapshot)).isNull();

      DeleteFile eqDelete2 = writeEqualityDelete(table, 2, "b");
      table.newRowDelta().addDeletes(eqDelete2).toBranch(STAGING_BRANCH).commit();
      table.refresh();

      sendTrigger(harness);

      assertThat(harness.getSideOutput(TaskResultAggregator.ERROR_STREAM)).isNullOrEmpty();
      // The first build and the rebuild.
      assertThat(harness.getSideOutput(EqualityConvertPlanner.CLEAR_BROADCAST_STREAM)).hasSize(2);
      assertThat(planner(harness).reindexCount()).isEqualTo(2);

      // The rebuild reads every live data file and removes none.
      List<ReadCommand> all = harness.extractOutputValues();
      List<ReadCommand> trigger2 = all.subList(afterFirst, all.size());
      assertThat(trigger2).noneMatch(c -> c.type() == ReadCommand.Type.REMOVED_DATA_FILE);
      assertThat(
              trigger2.stream()
                  .filter(c -> c.task() instanceof FileScanTask)
                  .map(TestEqualityConvertPlanner::filePath)
                  .collect(Collectors.toSet()))
          .isEqualTo(liveDataFiles(table));
    }
  }

  @Test
  void refreshesIndexBeforeFirstCycleProcessesEqDeletes() throws Exception {
    Table table = createTableWithDelete(3);
    insert(table, 1, "a");
    insert(table, 2, "b");

    table.manageSnapshots().createBranch(STAGING_BRANCH).commit();
    table.refresh();

    // Stage MULTIPLE eq-delete snapshots before the first trigger arrives. The first trigger
    // bootstraps the index from main for the configured equality fields before processing any eq
    // deletes, then processes one snapshot per trigger (oldest first).
    DeleteFile eqDelete1 = writeEqualityDelete(table, 1, "a");
    table.newRowDelta().addDeletes(eqDelete1).toBranch(STAGING_BRANCH).commit();
    DeleteFile eqDelete2 = writeEqualityDelete(table, 2, "b");
    table.newRowDelta().addDeletes(eqDelete2).toBranch(STAGING_BRANCH).commit();
    table.refresh();
    long s2SnapshotId = table.snapshot(STAGING_BRANCH).snapshotId();

    try (OneInputStreamOperatorTestHarness<Trigger, ReadCommand> harness =
        createHarness(STAGING_BRANCH)) {
      harness.open();

      sendTrigger(harness);
      int afterFirst = harness.extractOutputValues().size();

      // First trigger processes the OLDER staging snapshot (eqDelete1). Bootstrap built the index
      // from main once: 2 main DATA_FILE + 1 EQ_DELETE_FILE = 3 commands.
      assertThat(afterFirst).isEqualTo(3);
      assertThat(countDataFileTasks(harness.extractOutputValues())).isEqualTo(2);
      assertThat(countEqDeleteTasks(harness.extractOutputValues())).isEqualTo(1);

      simulateConvertCommit(table, table.snapshot(STAGING_BRANCH).parentId());

      // Second trigger processes the newer staging snapshot. The index is already up-to-date.
      sendTrigger(harness);
      List<ReadCommand> allCommands = harness.extractOutputValues();
      List<ReadCommand> trigger2Commands = allCommands.subList(afterFirst, allCommands.size());
      assertThat(countDataFileTasks(trigger2Commands)).isZero();
      assertThat(countEqDeleteTasks(trigger2Commands)).isEqualTo(1);

      simulateConvertCommit(table, s2SnapshotId);
    }
  }

  @Test
  void rebuildsIndexWhenReplanningUncommittedStagingSnapshot() throws Exception {
    Table table = createTableWithDelete(3);
    insert(table, 1, "a");
    insert(table, 2, "b");

    table.manageSnapshots().createBranch(STAGING_BRANCH).commit();
    table.refresh();

    DeleteFile eqDelete = writeEqualityDelete(table, 1, "a");
    table.newRowDelta().addDeletes(eqDelete).toBranch(STAGING_BRANCH).commit();
    table.refresh();

    try (OneInputStreamOperatorTestHarness<Trigger, ReadCommand> harness =
        createHarness(STAGING_BRANCH)) {
      harness.open();

      // First trigger bootstraps the index and resolves the staging snapshot's eq delete, which
      // consumes the matching index entries.
      sendTrigger(harness);
      int firstTriggerCount = harness.extractOutputValues().size();
      assertThat(firstTriggerCount).isEqualTo(3);

      // No committer marker on main, so the cycle did not commit and the same staging snapshot is
      // planned again. Main has not moved either, so the planner must rebuild the index itself.
      sendTrigger(harness);
      List<ReadCommand> allCommands = harness.extractOutputValues();
      List<ReadCommand> trigger2Commands =
          allCommands.subList(firstTriggerCount, allCommands.size());

      assertThat(countDataFileTasks(trigger2Commands)).isEqualTo(2);
      assertThat(countEqDeleteTasks(trigger2Commands)).isEqualTo(1);
      assertThat(planner(harness).reindexCount()).isEqualTo(2);
    }
  }

  @Test
  void startsNewIndexGenerationWhenReplanningOnEmptyTarget() throws Exception {
    Table table = createTableWithDelete(3);

    // The target branch has no snapshot until the first conversion commit.
    table.manageSnapshots().createBranch(STAGING_BRANCH).commit();
    table.refresh();

    DataFile reinsert = writeDataFile(table, createRecord(1, "a"));
    DeleteFile eqDelete = writeEqualityDelete(table, 1, "a");
    table.newRowDelta().addRows(reinsert).addDeletes(eqDelete).toBranch(STAGING_BRANCH).commit();
    table.refresh();

    try (OneInputStreamOperatorTestHarness<Trigger, ReadCommand> harness =
        createHarness(STAGING_BRANCH)) {
      harness.open();

      // The first cycle indexes the re-insert but does not commit, so the same staging snapshot is
      // planned again. Its eq delete must not resolve against the re-insert of the first cycle.
      sendTrigger(harness);
      sendTrigger(harness);

      List<ReadCommand> eqDeletes =
          harness.extractOutputValues().stream()
              .filter(cmd -> cmd.task() instanceof EqualityDeleteFileScanTask)
              .collect(Collectors.toList());
      assertThat(eqDeletes).hasSize(2);
      assertThat(eqDeletes.get(1).indexGeneration())
          .isGreaterThan(eqDeletes.get(0).indexGeneration());
    }
  }

  @Test
  void rebuildsIndexAfterRestoreOfUncommittedCycle() throws Exception {
    Table table = createTableWithDelete(3);
    insert(table, 1, "a");
    insert(table, 2, "b");

    table.manageSnapshots().createBranch(STAGING_BRANCH).commit();
    table.refresh();

    DeleteFile eqDelete = writeEqualityDelete(table, 1, "a");
    table.newRowDelta().addDeletes(eqDelete).toBranch(STAGING_BRANCH).commit();
    table.refresh();

    OperatorSubtaskState state;
    try (OneInputStreamOperatorTestHarness<Trigger, ReadCommand> harness =
        createHarness(STAGING_BRANCH)) {
      harness.open();

      // First cycle converts S1 and commits, so the newest commit on the target is the converter's
      // own marker, which the planner sees on the next trigger.
      sendTrigger(harness);
      assertThat(harness.extractOutputValues()).hasSize(3);
      simulateConvertCommit(table, table.snapshot(STAGING_BRANCH).snapshotId());

      // Second cycle resolves S2's eq delete but never commits, then a checkpoint is taken.
      DeleteFile eqDelete2 = writeEqualityDelete(table, 2, "b");
      table.newRowDelta().addDeletes(eqDelete2).toBranch(STAGING_BRANCH).commit();
      table.refresh();

      int afterFirstCycle = harness.extractOutputValues().size();
      sendTrigger(harness);
      assertThat(harness.extractOutputValues().size()).isGreaterThan(afterFirstCycle);

      state = harness.snapshot(1, System.currentTimeMillis());
    }

    try (OneInputStreamOperatorTestHarness<Trigger, ReadCommand> harness =
        createHarness(STAGING_BRANCH)) {
      harness.initializeState(state);
      harness.open();

      // The restored planner replans the same staging snapshot, so it must rebuild the index the
      // uncommitted cycle consumed.
      sendTrigger(harness);
      List<ReadCommand> commands = harness.extractOutputValues();

      // Two inserts plus simulateConvertCommit's marker file = 3 data files on the target.
      assertThat(countDataFileTasks(commands)).isEqualTo(3);
      assertThat(countEqDeleteTasks(commands)).isEqualTo(1);
      assertThat(planner(harness).reindexCount()).isEqualTo(1);
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void rebuildsIndexAfterRestoreFromBeforeCommittedCycle(boolean plannerSawConversionCommit)
      throws Exception {
    Table table = createTableWithDelete(3);
    insert(table, 1, "a");

    table.manageSnapshots().createBranch(STAGING_BRANCH).commit();
    table.refresh();

    DeleteFile eqDelete = writeEqualityDelete(table, 1, "a");
    table.newRowDelta().addDeletes(eqDelete).toBranch(STAGING_BRANCH).commit();
    table.refresh();

    DataFile stagingData;
    OperatorSubtaskState state;
    try (OneInputStreamOperatorTestHarness<Trigger, ReadCommand> harness =
        createHarness(STAGING_BRANCH)) {
      harness.open();

      // The checkpoint follows the first cycle, which converts S1 and commits. The planner sees
      // that commit only if another trigger follows.
      sendTrigger(harness);
      simulateConvertCommit(table, table.snapshot(STAGING_BRANCH).snapshotId());
      if (plannerSawConversionCommit) {
        sendTrigger(harness);
      }

      state = harness.snapshot(1, System.currentTimeMillis());

      // The second cycle indexes S2's data file as staging data and copies it to the target. No
      // checkpoint follows it.
      stagingData = writeDataFile(table, createRecord(2, "b"));
      table.newAppend().appendFile(stagingData).toBranch(STAGING_BRANCH).commit();
      table.refresh();
      long s2SnapshotId = table.snapshot(STAGING_BRANCH).snapshotId();

      sendTrigger(harness);
      table
          .newRowDelta()
          .addRows(stagingData)
          .set(
              EqualityConvertCommitter.COMMITTED_STAGING_SNAPSHOT_PROPERTY,
              String.valueOf(s2SnapshotId))
          .commit();
      table.refresh();
    }

    DeleteFile eqDelete2 = writeEqualityDelete(table, 2, "b");
    table.newRowDelta().addDeletes(eqDelete2).toBranch(STAGING_BRANCH).commit();
    table.refresh();

    try (OneInputStreamOperatorTestHarness<Trigger, ReadCommand> harness =
        createHarness(STAGING_BRANCH)) {
      harness.initializeState(state);
      harness.open();

      // The index restored with the planner never held S2's row, so the planner rebuilds it from
      // the target before resolving the delete for that row.
      sendTrigger(harness);
      List<ReadCommand> commands = harness.extractOutputValues();

      assertThat(commands).anyMatch(cmd -> filePath(cmd).equals(stagingData.location()));
      assertThat(countEqDeleteTasks(commands)).isEqualTo(1);
      assertThat(planner(harness).reindexCount()).isEqualTo(1);
    }
  }

  @Test
  void appliesExternalCommitBelowConversionCommitAfterRestore() throws Exception {
    Table table = createTableWithDelete(3);
    insert(table, 1, "a");

    table.manageSnapshots().createBranch(STAGING_BRANCH).commit();
    table.refresh();

    DeleteFile eqDelete = writeEqualityDelete(table, 1, "a");
    table.newRowDelta().addDeletes(eqDelete).toBranch(STAGING_BRANCH).commit();
    table.refresh();
    long s1SnapshotId = table.snapshot(STAGING_BRANCH).snapshotId();

    OperatorSubtaskState state;
    DataFile externalFile;
    try (OneInputStreamOperatorTestHarness<Trigger, ReadCommand> harness =
        createHarness(STAGING_BRANCH)) {
      harness.open();

      // The first cycle plans S1 but does not commit, then a checkpoint is taken.
      sendTrigger(harness);
      state = harness.snapshot(1, System.currentTimeMillis());

      // An external commit lands, the planner indexes it and the second cycle commits S1 on top.
      insert(table, 2, "b");
      externalFile = table.currentSnapshot().addedDataFiles(table.io()).iterator().next();
      sendTrigger(harness);
      assertThat(planner(harness).reindexCount()).isEqualTo(2);
      simulateConvertCommit(table, s1SnapshotId);
    }

    try (OneInputStreamOperatorTestHarness<Trigger, ReadCommand> harness =
        createHarness(STAGING_BRANCH)) {
      harness.initializeState(state);
      harness.open();

      // The newest conversion commit is for the planned snapshot. The external commit below it is
      // not in the restored index, so the planner applies it as a delta.
      sendTrigger(harness);

      assertThat(harness.extractOutputValues())
          .filteredOn(cmd -> cmd.task() instanceof FileScanTask)
          .extracting(TestEqualityConvertPlanner::filePath)
          .containsExactly(externalFile.location());
      assertThat(planner(harness).reindexCount()).isZero();
    }
  }

  @Test
  void rebuildsIndexAfterRestoreFromFailedRebuild() throws Exception {
    Table table = createTableWithDelete(3);
    insert(table, 1, "a");

    table.manageSnapshots().createBranch(STAGING_BRANCH).commit();
    table.refresh();

    DeleteFile eqDelete = writeEqualityDelete(table, 1, "a");
    table.newRowDelta().addDeletes(eqDelete).toBranch(STAGING_BRANCH).commit();
    table.refresh();
    long s1SnapshotId = table.snapshot(STAGING_BRANCH).snapshotId();

    List<File> manifests = dataManifestFiles(table);

    OperatorSubtaskState state;
    try (OneInputStreamOperatorTestHarness<Trigger, ReadCommand> harness =
        createHarness(STAGING_BRANCH)) {
      harness.open();

      // The first cycle plans S1 but its commit fails.
      sendTrigger(harness);

      // The retry's rebuild fails part way, then a checkpoint is taken.
      hide(manifests);
      sendTrigger(harness);
      assertThat(harness.getSideOutput(TaskResultAggregator.ERROR_STREAM)).hasSize(1);
      restore(manifests);
      state = harness.snapshot(1, System.currentTimeMillis());

      // The next retry rebuilds the index and commits S1 on the same parent.
      sendTrigger(harness);
      simulateConvertCommit(table, s1SnapshotId);
    }

    try (OneInputStreamOperatorTestHarness<Trigger, ReadCommand> harness =
        createHarness(STAGING_BRANCH)) {
      harness.initializeState(state);
      harness.open();

      // The commit has the planned snapshot and parent, but the restored index is the one the
      // failed rebuild left.
      sendTrigger(harness);

      // One insert plus simulateConvertCommit's marker file = 2 data files on the target.
      assertThat(countDataFileTasks(harness.extractOutputValues())).isEqualTo(2);
    }
  }

  @Test
  void bootstrapsAgainAfterRestoreFromFailedBootstrap() throws Exception {
    Table table = createTableWithDelete(3);
    insert(table, 1, "a");

    table.manageSnapshots().createBranch(STAGING_BRANCH).commit();
    table.refresh();

    // The newest commit is a conversion commit, so no external commit makes the planner rebuild.
    simulateConvertCommit(table, table.snapshot(STAGING_BRANCH).snapshotId());

    List<File> manifests = dataManifestFiles(table);

    OperatorSubtaskState state;
    try (OneInputStreamOperatorTestHarness<Trigger, ReadCommand> harness =
        createHarness(STAGING_BRANCH)) {
      harness.open();

      hide(manifests);
      sendTrigger(harness);
      assertThat(harness.getSideOutput(TaskResultAggregator.ERROR_STREAM)).hasSize(1);
      state = harness.snapshot(1, System.currentTimeMillis());
    }

    restore(manifests);

    try (OneInputStreamOperatorTestHarness<Trigger, ReadCommand> harness =
        createHarness(STAGING_BRANCH)) {
      harness.initializeState(state);
      harness.open();

      // The checkpoint must not claim the index covers the head: the bootstrap did not finish.
      sendTrigger(harness);

      // One insert plus simulateConvertCommit's marker file = 2 data files on the target.
      assertThat(countDataFileTasks(harness.extractOutputValues())).isEqualTo(2);
    }
  }

  @Test
  void rebuildsIndexWhenDeltaFails() throws Exception {
    Table table = createTableWithDelete(3);
    insert(table, 1, "a");

    table.manageSnapshots().createBranch(STAGING_BRANCH).commit();
    table.refresh();

    try (OneInputStreamOperatorTestHarness<Trigger, ReadCommand> harness =
        createHarness(STAGING_BRANCH)) {
      harness.open();

      sendTrigger(harness);

      // Two external appends. The manifest list of the older one is lost, so every delta fails,
      // while a rebuild reads only the head.
      table.newAppend().appendFile(writeDataFile(table, createRecord(2, "b"))).commit();
      table.refresh();
      List<File> olderManifestList =
          Lists.newArrayList(
              new File(table.currentSnapshot().manifestListLocation().replace("file:", "")));
      table.newAppend().appendFile(writeDataFile(table, createRecord(3, "c"))).commit();
      table.refresh();
      hide(olderManifestList);

      sendTrigger(harness);
      assertThat(harness.getSideOutput(TaskResultAggregator.ERROR_STREAM)).hasSize(1);
      int afterSecond = harness.extractOutputValues().size();

      // The next trigger rebuilds the index instead of repeating the delta.
      sendTrigger(harness);
      assertThat(harness.getSideOutput(TaskResultAggregator.ERROR_STREAM)).hasSize(1);
      List<ReadCommand> all = harness.extractOutputValues();
      assertThat(all.subList(afterSecond, all.size()))
          .filteredOn(c -> c.task() instanceof FileScanTask)
          .extracting(TestEqualityConvertPlanner::filePath)
          .containsExactlyInAnyOrderElementsOf(liveDataFiles(table));
      // The rebuild also evicts the keys the failed delta left, at the generation after the first
      // build's.
      assertThat(harness.getSideOutput(EqualityConvertPlanner.CLEAR_BROADCAST_STREAM))
          .extracting(record -> record.getValue().indexGeneration())
          .containsExactly(1L, 2L);
      restore(olderManifestList);
    }
  }

  @Test
  void rebuildsIndexWhenDeltaAddsRemovedFileAgain() throws Exception {
    Table table = createTableWithDelete(3);
    insert(table, 1, "a");
    DataFile reused = table.currentSnapshot().addedDataFiles(table.io()).iterator().next();
    // Untouched rows keep the delta smaller than a rebuild.
    insert(table, 10, "x");
    insert(table, 11, "y");
    insert(table, 12, "z");

    table.manageSnapshots().createBranch(STAGING_BRANCH).commit();
    table.refresh();

    try (OneInputStreamOperatorTestHarness<Trigger, ReadCommand> harness =
        createHarness(STAGING_BRANCH)) {
      harness.open();

      sendTrigger(harness);

      // Removes the indexed file and adds it again
      table.newDelete().deleteFile(reused).commit();
      table.newAppend().appendFile(reused).commit();

      table.refresh();

      sendTrigger(harness);
      List<StreamRecord<Exception>> errors =
          Lists.newArrayList(harness.getSideOutput(TaskResultAggregator.ERROR_STREAM));
      assertThat(errors).hasSize(1);
      assertThat(errors.get(0).getValue())
          .isInstanceOf(IllegalStateException.class)
          .hasMessageContaining("is removed and added again");
      int afterSecond = harness.extractOutputValues().size();

      // The next trigger rebuilds the index.
      sendTrigger(harness);
      assertThat(harness.getSideOutput(TaskResultAggregator.ERROR_STREAM)).hasSize(1);
      List<ReadCommand> all = harness.extractOutputValues();
      assertThat(all.subList(afterSecond, all.size()))
          .filteredOn(c -> c.task() instanceof FileScanTask)
          .extracting(TestEqualityConvertPlanner::filePath)
          .containsExactlyInAnyOrderElementsOf(liveDataFiles(table));
    }
  }

  @Test
  void appliesDeltaAfterRestore() throws Exception {
    Table table = createTableWithDelete(3);
    insert(table, 1, "a");

    table.manageSnapshots().createBranch(STAGING_BRANCH).commit();
    table.refresh();

    OperatorSubtaskState state;
    try (OneInputStreamOperatorTestHarness<Trigger, ReadCommand> harness =
        createHarness(STAGING_BRANCH)) {
      harness.open();

      sendTrigger(harness);
      state = harness.snapshot(1, System.currentTimeMillis());
    }

    // An external commit lands while the job is down.
    DataFile externalFile = writeDataFile(table, createRecord(2, "b"));
    table.newAppend().appendFile(externalFile).commit();
    table.refresh();

    try (OneInputStreamOperatorTestHarness<Trigger, ReadCommand> harness =
        createHarness(STAGING_BRANCH)) {
      harness.initializeState(state);
      harness.open();

      sendTrigger(harness);

      assertThat(harness.extractOutputValues())
          .extracting(TestEqualityConvertPlanner::filePath)
          .containsExactly(externalFile.location());
      assertThat(planner(harness).reindexCount()).isZero();
    }
  }

  @Test
  void noMainReEmitAfterOwnCommit() throws Exception {
    Table table = createTableWithDelete(3);
    insert(table, 1, "a");
    insert(table, 2, "b");

    table.manageSnapshots().createBranch(STAGING_BRANCH).commit();
    table.refresh();

    DeleteFile eqDelete1 = writeEqualityDelete(table, 1, "a");
    table.newRowDelta().addDeletes(eqDelete1).toBranch(STAGING_BRANCH).commit();
    table.refresh();

    long indexedStagingSnapshotId = table.snapshot(STAGING_BRANCH).snapshotId();

    try (OneInputStreamOperatorTestHarness<Trigger, ReadCommand> harness =
        createHarness(STAGING_BRANCH)) {
      harness.open();

      sendTrigger(harness);
      int firstTriggerCount = harness.extractOutputValues().size();

      // Record the converter's own commit (COMMITTED_STAGING_SNAPSHOT property) for the staging
      // snapshot the first trigger processed. The next trigger reads the property off main and
      // advances lastStagingSnapshotId. No reindex should be triggered.
      simulateConvertCommit(table, indexedStagingSnapshotId);

      DeleteFile eqDelete2 = writeEqualityDelete(table, 2, "b");
      table.newRowDelta().addDeletes(eqDelete2).toBranch(STAGING_BRANCH).commit();
      table.refresh();

      sendTrigger(harness);
      List<ReadCommand> allCommands = harness.extractOutputValues();
      List<ReadCommand> trigger2Commands =
          allCommands.subList(firstTriggerCount, allCommands.size());

      // Own commits don't trigger index rebuild.
      assertThat(countDataFileTasks(trigger2Commands)).isEqualTo(0);
      assertThat(countEqDeleteTasks(trigger2Commands)).isEqualTo(1);
    }
  }

  @Test
  void reIndexesAfterExternalCommit() throws Exception {
    Table table = createTableWithDelete(3);
    insert(table, 1, "a");

    table.manageSnapshots().createBranch(STAGING_BRANCH).commit();
    table.refresh();

    DeleteFile eqDelete1 = writeEqualityDelete(table, 1, "a");
    table.newRowDelta().addDeletes(eqDelete1).toBranch(STAGING_BRANCH).commit();
    table.refresh();

    try (OneInputStreamOperatorTestHarness<Trigger, ReadCommand> harness =
        createHarness(STAGING_BRANCH)) {
      harness.open();

      sendTrigger(harness);
      int firstTriggerCount = harness.extractOutputValues().size();
      // 1 DATA_FILE (main) + 1 EQ_DELETE_FILE
      assertThat(firstTriggerCount).isEqualTo(2);
      assertThat(planner(harness).reindexCount()).isEqualTo(1);
      assertThat(planner(harness).processedStagingSnapshotNum()).isEqualTo(1);
      assertThat(planner(harness).processedEqDeleteFileNum()).isEqualTo(1);
      simulateConvertCommit(table, table.snapshot(STAGING_BRANCH).snapshotId());

      // External commit: no COMMITTED_STAGING_SNAPSHOT_PROPERTY
      DataFile externalFile =
          new GenericAppenderHelper(table, FileFormat.PARQUET, tempDir)
              .writeFile(Lists.newArrayList(createRecord(10, "z")));
      table.newAppend().appendFile(externalFile).commit();
      table.refresh();

      DeleteFile eqDelete2 = writeEqualityDelete(table, 2, "b");
      table.newRowDelta().addDeletes(eqDelete2).toBranch(STAGING_BRANCH).commit();
      table.refresh();

      sendTrigger(harness);
      List<ReadCommand> allCommands = harness.extractOutputValues();
      List<ReadCommand> trigger2Commands =
          allCommands.subList(firstTriggerCount, allCommands.size());

      // The external commit is applied as a delta: only its data file is read.
      assertThat(trigger2Commands)
          .filteredOn(c -> c.task() instanceof FileScanTask)
          .extracting(TestEqualityConvertPlanner::filePath)
          .containsExactly(externalFile.location());
      assertThat(countEqDeleteTasks(trigger2Commands)).isEqualTo(1);
      assertThat(planner(harness).reindexCount()).isEqualTo(1);
      assertThat(planner(harness).processedStagingSnapshotNum()).isEqualTo(2);
      assertThat(planner(harness).processedEqDeleteFileNum()).isEqualTo(2);
    }
  }

  @Test
  void emitsClearIndexBroadcastOnReindex() throws Exception {
    Table table = createTableWithDelete(3);
    insert(table, 1, "a");

    table.manageSnapshots().createBranch(STAGING_BRANCH).commit();
    table.refresh();

    DeleteFile eqDelete1 = writeEqualityDelete(table, 1, "a");
    table.newRowDelta().addDeletes(eqDelete1).toBranch(STAGING_BRANCH).commit();
    table.refresh();

    try (OneInputStreamOperatorTestHarness<Trigger, ReadCommand> harness =
        createHarness(STAGING_BRANCH)) {
      harness.open();

      // Trigger 1 builds the index. Its CLEAR_INDEX finds no keys to evict.
      sendTrigger(harness);
      assertThat(harness.getSideOutput(EqualityConvertPlanner.CLEAR_BROADCAST_STREAM)).hasSize(1);

      // The first cycle did not commit, so the next trigger rebuilds the index and must broadcast
      // CLEAR_INDEX so workers evict keys the rebuild does not re-add.
      DataFile externalFile =
          new GenericAppenderHelper(table, FileFormat.PARQUET, tempDir)
              .writeFile(Lists.newArrayList(createRecord(10, "z")));
      table.newAppend().appendFile(externalFile).commit();
      table.refresh();
      long mainAfterExternal = table.snapshot(SnapshotRef.MAIN_BRANCH).snapshotId();

      DeleteFile eqDelete2 = writeEqualityDelete(table, 2, "b");
      table.newRowDelta().addDeletes(eqDelete2).toBranch(STAGING_BRANCH).commit();
      table.refresh();

      sendTrigger(harness);

      List<IndexCommand> clears =
          harness.getSideOutput(EqualityConvertPlanner.CLEAR_BROADCAST_STREAM).stream()
              .map(StreamRecord::getValue)
              .collect(Collectors.toList());
      assertThat(clears).hasSize(2);
      assertThat(clears.get(1).type()).isEqualTo(IndexCommand.Type.CLEAR_INDEX);
      assertThat(clears.get(1).mainSnapshotId()).isEqualTo(mainAfterExternal);
      // The first build on the first trigger took generation 1, so the reindex takes the next one.
      assertThat(clears.get(1).indexGeneration()).isEqualTo(2L);
    }
  }

  @Test
  void detectsMainBranchChangeWithoutNewStagingSnapshots() throws Exception {
    Table table = createTableWithDelete(3);
    insert(table, 1, "a");

    table.manageSnapshots().createBranch(STAGING_BRANCH).commit();
    table.refresh();

    DeleteFile eqDelete1 = writeEqualityDelete(table, 1, "a");
    table.newRowDelta().addDeletes(eqDelete1).toBranch(STAGING_BRANCH).commit();
    table.refresh();

    try (OneInputStreamOperatorTestHarness<Trigger, ReadCommand> harness =
        createHarness(STAGING_BRANCH)) {
      harness.open();

      // Trigger 1: build the index and process the existing eq delete.
      sendTrigger(harness);
      int afterFirst = harness.extractOutputValues().size();
      assertThat(afterFirst).isGreaterThan(0);

      // The first cycle commits, so later triggers plan new staging snapshots rather than
      // replanning this one.
      simulateConvertCommit(table, table.snapshot(STAGING_BRANCH).snapshotId());

      // External commit on main (no COMMITTED_STAGING_SNAPSHOT_PROPERTY).
      DataFile externalFile =
          new GenericAppenderHelper(table, FileFormat.PARQUET, tempDir)
              .writeFile(Lists.newArrayList(createRecord(10, "z")));
      table.newAppend().appendFile(externalFile).commit();
      table.refresh();

      // Trigger 2: nothing new on staging, but the planner must still notice the
      // external main change and apply it to the index: only its data file is read.
      sendTrigger(harness);
      List<ReadCommand> allAfterTrigger2 = harness.extractOutputValues();
      List<ReadCommand> trigger2Commands =
          allAfterTrigger2.subList(afterFirst, allAfterTrigger2.size());
      assertThat(trigger2Commands)
          .filteredOn(c -> c.task() instanceof FileScanTask)
          .extracting(TestEqualityConvertPlanner::filePath)
          .containsExactly(externalFile.location());

      // A subsequent staging eq delete should NOT re-emit main data because the index
      // was already updated in trigger 2.
      int afterSecond = allAfterTrigger2.size();
      DeleteFile eqDelete2 = writeEqualityDelete(table, 10, "z");
      table.newRowDelta().addDeletes(eqDelete2).toBranch(STAGING_BRANCH).commit();
      table.refresh();

      sendTrigger(harness);
      List<ReadCommand> all = harness.extractOutputValues();
      List<ReadCommand> trigger3 = all.subList(afterSecond, all.size());
      assertThat(countDataFileTasks(trigger3)).isEqualTo(0);
      assertThat(countEqDeleteTasks(trigger3)).isEqualTo(1);
    }
  }

  @Test
  void stateRestoredAfterCheckpoint() throws Exception {
    Table table = createTableWithDelete(3);
    insert(table, 1, "a");

    table.manageSnapshots().createBranch(STAGING_BRANCH).commit();
    table.refresh();

    DeleteFile eqDelete = writeEqualityDelete(table, 1, "a");
    table.newRowDelta().addDeletes(eqDelete).toBranch(STAGING_BRANCH).commit();
    table.refresh();

    long stagingSnapshotId = table.snapshot(STAGING_BRANCH).snapshotId();

    OperatorSubtaskState state;
    try (OneInputStreamOperatorTestHarness<Trigger, ReadCommand> harness =
        createHarness(STAGING_BRANCH)) {
      harness.open();

      // First trigger bootstraps the index and processes the staging snapshot.
      sendTrigger(harness);
      int commandCount = harness.extractOutputValues().size();
      assertThat(commandCount).isGreaterThan(0);

      // Record S1's conversion on main (committer marker) so the planner advances
      // lastStagingSnapshotId on the second trigger.
      simulateConvertCommit(table, stagingSnapshotId);

      // Second trigger reads the marker and advances lastStagingSnapshotId.
      sendTrigger(harness);
      assertThat(harness.extractOutputValues()).hasSize(commandCount);

      state = harness.snapshot(1, System.currentTimeMillis());
    }

    // Restore from checkpoint: the restored index is not re-indexed because its state matches the
    // snapshot COMMITTED_STAGING_SNAPSHOT_PROPERTY property.
    try (OneInputStreamOperatorTestHarness<Trigger, ReadCommand> harness =
        createHarness(STAGING_BRANCH)) {
      harness.initializeState(state);
      harness.open();

      sendTrigger(harness);
      assertThat(harness.extractOutputValues()).isEmpty();
    }
  }

  @Test
  void rebuildsIndexAfterRestoreFromOlderVersion() throws Exception {
    Table table = createTableWithDelete(3);
    insert(table, 1, "a");

    table.manageSnapshots().createBranch(STAGING_BRANCH).commit();
    table.refresh();

    DeleteFile eqDelete = writeEqualityDelete(table, 1, "a");
    table.newRowDelta().addDeletes(eqDelete).toBranch(STAGING_BRANCH).commit();
    table.refresh();

    OperatorSubtaskState state;
    long generationBeforeRestore;
    try (OneInputStreamOperatorTestHarness<Trigger, ReadCommand> harness =
        createHarness(STAGING_BRANCH)) {
      harness.open();

      // The same state as in stateRestoredAfterCheckpoint, where the index is reused.
      sendTrigger(harness);
      simulateConvertCommit(table, table.snapshot(STAGING_BRANCH).snapshotId());
      sendTrigger(harness);
      generationBeforeRestore =
          harness.extractOutputValues().stream()
              .mapToLong(ReadCommand::indexGeneration)
              .max()
              .getAsLong();
      state = harness.snapshot(1, System.currentTimeMillis());
    }

    try (OneInputStreamOperatorTestHarness<Trigger, ReadCommand> harness =
        createHarness(STAGING_BRANCH)) {
      harness.initializeState(stateOfOlderVersion(state));
      harness.open();

      // An older version can record the head as indexed while the index is incomplete.
      sendTrigger(harness);
      List<ReadCommand> commands = harness.extractOutputValues();

      long dataFileCount =
          Long.parseLong(
              table.currentSnapshot().summary().get(SnapshotSummary.TOTAL_DATA_FILES_PROP));
      assertThat(countDataFileTasks(commands)).isEqualTo(dataFileCount);

      // The workers ignore index entries of an older generation.
      assertThat(commands).allMatch(cmd -> cmd.indexGeneration() > generationBeforeRestore);
    }
  }

  @Test
  void rebuildsIndexAfterRestoreOfStateVersion1() throws Exception {
    Table table = createTableWithDelete(3);
    insert(table, 1, "a");

    table.manageSnapshots().createBranch(STAGING_BRANCH).commit();
    table.refresh();

    OperatorSubtaskState state;
    try (OneInputStreamOperatorTestHarness<Trigger, ReadCommand> harness =
        new OneInputStreamOperatorTestHarness<>(
            new PlannerStateOfVersion1(table.currentSnapshot().snapshotId()))) {
      harness.open();
      state = harness.snapshot(1, System.currentTimeMillis());
    }

    try (OneInputStreamOperatorTestHarness<Trigger, ReadCommand> harness =
        createHarness(STAGING_BRANCH)) {
      harness.initializeState(state);
      harness.open();

      // Version 1 keeps the PKIndex rows in a state layout the current PKIndex does not read.
      sendTrigger(harness);

      assertThat(planner(harness).reindexCount()).isEqualTo(1);
      assertThat(countDataFileTasks(harness.extractOutputValues())).isEqualTo(1);
    }
  }

  /** Holds the operator state of a planner of state version 1 that indexed a main snapshot. */
  private static class PlannerStateOfVersion1 extends AbstractStreamOperator<ReadCommand>
      implements OneInputStreamOperator<Trigger, ReadCommand> {
    private final long indexSnapshotId;

    PlannerStateOfVersion1(long indexSnapshotId) {
      this.indexSnapshotId = indexSnapshotId;
    }

    @Override
    public void initializeState(StateInitializationContext context) throws Exception {
      super.initializeState(context);
      OperatorStateStore store = context.getOperatorStateStore();
      store
          .getListState(new ListStateDescriptor<>("indexSnapshotId", Types.LONG))
          .add(indexSnapshotId);
      store.getListState(new ListStateDescriptor<>("indexGeneration", Types.LONG)).add(1L);
      store
          .getListState(new ListStateDescriptor<>("eqFieldIds", Types.INT))
          .addAll(Lists.newArrayList(1, 2));
      store.getListState(new ListStateDescriptor<>("stateVersion", Types.INT)).add(1);
    }

    @Override
    public void processElement(StreamRecord<Trigger> element) {}
  }

  @Test
  void failsOnV2PosDeleteOnStagingBranch() throws Exception {
    Table table = createTableWithDelete(2);
    insert(table, 1, "a");

    table.manageSnapshots().createBranch(STAGING_BRANCH).commit();
    table.refresh();

    // Flink-written staging branches are V3 and only produce DVs for deletes. A V2 positional
    // delete on staging is a writer-side misconfiguration and should fail the cycle rather than
    // be silently absorbed.
    DataFile dataFile = writeDataFile(table, createRecord(2, "b"));
    DeleteFile posDelete = writePosDeleteFile(table, dataFile.location(), 0);
    table.newRowDelta().addRows(dataFile).addDeletes(posDelete).toBranch(STAGING_BRANCH).commit();
    table.refresh();

    try (OneInputStreamOperatorTestHarness<Trigger, ReadCommand> harness =
        createHarness(STAGING_BRANCH)) {
      harness.open();
      sendTrigger(harness);

      assertThat(harness.getSideOutput(TaskResultAggregator.ERROR_STREAM)).hasSize(1);
    }
  }

  @Test
  void skipsCommittedSnapshotAfterCommitLandsButCheckpointDoesNot() throws Exception {
    Table table = createTableWithDelete(3);
    insert(table, 1, "a");

    table.manageSnapshots().createBranch(STAGING_BRANCH).commit();
    table.refresh();

    DeleteFile eqDelete = writeEqualityDelete(table, 1, "a");
    table.newRowDelta().addDeletes(eqDelete).toBranch(STAGING_BRANCH).commit();
    table.refresh();
    long stagingSnapshotId = table.snapshot(STAGING_BRANCH).snapshotId();

    // Capture the planner's checkpoint before any cycle has run.
    OperatorSubtaskState state;
    try (OneInputStreamOperatorTestHarness<Trigger, ReadCommand> harness =
        createHarness(STAGING_BRANCH)) {
      harness.open();
      state = harness.snapshot(1, System.currentTimeMillis());
    }

    // The staging commit landed on main but lastStagingSnapshotId was not checkpointed.
    simulateConvertCommit(table, stagingSnapshotId);

    // On restore, the planner walks main, finds the COMMITTED_STAGING_SNAPSHOT_PROPERTY,
    // advances lastStagingSnapshotId, and skips re-emitting the already-committed snapshot.
    try (OneInputStreamOperatorTestHarness<Trigger, ReadCommand> harness =
        createHarness(STAGING_BRANCH)) {
      harness.initializeState(state);
      harness.open();

      sendTrigger(harness);

      List<ReadCommand> commands = harness.extractOutputValues();
      assertThat(countEqDeleteTasks(commands)).isEqualTo(0);
      // Bootstrap from main creates the index from the main data files on the first trigger even
      // though the staging snapshot itself is already committed and skipped. Main now has the
      // original insert plus simulateConvertCommit's marker file = 2 data files.
      assertThat(countDataFileTasks(commands)).isEqualTo(2);
    }
  }

  @Test
  void failsWhenCommitMarkerDisappears() throws Exception {
    Table table = createTableWithDelete(3);
    insert(table, 1, "a");
    long startSnapshotId = table.currentSnapshot().snapshotId();

    table.manageSnapshots().createBranch(STAGING_BRANCH).commit();
    table.refresh();

    DeleteFile eqDelete = writeEqualityDelete(table, 1, "a");
    table.newRowDelta().addDeletes(eqDelete).toBranch(STAGING_BRANCH).commit();
    table.refresh();
    long stagingSnapshotId = table.snapshot(STAGING_BRANCH).snapshotId();

    simulateConvertCommit(table, stagingSnapshotId);

    try (OneInputStreamOperatorTestHarness<Trigger, ReadCommand> harness =
        createHarness(STAGING_BRANCH)) {
      harness.open();
      sendTrigger(harness);

      table.manageSnapshots().rollbackTo(startSnapshotId).commit();
      table.refresh();

      sendTrigger(harness);

      assertThat(harness.getSideOutput(TaskResultAggregator.ERROR_STREAM)).hasSize(1);
      assertThat(
              harness
                  .getSideOutput(TaskResultAggregator.ERROR_STREAM)
                  .poll()
                  .getValue()
                  .getMessage())
          .contains("No COMMITTED_STAGING_SNAPSHOT marker reachable");
    }
  }

  @Test
  void failsOnEqFieldIdsChangeAcrossRestart() throws Exception {
    Table table = createTableWithDelete(3);
    insert(table, 1, "a");
    table.manageSnapshots().createBranch(STAGING_BRANCH).commit();
    table.refresh();

    OperatorSubtaskState state;
    try (OneInputStreamOperatorTestHarness<Trigger, ReadCommand> harness =
        createHarness(STAGING_BRANCH, Lists.newArrayList(1, 2))) {
      harness.open();
      state = harness.snapshot(1, System.currentTimeMillis());
    }

    try (OneInputStreamOperatorTestHarness<Trigger, ReadCommand> harness =
        createHarness(STAGING_BRANCH, Lists.newArrayList(1))) {
      assertThatThrownBy(() -> harness.initializeState(state))
          .isInstanceOf(IllegalStateException.class)
          .hasMessageContaining("Equality field IDs changed across restart");
    }
  }

  @Test
  void partitionScopedIndexReadsOnlyPartitionsWithEqualityDeletes() throws Exception {
    Table table = createPartitionedTableWithDelete(3);
    insertPartitioned(table, 1, "a");
    insertPartitioned(table, 2, "b");
    insertPartitioned(table, 3, "a");

    table.manageSnapshots().createBranch(STAGING_BRANCH).commit();
    table.refresh();

    DeleteFile eqDelete = writePartitionedEqualityDelete(table, 1, "a");
    table.newRowDelta().addDeletes(eqDelete).toBranch(STAGING_BRANCH).commit();
    table.refresh();

    try (OneInputStreamOperatorTestHarness<Trigger, ReadCommand> harness =
        createPartitionScopedHarness()) {
      harness.open();
      sendTrigger(harness);

      assertThat(dataFileLocations(harness.extractOutputValues()))
          .isEqualTo(dataFilesInPartition(table, "a"));
    }
  }

  @Test
  void partitionScopedIndexReadsEveryPartitionForUnpartitionedDelete() throws Exception {
    Table table = createPartitionedTableWithDelete(3);
    insertPartitioned(table, 1, "a");
    insertPartitioned(table, 2, "b");

    table.updateSpec().removeField("data").commit();
    table.refresh();

    table.manageSnapshots().createBranch(STAGING_BRANCH).commit();
    table.refresh();

    DeleteFile eqDelete = writeEqualityDelete(table, 1, "a");
    table.newRowDelta().addDeletes(eqDelete).toBranch(STAGING_BRANCH).commit();
    table.refresh();

    try (OneInputStreamOperatorTestHarness<Trigger, ReadCommand> harness =
        createPartitionScopedHarness()) {
      harness.open();
      sendTrigger(harness);

      assertThat(dataFileLocations(harness.extractOutputValues())).isEqualTo(liveDataFiles(table));
    }
  }

  @Test
  void evictsPartitionWithoutEqualityDeletesForIdleTimeout() throws Exception {
    Table table = createPartitionedTableWithDelete(3);
    insertPartitioned(table, 1, "a");

    table.manageSnapshots().createBranch(STAGING_BRANCH).commit();
    table.refresh();

    DeleteFile eqDelete = writePartitionedEqualityDelete(table, 1, "a");
    table.newRowDelta().addDeletes(eqDelete).toBranch(STAGING_BRANCH).commit();
    table.refresh();

    try (OneInputStreamOperatorTestHarness<Trigger, ReadCommand> harness =
        createPartitionScopedHarness()) {
      harness.open();
      long deleteTime = 10_000L;
      sendTrigger(harness, deleteTime);
      simulatePartitionedConvertCommit(table, table.snapshot(STAGING_BRANCH).snapshotId());

      sendTrigger(harness, deleteTime + IDLE_TIMEOUT_MS - 1);
      assertThat(evictedPartitions(harness)).isEmpty();

      sendTrigger(harness, deleteTime + IDLE_TIMEOUT_MS);
      assertThat(evictedPartitions(harness)).containsExactly(partition(table, "a"));
    }
  }

  @Test
  void keepsIdlePartitionWhoseRowsTheCycleSends() throws Exception {
    Table table = createPartitionedTableWithDelete(3);
    insertPartitioned(table, 1, "a");
    insertPartitioned(table, 2, "b");

    table.manageSnapshots().createBranch(STAGING_BRANCH).commit();
    table.refresh();

    DeleteFile firstDelete = writePartitionedEqualityDelete(table, 1, "a");
    table.newRowDelta().addDeletes(firstDelete).toBranch(STAGING_BRANCH).commit();
    table.refresh();

    try (OneInputStreamOperatorTestHarness<Trigger, ReadCommand> harness =
        createPartitionScopedHarness()) {
      harness.open();
      long deleteTime = 10_000L;
      sendTrigger(harness, deleteTime);
      simulatePartitionedConvertCommit(table, table.snapshot(STAGING_BRANCH).snapshotId());

      // Partition "a" is idle, but the cycle sends the rows of a new data file in it.
      DataFile newDataFile = writePartitionedDataFile(table, createRecord(3, "a"), "a");
      table.newRowDelta().addRows(newDataFile).toBranch(STAGING_BRANCH).commit();
      table.refresh();

      sendTrigger(harness, deleteTime + IDLE_TIMEOUT_MS);

      assertThat(evictedPartitions(harness)).isEmpty();
      assertThat(dataFileLocations(harness.extractOutputValues())).contains(newDataFile.location());
    }
  }

  @Test
  void rebuildsIndexAfterRestoreWithPartitionIndexDisabled() throws Exception {
    Table table = createPartitionedTableWithDelete(3);
    insertPartitioned(table, 1, "a");
    insertPartitioned(table, 2, "b");

    table.manageSnapshots().createBranch(STAGING_BRANCH).commit();
    table.refresh();

    DeleteFile eqDelete = writePartitionedEqualityDelete(table, 1, "a");
    table.newRowDelta().addDeletes(eqDelete).toBranch(STAGING_BRANCH).commit();
    table.refresh();

    OperatorSubtaskState state;
    try (OneInputStreamOperatorTestHarness<Trigger, ReadCommand> harness =
        createPartitionScopedHarness()) {
      harness.open();
      sendTrigger(harness);
      state = harness.snapshot(1, System.currentTimeMillis());
    }

    simulatePartitionedConvertCommit(table, table.snapshot(STAGING_BRANCH).snapshotId());
    Set<String> liveFiles = liveDataFiles(table);

    // The partition-scoped index covers only partition "a", so an index of every partition must be
    // rebuilt.
    try (OneInputStreamOperatorTestHarness<Trigger, ReadCommand> harness =
        createHarness(STAGING_BRANCH)) {
      harness.initializeState(state);
      harness.open();
      sendTrigger(harness);

      assertThat(planner(harness).reindexCount()).isEqualTo(1);
      assertThat(dataFileLocations(harness.extractOutputValues())).isEqualTo(liveFiles);
    }
  }

  @Test
  void rebuildsIndexAfterRestoreWithPartitionIndexEnabled() throws Exception {
    Table table = createPartitionedTableWithDelete(3);
    insertPartitioned(table, 1, "a");
    insertPartitioned(table, 2, "b");

    table.manageSnapshots().createBranch(STAGING_BRANCH).commit();
    table.refresh();

    DeleteFile firstDelete = writePartitionedEqualityDelete(table, 1, "a");
    table.newRowDelta().addDeletes(firstDelete).toBranch(STAGING_BRANCH).commit();
    table.refresh();

    long time = 10_000L;
    OperatorSubtaskState state;
    try (OneInputStreamOperatorTestHarness<Trigger, ReadCommand> harness =
        createHarness(STAGING_BRANCH)) {
      harness.open();
      sendTrigger(harness, time);
      simulatePartitionedConvertCommit(table, table.snapshot(STAGING_BRANCH).snapshotId());
      sendTrigger(harness, time + 10);
      state = harness.snapshot(1, System.currentTimeMillis());
    }

    DeleteFile secondDelete = writePartitionedEqualityDelete(table, 3, "a");
    table.newRowDelta().addDeletes(secondDelete).toBranch(STAGING_BRANCH).commit();
    table.refresh();

    // The restored index covers every partition but records none as indexed, so it is rebuilt
    // as a partition-scoped index.
    try (OneInputStreamOperatorTestHarness<Trigger, ReadCommand> harness =
        createPartitionScopedHarness()) {
      harness.initializeState(state);
      harness.open();
      sendTrigger(harness, time + 20);

      assertThat(planner(harness).reindexCount()).isEqualTo(1);
      assertThat(dataFileLocations(harness.extractOutputValues()))
          .isEqualTo(dataFilesInPartition(table, "a"));
    }
  }

  @Test
  void keepsIndexedPartitionsAfterRestore() throws Exception {
    Table table = createPartitionedTableWithDelete(3);
    insertPartitioned(table, 1, "a");
    insertPartitioned(table, 2, "b");

    table.manageSnapshots().createBranch(STAGING_BRANCH).commit();
    table.refresh();

    DeleteFile firstDelete = writePartitionedEqualityDelete(table, 1, "a");
    table.newRowDelta().addDeletes(firstDelete).toBranch(STAGING_BRANCH).commit();
    table.refresh();

    long time = 10_000L;
    OperatorSubtaskState state;
    try (OneInputStreamOperatorTestHarness<Trigger, ReadCommand> harness =
        createPartitionScopedHarness()) {
      harness.open();
      sendTrigger(harness, time);
      simulatePartitionedConvertCommit(table, table.snapshot(STAGING_BRANCH).snapshotId());
      sendTrigger(harness, time + 10);
      state = harness.snapshot(1, System.currentTimeMillis());
    }

    DeleteFile secondDelete = writePartitionedEqualityDelete(table, 3, "a");
    table.newRowDelta().addDeletes(secondDelete).toBranch(STAGING_BRANCH).commit();
    table.refresh();

    try (OneInputStreamOperatorTestHarness<Trigger, ReadCommand> harness =
        createPartitionScopedHarness()) {
      harness.initializeState(state);
      harness.open();
      sendTrigger(harness, time + 20);

      List<ReadCommand> commands = harness.extractOutputValues();
      assertThat(planner(harness).reindexCount()).isZero();
      assertThat(countDataFileTasks(commands)).isZero();
      assertThat(countEqDeleteTasks(commands)).isEqualTo(1);
    }
  }

  @Test
  void reloadsIndexedPartitionAfterRebuild() throws Exception {
    Table table = createPartitionedTableWithDelete(3);
    insertPartitioned(table, 1, "a");
    insertPartitioned(table, 2, "b");

    table.manageSnapshots().createBranch(STAGING_BRANCH).commit();
    table.refresh();

    DeleteFile eqDelete = writePartitionedEqualityDelete(table, 1, "a");
    table.newRowDelta().addDeletes(eqDelete).toBranch(STAGING_BRANCH).commit();
    table.refresh();

    try (OneInputStreamOperatorTestHarness<Trigger, ReadCommand> harness =
        createPartitionScopedHarness()) {
      harness.open();
      long time = 10_000L;
      sendTrigger(harness, time);
      int firstTriggerCount = harness.extractOutputValues().size();

      // The cycle did not commit, so the same staging snapshot is planned again on a rebuilt index.
      sendTrigger(harness, time + 10);
      List<ReadCommand> allCommands = harness.extractOutputValues();
      List<ReadCommand> trigger2Commands =
          allCommands.subList(firstTriggerCount, allCommands.size());

      assertThat(planner(harness).reindexCount()).isEqualTo(2);
      assertThat(dataFileLocations(trigger2Commands)).isEqualTo(dataFilesInPartition(table, "a"));
    }
  }

  @Test
  void doesNotIndexStagingDataOfUnindexedPartition() throws Exception {
    Table table = createPartitionedTableWithDelete(3);
    insertPartitioned(table, 1, "a");
    insertPartitioned(table, 2, "b");

    table.manageSnapshots().createBranch(STAGING_BRANCH).commit();
    table.refresh();

    DataFile newDataFile = writePartitionedDataFile(table, createRecord(3, "b"), "b");
    DeleteFile eqDelete = writePartitionedEqualityDelete(table, 1, "a");
    table.newRowDelta().addRows(newDataFile).addDeletes(eqDelete).toBranch(STAGING_BRANCH).commit();
    table.refresh();

    try (OneInputStreamOperatorTestHarness<Trigger, ReadCommand> harness =
        createPartitionScopedHarness()) {
      harness.open();
      sendTrigger(harness);

      assertThat(dataFileLocations(harness.extractOutputValues()))
          .isEqualTo(dataFilesInPartition(table, "a"));
    }
  }

  @Test
  void reindexesExternalCommitsOnlyInIndexedPartitions() throws Exception {
    Table table = createPartitionedTableWithDelete(3);
    insertPartitioned(table, 1, "a");
    insertPartitioned(table, 2, "b");

    table.manageSnapshots().createBranch(STAGING_BRANCH).commit();
    table.refresh();

    DeleteFile eqDelete = writePartitionedEqualityDelete(table, 1, "a");
    table.newRowDelta().addDeletes(eqDelete).toBranch(STAGING_BRANCH).commit();
    table.refresh();

    try (OneInputStreamOperatorTestHarness<Trigger, ReadCommand> harness =
        createPartitionScopedHarness()) {
      harness.open();
      long time = 10_000L;
      sendTrigger(harness, time);
      int firstTriggerCount = harness.extractOutputValues().size();
      simulatePartitionedConvertCommit(table, table.snapshot(STAGING_BRANCH).snapshotId());

      insertPartitioned(table, 3, "a");
      String addedToIndexed =
          table.currentSnapshot().addedDataFiles(table.io()).iterator().next().location();
      insertPartitioned(table, 4, "b");

      sendTrigger(harness, time + 10);
      List<ReadCommand> allCommands = harness.extractOutputValues();
      List<ReadCommand> trigger2Commands =
          allCommands.subList(firstTriggerCount, allCommands.size());

      assertThat(planner(harness).incrementalReindexCount()).isEqualTo(1);
      assertThat(dataFileLocations(trigger2Commands)).containsExactly(addedToIndexed);
    }
  }

  @Test
  void doesNotReloadIndexedPartition() throws Exception {
    Table table = createPartitionedTableWithDelete(3);
    insertPartitioned(table, 1, "a");
    insertPartitioned(table, 2, "b");

    table.manageSnapshots().createBranch(STAGING_BRANCH).commit();
    table.refresh();

    DeleteFile firstDelete = writePartitionedEqualityDelete(table, 1, "a");
    table.newRowDelta().addDeletes(firstDelete).toBranch(STAGING_BRANCH).commit();
    table.refresh();

    try (OneInputStreamOperatorTestHarness<Trigger, ReadCommand> harness =
        createPartitionScopedHarness()) {
      harness.open();
      long time = 10_000L;
      sendTrigger(harness, time);
      int firstTriggerCount = harness.extractOutputValues().size();
      simulatePartitionedConvertCommit(table, table.snapshot(STAGING_BRANCH).snapshotId());

      DeleteFile secondDelete = writePartitionedEqualityDelete(table, 3, "a");
      table.newRowDelta().addDeletes(secondDelete).toBranch(STAGING_BRANCH).commit();
      table.refresh();

      sendTrigger(harness, time + 10);
      List<ReadCommand> allCommands = harness.extractOutputValues();
      List<ReadCommand> trigger2Commands =
          allCommands.subList(firstTriggerCount, allCommands.size());

      assertThat(countDataFileTasks(trigger2Commands)).isZero();
      assertThat(countEqDeleteTasks(trigger2Commands)).isEqualTo(1);
    }
  }

  @Test
  void equalityDeleteDelaysEvictionOfIndexedPartition() throws Exception {
    Table table = createPartitionedTableWithDelete(3);
    insertPartitioned(table, 1, "a");

    table.manageSnapshots().createBranch(STAGING_BRANCH).commit();
    table.refresh();

    DeleteFile firstDelete = writePartitionedEqualityDelete(table, 1, "a");
    table.newRowDelta().addDeletes(firstDelete).toBranch(STAGING_BRANCH).commit();
    table.refresh();

    try (OneInputStreamOperatorTestHarness<Trigger, ReadCommand> harness =
        createPartitionScopedHarness()) {
      harness.open();
      long firstDeleteTime = 10_000L;
      sendTrigger(harness, firstDeleteTime);
      simulatePartitionedConvertCommit(table, table.snapshot(STAGING_BRANCH).snapshotId());

      DeleteFile secondDelete = writePartitionedEqualityDelete(table, 2, "a");
      table.newRowDelta().addDeletes(secondDelete).toBranch(STAGING_BRANCH).commit();
      table.refresh();

      long secondDeleteTime = firstDeleteTime + IDLE_TIMEOUT_MS / 2;
      sendTrigger(harness, secondDeleteTime);
      simulatePartitionedConvertCommit(table, table.snapshot(STAGING_BRANCH).snapshotId());

      sendTrigger(harness, firstDeleteTime + IDLE_TIMEOUT_MS);
      assertThat(evictedPartitions(harness)).isEmpty();

      sendTrigger(harness, secondDeleteTime + IDLE_TIMEOUT_MS);
      assertThat(evictedPartitions(harness)).containsExactly(partition(table, "a"));
    }
  }

  @Test
  void unpartitionedDeleteDelaysEvictionOfEveryPartition() throws Exception {
    Table table = createPartitionedTableWithDelete(3);
    insertPartitioned(table, 1, "a");
    insertPartitioned(table, 2, "b");
    IndexPartition partitionA = partition(table, "a");
    IndexPartition partitionB = partition(table, "b");

    table.manageSnapshots().createBranch(STAGING_BRANCH).commit();
    table.refresh();

    DeleteFile partitionedDelete = writePartitionedEqualityDelete(table, 1, "a");
    table.newRowDelta().addDeletes(partitionedDelete).toBranch(STAGING_BRANCH).commit();
    table.refresh();

    try (OneInputStreamOperatorTestHarness<Trigger, ReadCommand> harness =
        createPartitionScopedHarness()) {
      harness.open();
      long partitionedDeleteTime = 10_000L;
      sendTrigger(harness, partitionedDeleteTime);
      simulatePartitionedConvertCommit(table, table.snapshot(STAGING_BRANCH).snapshotId());

      table.updateSpec().removeField("data").commit();
      table.refresh();

      DeleteFile unpartitionedDelete = writeEqualityDelete(table, 2, "b");
      table.newRowDelta().addDeletes(unpartitionedDelete).toBranch(STAGING_BRANCH).commit();
      table.refresh();

      long unpartitionedDeleteTime = partitionedDeleteTime + IDLE_TIMEOUT_MS / 2;
      sendTrigger(harness, unpartitionedDeleteTime);
      simulateConvertCommit(table, table.snapshot(STAGING_BRANCH).snapshotId());

      sendTrigger(harness, partitionedDeleteTime + IDLE_TIMEOUT_MS);
      assertThat(evictedPartitions(harness)).isEmpty();

      sendTrigger(harness, unpartitionedDeleteTime + IDLE_TIMEOUT_MS);
      assertThat(evictedPartitions(harness)).contains(partitionA, partitionB);
    }
  }

  @Test
  void unpartitionedDeleteDoesNotPlanFullyIndexedSnapshot() throws Exception {
    Table table = createTableWithDelete(3);
    insert(table, 1, "a");
    insert(table, 2, "b");

    table.manageSnapshots().createBranch(STAGING_BRANCH).commit();
    table.refresh();

    DeleteFile firstDelete = writeEqualityDelete(table, 1, "a");
    table.newRowDelta().addDeletes(firstDelete).toBranch(STAGING_BRANCH).commit();
    table.refresh();

    try (OneInputStreamOperatorTestHarness<Trigger, ReadCommand> harness =
        createPartitionScopedHarness()) {
      harness.open();
      long time = 10_000L;
      sendTrigger(harness, time);
      simulateConvertCommit(table, table.snapshot(STAGING_BRANCH).snapshotId());

      DeleteFile secondDelete = writeEqualityDelete(table, 2, "b");
      table.newRowDelta().addDeletes(secondDelete).toBranch(STAGING_BRANCH).commit();
      table.refresh();

      // Planning the indexed snapshot fails while its data manifests are hidden.
      List<File> manifests = dataManifestFiles(table);
      hide(manifests);
      sendTrigger(harness, time + 10);
      restore(manifests);

      assertThat(harness.getSideOutput(TaskResultAggregator.ERROR_STREAM)).isNullOrEmpty();
      assertThat(countEqDeleteTasks(harness.extractOutputValues())).isEqualTo(2);
    }
  }

  @Test
  void unpartitionedDeleteLoadsPartitionAddedAfterFullLoad() throws Exception {
    Table table = createPartitionedTableWithDelete(3);
    insertPartitioned(table, 1, "a");

    table.updateSpec().removeField("data").commit();
    table.refresh();

    table.manageSnapshots().createBranch(STAGING_BRANCH).commit();
    table.refresh();

    DeleteFile firstDelete = writeEqualityDelete(table, 1, "a");
    table.newRowDelta().addDeletes(firstDelete).toBranch(STAGING_BRANCH).commit();
    table.refresh();

    try (OneInputStreamOperatorTestHarness<Trigger, ReadCommand> harness =
        createPartitionScopedHarness()) {
      harness.open();
      long time = 10_000L;
      sendTrigger(harness, time);
      int firstTriggerCount = harness.extractOutputValues().size();
      simulateConvertCommit(table, table.snapshot(STAGING_BRANCH).snapshotId());

      // An external append in the unpartitioned spec, which the index does not cover yet.
      DataFile addedFile = writeDataFile(table, createRecord(2, "b"));
      table.newAppend().appendFile(addedFile).commit();
      table.refresh();

      DeleteFile secondDelete = writeEqualityDelete(table, 2, "b");
      table.newRowDelta().addDeletes(secondDelete).toBranch(STAGING_BRANCH).commit();
      table.refresh();

      sendTrigger(harness, time + 10);
      List<ReadCommand> allCommands = harness.extractOutputValues();
      List<ReadCommand> trigger2Commands =
          allCommands.subList(firstTriggerCount, allCommands.size());

      // Partition "a" stays indexed, so only the new partition is loaded.
      assertThat(dataFileLocations(trigger2Commands))
          .isEqualTo(Sets.difference(liveDataFiles(table), dataFilesInPartition(table, "a")));
    }
  }

  @Test
  void unpartitionedDeleteReloadsEvictedPartition() throws Exception {
    Table table = createTableWithDelete(3);
    insert(table, 1, "a");

    table.manageSnapshots().createBranch(STAGING_BRANCH).commit();
    table.refresh();

    DeleteFile firstDelete = writeEqualityDelete(table, 1, "a");
    table.newRowDelta().addDeletes(firstDelete).toBranch(STAGING_BRANCH).commit();
    table.refresh();

    try (OneInputStreamOperatorTestHarness<Trigger, ReadCommand> harness =
        createPartitionScopedHarness()) {
      harness.open();
      long deleteTime = 10_000L;
      sendTrigger(harness, deleteTime);
      simulateConvertCommit(table, table.snapshot(STAGING_BRANCH).snapshotId());

      sendTrigger(harness, deleteTime + IDLE_TIMEOUT_MS);
      assertThat(evictedPartitions(harness)).hasSize(1);
      int evictingTriggerCount = harness.extractOutputValues().size();

      DeleteFile secondDelete = writeEqualityDelete(table, 2, "b");
      table.newRowDelta().addDeletes(secondDelete).toBranch(STAGING_BRANCH).commit();
      table.refresh();

      sendTrigger(harness, deleteTime + IDLE_TIMEOUT_MS + 10);
      List<ReadCommand> allCommands = harness.extractOutputValues();
      List<ReadCommand> trigger3Commands =
          allCommands.subList(evictingTriggerCount, allCommands.size());

      assertThat(dataFileLocations(trigger3Commands)).isEqualTo(liveDataFiles(table));
    }
  }

  @Test
  void unpartitionedDeleteReloadsPartitionsAfterRebuild() throws Exception {
    Table table = createTableWithDelete(3);
    insert(table, 1, "a");

    table.manageSnapshots().createBranch(STAGING_BRANCH).commit();
    table.refresh();

    DeleteFile eqDelete = writeEqualityDelete(table, 1, "a");
    table.newRowDelta().addDeletes(eqDelete).toBranch(STAGING_BRANCH).commit();
    table.refresh();

    try (OneInputStreamOperatorTestHarness<Trigger, ReadCommand> harness =
        createPartitionScopedHarness()) {
      harness.open();
      long time = 10_000L;
      sendTrigger(harness, time);
      int firstTriggerCount = harness.extractOutputValues().size();

      // The cycle did not commit, so the same staging snapshot is planned again on a rebuilt index.
      sendTrigger(harness, time + 10);
      List<ReadCommand> allCommands = harness.extractOutputValues();
      List<ReadCommand> trigger2Commands =
          allCommands.subList(firstTriggerCount, allCommands.size());

      assertThat(planner(harness).reindexCount()).isEqualTo(2);
      assertThat(dataFileLocations(trigger2Commands)).isEqualTo(liveDataFiles(table));
    }
  }

  private OneInputStreamOperatorTestHarness<Trigger, ReadCommand> createHarness(
      String stagingBranch) throws Exception {
    // Default matches the [1, 2] equality-field-id list produced by writeEqualityDelete.
    return createHarness(stagingBranch, Lists.newArrayList(1, 2));
  }

  private OneInputStreamOperatorTestHarness<Trigger, ReadCommand> createHarness(
      String stagingBranch, List<Integer> eqFieldIds) throws Exception {
    return new OneInputStreamOperatorTestHarness<>(
        new EqualityConvertPlanner(
            DUMMY_TABLE_NAME,
            DUMMY_TASK_NAME,
            tableLoader(),
            stagingBranch,
            SnapshotRef.MAIN_BRANCH,
            Sets.newHashSet(eqFieldIds)));
  }

  private OneInputStreamOperatorTestHarness<Trigger, ReadCommand> createPartitionScopedHarness()
      throws Exception {
    return new OneInputStreamOperatorTestHarness<>(
        new EqualityConvertPlanner(
            DUMMY_TABLE_NAME,
            DUMMY_TASK_NAME,
            tableLoader(),
            STAGING_BRANCH,
            SnapshotRef.MAIN_BRANCH,
            Sets.newHashSet(1, 2),
            IDLE_TIMEOUT_MS));
  }

  private static void sendTrigger(OneInputStreamOperatorTestHarness<Trigger, ?> harness)
      throws Exception {
    sendTrigger(harness, System.currentTimeMillis());
  }

  private static void sendTrigger(OneInputStreamOperatorTestHarness<Trigger, ?> harness, long time)
      throws Exception {
    harness.processElement(new StreamRecord<>(Trigger.create(time, 0), time));
  }

  private DataFile writeDataFile(Table table, Record record) throws IOException {
    return new GenericAppenderHelper(table, FileFormat.PARQUET, tempDir)
        .writeFile(Lists.newArrayList(record));
  }

  private DeleteFile writeEqualityDelete(Table table, Integer id, String data) throws IOException {
    File file = File.createTempFile("junit", null, tempDir.toFile());
    assertThat(file.delete()).isTrue();
    return FileHelpers.writeDeleteFile(
        table,
        Files.localOutput(file),
        new PartitionData(PartitionSpec.unpartitioned().partitionType()),
        Lists.newArrayList(createRecord(id, data)),
        table.schema());
  }

  private DeleteFile writeIdOnlyEqualityDelete(Table table, int id) throws IOException {
    File file = File.createTempFile("junit", null, tempDir.toFile());
    assertThat(file.delete()).isTrue();
    Schema idOnly = table.schema().select("id");
    Record record = GenericRecord.create(idOnly);
    record.setField("id", id);
    return FileHelpers.writeDeleteFile(
        table,
        Files.localOutput(file),
        new PartitionData(PartitionSpec.unpartitioned().partitionType()),
        Lists.newArrayList(record),
        idOnly);
  }

  private DeleteFile writeIdOnlyPartitionedEqualityDelete(Table table, int id, String data)
      throws IOException {
    File file = File.createTempFile("junit", null, tempDir.toFile());
    assertThat(file.delete()).isTrue();
    Schema idOnly = table.schema().select("id");
    Record record = GenericRecord.create(idOnly);
    record.setField("id", id);
    PartitionData partition = new PartitionData(table.spec().partitionType());
    partition.set(0, data);
    return FileHelpers.writeDeleteFile(
        table, Files.localOutput(file), partition, Lists.newArrayList(record), idOnly);
  }

  private DeleteFile writeStagingDV(Table table, String dataFilePath, long position)
      throws IOException {
    File file = File.createTempFile("junit", null, tempDir.toFile());
    assertThat(file.delete()).isTrue();

    PositionDelete<Record> delete = PositionDelete.create();
    delete.set(dataFilePath, position);
    return FileHelpers.writePosDeleteFile(
        table,
        Files.localOutput(file),
        new PartitionData(PartitionSpec.unpartitioned().partitionType()),
        Lists.newArrayList(delete),
        3);
  }

  private static List<File> dataManifestFiles(Table table) {
    return table.currentSnapshot().dataManifests(table.io()).stream()
        .map(manifest -> new File(manifest.path().replace("file:", "")))
        .collect(Collectors.toList());
  }

  // Makes reads of the files fail until restore is called.
  private static void hide(List<File> files) {
    assertThat(files.stream().map(file -> file.renameTo(hidden(file))).collect(Collectors.toList()))
        .containsOnly(true);
  }

  private static void restore(List<File> files) {
    assertThat(files.stream().map(file -> hidden(file).renameTo(file)).collect(Collectors.toList()))
        .containsOnly(true);
  }

  private static File hidden(File file) {
    return new File(file.getPath() + ".hidden");
  }

  private static List<Watermark> watermarks(
      OneInputStreamOperatorTestHarness<Trigger, ReadCommand> harness) {
    return harness.getOutput().stream()
        .filter(Watermark.class::isInstance)
        .map(Watermark.class::cast)
        .collect(Collectors.toList());
  }

  private static long countDataFileTasks(List<ReadCommand> commands) {
    return commands.stream().filter(c -> c.task() instanceof FileScanTask).count();
  }

  // Keeps only the operation in the summary of the snapshot, like a writer that leaves the file
  // counts out.
  private static void dropSummaryFileCounts(Table table, long snapshotId) throws IOException {
    setSummaryFileCounts(table, snapshotId, ImmutableMap.of());
  }

  // Keeps only the operation and the given counts in the summary of the snapshot. The planner reads
  // the rewritten metadata file on its next refresh.
  private static void setSummaryFileCounts(Table table, long snapshotId, Map<String, String> counts)
      throws IOException {
    String location = ((HasTableOperations) table).operations().current().metadataFileLocation();
    ObjectNode metadata;
    try (InputStream in = table.io().newInputFile(location).newStream()) {
      metadata = (ObjectNode) JsonUtil.mapper().readTree(in);
    }

    for (JsonNode snapshot : metadata.get("snapshots")) {
      if (snapshot.get("snapshot-id").asLong() == snapshotId) {
        ObjectNode summary = (ObjectNode) snapshot.get("summary");
        summary.retain("operation");
        counts.forEach(summary::put);
      }
    }

    try (OutputStream out = table.io().newOutputFile(location).createOrOverwrite()) {
      JsonUtil.mapper().writeValue(out, metadata);
    }

    assertThat(TableMetadataParser.read(table.io(), location).snapshot(snapshotId).summary())
        .hasSize(counts.size())
        .containsAllEntriesOf(counts);
  }

  // Keeps the operator state entries that the version before the stateVersion entry wrote.
  private static OperatorSubtaskState stateOfOlderVersion(OperatorSubtaskState state) {
    Set<String> olderStateNames =
        Sets.newHashSet(
            "indexSnapshotId", "indexGeneration", "eqFieldIds", "pendingStagingSnapshotId");
    List<OperatorStateHandle> handles = Lists.newArrayList();
    for (OperatorStateHandle handle : state.getManagedOperatorState()) {
      Map<String, OperatorStateHandle.StateMetaInfo> stateMetaInfos =
          Maps.newHashMap(handle.getStateNameToPartitionOffsets());
      stateMetaInfos.keySet().retainAll(olderStateNames);
      handles.add(new OperatorStreamStateHandle(stateMetaInfos, handle.getDelegateStateHandle()));
    }

    return OperatorSubtaskState.builder()
        .setManagedOperatorState(new StateObjectCollection<>(handles))
        .build();
  }

  private static long countEqDeleteTasks(List<ReadCommand> commands) {
    return commands.stream().filter(TestEqualityConvertPlanner::isEqDelete).count();
  }

  private static EqualityConvertPlanner planner(
      OneInputStreamOperatorTestHarness<Trigger, ReadCommand> harness) {
    return (EqualityConvertPlanner) harness.getOperator();
  }

  private static boolean isEqDelete(ReadCommand cmd) {
    return cmd.task() instanceof EqualityDeleteFileScanTask;
  }

  private static String filePath(ReadCommand cmd) {
    return cmd.task().file().location();
  }

  private static List<String> deleteFileLocations(ReadCommand cmd) {
    return ((FileScanTask) cmd.task())
        .deletes().stream().map(DeleteFile::location).collect(Collectors.toList());
  }

  private static Set<String> liveDataFiles(Table table) throws IOException {
    Set<String> locations = Sets.newHashSet();
    for (ManifestFile manifest : table.currentSnapshot().dataManifests(table.io())) {
      try (ManifestReader<DataFile> reader =
          ManifestFiles.read(manifest, table.io(), table.specs())) {
        for (DataFile dataFile : reader) {
          locations.add(dataFile.location());
        }
      }
    }

    return locations;
  }

  private DataFile writePartitionedDataFile(Table table, Record record, String data)
      throws IOException {
    return new GenericAppenderHelper(table, FileFormat.PARQUET, tempDir)
        .writeFile(TestHelpers.Row.of(data), Lists.newArrayList(record));
  }

  private DeleteFile writePartitionedEqualityDelete(Table table, int id, String data)
      throws IOException {
    File file = File.createTempFile("junit", null, tempDir.toFile());
    assertThat(file.delete()).isTrue();
    PartitionData partition = new PartitionData(table.spec().partitionType());
    partition.set(0, data);
    return FileHelpers.writeDeleteFile(
        table,
        Files.localOutput(file),
        partition,
        Lists.newArrayList(createRecord(id, data)),
        table.schema());
  }

  private static IndexPartition partition(Table table, String data) {
    PartitionData partition = new PartitionData(table.spec().partitionType());
    partition.set(0, data);
    return new IndexPartition(
        table.spec().specId(),
        new StructLikeSerializer().encodePartition(partition, table.spec().partitionType()));
  }

  private static List<IndexPartition> evictedPartitions(
      OneInputStreamOperatorTestHarness<Trigger, ReadCommand> harness) {
    List<IndexPartition> evicted = Lists.newArrayList();
    for (StreamRecord<IndexCommand> record :
        harness.getSideOutput(EqualityConvertPlanner.CLEAR_BROADCAST_STREAM)) {
      if (record.getValue().type() == IndexCommand.Type.EVICT_PARTITIONS) {
        evicted.addAll(record.getValue().partitions());
      }
    }

    return evicted;
  }

  private static Set<String> dataFileLocations(List<ReadCommand> commands) {
    return commands.stream()
        .filter(c -> c.task() instanceof FileScanTask)
        .map(TestEqualityConvertPlanner::filePath)
        .collect(Collectors.toSet());
  }

  private static Set<String> dataFilesInPartition(Table table, String data) throws IOException {
    Set<String> locations = Sets.newHashSet();
    try (CloseableIterable<FileScanTask> tasks =
        table.newScan().filter(Expressions.equal("data", data)).planFiles()) {
      for (FileScanTask task : tasks) {
        locations.add(task.file().location());
      }
    }

    return locations;
  }

  // Unlike simulateConvertCommit, writes the marker row into its own partition.
  private void simulatePartitionedConvertCommit(Table table, long stagingSnapshotId)
      throws IOException {
    String marker = "marker" + stagingSnapshotId;
    DataFile dummy = writePartitionedDataFile(table, createRecord(-1, marker), marker);
    table
        .newRowDelta()
        .addRows(dummy)
        .set(
            EqualityConvertCommitter.COMMITTED_STAGING_SNAPSHOT_PROPERTY,
            String.valueOf(stagingSnapshotId))
        .commit();
    table.refresh();
  }

  private void simulateConvertCommit(Table table, long stagingSnapshotId) throws IOException {
    DataFile dummy =
        new GenericAppenderHelper(table, FileFormat.PARQUET, tempDir)
            .writeFile(Lists.newArrayList(createRecord(-1, "marker" + stagingSnapshotId)));
    table
        .newRowDelta()
        .addRows(dummy)
        .set(
            EqualityConvertCommitter.COMMITTED_STAGING_SNAPSHOT_PROPERTY,
            String.valueOf(stagingSnapshotId))
        .commit();
    table.refresh();
  }
}
