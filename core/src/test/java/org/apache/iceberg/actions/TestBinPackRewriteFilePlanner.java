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
package org.apache.iceberg.actions;

import static org.apache.iceberg.actions.BinPackRewriteFilePlanner.MAX_FILE_SIZE_DEFAULT_RATIO;
import static org.apache.iceberg.actions.RewriteDataFiles.REWRITE_JOB_ORDER;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.File;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Collectors;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.MockFileScanTask;
import org.apache.iceberg.RewriteJobOrder;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.TestBase;
import org.apache.iceberg.TestTables;
import org.apache.iceberg.actions.RewriteDataFiles.FileGroupInfo;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableList;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableSet;
import org.apache.iceberg.relocated.com.google.common.collect.Iterables;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

class TestBinPackRewriteFilePlanner {
  private static final Map<String, String> REWRITE_ALL =
      ImmutableMap.of(BinPackRewriteFilePlanner.REWRITE_ALL, "true");

  private static final DataFile FILE_1 = newDataFile("data_bucket=0", 10);
  private static final DataFile FILE_2 = newDataFile("data_bucket=0", 10);
  private static final DataFile FILE_3 = newDataFile("data_bucket=0", 10);
  private static final DataFile FILE_4 = newDataFile("data_bucket=1", 11);
  private static final DataFile FILE_5 = newDataFile("data_bucket=1", 11);
  private static final DataFile FILE_6 = newDataFile("data_bucket=2", 50);

  private static final Map<RewriteJobOrder, List<StructLike>> EXPECTED =
      ImmutableMap.of(
          RewriteJobOrder.FILES_DESC,
          ImmutableList.of(FILE_1.partition(), FILE_4.partition(), FILE_6.partition()),
          RewriteJobOrder.FILES_ASC,
          ImmutableList.of(FILE_6.partition(), FILE_4.partition(), FILE_1.partition()),
          RewriteJobOrder.BYTES_DESC,
          ImmutableList.of(FILE_6.partition(), FILE_1.partition(), FILE_4.partition()),
          RewriteJobOrder.BYTES_ASC,
          ImmutableList.of(FILE_4.partition(), FILE_1.partition(), FILE_6.partition()));

  @TempDir private File tableDir = null;
  private TestTables.TestTable table = null;

  @BeforeEach
  public void setupTable() throws Exception {
    this.table = TestTables.create(tableDir, "test", TestBase.SCHEMA, TestBase.SPEC, 3);
  }

  @AfterEach
  public void cleanupTables() {
    TestTables.clearTables();
  }

  @Test
  void testPartitionedTable() {
    addFiles();
    BinPackRewriteFilePlanner planner = new BinPackRewriteFilePlanner(table);
    planner.init(ImmutableMap.of(BinPackRewriteFilePlanner.REWRITE_ALL, "true"));

    FileRewritePlan<FileGroupInfo, FileScanTask, DataFile, RewriteFileGroup> plan = planner.plan();

    List<RewriteFileGroup> groups = Lists.newArrayList(plan.groups().iterator());
    assertThat(groups).hasSize(3);
    assertThat(groups.stream().mapToInt(RewriteGroupBase::inputFileNum).sum()).isEqualTo(6);
  }

  @Test
  void testUnpartitionedTable() {
    table.updateSpec().removeField("data_bucket").commit();
    table.refresh();
    table
        .newAppend()
        .appendFile(newDataFile("", 10))
        .appendFile(newDataFile("", 20))
        .appendFile(newDataFile("", 30))
        .commit();
    BinPackRewriteFilePlanner planner = new BinPackRewriteFilePlanner(table);
    planner.init(
        ImmutableMap.of(
            BinPackRewriteFilePlanner.MIN_INPUT_FILES,
            "1",
            BinPackRewriteFilePlanner.MIN_FILE_SIZE_BYTES,
            "30"));

    FileRewritePlan<FileGroupInfo, FileScanTask, DataFile, RewriteFileGroup> plan = planner.plan();

    assertThat(plan.totalGroupCount()).isEqualTo(1);
    assertThat(plan.groups().iterator().next().inputFileNum()).isEqualTo(2);
  }

  @Test
  void testEmptyTable() {
    BinPackRewriteFilePlanner planner = new BinPackRewriteFilePlanner(table);
    planner.init(REWRITE_ALL);

    FileRewritePlan<FileGroupInfo, FileScanTask, DataFile, RewriteFileGroup> plan = planner.plan();

    assertThat(table.currentSnapshot()).as("Table must be empty").isNull();
    assertThat(plan.totalGroupCount()).isZero();
  }

  @ParameterizedTest
  @EnumSource(
      value = RewriteJobOrder.class,
      names = {"FILES_DESC", "FILES_ASC", "BYTES_DESC", "BYTES_ASC"})
  void testJobOrder(RewriteJobOrder order) {
    addFiles();
    BinPackRewriteFilePlanner planner = new BinPackRewriteFilePlanner(table);
    planner.init(
        ImmutableMap.of(
            BinPackRewriteFilePlanner.REWRITE_ALL, "true", REWRITE_JOB_ORDER, order.name()));

    FileRewritePlan<FileGroupInfo, FileScanTask, DataFile, RewriteFileGroup> plan = planner.plan();

    List<RewriteFileGroup> groups = Lists.newArrayList(plan.groups().iterator());
    assertThat(groups.stream().map(group -> group.info().partition()).collect(Collectors.toList()))
        .isEqualTo(EXPECTED.get(order));
    assertThat(plan.totalGroupCount()).isEqualTo(3);
    EXPECTED.get(order).forEach(s -> assertThat(plan.groupsInPartition(s)).isEqualTo(1));
  }

  @Test
  void testMaxGroupSize() {
    addFiles();
    BinPackRewriteFilePlanner planner = new BinPackRewriteFilePlanner(table);
    planner.init(
        ImmutableMap.of(
            BinPackRewriteFilePlanner.REWRITE_ALL,
            "true",
            BinPackRewriteFilePlanner.MAX_FILE_GROUP_SIZE_BYTES,
            "10"));

    FileRewritePlan<FileGroupInfo, FileScanTask, DataFile, RewriteFileGroup> plan = planner.plan();

    assertThat(plan.totalGroupCount()).isEqualTo(6);
    assertThat(plan.groupsInPartition(FILE_1.partition())).isEqualTo(3);
    assertThat(plan.groupsInPartition(FILE_4.partition())).isEqualTo(2);
    assertThat(plan.groupsInPartition(FILE_6.partition())).isEqualTo(1);
  }

  @Test
  void testMaxFileGroupInputFiles() {
    addFiles();
    // First, establish baseline without the constraint
    BinPackRewriteFilePlanner baselinePlanner = new BinPackRewriteFilePlanner(table);
    baselinePlanner.init(REWRITE_ALL);
    FileRewritePlan<FileGroupInfo, FileScanTask, DataFile, RewriteFileGroup> baselinePlan =
        baselinePlanner.plan();
    int baselineGroupCount = baselinePlan.totalGroupCount();
    int baselineGroupsInPartition0 = baselinePlan.groupsInPartition(FILE_1.partition());

    // Now test with max-file-group-input-files set to 2, which limits each group to 2 files
    // Partition 0 has 3 files (FILE_1, FILE_2, FILE_3), so it should be split into 2 groups
    // Partition 1 has 2 files (FILE_4, FILE_5), so it should be 1 group
    // Partition 2 has 1 file (FILE_6), so it should be 1 group
    BinPackRewriteFilePlanner constrainedPlanner = new BinPackRewriteFilePlanner(table);
    constrainedPlanner.init(
        ImmutableMap.of(
            BinPackRewriteFilePlanner.REWRITE_ALL,
            "true",
            BinPackRewriteFilePlanner.MAX_FILE_GROUP_INPUT_FILES,
            "2"));

    FileRewritePlan<FileGroupInfo, FileScanTask, DataFile, RewriteFileGroup> constrainedPlan =
        constrainedPlanner.plan();

    // Verify the constraint is honored: should have MORE groups when input files are limited
    assertThat(constrainedPlan.totalGroupCount()).isGreaterThan(baselineGroupCount).isEqualTo(4);
    assertThat(constrainedPlan.groupsInPartition(FILE_1.partition()))
        .isGreaterThan(baselineGroupsInPartition0)
        .isEqualTo(2);
    assertThat(constrainedPlan.groupsInPartition(FILE_4.partition())).isEqualTo(1);
    assertThat(constrainedPlan.groupsInPartition(FILE_6.partition())).isEqualTo(1);
  }

  @Test
  void testFilter() {
    addFiles();
    BinPackRewriteFilePlanner planner =
        new BinPackRewriteFilePlanner(
            table,
            Expressions.or(
                Expressions.equal(Expressions.bucket("data", 16), 0),
                Expressions.equal(Expressions.bucket("data", 16), 2)));
    planner.init(REWRITE_ALL);

    FileRewritePlan<FileGroupInfo, FileScanTask, DataFile, RewriteFileGroup> plan = planner.plan();

    List<RewriteFileGroup> groups = Lists.newArrayList(plan.groups().iterator());
    assertThat(plan.totalGroupCount()).isEqualTo(2);
    assertThat(groups).as("Only partitions for bucket 0 and 2 should be in the plan").hasSize(2);
    assertThat(groups.stream().mapToLong(RewriteFileGroup::inputFileNum).sum())
        .as("Only files matching bucket 0 and 2 should be in the plan")
        .isEqualTo(4);
  }

  @Test
  void testMaxOutputFileSize() {
    addFiles();
    int targetFileSize = 10;
    BinPackRewriteFilePlanner planner = new BinPackRewriteFilePlanner(table);
    planner.init(
        ImmutableMap.of(
            BinPackRewriteFilePlanner.REWRITE_ALL,
            "true",
            BinPackRewriteFilePlanner.TARGET_FILE_SIZE_BYTES,
            String.valueOf(targetFileSize)));

    FileRewritePlan<FileGroupInfo, FileScanTask, DataFile, RewriteFileGroup> plan = planner.plan();

    plan.groups()
        .forEach(
            group ->
                assertThat(group.maxOutputFileSize())
                    .isGreaterThan(targetFileSize)
                    .isLessThan((long) (targetFileSize * MAX_FILE_SIZE_DEFAULT_RATIO)));
  }

  @Test
  void testExpectedOutputFiles() {
    addFiles();
    BinPackRewriteFilePlanner planner = new BinPackRewriteFilePlanner(table);
    planner.init(
        ImmutableMap.of(
            BinPackRewriteFilePlanner.REWRITE_ALL,
            "true",
            BinPackRewriteFilePlanner.TARGET_FILE_SIZE_BYTES,
            "21"));

    FileRewritePlan<FileGroupInfo, FileScanTask, DataFile, RewriteFileGroup> plan = planner.plan();

    List<RewriteFileGroup> groups = Lists.newArrayList(plan.groups().iterator());
    assertThat(groups).hasSize(3);
    for (RewriteFileGroup group : groups) {
      if (FILE_1.partition().equals(group.info().partition())) {
        assertThat(group.expectedOutputFiles()).isEqualTo(2);
      } else if (FILE_4.partition().equals(group.info().partition())) {
        // The result file size is slightly bigger than target, but still below the 10% threshold
        assertThat(group.expectedOutputFiles())
            .as("Should be 1, because the size is below target * 1.1")
            .isEqualTo(1);
      } else if (FILE_6.partition().equals(group.info().partition())) {
        assertThat(group.expectedOutputFiles()).isEqualTo(3);
      } else {
        throw new IllegalStateException("Unexpected partition: " + group.info().partition());
      }
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void testOutputSpec(boolean useOldSpecId) {
    addFiles();
    int oldSpecId = table.spec().specId();
    table.updateSpec().removeField("data_bucket").commit();
    table.newAppend().appendFile(newDataFile("", 10)).commit();
    table.refresh();
    int newSpecId = table.spec().specId();

    Map<String, String> options = Maps.newHashMap(REWRITE_ALL);
    if (useOldSpecId) {
      options.put(RewriteDataFiles.OUTPUT_SPEC_ID, String.valueOf(oldSpecId));
    }

    BinPackRewriteFilePlanner planner = new BinPackRewriteFilePlanner(table);
    planner.init(options);

    FileRewritePlan<FileGroupInfo, FileScanTask, DataFile, RewriteFileGroup> plan = planner.plan();

    plan.groups()
        .forEach(
            group ->
                assertThat(group.outputSpecId()).isEqualTo(useOldSpecId ? oldSpecId : newSpecId));
  }

  @Test
  void testValidOptions() {
    BinPackRewriteFilePlanner planner = new BinPackRewriteFilePlanner(table);

    assertThat(planner.validOptions())
        .as("Planner must report all supported options")
        .isEqualTo(
            ImmutableSet.of(
                BinPackRewriteFilePlanner.TARGET_FILE_SIZE_BYTES,
                BinPackRewriteFilePlanner.MIN_FILE_SIZE_BYTES,
                BinPackRewriteFilePlanner.MAX_FILE_SIZE_BYTES,
                BinPackRewriteFilePlanner.MIN_INPUT_FILES,
                BinPackRewriteFilePlanner.REWRITE_ALL,
                BinPackRewriteFilePlanner.MAX_FILE_GROUP_SIZE_BYTES,
                BinPackRewriteFilePlanner.MAX_FILE_GROUP_INPUT_FILES,
                BinPackRewriteFilePlanner.DELETE_FILE_THRESHOLD,
                BinPackRewriteFilePlanner.DELETE_RATIO_THRESHOLD,
                RewriteDataFiles.REWRITE_JOB_ORDER,
                BinPackRewriteFilePlanner.MAX_FILES_TO_REWRITE,
                BinPackRewriteFilePlanner.REWRITE_NON_DEFAULT_FORMAT));
  }

  @Test
  void testInvalidOption() {
    BinPackRewriteFilePlanner planner = new BinPackRewriteFilePlanner(table);

    Map<String, String> invalidRewriteJobOrderOptions =
        ImmutableMap.of(RewriteDataFiles.REWRITE_JOB_ORDER, "foo");
    assertThatThrownBy(() -> planner.init(invalidRewriteJobOrderOptions))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Invalid rewrite job order name: foo");

    Map<String, String> invalidOutputSpecIdOptions =
        ImmutableMap.of(RewriteDataFiles.OUTPUT_SPEC_ID, String.valueOf(1234));
    assertThatThrownBy(() -> planner.init(invalidOutputSpecIdOptions))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage(
            "Cannot use output spec id 1234 because the table does not contain a reference to this spec-id.");

    Map<String, String> invalidDeleteFileThresholdOptions =
        ImmutableMap.of(BinPackRewriteFilePlanner.DELETE_FILE_THRESHOLD, "-1");
    assertThatThrownBy(() -> planner.init(invalidDeleteFileThresholdOptions))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("'delete-file-threshold' is set to -1 but must be >= 0");

    Map<String, String> negativeDeleteRatioThresholdOptions =
        ImmutableMap.of(BinPackRewriteFilePlanner.DELETE_RATIO_THRESHOLD, "-1");
    assertThatThrownBy(() -> planner.init(negativeDeleteRatioThresholdOptions))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("'delete-ratio-threshold' is set to -1.0 but must be > 0");

    Map<String, String> invalidDeleteRatioThresholdOptions =
        ImmutableMap.of(BinPackRewriteFilePlanner.DELETE_RATIO_THRESHOLD, "127");
    assertThatThrownBy(() -> planner.init(invalidDeleteRatioThresholdOptions))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("'delete-ratio-threshold' is set to 127.0 but must be <= 1");
  }

  @Test
  void testSizeFiltering() {
    BinPackRewriteFilePlanner planner = new BinPackRewriteFilePlanner(table);
    FileScanTask tooSmallTask = new MockFileScanTask(100L);
    FileScanTask optimal = new MockFileScanTask(450);
    FileScanTask tooBigTask = new MockFileScanTask(1000L);
    List<FileScanTask> tasks = ImmutableList.of(tooSmallTask, optimal, tooBigTask);

    Map<String, String> options =
        ImmutableMap.of(
            BinPackRewriteFilePlanner.MIN_FILE_SIZE_BYTES, "250",
            BinPackRewriteFilePlanner.TARGET_FILE_SIZE_BYTES, "500",
            BinPackRewriteFilePlanner.MAX_FILE_SIZE_BYTES, "750");
    planner.init(options);

    Iterable<List<FileScanTask>> groups = planner.planFileGroups(tasks);
    assertThat(groups).as("Must have 1 group").hasSize(1);
    List<FileScanTask> group = Iterables.getOnlyElement(groups);
    assertThat(group).as("Must rewrite 2 files").hasSize(2);
    assertThat(group).containsExactlyInAnyOrder(tooSmallTask, tooBigTask);
  }

  @Test
  void testGroupWithEnoughFiles() {
    BinPackRewriteFilePlanner planner = new BinPackRewriteFilePlanner(table);
    List<FileScanTask> tasks =
        ImmutableList.of(
            new MockFileScanTask(100L),
            new MockFileScanTask(100L),
            new MockFileScanTask(100L),
            new MockFileScanTask(100L));

    Map<String, String> options =
        ImmutableMap.of(
            BinPackRewriteFilePlanner.MIN_INPUT_FILES, "3",
            BinPackRewriteFilePlanner.MIN_FILE_SIZE_BYTES, "150",
            BinPackRewriteFilePlanner.TARGET_FILE_SIZE_BYTES, "1000",
            BinPackRewriteFilePlanner.MAX_FILE_SIZE_BYTES, "5000");
    planner.init(options);

    Iterable<List<FileScanTask>> groups = planner.planFileGroups(tasks);
    assertThat(groups).as("Must have 1 group").hasSize(1);
    List<FileScanTask> group = Iterables.getOnlyElement(groups);
    assertThat(group).as("Must rewrite 4 files").hasSize(4);
  }

  @Test
  void testGroupWithEnoughData() {
    BinPackRewriteFilePlanner planner = new BinPackRewriteFilePlanner(table);
    List<FileScanTask> tasks =
        ImmutableList.of(
            new MockFileScanTask(100L), new MockFileScanTask(100L), new MockFileScanTask(100L));

    Map<String, String> options =
        ImmutableMap.of(
            BinPackRewriteFilePlanner.MIN_FILE_SIZE_BYTES, "200",
            BinPackRewriteFilePlanner.TARGET_FILE_SIZE_BYTES, "250",
            BinPackRewriteFilePlanner.MAX_FILE_SIZE_BYTES, "500");
    planner.init(options);

    Iterable<List<FileScanTask>> groups = planner.planFileGroups(tasks);
    assertThat(groups).as("Must have 1 group").hasSize(1);
    List<FileScanTask> group = Iterables.getOnlyElement(groups);
    assertThat(group).as("Must rewrite 3 files").hasSize(3);
  }

  @Test
  void testFileSizeAboveTarget() {
    BinPackRewriteFilePlanner planner = new BinPackRewriteFilePlanner(table);
    List<FileScanTask> tasks = ImmutableList.of(new MockFileScanTask(2000L));

    Map<String, String> options =
        ImmutableMap.of(
            BinPackRewriteFilePlanner.MIN_FILE_SIZE_BYTES, "200",
            BinPackRewriteFilePlanner.TARGET_FILE_SIZE_BYTES, "250",
            BinPackRewriteFilePlanner.MAX_FILE_SIZE_BYTES, "500");
    planner.init(options);

    Iterable<List<FileScanTask>> groups = planner.planFileGroups(tasks);
    assertThat(groups).as("Must have 1 group").hasSize(1);
    List<FileScanTask> group = Iterables.getOnlyElement(groups);
    assertThat(group).as("Must rewrite big file").hasSize(1);
  }

  @Test
  void testDeleteFileThreshold() {
    BinPackRewriteFilePlanner planner = new BinPackRewriteFilePlanner(table);
    FileScanTask tooManyDeletesTask = MockFileScanTask.mockTaskWithDeletes(1000L, 3);
    FileScanTask optimalTask = MockFileScanTask.mockTaskWithDeletes(1001L, 1);
    List<FileScanTask> tasks = ImmutableList.of(tooManyDeletesTask, optimalTask);

    Map<String, String> options =
        ImmutableMap.of(
            BinPackRewriteFilePlanner.MIN_FILE_SIZE_BYTES, "0",
            BinPackRewriteFilePlanner.DELETE_FILE_THRESHOLD, "2");
    planner.init(options);

    Iterable<List<FileScanTask>> groups = planner.planFileGroups(tasks);
    assertThat(groups).as("Must have 1 group").hasSize(1);
    List<FileScanTask> group = Iterables.getOnlyElement(groups);
    assertThat(group).as("Must rewrite 1 file").hasSize(1);
    assertThat(group).containsExactly(tooManyDeletesTask);
  }

  @Test
  void testDeleteRatioThreshold() {
    BinPackRewriteFilePlanner planner = new BinPackRewriteFilePlanner(table);
    FileScanTask tooManyDeletesTask =
        MockFileScanTask.mockTaskWithFileScopedDeleteRecords(1000L, 100, 1, 20);
    FileScanTask optimalTask =
        MockFileScanTask.mockTaskWithFileScopedDeleteRecords(1001L, 100, 1, 19);
    List<FileScanTask> tasks = ImmutableList.of(tooManyDeletesTask, optimalTask);

    Map<String, String> options =
        ImmutableMap.of(
            BinPackRewriteFilePlanner.MIN_FILE_SIZE_BYTES, "0",
            BinPackRewriteFilePlanner.DELETE_RATIO_THRESHOLD, "0.2");
    planner.init(options);

    Iterable<List<FileScanTask>> groups = planner.planFileGroups(tasks);
    assertThat(groups).as("Must have 1 group").hasSize(1);
    List<FileScanTask> group = Iterables.getOnlyElement(groups);
    assertThat(group).as("Must rewrite 1 file").hasSize(1);
    assertThat(group).containsExactly(tooManyDeletesTask);
  }

  @Test
  public void testInvalidMaxFilesRewriteParam() {
    BinPackRewriteFilePlanner planner = new BinPackRewriteFilePlanner(table);
    Map<String, String> invalidMaxFilesToDeleteOption =
        ImmutableMap.of(BinPackRewriteFilePlanner.MAX_FILES_TO_REWRITE, "0");
    assertThatThrownBy(() -> planner.init(invalidMaxFilesToDeleteOption))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Cannot set max-files-to-rewrite to 0, the value must be positive integer.");

    Map<String, String> negativeMaxFilesToDeleteOption =
        ImmutableMap.of(BinPackRewriteFilePlanner.MAX_FILES_TO_REWRITE, "-2");
    assertThatThrownBy(() -> planner.init(negativeMaxFilesToDeleteOption))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Cannot set max-files-to-rewrite to -2, the value must be positive integer.");
  }

  @Test
  public void textMaxFilesRewriteToOnlyTruncateNeededPartitions() {
    addFiles();
    BinPackRewriteFilePlanner planner = new BinPackRewriteFilePlanner(table);
    Map<String, String> options =
        ImmutableMap.of(
            BinPackRewriteFilePlanner.MAX_FILES_TO_REWRITE,
            "4",
            BinPackRewriteFilePlanner.REWRITE_ALL,
            "true");
    planner.init(options);

    FileRewritePlan<FileGroupInfo, FileScanTask, DataFile, RewriteFileGroup> plan = planner.plan();
    List<RewriteFileGroup> groups = Lists.newArrayList(plan.groups().iterator());

    List<Integer> fileScanTasksListSize =
        groups.stream()
            .map(RewriteGroupBase::fileScanTasks)
            .map(List::size)
            .sorted()
            .collect(Collectors.toList());
    assertThat(fileScanTasksListSize)
        .isIn(Arrays.asList(Arrays.asList(1, 3), Arrays.asList(1, 1, 2), Arrays.asList(2, 2)));
    assertThat(fileScanTasksListSize.stream().reduce(0, Integer::sum)).isEqualTo(4);
  }

  @Test
  public void testRewriteMaxFilesOption() {
    addFiles();
    BinPackRewriteFilePlanner planner = new BinPackRewriteFilePlanner(table);
    Map<String, String> options =
        ImmutableMap.of(
            BinPackRewriteFilePlanner.MAX_FILES_TO_REWRITE,
            "5",
            BinPackRewriteFilePlanner.REWRITE_ALL,
            "true");
    planner.init(options);

    FileRewritePlan<FileGroupInfo, FileScanTask, DataFile, RewriteFileGroup> plan = planner.plan();
    List<RewriteFileGroup> groups = Lists.newArrayList(plan.groups().iterator());

    Integer fileScanTasks =
        groups.stream()
            .map(RewriteGroupBase::fileScanTasks)
            .map(List::size)
            .reduce(0, Integer::sum);
    assertThat(fileScanTasks).isEqualTo(5);
  }

  @Test
  public void testMaxFilesToRewriteUsesCorrectInputSizeForExpectedOutputFiles() {
    // Create files with known sizes where truncation matters for expectedOutputFiles
    DataFile largeFile1 = newDataFile("data_bucket=0", 200);
    DataFile largeFile2 = newDataFile("data_bucket=0", 200);
    DataFile largeFile3 = newDataFile("data_bucket=0", 200);
    table.newAppend().appendFile(largeFile1).appendFile(largeFile2).appendFile(largeFile3).commit();

    BinPackRewriteFilePlanner planner = new BinPackRewriteFilePlanner(table);
    // target=250 means:
    //   Full group (600 bytes): expectedOutputFiles = ceil(600/250) = 3
    //   Truncated to 1 file (200 bytes): expectedOutputFiles = ceil(200/250) = 1
    Map<String, String> options =
        ImmutableMap.of(
            BinPackRewriteFilePlanner.MAX_FILES_TO_REWRITE, "1",
            BinPackRewriteFilePlanner.REWRITE_ALL, "true",
            BinPackRewriteFilePlanner.TARGET_FILE_SIZE_BYTES, "250");
    planner.init(options);

    FileRewritePlan<FileGroupInfo, FileScanTask, DataFile, RewriteFileGroup> plan = planner.plan();
    List<RewriteFileGroup> groups = Lists.newArrayList(plan.groups().iterator());

    assertThat(groups).hasSize(1);
    RewriteFileGroup group = groups.get(0);
    // Only 1 file should be in the group due to max-files-to-rewrite=1
    assertThat(group.inputFileNum()).isEqualTo(1);
    // expectedOutputFiles should be based on the truncated input (200 bytes), not full group (600)
    // ceil(200/250) = 1, NOT ceil(600/250) = 3
    assertThat(group.expectedOutputFiles())
        .as(
            "expectedOutputFiles should be computed from actual files being rewritten (200 bytes),"
                + " not the full group (600 bytes)")
        .isEqualTo(1);
  }

  @Test
  public void testRewriteMaxFilesRewriteGreaterThanTotalFiles() {
    addFiles();
    BinPackRewriteFilePlanner planner = new BinPackRewriteFilePlanner(table);
    Map<String, String> options =
        ImmutableMap.of(
            BinPackRewriteFilePlanner.MAX_FILES_TO_REWRITE,
            "500",
            BinPackRewriteFilePlanner.REWRITE_ALL,
            "true");
    planner.init(options);
    int numFiles = Iterables.size(table.newScan().planFiles());

    FileRewritePlan<FileGroupInfo, FileScanTask, DataFile, RewriteFileGroup> plan = planner.plan();
    List<RewriteFileGroup> groups = Lists.newArrayList(plan.groups().iterator());

    Integer fileScanTasks =
        groups.stream()
            .map(RewriteGroupBase::fileScanTasks)
            .map(List::size)
            .reduce(0, Integer::sum);
    assertThat(fileScanTasks).isLessThanOrEqualTo(numFiles).isLessThanOrEqualTo(500);
  }

  @Test
  void testRewriteNonDefaultFormatDisabledByDefault() {
    FileScanTask avroTask =
        new MockFileScanTask(newDataFile("data_bucket=0", 1000L, FileFormat.AVRO));
    FileScanTask orcTask =
        new MockFileScanTask(newDataFile("data_bucket=0", 1001L, FileFormat.ORC));
    FileScanTask parquetTask =
        new MockFileScanTask(newDataFile("data_bucket=0", 1002L, FileFormat.PARQUET));
    List<FileScanTask> tasks = ImmutableList.of(avroTask, orcTask, parquetTask);

    BinPackRewriteFilePlanner defaultPlanner = new BinPackRewriteFilePlanner(table);
    defaultPlanner.init(ImmutableMap.of(BinPackRewriteFilePlanner.MIN_FILE_SIZE_BYTES, "0"));
    assertThat(defaultPlanner.planFileGroups(tasks)).isEmpty();

    BinPackRewriteFilePlanner explicitFalsePlanner = new BinPackRewriteFilePlanner(table);
    explicitFalsePlanner.init(
        ImmutableMap.of(
            BinPackRewriteFilePlanner.MIN_FILE_SIZE_BYTES,
            "0",
            BinPackRewriteFilePlanner.REWRITE_NON_DEFAULT_FORMAT,
            "false"));
    assertThat(explicitFalsePlanner.planFileGroups(tasks)).isEmpty();
  }

  @Test
  void testRewriteNonDefaultFormat() {
    FileScanTask avroTask =
        new MockFileScanTask(newDataFile("data_bucket=0", 1000L, FileFormat.AVRO));
    FileScanTask orcTask =
        new MockFileScanTask(newDataFile("data_bucket=0", 1001L, FileFormat.ORC));
    FileScanTask parquetTask =
        new MockFileScanTask(newDataFile("data_bucket=0", 1002L, FileFormat.PARQUET));
    List<FileScanTask> tasks = ImmutableList.of(avroTask, orcTask, parquetTask);

    BinPackRewriteFilePlanner planner = new BinPackRewriteFilePlanner(table);
    planner.init(
        ImmutableMap.of(
            BinPackRewriteFilePlanner.MIN_FILE_SIZE_BYTES,
            "0",
            BinPackRewriteFilePlanner.REWRITE_NON_DEFAULT_FORMAT,
            "true"));

    Iterable<List<FileScanTask>> groups = planner.planFileGroups(tasks);
    assertThat(groups).as("Must have 1 group").hasSize(1);
    assertThat(Iterables.getOnlyElement(groups))
        .extracting(task -> task.file().location())
        .containsExactlyInAnyOrder(avroTask.file().location(), orcTask.file().location());
  }

  @Test
  void testRewriteNonDefaultFormatSingleFileBypassesMinInputFiles() {
    FileScanTask avroTask =
        new MockFileScanTask(newDataFile("data_bucket=0", 1000L, FileFormat.AVRO));
    FileScanTask parquetTask =
        new MockFileScanTask(newDataFile("data_bucket=0", 1001L, FileFormat.PARQUET));
    List<FileScanTask> tasks = ImmutableList.of(avroTask, parquetTask);

    BinPackRewriteFilePlanner planner = new BinPackRewriteFilePlanner(table);
    planner.init(
        ImmutableMap.of(
            BinPackRewriteFilePlanner.MIN_FILE_SIZE_BYTES,
            "0",
            BinPackRewriteFilePlanner.MIN_INPUT_FILES,
            "5",
            BinPackRewriteFilePlanner.REWRITE_NON_DEFAULT_FORMAT,
            "true"));

    Iterable<List<FileScanTask>> groups = planner.planFileGroups(tasks);
    assertThat(groups).as("Must have 1 group").hasSize(1);
    assertThat(Iterables.getOnlyElement(groups))
        .extracting(task -> task.file().location())
        .containsExactly(avroTask.file().location());
  }

  @ParameterizedTest
  @ValueSource(strings = {"orc", "ORC"})
  void testRewriteNonDefaultFormatWithExplicitDefaultFormat(String defaultFormat) {
    table.updateProperties().set(TableProperties.DEFAULT_FILE_FORMAT, defaultFormat).commit();
    table.refresh();

    FileScanTask avroTask =
        new MockFileScanTask(newDataFile("data_bucket=0", 1000L, FileFormat.AVRO));
    FileScanTask orcTask =
        new MockFileScanTask(newDataFile("data_bucket=0", 1001L, FileFormat.ORC));
    FileScanTask parquetTask =
        new MockFileScanTask(newDataFile("data_bucket=0", 1002L, FileFormat.PARQUET));
    List<FileScanTask> tasks = ImmutableList.of(avroTask, orcTask, parquetTask);

    BinPackRewriteFilePlanner planner = new BinPackRewriteFilePlanner(table);
    planner.init(
        ImmutableMap.of(
            BinPackRewriteFilePlanner.MIN_FILE_SIZE_BYTES,
            "0",
            BinPackRewriteFilePlanner.REWRITE_NON_DEFAULT_FORMAT,
            "true"));

    Iterable<List<FileScanTask>> groups = planner.planFileGroups(tasks);
    assertThat(groups).as("Must have 1 group").hasSize(1);
    assertThat(Iterables.getOnlyElement(groups))
        .extracting(task -> task.file().location())
        .containsExactlyInAnyOrder(avroTask.file().location(), parquetTask.file().location());
  }

  @Test
  void testRewriteNonDefaultFormatWithSizeThresholds() {
    FileScanTask smallParquetTask =
        new MockFileScanTask(newDataFile("data_bucket=0", 100L, FileFormat.PARQUET));
    FileScanTask optimalParquetTask =
        new MockFileScanTask(newDataFile("data_bucket=0", 450L, FileFormat.PARQUET));
    FileScanTask optimalAvroTask =
        new MockFileScanTask(newDataFile("data_bucket=0", 460L, FileFormat.AVRO));
    List<FileScanTask> tasks =
        ImmutableList.of(smallParquetTask, optimalParquetTask, optimalAvroTask);

    BinPackRewriteFilePlanner planner = new BinPackRewriteFilePlanner(table);
    planner.init(
        ImmutableMap.of(
            BinPackRewriteFilePlanner.MIN_FILE_SIZE_BYTES,
            "250",
            BinPackRewriteFilePlanner.TARGET_FILE_SIZE_BYTES,
            "500",
            BinPackRewriteFilePlanner.MAX_FILE_SIZE_BYTES,
            "750",
            BinPackRewriteFilePlanner.REWRITE_NON_DEFAULT_FORMAT,
            "true"));

    Iterable<List<FileScanTask>> groups = planner.planFileGroups(tasks);
    assertThat(groups).as("Must have 1 group").hasSize(1);
    assertThat(Iterables.getOnlyElement(groups))
        .extracting(task -> task.file().location())
        .containsExactlyInAnyOrder(
            smallParquetTask.file().location(), optimalAvroTask.file().location());
  }

  private void addFiles() {
    table
        .newAppend()
        .appendFile(FILE_1)
        .appendFile(FILE_2)
        .appendFile(FILE_3)
        .appendFile(FILE_4)
        .appendFile(FILE_5)
        .appendFile(FILE_6)
        .commit();
  }

  private static DataFile newDataFile(String partitionPath, long fileSize) {
    return newDataFile(partitionPath, fileSize, FileFormat.PARQUET);
  }

  private static DataFile newDataFile(String partitionPath, long fileSize, FileFormat format) {
    return DataFiles.builder(TestBase.SPEC)
        .withPath(format.addExtension("/path/to/data-" + UUID.randomUUID()))
        .withFormat(format)
        .withFileSizeInBytes(fileSize)
        .withPartitionPath(partitionPath)
        .withRecordCount(1)
        .build();
  }
}
