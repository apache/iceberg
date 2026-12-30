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

import static org.apache.iceberg.actions.SizeBasedFileRewritePlanner.MAX_FILE_GROUP_INPUT_FILES;
import static org.apache.iceberg.actions.SizeBasedFileRewritePlanner.MIN_INPUT_FILES;
import static org.apache.iceberg.flink.maintenance.operator.RewriteUtil.newDataFiles;
import static org.apache.iceberg.flink.maintenance.operator.RewriteUtil.planDataFileRewrite;
import static org.assertj.core.api.Assertions.assertThat;

import java.nio.file.Path;
import java.time.Duration;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;
import org.apache.flink.api.common.serialization.SerializerConfigImpl;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.core.memory.DataInputDeserializer;
import org.apache.flink.core.memory.DataOutputSerializer;
import org.apache.flink.streaming.util.OneInputStreamOperatorTestHarness;
import org.apache.flink.streaming.util.ProcessFunctionTestHarnesses;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.ContentFile;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.FileContent;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.SnapshotRef;
import org.apache.iceberg.Table;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.flink.CatalogLoader;
import org.apache.iceberg.flink.SimpleDataUtil;
import org.apache.iceberg.flink.TableLoader;
import org.apache.iceberg.flink.TestFixtures;
import org.apache.iceberg.flink.maintenance.api.Trigger;
import org.apache.iceberg.hadoop.HadoopFileIO;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.relocated.com.google.common.collect.Sets;
import org.apache.iceberg.util.SerializableSupplier;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class TestDataFileRewritePlanner extends OperatorTestBase {

  @TempDir private Path lambdaWarehouse;

  @Test
  void testUnpartitioned() throws Exception {
    Set<DataFile> expected = Sets.newHashSetWithExpectedSize(3);
    Table table = createTable();
    insert(table, 1, "a");
    expected.addAll(newDataFiles(table));
    insert(table, 2, "b");
    expected.addAll(newDataFiles(table));
    insert(table, 3, "c");
    expected.addAll(newDataFiles(table));

    List<DataFileRewritePlanner.PlannedGroup> actual = planDataFileRewrite(tableLoader());

    assertThat(actual).hasSize(1);
    assertRewriteFileGroup(actual.get(0), table, expected);
  }

  @Test
  void testPartitioned() throws Exception {
    Set<DataFile> expectedP1 = Sets.newHashSetWithExpectedSize(2);
    Set<DataFile> expectedP2 = Sets.newHashSetWithExpectedSize(2);
    Table table = createPartitionedTable();
    insertPartitioned(table, 1, "p1");
    expectedP1.addAll(newDataFiles(table));
    insertPartitioned(table, 2, "p1");
    expectedP1.addAll(newDataFiles(table));

    insertPartitioned(table, 3, "p2");
    expectedP2.addAll(newDataFiles(table));
    insertPartitioned(table, 4, "p2");
    expectedP2.addAll(newDataFiles(table));

    // This should not participate in compaction, as there is no more files in the partition
    insertPartitioned(table, 5, "p3");

    List<DataFileRewritePlanner.PlannedGroup> actual = planDataFileRewrite(tableLoader());

    assertThat(actual).hasSize(2);
    if (actual.get(0).group().info().partition().get(0, String.class).equals("p1")) {
      assertRewriteFileGroup(actual.get(0), table, expectedP1);
      assertRewriteFileGroup(actual.get(1), table, expectedP2);
    } else {
      assertRewriteFileGroup(actual.get(0), table, expectedP2);
      assertRewriteFileGroup(actual.get(1), table, expectedP1);
    }
  }

  @Test
  void testError() throws Exception {
    Table table = createTable();
    insert(table, 1, "a");
    insert(table, 2, "b");

    try (OneInputStreamOperatorTestHarness<Trigger, DataFileRewritePlanner.PlannedGroup>
        testHarness =
            ProcessFunctionTestHarnesses.forProcessFunction(
                new DataFileRewritePlanner(
                    OperatorTestBase.DUMMY_TABLE_NAME,
                    OperatorTestBase.DUMMY_TABLE_NAME,
                    0,
                    tableLoader(),
                    11,
                    1L,
                    ImmutableMap.of(MIN_INPUT_FILES, "2"),
                    Expressions::alwaysTrue,
                    SnapshotRef.MAIN_BRANCH))) {
      testHarness.open();

      // Cause an exception
      dropTable();

      assertThat(testHarness.getSideOutput(TaskResultAggregator.ERROR_STREAM)).isNull();
      trigger(testHarness);
      assertThat(testHarness.getSideOutput(TaskResultAggregator.ERROR_STREAM)).hasSize(1);
      assertThat(
              testHarness
                  .getSideOutput(TaskResultAggregator.ERROR_STREAM)
                  .poll()
                  .getValue()
                  .getMessage())
          .contains("Table does not exist: ");
    }
  }

  @Test
  void testV2Table() throws Exception {
    Table table = createTableWithDelete();
    update(table, 1, null, "a", "b");
    update(table, 1, "b", "c");

    List<DataFileRewritePlanner.PlannedGroup> actual = planDataFileRewrite(tableLoader());

    assertThat(actual).hasSize(1);
    List<FileScanTask> tasks = actual.get(0).group().fileScanTasks();
    assertThat(tasks).hasSize(2);
    // Find the task with the deletes
    FileScanTask withDelete = tasks.get(0).deletes().isEmpty() ? tasks.get(1) : tasks.get(0);
    assertThat(withDelete.deletes()).hasSize(2);
    assertThat(withDelete.deletes().stream().map(ContentFile::content).collect(Collectors.toList()))
        .containsExactlyInAnyOrder(FileContent.POSITION_DELETES, FileContent.EQUALITY_DELETES);
  }

  @Test
  void testMaxRewriteBytes() throws Exception {
    Table table = createPartitionedTable();
    insertPartitioned(table, 1, "p1");
    insertPartitioned(table, 2, "p1");
    insertPartitioned(table, 3, "p2");
    insertPartitioned(table, 4, "p2");

    // First run with high maxRewriteBytes
    List<DataFileRewritePlanner.PlannedGroup> planWithNoMaxRewriteBytes =
        planDataFileRewrite(tableLoader());
    assertThat(planWithNoMaxRewriteBytes).hasSize(2);

    // Second run with low maxRewriteBytes, the 2nd group should be removed from the plan
    long maxRewriteBytes =
        planWithNoMaxRewriteBytes.get(0).group().fileScanTasks().get(0).sizeBytes()
            + planWithNoMaxRewriteBytes.get(1).group().fileScanTasks().get(0).sizeBytes()
            + 1;
    try (OneInputStreamOperatorTestHarness<Trigger, DataFileRewritePlanner.PlannedGroup>
        testHarness =
            ProcessFunctionTestHarnesses.forProcessFunction(
                new DataFileRewritePlanner(
                    OperatorTestBase.DUMMY_TABLE_NAME,
                    OperatorTestBase.DUMMY_TABLE_NAME,
                    0,
                    tableLoader(),
                    11,
                    maxRewriteBytes,
                    ImmutableMap.of(MIN_INPUT_FILES, "2"),
                    Expressions::alwaysTrue,
                    SnapshotRef.MAIN_BRANCH))) {
      testHarness.open();

      OperatorTestBase.trigger(testHarness);

      assertThat(testHarness.getSideOutput(TaskResultAggregator.ERROR_STREAM)).isNull();
      // Only a single group is planned
      assertThat(testHarness.extractOutputValues()).hasSize(1);
    }
  }

  @Test
  void testMaxFileGroupCount() throws Exception {
    Table table = createPartitionedTable();
    insertPartitioned(table, 1, "p1");
    insertPartitioned(table, 2, "p1");
    insertPartitioned(table, 3, "p2");
    insertPartitioned(table, 4, "p2");
    insertPartitioned(table, 5, "p2");
    insertPartitioned(table, 6, "p2");

    List<DataFileRewritePlanner.PlannedGroup> planWithNoLimit = planDataFileRewrite(tableLoader());
    assertThat(planWithNoLimit).hasSize(2);

    List<DataFileRewritePlanner.PlannedGroup> planWithMaxFileGroupCount =
        planDataFileRewrite(
            tableLoader(), ImmutableMap.of(MIN_INPUT_FILES, "2", MAX_FILE_GROUP_INPUT_FILES, "2"));
    assertThat(planWithMaxFileGroupCount).hasSize(3);
  }

  @Test
  void testBranch() throws Exception {
    Table table = createTable();
    insert(table, 1, "a");
    insert(table, 2, "b");

    String branchName = "test-branch";
    table.manageSnapshots().createBranch(branchName).commit();

    // Insert more data on main only
    insert(table, 3, "c");

    try (OneInputStreamOperatorTestHarness<Trigger, DataFileRewritePlanner.PlannedGroup>
        testHarness =
            ProcessFunctionTestHarnesses.forProcessFunction(
                new DataFileRewritePlanner(
                    OperatorTestBase.DUMMY_TABLE_NAME,
                    OperatorTestBase.DUMMY_TABLE_NAME,
                    0,
                    tableLoader(),
                    11,
                    10_000_000L,
                    ImmutableMap.of(MIN_INPUT_FILES, "2"),
                    Expressions::alwaysTrue,
                    branchName))) {
      testHarness.open();

      trigger(testHarness);

      assertThat(testHarness.getSideOutput(TaskResultAggregator.ERROR_STREAM)).isNull();
      List<DataFileRewritePlanner.PlannedGroup> planned = testHarness.extractOutputValues();
      assertThat(planned).hasSize(1);
      // Branch has 2 files, main has 3
      assertThat(planned.get(0).group().fileScanTasks()).hasSize(2);
      assertThat(planned.get(0).branch()).isEqualTo(branchName);
    }
  }

  @Test
  void testFilterSupplierWithTimestamp() throws Exception {
    Table table = createTableWithTimestampWithoutZone();

    LocalDateTime oldTs = LocalDateTime.now().minusDays(10);
    insertWithTimestampWithoutZone(table, 1, "old_a", oldTs);
    insertWithTimestampWithoutZone(table, 2, "old_b", oldTs);

    LocalDateTime recentTs = LocalDateTime.now().minusHours(1);
    insertWithTimestampWithoutZone(table, 3, "new_a", recentTs);
    insertWithTimestampWithoutZone(table, 4, "new_b", recentTs);

    try (OneInputStreamOperatorTestHarness<Trigger, DataFileRewritePlanner.PlannedGroup>
        testHarness =
            ProcessFunctionTestHarnesses.forProcessFunction(
                new DataFileRewritePlanner(
                    OperatorTestBase.DUMMY_TABLE_NAME,
                    OperatorTestBase.DUMMY_TABLE_NAME,
                    0,
                    tableLoader(),
                    11,
                    10_000_000L,
                    ImmutableMap.of(MIN_INPUT_FILES, "2"),
                    () ->
                        Expressions.greaterThanOrEqual(
                            "ts",
                            LocalDateTime.now(ZoneOffset.UTC).minus(Duration.ofDays(3)).toString()),
                    SnapshotRef.MAIN_BRANCH))) {
      testHarness.open();

      trigger(testHarness);

      assertThat(testHarness.getSideOutput(TaskResultAggregator.ERROR_STREAM)).isNull();
      List<DataFileRewritePlanner.PlannedGroup> planned = testHarness.extractOutputValues();

      assertThat(planned).hasSize(1);
      assertThat(planned.get(0).group().fileScanTasks()).hasSize(2);
    }
  }

  /** The planned groups are sent to the runner, serialized by Flink with Kryo. */
  @Test
  void testPlannedGroupSerialization() throws Exception {
    Set<DataFile> expected = Sets.newHashSetWithExpectedSize(2);
    Table table = createTable();
    insert(table, 1, "a");
    expected.addAll(newDataFiles(table));
    insert(table, 2, "b");
    expected.addAll(newDataFiles(table));

    DataFileRewritePlanner.PlannedGroup received =
        serializeAndDeserialize(planDataFileRewrite(tableLoader()).get(0));

    assertRewriteFileGroup(received, table, expected);
    assertThat(received.branch()).isEqualTo(SnapshotRef.MAIN_BRANCH);
  }

  /**
   * S3FileIO holds a lambda, which Kryo cannot serialize: "KryoException: can't get field offset on
   * a hidden class: ... S3FileIO$$Lambda ... arg$1", logged as "Failed to plan data file rewrite
   * groups".
   */
  @Test
  void testPlannedGroupSerializationWhenTheFileIOHoldsALambda() throws Exception {
    CatalogLoader catalogLoader =
        CatalogLoader.hadoop(
            "lambda-io",
            new Configuration(),
            ImmutableMap.of(
                CatalogProperties.WAREHOUSE_LOCATION,
                lambdaWarehouse.toString(),
                CatalogProperties.FILE_IO_IMPL,
                LambdaHoldingFileIO.class.getName()));
    Table table =
        catalogLoader
            .loadCatalog()
            .createTable(
                TestFixtures.TABLE_IDENTIFIER,
                SimpleDataUtil.SCHEMA,
                PartitionSpec.unpartitioned());
    assertThat(table.io()).isInstanceOf(LambdaHoldingFileIO.class);
    Set<DataFile> expected = Sets.newHashSetWithExpectedSize(2);
    insert(table, 1, "a");
    expected.addAll(newDataFiles(table));
    insert(table, 2, "b");
    expected.addAll(newDataFiles(table));

    DataFileRewritePlanner.PlannedGroup received =
        serializeAndDeserialize(
            planDataFileRewrite(
                    TableLoader.fromCatalog(catalogLoader, TestFixtures.TABLE_IDENTIFIER))
                .get(0));

    assertRewriteFileGroup(received, table, expected);
    assertThat(received.table().io()).isInstanceOf(LambdaHoldingFileIO.class);
  }

  private static DataFileRewritePlanner.PlannedGroup serializeAndDeserialize(
      DataFileRewritePlanner.PlannedGroup group) throws Exception {
    TypeSerializer<DataFileRewritePlanner.PlannedGroup> serializer =
        TypeInformation.of(DataFileRewritePlanner.PlannedGroup.class)
            .createSerializer(new SerializerConfigImpl());
    DataOutputSerializer out = new DataOutputSerializer(1024);
    serializer.serialize(group, out);
    return serializer.deserialize(new DataInputDeserializer(out.getCopyOfBuffer()));
  }

  void assertRewriteFileGroup(
      DataFileRewritePlanner.PlannedGroup plannedGroup, Table table, Set<DataFile> files) {
    assertThat(plannedGroup.table().currentSnapshot().snapshotId())
        .isEqualTo(table.currentSnapshot().snapshotId());
    assertThat(plannedGroup.groupsPerCommit()).isEqualTo(1);
    assertThat(
            plannedGroup.group().fileScanTasks().stream()
                .map(s -> s.file().location())
                .collect(Collectors.toSet()))
        .containsExactlyInAnyOrderElementsOf(
            files.stream().map(ContentFile::location).collect(Collectors.toList()));
  }

  /**
   * A FileIO that holds a lambda in a field, as {@code S3FileIO} does. A lambda is a hidden class
   * on Java 17, which Kryo cannot serialize. Public, with the default constructor, as the catalog
   * loads it by reflection.
   */
  public static class LambdaHoldingFileIO extends HadoopFileIO {
    private final String captured = "client";
    private final SerializableSupplier<String> supplier = () -> captured;
  }
}
