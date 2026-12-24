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

import static org.assertj.core.api.Assertions.assertThat;

import org.apache.flink.streaming.util.OneInputStreamOperatorTestHarness;
import org.apache.flink.streaming.util.ProcessFunctionTestHarnesses;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.flink.maintenance.api.DeleteOrphanFiles;
import org.apache.iceberg.flink.maintenance.api.Trigger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.Parameter;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;

@ParameterizedClass(name = "usePrefixListing = {0}")
@MethodSource("parameters")
class TestListFileSystemFiles extends OperatorTestBase {
  @Parameter(0)
  private boolean usePrefixListing;

  private static Object[][] parameters() {
    return new Object[][] {{true}, {false}};
  }

  @Test
  void testMetadataFilesWithTable() throws Exception {
    Table table = createTable();
    insert(table, 1, "a");
    insert(table, 2, "b");
    insert(table, 3, "c");
    try (OneInputStreamOperatorTestHarness<Trigger, String> testHarness =
        ProcessFunctionTestHarnesses.forProcessFunction(
            new ListFileSystemFiles(
                OperatorTestBase.DUMMY_TABLE_NAME,
                0,
                tableLoader(),
                table.location(),
                0,
                usePrefixListing))) {
      testHarness.open();
      OperatorTestBase.trigger(testHarness);

      assertThat(testHarness.extractOutputValues()).hasSize(11);
      assertThat(testHarness.getSideOutput(DeleteOrphanFiles.ERROR_STREAM)).isNull();
    }
  }

  @Test
  void testMetadataFilesWithPartitionTable() throws Exception {
    Table table = createPartitionedTable();
    insertPartitioned(table, 1, "p1");
    insertPartitioned(table, 2, "p1");
    insertPartitioned(table, 3, "p2");
    insertPartitioned(table, 4, "p2");
    try (OneInputStreamOperatorTestHarness<Trigger, String> testHarness =
        ProcessFunctionTestHarnesses.forProcessFunction(
            new ListFileSystemFiles(
                OperatorTestBase.DUMMY_TABLE_NAME,
                0,
                tableLoader(),
                table.location(),
                0,
                usePrefixListing))) {
      testHarness.open();
      OperatorTestBase.trigger(testHarness);

      assertThat(testHarness.extractOutputValues()).hasSize(14);
      assertThat(testHarness.getSideOutput(DeleteOrphanFiles.ERROR_STREAM)).isNull();
    }
  }

  @Test
  void testMetadataFilesWithEmptyTable() throws Exception {
    Table table = createTable();
    try (OneInputStreamOperatorTestHarness<Trigger, String> testHarness =
        ProcessFunctionTestHarnesses.forProcessFunction(
            new ListFileSystemFiles(
                OperatorTestBase.DUMMY_TABLE_NAME,
                0,
                tableLoader(),
                table.location(),
                0,
                usePrefixListing))) {
      testHarness.open();
      OperatorTestBase.trigger(testHarness);

      assertThat(testHarness.extractOutputValues()).hasSize(2);
      assertThat(testHarness.getSideOutput(DeleteOrphanFiles.ERROR_STREAM)).isNull();
    }
  }

  @Test
  void testNoFilesListedWithGcDisabled() throws Exception {
    Table table = createTable();
    try (OneInputStreamOperatorTestHarness<Trigger, String> testHarness =
        ProcessFunctionTestHarnesses.forProcessFunction(
            new ListFileSystemFiles(
                OperatorTestBase.DUMMY_TABLE_NAME,
                0,
                tableLoader(),
                table.location(),
                0,
                usePrefixListing))) {
      testHarness.open();
      table.updateProperties().set(TableProperties.GC_ENABLED, "false").commit();
      OperatorTestBase.trigger(testHarness);

      assertThat(testHarness.extractOutputValues()).isEmpty();
      assertThat(testHarness.getSideOutput(DeleteOrphanFiles.ERROR_STREAM))
          .extracting(record -> record.getValue().getMessage())
          .containsExactly(
              "Cannot delete orphan files: GC is disabled (deleting files may corrupt other tables)");
    }
  }
}
