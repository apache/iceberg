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
package org.apache.iceberg.spark.extensions;

import static org.apache.iceberg.spark.data.TestHelpers.dataFiles;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.tuple;

import java.util.List;
import java.util.function.UnaryOperator;
import org.apache.iceberg.AppendFiles;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.DeleteFiles;
import org.apache.iceberg.Metrics;
import org.apache.iceberg.Table;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableList;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

class TestRepairTableProcedure extends ExtensionsTestBase {

  @AfterEach
  void removeTable() {
    sql("DROP TABLE IF EXISTS %s", tableName);
  }

  @Test
  void repairIncorrectRecordCount() {
    commitCorruptCopies(copy -> copy.withRecordCount(100));

    List<Object[]> output = sql("CALL %s.system.repair_table('%s')", catalogName, tableIdent);

    assertEquals("Procedure output must match", ImmutableList.of(row(1, 2L)), output);
    assertThat(dataFiles(loadTable())).extracting(DataFile::recordCount).containsExactly(1L, 1L);
  }

  @Test
  void dryRunDoesNotCommit() {
    commitCorruptCopies(copy -> copy.withRecordCount(100));
    long snapshotId = loadTable().currentSnapshot().snapshotId();

    List<Object[]> output =
        sql("CALL %s.system.repair_table(table => '%s', dry_run => true)", catalogName, tableIdent);

    assertEquals("Procedure output must match", ImmutableList.of(row(1, 2L)), output);
    assertThat(loadTable().currentSnapshot().snapshotId()).isEqualTo(snapshotId);
  }

  @Test
  void repairSkipsColumnMetricsByDefault() {
    commitCorruptCopies(copy -> copy.withMetrics(new Metrics(1L)));
    long snapshotId = loadTable().currentSnapshot().snapshotId();

    List<Object[]> output = sql("CALL %s.system.repair_table('%s')", catalogName, tableIdent);

    assertEquals("Procedure output must match", ImmutableList.of(row(0, 0L)), output);
    assertThat(loadTable().currentSnapshot().snapshotId()).isEqualTo(snapshotId);
  }

  @Test
  void repairColumnMetricsWhenEnabled() {
    List<DataFile> files = commitCorruptCopies(copy -> copy.withMetrics(new Metrics(1L)));

    List<Object[]> output =
        sql(
            "CALL %s.system.repair_table(table => '%s', repair_column_metrics => true)",
            catalogName, tableIdent);

    assertEquals("Procedure output must match", ImmutableList.of(row(1, 2L)), output);
    assertThat(dataFiles(loadTable()))
        .extracting(
            DataFile::location,
            DataFile::columnSizes,
            DataFile::valueCounts,
            DataFile::nullValueCounts,
            DataFile::lowerBounds,
            DataFile::upperBounds)
        .containsExactlyInAnyOrderElementsOf(
            files.stream()
                .map(
                    file ->
                        tuple(
                            file.location(),
                            file.columnSizes(),
                            file.valueCounts(),
                            file.nullValueCounts(),
                            file.lowerBounds(),
                            file.upperBounds()))
                .toList());
  }

  private List<DataFile> commitCorruptCopies(UnaryOperator<DataFiles.Builder> corruption) {
    sql("CREATE TABLE %s (id bigint, data string) USING iceberg", tableName);
    sql("INSERT INTO TABLE %s VALUES (1, 'a')", tableName);
    sql("INSERT INTO TABLE %s VALUES (2, 'b')", tableName);

    Table table = loadTable();
    List<DataFile> files = dataFiles(table);
    DeleteFiles delete = table.newDelete();
    files.forEach(delete::deleteFile);
    delete.commit();

    // both copies go in one manifest, so the two counts in the output differ
    AppendFiles append = table.newFastAppend();
    files.forEach(
        file ->
            append.appendFile(
                corruption.apply(DataFiles.builder(table.spec()).copy(file)).build()));
    append.commit();

    return files;
  }

  private Table loadTable() {
    return validationCatalog.loadTable(tableIdent);
  }
}
