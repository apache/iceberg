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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assumptions.assumeThat;

import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import org.apache.commons.lang3.StringUtils;
import org.apache.iceberg.ChangelogOperation;
import org.apache.iceberg.DataOperations;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.hive.HiveCatalog;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableList;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.spark.SparkReadOptions;
import org.apache.spark.sql.AnalysisException;
import org.apache.spark.sql.execution.SparkPlan;
import org.apache.spark.sql.internal.SQLConf;
import org.apache.spark.sql.types.StructField;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

public class TestCreateChangelogViewProcedure extends ExtensionsTestBase {
  private static final String DELETE = ChangelogOperation.DELETE.name();
  private static final String INSERT = ChangelogOperation.INSERT.name();
  private static final String UPDATE_BEFORE = ChangelogOperation.UPDATE_BEFORE.name();
  private static final String UPDATE_AFTER = ChangelogOperation.UPDATE_AFTER.name();

  @AfterEach
  public void removeTable() {
    sql("DROP TABLE IF EXISTS %s", tableName);
  }

  public void createTableWithTwoColumns() {
    sql("CREATE TABLE %s (id INT, data STRING) USING iceberg", tableName);
    sql("ALTER TABLE %s ADD PARTITION FIELD data", tableName);
  }

  private void createTableWithThreeColumns() {
    sql("CREATE TABLE %s (id INT, data STRING, age INT) USING iceberg", tableName);
    sql("ALTER TABLE %s ADD PARTITION FIELD id", tableName);
  }

  /** The initial and updated values must encode 0x01 and 0x02 respectively. */
  private void assertBinaryNetChanges(String initial, String updated, String projection) {
    sql("INSERT INTO %s VALUES (1, %s), (2, %s)", tableName, initial, initial);
    sql("INSERT OVERWRITE %s VALUES (1, %s), (2, %s)", tableName, updated, initial);

    List<Object[]> result =
        sql(
            "CALL %s.system.create_changelog_view(table => '%s', net_changes => true)",
            catalogName, tableName);
    String viewName = (String) result.get(0)[0];
    assertEquals(
        "Net changes should contain only the final rows",
        ImmutableList.of(row(1, "02", INSERT), row(2, "01", INSERT)),
        sql("SELECT id, %s, _change_type FROM %s ORDER BY id", projection, viewName));
  }

  private void createTableWithIdentifierField() {
    sql("CREATE TABLE %s (id INT NOT NULL, data STRING) USING iceberg", tableName);
    sql("ALTER TABLE %s SET IDENTIFIER FIELDS id", tableName);
  }

  @Test
  public void testCustomizedViewName() {
    createTableWithTwoColumns();
    sql("INSERT INTO %s VALUES (1, 'a')", tableName);
    sql("INSERT INTO %s VALUES (2, 'b')", tableName);

    Table table = validationCatalog.loadTable(tableIdent);

    Snapshot snap1 = table.currentSnapshot();

    sql("INSERT OVERWRITE %s VALUES (-2, 'b')", tableName);

    table.refresh();

    Snapshot snap2 = table.currentSnapshot();

    sql(
        "CALL %s.system.create_changelog_view("
            + "table => '%s',"
            + "options => map('%s','%s','%s','%s'),"
            + "changelog_view => '%s')",
        catalogName,
        tableName,
        SparkReadOptions.START_SNAPSHOT_ID,
        snap1.snapshotId(),
        SparkReadOptions.END_SNAPSHOT_ID,
        snap2.snapshotId(),
        "cdc_view");

    long rowCount = sql("select * from %s", "cdc_view").stream().count();
    assertThat(rowCount).isEqualTo(2);
  }

  @Test
  public void testNonStandardColumnNames() {
    sql("CREATE TABLE %s (`the id` INT, `the.data` STRING) USING iceberg", tableName);
    sql("ALTER TABLE %s ADD PARTITION FIELD `the.data`", tableName);

    sql("INSERT INTO %s VALUES (1, 'a')", tableName);
    sql("INSERT INTO %s VALUES (2, 'b')", tableName);

    Table table = validationCatalog.loadTable(tableIdent);

    Snapshot snap1 = table.currentSnapshot();

    sql("INSERT OVERWRITE %s VALUES (-2, 'b')", tableName);

    table.refresh();

    Snapshot snap2 = table.currentSnapshot();

    sql(
        "CALL %s.system.create_changelog_view("
            + "table => '%s',"
            + "options => map('%s','%s','%s','%s'),"
            + "changelog_view => '%s')",
        catalogName,
        tableName,
        SparkReadOptions.START_SNAPSHOT_ID,
        snap1.snapshotId(),
        SparkReadOptions.END_SNAPSHOT_ID,
        snap2.snapshotId(),
        "cdc_view");

    var df = spark.sql("select * from cdc_view");
    var fieldNames =
        Arrays.stream(df.schema().fields()).map(StructField::name).collect(Collectors.toList());
    assertThat(fieldNames)
        .containsExactly(
            "the id", "the.data", "_change_type", "_change_ordinal", "_commit_snapshot_id");

    assertThat(df.collectAsList()).hasSize(2);
  }

  @Test
  public void testNoSnapshotIdInput() {
    createTableWithTwoColumns();
    sql("INSERT INTO %s VALUES (1, 'a')", tableName);
    Table table = validationCatalog.loadTable(tableIdent);
    Snapshot snap0 = table.currentSnapshot();

    sql("INSERT INTO %s VALUES (2, 'b')", tableName);
    table.refresh();
    Snapshot snap1 = table.currentSnapshot();

    sql("INSERT OVERWRITE %s VALUES (-2, 'b')", tableName);
    table.refresh();
    Snapshot snap2 = table.currentSnapshot();

    List<Object[]> returns =
        sql(
            "CALL %s.system.create_changelog_view(" + "table => '%s')",
            catalogName, tableName, "cdc_view");

    String viewName = (String) returns.get(0)[0];
    assertEquals(
        "Rows should match",
        ImmutableList.of(
            row(1, "a", INSERT, 0, snap0.snapshotId()),
            row(2, "b", INSERT, 1, snap1.snapshotId()),
            row(-2, "b", INSERT, 2, snap2.snapshotId()),
            row(2, "b", DELETE, 2, snap2.snapshotId())),
        sql("select * from %s order by _change_ordinal, id", viewName));
  }

  @Test
  public void testOnlyStartSnapshotIdInput() {
    createTableWithTwoColumns();
    sql("INSERT INTO %s VALUES (1, 'a')", tableName);
    Table table = validationCatalog.loadTable(tableIdent);
    Snapshot snap0 = table.currentSnapshot();

    sql("INSERT INTO %s VALUES (2, 'b')", tableName);
    table.refresh();
    Snapshot snap1 = table.currentSnapshot();

    sql("INSERT OVERWRITE %s VALUES (-2, 'b')", tableName);
    table.refresh();
    Snapshot snap2 = table.currentSnapshot();

    List<Object[]> returns =
        sql(
            "CALL %s.system.create_changelog_view(table => '%s'," + "options => map('%s', '%s'))",
            catalogName, tableName, SparkReadOptions.START_SNAPSHOT_ID, snap0.snapshotId());

    assertEquals(
        "Rows should match",
        ImmutableList.of(
            row(2, "b", INSERT, 0, snap1.snapshotId()),
            row(-2, "b", INSERT, 1, snap2.snapshotId()),
            row(2, "b", DELETE, 1, snap2.snapshotId())),
        sql("select * from %s order by _change_ordinal, id", returns.get(0)[0]));
  }

  @Test
  public void testOnlyEndTimestampIdInput() {
    createTableWithTwoColumns();
    sql("INSERT INTO %s VALUES (1, 'a')", tableName);
    Table table = validationCatalog.loadTable(tableIdent);
    Snapshot snap0 = table.currentSnapshot();

    sql("INSERT INTO %s VALUES (2, 'b')", tableName);
    table.refresh();
    Snapshot snap1 = table.currentSnapshot();

    sql("INSERT OVERWRITE %s VALUES (-2, 'b')", tableName);

    List<Object[]> returns =
        sql(
            "CALL %s.system.create_changelog_view(table => '%s'," + "options => map('%s', '%s'))",
            catalogName, tableName, SparkReadOptions.END_SNAPSHOT_ID, snap1.snapshotId());

    assertChangelogPlan(
        (String) returns.get(0)[0],
        ImmutableList.of(
            row(1, "a", INSERT, 0, snap0.snapshotId()), row(2, "b", INSERT, 1, snap1.snapshotId())),
        0);
  }

  @Test
  public void testTimestampsBasedQuery() {
    createTableWithTwoColumns();
    long beginning = System.currentTimeMillis();

    sql("INSERT INTO %s VALUES (1, 'a')", tableName);
    Table table = validationCatalog.loadTable(tableIdent);
    Snapshot snap0 = table.currentSnapshot();
    long afterFirstInsert = waitUntilAfter(snap0.timestampMillis());

    sql("INSERT INTO %s VALUES (2, 'b')", tableName);
    table.refresh();
    Snapshot snap1 = table.currentSnapshot();

    sql("INSERT OVERWRITE %s VALUES (-2, 'b')", tableName);
    table.refresh();
    Snapshot snap2 = table.currentSnapshot();

    long afterInsertOverwrite = waitUntilAfter(snap2.timestampMillis());
    List<Object[]> returns =
        sql(
            "CALL %s.system.create_changelog_view(table => '%s', "
                + "options => map('%s', '%s','%s', '%s'))",
            catalogName,
            tableName,
            SparkReadOptions.START_TIMESTAMP,
            beginning,
            SparkReadOptions.END_TIMESTAMP,
            afterInsertOverwrite);

    assertEquals(
        "Rows should match",
        ImmutableList.of(
            row(1, "a", INSERT, 0, snap0.snapshotId()),
            row(2, "b", INSERT, 1, snap1.snapshotId()),
            row(-2, "b", INSERT, 2, snap2.snapshotId()),
            row(2, "b", DELETE, 2, snap2.snapshotId())),
        sql("select * from %s order by _change_ordinal, id", returns.get(0)[0]));

    // query the timestamps starting from the second insert
    returns =
        sql(
            "CALL %s.system.create_changelog_view(table => '%s', "
                + "options => map('%s', '%s', '%s', '%s'))",
            catalogName,
            tableName,
            SparkReadOptions.START_TIMESTAMP,
            afterFirstInsert,
            SparkReadOptions.END_TIMESTAMP,
            afterInsertOverwrite);

    assertEquals(
        "Rows should match",
        ImmutableList.of(
            row(2, "b", INSERT, 0, snap1.snapshotId()),
            row(-2, "b", INSERT, 1, snap2.snapshotId()),
            row(2, "b", DELETE, 1, snap2.snapshotId())),
        sql("select * from %s order by _change_ordinal, id", returns.get(0)[0]));
  }

  @Test
  public void testOnlyStartTimestampInput() {
    createTableWithTwoColumns();
    long beginning = System.currentTimeMillis();

    sql("INSERT INTO %s VALUES (1, 'a')", tableName);
    Table table = validationCatalog.loadTable(tableIdent);
    Snapshot snap0 = table.currentSnapshot();
    long afterFirstInsert = waitUntilAfter(snap0.timestampMillis());

    sql("INSERT INTO %s VALUES (2, 'b')", tableName);
    table.refresh();
    Snapshot snap1 = table.currentSnapshot();

    sql("INSERT OVERWRITE %s VALUES (-2, 'b')", tableName);
    table.refresh();
    Snapshot snap2 = table.currentSnapshot();

    List<Object[]> returns =
        sql(
            "CALL %s.system.create_changelog_view(table => '%s', " + "options => map('%s', '%s'))",
            catalogName, tableName, SparkReadOptions.START_TIMESTAMP, beginning);

    assertEquals(
        "Rows should match",
        ImmutableList.of(
            row(1, "a", INSERT, 0, snap0.snapshotId()),
            row(2, "b", INSERT, 1, snap1.snapshotId()),
            row(-2, "b", INSERT, 2, snap2.snapshotId()),
            row(2, "b", DELETE, 2, snap2.snapshotId())),
        sql("select * from %s order by _change_ordinal, id", returns.get(0)[0]));

    returns =
        sql(
            "CALL %s.system.create_changelog_view(table => '%s', " + "options => map('%s', '%s'))",
            catalogName, tableName, SparkReadOptions.START_TIMESTAMP, afterFirstInsert);

    assertEquals(
        "Rows should match",
        ImmutableList.of(
            row(2, "b", INSERT, 0, snap1.snapshotId()),
            row(-2, "b", INSERT, 1, snap2.snapshotId()),
            row(2, "b", DELETE, 1, snap2.snapshotId())),
        sql("select * from %s order by _change_ordinal, id", returns.get(0)[0]));
  }

  @Test
  public void testOnlyEndTimestampInput() {
    createTableWithTwoColumns();

    sql("INSERT INTO %s VALUES (1, 'a')", tableName);
    Table table = validationCatalog.loadTable(tableIdent);
    Snapshot snap0 = table.currentSnapshot();

    sql("INSERT INTO %s VALUES (2, 'b')", tableName);
    table.refresh();
    Snapshot snap1 = table.currentSnapshot();
    long afterSecondInsert = waitUntilAfter(snap1.timestampMillis());

    sql("INSERT OVERWRITE %s VALUES (-2, 'b')", tableName);

    List<Object[]> returns =
        sql(
            "CALL %s.system.create_changelog_view(table => '%s', " + "options => map('%s', '%s'))",
            catalogName, tableName, SparkReadOptions.END_TIMESTAMP, afterSecondInsert);

    assertEquals(
        "Rows should match",
        ImmutableList.of(
            row(1, "a", INSERT, 0, snap0.snapshotId()), row(2, "b", INSERT, 1, snap1.snapshotId())),
        sql("select * from %s order by _change_ordinal, id", returns.get(0)[0]));
  }

  @Test
  public void testStartTimeStampEndSnapshotId() {
    createTableWithTwoColumns();

    sql("INSERT INTO %s VALUES (1, 'a')", tableName);
    Table table = validationCatalog.loadTable(tableIdent);
    Snapshot snap0 = table.currentSnapshot();
    long afterFirstInsert = waitUntilAfter(snap0.timestampMillis());

    sql("INSERT INTO %s VALUES (2, 'b')", tableName);
    table.refresh();
    Snapshot snap1 = table.currentSnapshot();

    sql("INSERT OVERWRITE %s VALUES (-2, 'b')", tableName);
    table.refresh();
    Snapshot snap2 = table.currentSnapshot();

    List<Object[]> returns =
        sql(
            "CALL %s.system.create_changelog_view(table => '%s', "
                + "options => map('%s', '%s', '%s', '%s'))",
            catalogName,
            tableName,
            SparkReadOptions.START_TIMESTAMP,
            afterFirstInsert,
            SparkReadOptions.END_SNAPSHOT_ID,
            snap2.snapshotId());

    assertEquals(
        "Rows should match",
        ImmutableList.of(
            row(2, "b", INSERT, 0, snap1.snapshotId()),
            row(-2, "b", INSERT, 1, snap2.snapshotId()),
            row(2, "b", DELETE, 1, snap2.snapshotId())),
        sql("select * from %s order by _change_ordinal, id", returns.get(0)[0]));
  }

  @Test
  public void testStartSnapshotIdEndTimestamp() {
    createTableWithTwoColumns();

    sql("INSERT INTO %s VALUES (1, 'a')", tableName);
    Table table = validationCatalog.loadTable(tableIdent);
    Snapshot snap0 = table.currentSnapshot();

    sql("INSERT INTO %s VALUES (2, 'b')", tableName);
    table.refresh();
    Snapshot snap1 = table.currentSnapshot();
    long afterSecondInsert = waitUntilAfter(snap1.timestampMillis());

    sql("INSERT OVERWRITE %s VALUES (-2, 'b')", tableName);
    table.refresh();

    List<Object[]> returns =
        sql(
            "CALL %s.system.create_changelog_view(table => '%s', "
                + "options => map('%s', '%s', '%s', '%s'))",
            catalogName,
            tableName,
            SparkReadOptions.START_SNAPSHOT_ID,
            snap0.snapshotId(),
            SparkReadOptions.END_TIMESTAMP,
            afterSecondInsert);

    assertEquals(
        "Rows should match",
        ImmutableList.of(row(2, "b", INSERT, 0, snap1.snapshotId())),
        sql("select * from %s order by _change_ordinal, id", returns.get(0)[0]));
  }

  @Test
  public void testUpdate() {
    createTableWithTwoColumns();
    sql("ALTER TABLE %s DROP PARTITION FIELD data", tableName);
    sql("ALTER TABLE %s ADD PARTITION FIELD id", tableName);

    sql("INSERT INTO %s VALUES (1, 'a'), (2, 'b')", tableName);
    Table table = validationCatalog.loadTable(tableIdent);
    Snapshot snap1 = table.currentSnapshot();

    sql("INSERT OVERWRITE %s VALUES (3, 'c'), (2, 'd')", tableName);
    table.refresh();
    Snapshot snap2 = table.currentSnapshot();

    List<Object[]> returns =
        sql(
            "CALL %s.system.create_changelog_view(table => '%s', identifier_columns => array('id'))",
            catalogName, tableName);

    String viewName = (String) returns.get(0)[0];
    assertEquals(
        "Rows should match",
        ImmutableList.of(
            row(1, "a", INSERT, 0, snap1.snapshotId()),
            row(2, "b", INSERT, 0, snap1.snapshotId()),
            row(2, "b", UPDATE_BEFORE, 1, snap2.snapshotId()),
            row(2, "d", UPDATE_AFTER, 1, snap2.snapshotId()),
            row(3, "c", INSERT, 1, snap2.snapshotId())),
        sql("select * from %s order by _change_ordinal, id, data", viewName));
  }

  @Test
  public void testUpdateWithIdentifierField() {
    createTableWithIdentifierField();

    sql("INSERT INTO %s VALUES (2, 'b')", tableName);
    Table table = validationCatalog.loadTable(tableIdent);
    Snapshot snap1 = table.currentSnapshot();

    sql("INSERT OVERWRITE %s VALUES (3, 'c'), (2, 'd')", tableName);
    table.refresh();
    Snapshot snap2 = table.currentSnapshot();

    List<Object[]> returns =
        sql(
            "CALL %s.system.create_changelog_view(table => '%s', compute_updates => true)",
            catalogName, tableName);

    String viewName = (String) returns.get(0)[0];
    assertEquals(
        "Rows should match",
        ImmutableList.of(
            row(2, "b", INSERT, 0, snap1.snapshotId()),
            row(2, "b", UPDATE_BEFORE, 1, snap2.snapshotId()),
            row(2, "d", UPDATE_AFTER, 1, snap2.snapshotId()),
            row(3, "c", INSERT, 1, snap2.snapshotId())),
        sql("select * from %s order by _change_ordinal, id, data", viewName));
  }

  @Test
  public void testUpdateWithFilter() {
    createTableWithTwoColumns();
    sql("ALTER TABLE %s DROP PARTITION FIELD data", tableName);
    sql("ALTER TABLE %s ADD PARTITION FIELD id", tableName);

    sql("INSERT INTO %s VALUES (1, 'a'), (2, 'b')", tableName);
    Table table = validationCatalog.loadTable(tableIdent);
    Snapshot snap1 = table.currentSnapshot();

    sql("INSERT OVERWRITE %s VALUES (3, 'c'), (2, 'd')", tableName);
    table.refresh();
    Snapshot snap2 = table.currentSnapshot();

    List<Object[]> returns =
        sql(
            "CALL %s.system.create_changelog_view(table => '%s', identifier_columns => array('id'))",
            catalogName, tableName);

    String viewName = (String) returns.get(0)[0];
    assertEquals(
        "Rows should match",
        ImmutableList.of(
            row(1, "a", INSERT, 0, snap1.snapshotId()),
            row(2, "b", INSERT, 0, snap1.snapshotId()),
            row(2, "b", UPDATE_BEFORE, 1, snap2.snapshotId()),
            row(2, "d", UPDATE_AFTER, 1, snap2.snapshotId())),
        // the predicate on partition columns will filter out the insert of (3, 'c') at the planning
        // phase
        sql("select * from %s where id != 3 order by _change_ordinal, id, data", viewName));
  }

  @Test
  public void testUpdateWithMultipleIdentifierColumns() {
    createTableWithThreeColumns();

    sql("INSERT INTO %s VALUES (1, 'a', 12), (2, 'b', 11)", tableName);
    Table table = validationCatalog.loadTable(tableIdent);
    Snapshot snap1 = table.currentSnapshot();

    sql("INSERT OVERWRITE %s VALUES (3, 'c', 13), (2, 'd', 11), (2, 'e', 12)", tableName);
    table.refresh();
    Snapshot snap2 = table.currentSnapshot();

    List<Object[]> returns =
        sql(
            "CALL %s.system.create_changelog_view("
                + "identifier_columns => array('id','age'),"
                + "table => '%s')",
            catalogName, tableName);

    String viewName = (String) returns.get(0)[0];
    assertEquals(
        "Rows should match",
        ImmutableList.of(
            row(1, "a", 12, INSERT, 0, snap1.snapshotId()),
            row(2, "b", 11, INSERT, 0, snap1.snapshotId()),
            row(2, "b", 11, UPDATE_BEFORE, 1, snap2.snapshotId()),
            row(2, "d", 11, UPDATE_AFTER, 1, snap2.snapshotId()),
            row(2, "e", 12, INSERT, 1, snap2.snapshotId()),
            row(3, "c", 13, INSERT, 1, snap2.snapshotId())),
        sql("select * from %s order by _change_ordinal, id, data", viewName));
  }

  @Test
  public void testRemoveCarryOvers() {
    createTableWithThreeColumns();

    sql("INSERT INTO %s VALUES (1, 'a', 12), (2, 'b', 11), (2, 'e', 12)", tableName);
    Table table = validationCatalog.loadTable(tableIdent);
    Snapshot snap1 = table.currentSnapshot();

    // carry-over row (2, 'e', 12)
    sql("INSERT OVERWRITE %s VALUES (3, 'c', 13), (2, 'd', 11), (2, 'e', 12)", tableName);
    table.refresh();
    Snapshot snap2 = table.currentSnapshot();

    List<Object[]> returns =
        sql(
            "CALL %s.system.create_changelog_view("
                + "identifier_columns => array('id','age'), "
                + "table => '%s')",
            catalogName, tableName);

    String viewName = (String) returns.get(0)[0];
    // the carry-over rows (2, 'e', 12, 'DELETE', 1), (2, 'e', 12, 'INSERT', 1) are removed
    assertEquals(
        "Rows should match",
        ImmutableList.of(
            row(1, "a", 12, INSERT, 0, snap1.snapshotId()),
            row(2, "b", 11, INSERT, 0, snap1.snapshotId()),
            row(2, "e", 12, INSERT, 0, snap1.snapshotId()),
            row(2, "b", 11, UPDATE_BEFORE, 1, snap2.snapshotId()),
            row(2, "d", 11, UPDATE_AFTER, 1, snap2.snapshotId()),
            row(3, "c", 13, INSERT, 1, snap2.snapshotId())),
        sql("select * from %s order by _change_ordinal, id, data", viewName));
  }

  @Test
  public void testRemoveCarryOversWithoutUpdatedRows() {
    createTableWithThreeColumns();

    sql("INSERT INTO %s VALUES (1, 'a', 12), (2, 'b', 11), (2, 'e', 12)", tableName);
    Table table = validationCatalog.loadTable(tableIdent);
    Snapshot snap1 = table.currentSnapshot();

    // carry-over row (2, 'e', 12)
    sql("INSERT OVERWRITE %s VALUES (3, 'c', 13), (2, 'd', 11), (2, 'e', 12)", tableName);
    table.refresh();
    Snapshot snap2 = table.currentSnapshot();

    List<Object[]> returns =
        sql("CALL %s.system.create_changelog_view(table => '%s')", catalogName, tableName);

    String viewName = (String) returns.get(0)[0];

    // the carry-over rows (2, 'e', 12, 'DELETE', 1), (2, 'e', 12, 'INSERT', 1) are removed, even
    // though update-row is not computed
    assertEquals(
        "Rows should match",
        ImmutableList.of(
            row(1, "a", 12, INSERT, 0, snap1.snapshotId()),
            row(2, "b", 11, INSERT, 0, snap1.snapshotId()),
            row(2, "e", 12, INSERT, 0, snap1.snapshotId()),
            row(2, "b", 11, DELETE, 1, snap2.snapshotId()),
            row(2, "d", 11, INSERT, 1, snap2.snapshotId()),
            row(3, "c", 13, INSERT, 1, snap2.snapshotId())),
        sql("select * from %s order by _change_ordinal, id, data", viewName));
  }

  @Test
  public void testNetChangesWithBinaryValues() {
    sql("CREATE TABLE %s (id INT, data BINARY) USING iceberg", tableName);
    assertBinaryNetChanges("X'01'", "X'02'", "hex(data)");
  }

  @Test
  public void testNetChangesWithNestedBinaryValues() {
    sql("CREATE TABLE %s (id INT, data ARRAY<ARRAY<BINARY>>) USING iceberg", tableName);
    assertBinaryNetChanges("array(array(X'01'))", "array(array(X'02'))", "hex(data[0][0])");
  }

  @Test
  public void testNetChangesWithRemoveCarryOvers() {
    // partitioned by id
    createTableWithThreeColumns();

    // insert rows: (1, 'a', 12) (2, 'b', 11) (2, 'e', 12)
    sql("INSERT INTO %s VALUES (1, 'a', 12), (2, 'b', 11), (2, 'e', 12)", tableName);
    Table table = validationCatalog.loadTable(tableIdent);
    Snapshot snap1 = table.currentSnapshot();

    // delete rows: (2, 'b', 11) (2, 'e', 12)
    // insert rows: (3, 'c', 13) (2, 'd', 11) (2, 'e', 12)
    sql("INSERT OVERWRITE %s VALUES (3, 'c', 13), (2, 'd', 11), (2, 'e', 12)", tableName);
    table.refresh();
    Snapshot snap2 = table.currentSnapshot();

    // delete rows: (2, 'd', 11) (2, 'e', 12) (3, 'c', 13)
    // insert rows: (3, 'c', 15) (2, 'e', 12)
    sql("INSERT OVERWRITE %s VALUES (3, 'c', 15), (2, 'e', 12)", tableName);
    table.refresh();
    Snapshot snap3 = table.currentSnapshot();

    // test with all snapshots
    List<Object[]> returns =
        sql(
            "CALL %s.system.create_changelog_view(table => '%s', net_changes => true)",
            catalogName, tableName);

    String viewName = (String) returns.get(0)[0];

    assertEquals(
        "Rows should match",
        ImmutableList.of(
            row(1, "a", 12, INSERT, 0, snap1.snapshotId()),
            row(3, "c", 15, INSERT, 2, snap3.snapshotId()),
            row(2, "e", 12, INSERT, 2, snap3.snapshotId())),
        sql("select * from %s order by _change_ordinal, data", viewName));

    // test with snap2 and snap3
    sql(
        "CALL %s.system.create_changelog_view(table => '%s', "
            + "options => map('start-snapshot-id','%s'), "
            + "net_changes => true)",
        catalogName, tableName, snap1.snapshotId());

    assertEquals(
        "Rows should match",
        ImmutableList.of(
            row(2, "b", 11, DELETE, 0, snap2.snapshotId()),
            row(3, "c", 15, INSERT, 1, snap3.snapshotId())),
        sql("select * from %s order by _change_ordinal, data", viewName));
  }

  @Test
  public void testNetChangesWithComputeUpdates() {
    createTableWithTwoColumns();
    assertThatThrownBy(
            () ->
                sql(
                    "CALL %s.system.create_changelog_view(table => '%s', identifier_columns => array('id'), net_changes => true)",
                    catalogName, tableName))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("Not support net changes with update images");
  }

  @Test
  public void testUpdateWithInComparableType() {
    sql(
        "CREATE TABLE %s (id INT NOT NULL, data MAP<STRING,STRING>, age INT) USING iceberg",
        tableName);

    assertThatThrownBy(
            () ->
                sql("CALL %s.system.create_changelog_view(table => '%s')", catalogName, tableName))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining(
            "Identifier field is required as table contains unorderable columns: [data]");
  }

  @Test
  void insertOnlyAvoidsShuffleAndSort() {
    assertInsertOnlyChanges("", "compute_updates => false", "false");
  }

  @Test
  void insertOnlyUpdatesWithAqeAvoidShuffleAndSort() {
    assertInsertOnlyChanges(
        "PARTITIONED BY (bucket(8, id))", "identifier_columns => array('id')", "true");
  }

  @Test
  void boundedAppendsPreserveViewSchema() {
    sql(
        "CREATE TABLE %s (id INT NOT NULL, `a.b` STRING COMMENT 'label', "
            + "data STRUCT<x: INT, y: STRING>, ```id``` INT) USING iceberg",
        tableName);
    sql("INSERT INTO %s VALUES (1, 'a', named_struct('x', 2, 'y', 'b'), 3)", tableName);
    long snapshotId = validationCatalog.loadTable(tableIdent).currentSnapshot().snapshotId();

    sql(
        "CALL %s.system.create_changelog_view(table => '%s', changelog_view => 'all_changes', "
            + "identifier_columns => array('id'))",
        catalogName, tableName);
    sql(
        "CALL %s.system.create_changelog_view(table => '%s', changelog_view => 'bounded_changes', "
            + "identifier_columns => array('id'), options => map('endSnapshotId', '%s'))",
        catalogName, tableName, snapshotId);

    assertThat(spark.table("bounded_changes").schema().json())
        .isEqualTo(spark.table("all_changes").schema().json());
    assertChangelogPlan("bounded_changes", sql("SELECT * FROM all_changes"), 0);
  }

  @Test
  void boundedUpdatesPreserveColumnsDifferingOnlyInCase() {
    assumeThat(validationCatalog)
        .as("Hive requires case-insensitively unique column names")
        .isNotInstanceOf(HiveCatalog.class);

    String caseSensitive = SQLConf.CASE_SENSITIVE().key();
    withSQLConf(
        Map.of(caseSensitive, "true"),
        () -> {
          sql("CREATE TABLE %s (id INT, c STRING, C STRING) USING iceberg", tableName);
          sql("INSERT INTO %s VALUES (1, 'a', 'b')", tableName);
          long snapshotId = validationCatalog.loadTable(tableIdent).currentSnapshot().snapshotId();

          withSQLConf(
              Map.of(caseSensitive, "false"),
              () ->
                  sql(
                      "CALL %s.system.create_changelog_view(table => '%s', "
                          + "changelog_view => 'bounded_changes', identifier_columns => array('id'), "
                          + "options => map('%s', '%s'))",
                      catalogName, tableName, SparkReadOptions.END_SNAPSHOT_ID, snapshotId));

          assertThat(sql("SELECT * FROM bounded_changes"))
              .containsExactly(row(1, "a", "b", INSERT, 0, snapshotId));
        });
  }

  @Test
  void deleteOnlyAvoidsShuffleAndSort() {
    Snapshot delete = deleteDuplicateRows();
    String view = deleteOnlyView(delete, "compute_updates => false");

    assertChangelogPlan(
        view,
        ImmutableList.of(
            row(1, "a", DELETE, 0, delete.snapshotId()),
            row(1, "a", DELETE, 0, delete.snapshotId())),
        0);
  }

  @Test
  void separateAppendsAndDeletesAvoidShuffleAndSort() {
    createTableWithTwoColumns();
    sql("INSERT INTO %s VALUES (1, 'a')", tableName);
    sql("DELETE FROM %s WHERE data = 'a'", tableName);
    Snapshot delete = validationCatalog.loadTable(tableIdent).currentSnapshot();
    List<Object[]> result =
        sql(
            "CALL %s.system.create_changelog_view(table => '%s', options => map('%s', '%s'))",
            catalogName, tableName, SparkReadOptions.END_SNAPSHOT_ID, delete.snapshotId());

    assertChangelogPlan(
        (String) result.get(0)[0],
        ImmutableList.of(
            row(1, "a", INSERT, 0, delete.parentId()), row(1, "a", DELETE, 1, delete.snapshotId())),
        0);
  }

  @Test
  void deleteOnlyUpdatesRejectDuplicateIdentifiers() {
    Snapshot delete = deleteDuplicateRows();
    String view = deleteOnlyView(delete, "identifier_columns => array('id')");

    assertThatThrownBy(() -> sql("SELECT * FROM %s", view))
        .rootCause()
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("Cannot compute updates because there are multiple rows");
  }

  @Test
  void unboundedViewRemovesCarryoversFromLaterOverwrite() {
    sql("CREATE TABLE %s (id INT, data STRING) USING iceberg", tableName);
    List<Object[]> result =
        sql("CALL %s.system.create_changelog_view(table => '%s')", catalogName, tableName);
    sql("INSERT INTO %s VALUES (1, 'a')", tableName);
    long snapshotId = validationCatalog.loadTable(tableIdent).currentSnapshot().snapshotId();
    sql("INSERT OVERWRITE %s VALUES (1, 'a')", tableName);

    assertEquals(
        "Only the original insert should remain after the overwrite",
        ImmutableList.of(row(1, "a", INSERT, 0, snapshotId)),
        sql("SELECT * FROM %s", result.get(0)[0]));
  }

  @Test
  void boundedEmptyInput() {
    sql("CREATE TABLE %s (id INT, data STRING) USING iceberg", tableName);
    Table table = validationCatalog.loadTable(tableIdent);
    table.newAppend().commit();
    spark.catalog().refreshTable(tableName);
    List<Object[]> result =
        sql(
            "CALL %s.system.create_changelog_view(table => '%s', " + "options => map('%s', '%s'))",
            catalogName,
            tableName,
            SparkReadOptions.END_SNAPSHOT_ID,
            table.currentSnapshot().snapshotId());

    assertChangelogPlan((String) result.get(0)[0], ImmutableList.of(), 0);
  }

  @Test
  void netChangesPreserveDuplicateMetadata() {
    withSQLConf(
        Map.of(SQLConf.ADAPTIVE_EXECUTION_ENABLED().key(), "false"),
        () -> {
          sql("CREATE TABLE %s (id INT, data STRING) USING iceberg", tableName);
          sql("INSERT INTO %s VALUES (1, 'a')", tableName);
          long firstSnapshotId =
              validationCatalog.loadTable(tableIdent).currentSnapshot().snapshotId();
          sql("INSERT INTO %s VALUES (1, 'a')", tableName);
          List<Object[]> result =
              sql(
                  "CALL %s.system.create_changelog_view(table => '%s', net_changes => true, "
                      + "options => map('%s', '%s'))",
                  catalogName,
                  tableName,
                  SparkReadOptions.END_SNAPSHOT_ID,
                  validationCatalog.loadTable(tableIdent).currentSnapshot().snapshotId());

          assertChangelogPlan(
              (String) result.get(0)[0],
              ImmutableList.of(
                  row(1, "a", INSERT, 0, firstSnapshotId), row(1, "a", INSERT, 0, firstSnapshotId)),
              1);
        });
  }

  @Test
  void overwriteBeforeFinalAppendRetainsShuffleAndSort() {
    withSQLConf(
        Map.of(SQLConf.ADAPTIVE_EXECUTION_ENABLED().key(), "false"),
        () -> {
          sql("CREATE TABLE %s (id INT, data STRING) USING iceberg", tableName);
          sql("INSERT INTO %s VALUES (1, 'a'), (2, 'b')", tableName);
          Table table = validationCatalog.loadTable(tableIdent);
          long startSnapshotId = table.currentSnapshot().snapshotId();
          sql("INSERT OVERWRITE %s VALUES (1, 'a'), (2, 'c')", tableName);
          sql("INSERT INTO %s VALUES (3, 'd')", tableName);
          table.refresh();
          Snapshot append = table.currentSnapshot();
          List<Object[]> result =
              sql(
                  "CALL %s.system.create_changelog_view(table => '%s', "
                      + "options => map('%s', '%s', '%s', '%s'))",
                  catalogName,
                  tableName,
                  SparkReadOptions.START_SNAPSHOT_ID,
                  startSnapshotId,
                  SparkReadOptions.END_SNAPSHOT_ID,
                  append.snapshotId());

          assertChangelogPlan(
              (String) result.get(0)[0],
              ImmutableList.of(
                  row(2, "b", DELETE, 0, append.parentId()),
                  row(2, "c", INSERT, 0, append.parentId()),
                  row(3, "d", INSERT, 1, append.snapshotId())),
              1);
        });
  }

  @Test
  void insertOnlyRejectsUnknownIdentifier() {
    sql("CREATE TABLE %s (id INT, data STRING) USING iceberg", tableName);
    sql("INSERT INTO %s VALUES (1, 'a')", tableName);

    assertThatThrownBy(
            () ->
                sql(
                    "CALL %s.system.create_changelog_view(table => '%s', identifier_columns => array('missing'), "
                        + "options => map('%s', '%s'))",
                    catalogName,
                    tableName,
                    SparkReadOptions.END_SNAPSHOT_ID,
                    validationCatalog.loadTable(tableIdent).currentSnapshot().snapshotId()))
        .isInstanceOf(AnalysisException.class)
        .hasMessageContaining("UNRESOLVED_COLUMN");
  }

  @Test
  void insertOnlyPreservesExactIdentifierLookup() {
    sql("CREATE TABLE %s (id INT, data STRING) USING iceberg", tableName);
    sql("INSERT INTO %s VALUES (1, 'a')", tableName);
    List<Object[]> result =
        sql(
            "CALL %s.system.create_changelog_view(table => '%s', identifier_columns => array('`id`'), "
                + "options => map('%s', '%s'))",
            catalogName,
            tableName,
            SparkReadOptions.END_SNAPSHOT_ID,
            validationCatalog.loadTable(tableIdent).currentSnapshot().snapshotId());

    assertThatThrownBy(() -> sql("SELECT * FROM %s", result.get(0)[0]))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("FIELD_NOT_FOUND");
  }

  @Test
  void insertOnlyRejectsUnorderableIdentifier() {
    sql("CREATE TABLE %s (id INT, data MAP<STRING, STRING>) USING iceberg", tableName);
    sql("INSERT INTO %s VALUES (1, map('a', 'b'))", tableName);

    assertThatThrownBy(
            () ->
                sql(
                    "CALL %s.system.create_changelog_view(table => '%s', identifier_columns => array('data'), "
                        + "options => map('%s', '%s'))",
                    catalogName,
                    tableName,
                    SparkReadOptions.END_SNAPSHOT_ID,
                    validationCatalog.loadTable(tableIdent).currentSnapshot().snapshotId()))
        .isInstanceOf(AnalysisException.class)
        .hasMessageContaining("MAP");
  }

  @Test
  void appendsAfterOverwriteWithRewriteAvoidShuffleAndSort() {
    sql("CREATE TABLE %s (id INT, data STRING) USING iceberg", tableName);
    sql("INSERT INTO %s VALUES (1, 'a')", tableName);
    sql("INSERT OVERWRITE %s VALUES (1, 'b')", tableName);
    Table table = validationCatalog.loadTable(tableIdent);
    long startSnapshotId = table.currentSnapshot().snapshotId();
    sql("INSERT INTO %s VALUES (2, 'c')", tableName);
    table.refresh();
    long appendSnapshotId = table.currentSnapshot().snapshotId();
    sql(
        "CALL %s.system.rewrite_data_files(table => '%s', options => map('rewrite-all', 'true'))",
        catalogName, tableName);
    table.refresh();
    assertThat(table.currentSnapshot().operation()).isEqualTo(DataOperations.REPLACE);

    List<Object[]> result =
        sql(
            "CALL %s.system.create_changelog_view(table => '%s', "
                + "options => map('%s', '%s', '%s', '%s'))",
            catalogName,
            tableName,
            SparkReadOptions.START_SNAPSHOT_ID,
            startSnapshotId,
            SparkReadOptions.END_SNAPSHOT_ID,
            table.currentSnapshot().snapshotId());

    assertChangelogPlan(
        (String) result.get(0)[0], ImmutableList.of(row(2, "c", INSERT, 0, appendSnapshotId)), 0);
  }

  @Test
  void insertOnlyOverwriteRetainsShuffleAndSort() {
    withSQLConf(
        Map.of(SQLConf.ADAPTIVE_EXECUTION_ENABLED().key(), "false"),
        () -> {
          sql("CREATE TABLE %s (id INT, data STRING) USING iceberg PARTITIONED BY (id)", tableName);
          sql("INSERT INTO %s VALUES (1, 'a')", tableName);
          Table table = validationCatalog.loadTable(tableIdent);
          long startSnapshotId = table.currentSnapshot().snapshotId();
          sql("INSERT OVERWRITE %s VALUES (2, 'b')", tableName);
          table.refresh();
          long endSnapshotId = table.currentSnapshot().snapshotId();
          assertThat(table.currentSnapshot().operation()).isEqualTo(DataOperations.OVERWRITE);

          List<Object[]> result =
              sql(
                  "CALL %s.system.create_changelog_view(table => '%s', "
                      + "options => map('%s', '%s', '%s', '%s'))",
                  catalogName,
                  tableName,
                  SparkReadOptions.START_SNAPSHOT_ID,
                  startSnapshotId,
                  SparkReadOptions.END_SNAPSHOT_ID,
                  endSnapshotId);

          assertChangelogPlan(
              (String) result.get(0)[0],
              ImmutableList.of(row(2, "b", INSERT, 0, endSnapshotId)),
              1);
        });
  }

  private Snapshot deleteDuplicateRows() {
    createTableWithTwoColumns();
    sql("INSERT INTO %s VALUES (1, 'a'), (1, 'a')", tableName);
    sql("DELETE FROM %s WHERE data = 'a'", tableName);
    Snapshot delete = validationCatalog.loadTable(tableIdent).currentSnapshot();
    assertThat(delete.operation()).isEqualTo(DataOperations.DELETE);
    return delete;
  }

  private String deleteOnlyView(Snapshot delete, String options) {
    List<Object[]> result =
        sql(
            "CALL %s.system.create_changelog_view(table => '%s', %s, "
                + "options => map('%s', '%s', '%s', '%s'))",
            catalogName,
            tableName,
            options,
            SparkReadOptions.START_SNAPSHOT_ID,
            delete.parentId(),
            SparkReadOptions.END_SNAPSHOT_ID,
            delete.snapshotId());
    return (String) result.get(0)[0];
  }

  private void assertInsertOnlyChanges(String partitioning, String options, String aqe) {
    withSQLConf(
        Map.of(SQLConf.ADAPTIVE_EXECUTION_ENABLED().key(), aqe),
        () -> {
          sql("CREATE TABLE %s (id INT, data STRING) USING iceberg %s", tableName, partitioning);
          sql("INSERT INTO %s VALUES (1, 'a'), (1, 'a')", tableName);
          Table table = validationCatalog.loadTable(tableIdent);
          long firstSnapshotId = table.currentSnapshot().snapshotId();
          sql("INSERT INTO %s VALUES (1, 'a'), (2, 'b')", tableName);
          table.refresh();
          long secondSnapshotId = table.currentSnapshot().snapshotId();
          List<Object[]> result =
              sql(
                  "CALL %s.system.create_changelog_view(table => '%s', %s, "
                      + "options => map('%s', '%s'))",
                  catalogName,
                  tableName,
                  options,
                  SparkReadOptions.END_SNAPSHOT_ID,
                  secondSnapshotId);
          sql("INSERT INTO %s VALUES (3, 'c')", tableName);

          assertChangelogPlan(
              (String) result.get(0)[0],
              ImmutableList.of(
                  row(1, "a", INSERT, 0, firstSnapshotId),
                  row(1, "a", INSERT, 0, firstSnapshotId),
                  row(1, "a", INSERT, 1, secondSnapshotId),
                  row(2, "b", INSERT, 1, secondSnapshotId)),
              0);
        });
  }

  private void assertChangelogPlan(
      String view, List<Object[]> expectedRows, int expectedShufflesAndSorts) {
    List<Object[]> actualRows = Lists.newArrayList();
    SparkPlan plan = executeAndKeepPlan(() -> actualRows.addAll(sql("SELECT * FROM %s", view)));

    assertThat(actualRows).containsExactlyInAnyOrderElementsOf(expectedRows);
    assertThat(StringUtils.countMatches(plan.toString(), "Exchange"))
        .as("Changelog shuffles in %s", plan)
        .isEqualTo(expectedShufflesAndSorts);
    assertThat(StringUtils.countMatches(plan.toString(), "Sort ["))
        .as("Changelog sorts in %s", plan)
        .isEqualTo(expectedShufflesAndSorts);
  }
}
