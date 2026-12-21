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

import java.util.List;
import java.util.Map;
import org.apache.commons.lang3.StringUtils;
import org.apache.iceberg.ChangelogOperation;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.spark.SparkCatalogConfig;
import org.apache.iceberg.spark.SparkSQLProperties;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.execution.SparkPlan;
import org.apache.spark.sql.execution.datasources.v2.BatchScanExec;
import org.apache.spark.sql.internal.SQLConf;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class TestChangelogDistribution extends ExtensionsTestBase {

  private static final String DELETE = ChangelogOperation.DELETE.name();
  private static final String INSERT = ChangelogOperation.INSERT.name();
  private static final String UPDATE_BEFORE = ChangelogOperation.UPDATE_BEFORE.name();
  private static final String UPDATE_AFTER = ChangelogOperation.UPDATE_AFTER.name();

  private static final Map<String, String> CHANGELOG_GROUPING_CONF =
      Map.of(
          SparkSQLProperties.PRESERVE_DATA_GROUPING,
          "true",
          SQLConf.V2_BUCKETING_ENABLED().key(),
          "true",
          SQLConf.ADAPTIVE_EXECUTION_ENABLED().key(),
          "false",
          SQLConf.PARTITION_OVERWRITE_MODE().key(),
          "static");

  private static final Map<String, String> SINGLE_SPLIT_TABLE_PROPERTIES =
      Map.of(
          TableProperties.SPLIT_SIZE, "16777216", TableProperties.SPLIT_OPEN_FILE_COST, "16777216");

  private static final String UPDATE_OPTIONS =
      "compute_updates => true, identifier_columns => array('id')";

  private static final List<Row> UPDATE_ROWS =
      List.of(
          RowFactory.create(1, "a", UPDATE_BEFORE, 0),
          RowFactory.create(1, "c", UPDATE_AFTER, 0),
          RowFactory.create(1, "c", UPDATE_BEFORE, 1),
          RowFactory.create(1, "d", UPDATE_AFTER, 1));

  protected static Object[][] parameters() {
    return new Object[][] {
      {
        SparkCatalogConfig.HIVE.catalogName(),
        SparkCatalogConfig.HIVE.implementation(),
        SparkCatalogConfig.HIVE.properties()
      }
    };
  }

  @AfterEach
  void removeTable() {
    sql("DROP VIEW IF EXISTS table_changes");
    sql("DROP TABLE IF EXISTS %s", tableName);
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void bucketedUpdatesAvoidShuffle(boolean aqeEnabled) {
    assertGroupedChangelog(
        Map.of(SQLConf.ADAPTIVE_EXECUTION_ENABLED().key(), Boolean.toString(aqeEnabled)),
        "bucket(8, id)",
        UPDATE_OPTIONS,
        UPDATE_ROWS,
        0);
  }

  @Test
  void truncatePreservesBucketGroupingOnSameColumn() {
    assertGroupedChangelog(
        Map.of(), "bucket(8, id), truncate(1, id)", UPDATE_OPTIONS, UPDATE_ROWS, 0);
  }

  @Test
  void bucketedCarryoversAvoidShuffle() {
    assertGroupedChangelog(
        Map.of(),
        "bucket(8, id)",
        "compute_updates => false",
        List.of(
            RowFactory.create(1, "a", DELETE, 0),
            RowFactory.create(1, "c", INSERT, 0),
            RowFactory.create(1, "c", DELETE, 1),
            RowFactory.create(1, "d", INSERT, 1)),
        0);
  }

  @Test
  void bucketedNetChangesAvoidShuffle() {
    assertGroupedChangelog(
        Map.of(),
        "bucket(8, id)",
        "net_changes => true",
        List.of(RowFactory.create(1, "a", DELETE, 0), RowFactory.create(1, "d", INSERT, 1)),
        0);
  }

  @ParameterizedTest
  @ValueSource(strings = {"compute_updates => false", "net_changes => true"})
  void nestedPartitionFieldPreservesBucketGrouping(String options) {
    withSQLConf(
        CHANGELOG_GROUPING_CONF,
        () -> {
          sql(
              "CREATE TABLE %s (id INT, data STRUCT<item: INT>) USING iceberg "
                  + "PARTITIONED BY (bucket(8, id), data.item) TBLPROPERTIES (%s)",
              tableName, tablePropsAsString(SINGLE_SPLIT_TABLE_PROPERTIES));
          sql(
              "INSERT INTO %s VALUES (1, named_struct('item', 10)), (2, named_struct('item', 20))",
              tableName);
          long startSnapshotId =
              validationCatalog.loadTable(tableIdent).currentSnapshot().snapshotId();
          sql(
              "INSERT OVERWRITE %s VALUES (1, named_struct('item', 11)), (2, named_struct('item', 20))",
              tableName);

          assertChangelog(
              startSnapshotId,
              options,
              List.of(
                  RowFactory.create(1, RowFactory.create(10), DELETE, 0),
                  RowFactory.create(1, RowFactory.create(11), INSERT, 0)),
              0);
        });
  }

  @Test
  void strictClusteringRetainsShuffle() {
    assertGroupedChangelog(
        Map.of(SQLConf.REQUIRE_ALL_CLUSTER_KEYS_FOR_DISTRIBUTION().key(), "true"),
        "bucket(1, id)",
        UPDATE_OPTIONS,
        UPDATE_ROWS,
        1);
  }

  @Test
  void disabledGroupingRetainsShuffle() {
    assertGroupedChangelog(
        Map.of(SparkSQLProperties.PRESERVE_DATA_GROUPING, "false"),
        "bucket(8, id)",
        UPDATE_OPTIONS,
        UPDATE_ROWS,
        1);
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void updatesAcrossPartitionsUseCommonBucket(boolean aqeEnabled) {
    assertGroupedChangelog(
        Map.of(
            SQLConf.ADAPTIVE_EXECUTION_ENABLED().key(),
            Boolean.toString(aqeEnabled),
            SQLConf.V2_BUCKETING_ALLOW_JOIN_KEYS_SUBSET_OF_PARTITION_KEYS().key(),
            "true"),
        "bucket(8, id), data",
        UPDATE_OPTIONS,
        UPDATE_ROWS,
        0);
  }

  @Test
  void disabledBucketingRetainsShuffle() {
    assertGroupedChangelog(
        Map.of(SQLConf.V2_BUCKETING_ENABLED().key(), "false"),
        "bucket(8, id)",
        UPDATE_OPTIONS,
        UPDATE_ROWS,
        1);
  }

  @ParameterizedTest
  @ValueSource(strings = {"data", "truncate(1, id)"})
  void unusablePartitionFieldDoesNotSplitScan(String partitioning) {
    withSQLConf(
        CHANGELOG_GROUPING_CONF,
        () -> {
          sql(
              "CREATE TABLE %s (id INT, data STRING) USING iceberg PARTITIONED BY (%s)",
              tableName, partitioning);
          sql("INSERT INTO %s VALUES (1, 'a'), (2, 'b')", tableName);
          long startSnapshotId =
              validationCatalog.loadTable(tableIdent).currentSnapshot().snapshotId();
          overwriteChangelogRows();

          SparkPlan plan = assertChangelog(startSnapshotId, UPDATE_OPTIONS, UPDATE_ROWS, 1);
          assertThat(SparkPlanUtil.collectBatchScans(plan))
              .singleElement()
              .isInstanceOfSatisfying(
                  BatchScanExec.class, scan -> assertThat(scan.inputPartitions().size()).isOne());
        });
  }

  @Test
  void explicitRepartitionOfChangesRetainsShuffle() {
    withSQLConf(
        CHANGELOG_GROUPING_CONF,
        () -> {
          createInitialChangelogSnapshot("bucket(8, id)");
          SparkPlan plan =
              executeAndKeepPlan("SELECT /*+ REPARTITION(id) */ * FROM %s.changes", tableName);
          assertThat(plan.toString()).contains("REPARTITION_BY_COL");
        });
  }

  @Test
  void incompatibleBucketsRetainShuffle() {
    withSQLConf(
        CHANGELOG_GROUPING_CONF,
        () -> {
          long startSnapshotId = createInitialChangelogSnapshot("bucket(8, id)");
          sql(
              "ALTER TABLE %s REPLACE PARTITION FIELD bucket(8, id) WITH bucket(16, id)",
              tableName);
          overwriteChangelogRows();
          assertChangelog(startSnapshotId, UPDATE_OPTIONS, UPDATE_ROWS, 1);
        });
  }

  @Test
  void includesLaterCommits() {
    withSQLConf(
        CHANGELOG_GROUPING_CONF,
        () -> {
          long startSnapshotId = createInitialChangelogSnapshot("bucket(8, id)");
          overwriteChangelogRows();
          List<Object[]> result =
              sql(
                  "CALL %s.system.create_changelog_view(table => '%s', "
                      + "options => map('start-snapshot-id', '%s'), %s)",
                  catalogName, tableName, startSnapshotId, UPDATE_OPTIONS);
          String viewName = (String) result.get(0)[0];

          assertThat(changelogRows(viewName)).containsExactlyInAnyOrderElementsOf(UPDATE_ROWS);

          sql("INSERT INTO %s VALUES (3, 'e')", tableName);

          List<Row> expectedRows = Lists.newArrayList(UPDATE_ROWS);
          expectedRows.add(RowFactory.create(3, "e", INSERT, 2));
          assertThat(changelogRows(viewName)).containsExactlyInAnyOrderElementsOf(expectedRows);
        });
  }

  @Test
  void netChangesAfterDroppingLastColumn() {
    withSQLConf(
        CHANGELOG_GROUPING_CONF,
        () -> {
          sql("CREATE TABLE %s (id INT) USING iceberg", tableName);
          sql("INSERT INTO %s VALUES (1)", tableName);
          validationCatalog.loadTable(tableIdent).updateSchema().deleteColumn("id").commit();
          sql("REFRESH TABLE %s", tableName);

          List<Object[]> result =
              sql(
                  "CALL %s.system.create_changelog_view(table => '%s', net_changes => true)",
                  catalogName, tableName);
          String viewName = (String) result.get(0)[0];

          assertThat(spark.table(viewName).select("_change_type").collectAsList())
              .containsExactly(RowFactory.create(INSERT));
        });
  }

  @Test
  void emptyTableIncludesLaterCommits() {
    withSQLConf(
        CHANGELOG_GROUPING_CONF,
        () -> {
          sql(
              "CREATE TABLE %s (id INT, data STRING) USING iceberg PARTITIONED BY (bucket(8, id))",
              tableName);
          List<Object[]> result =
              sql("CALL %s.system.create_changelog_view(table => '%s')", catalogName, tableName);
          String viewName = (String) result.get(0)[0];

          assertThat(spark.table(viewName).collectAsList()).isEmpty();

          sql("INSERT INTO %s VALUES (1, 'a')", tableName);

          assertThat(spark.table(viewName).select("id", "data", "_change_type").collectAsList())
              .containsExactly(RowFactory.create(1, "a", INSERT));
        });
  }

  @Test
  void respectsEndSnapshotAfterLaterCommits() {
    withSQLConf(
        CHANGELOG_GROUPING_CONF,
        () -> {
          long startSnapshotId = createInitialChangelogSnapshot("bucket(8, id)");
          overwriteChangelogRows();
          long endSnapshotId =
              validationCatalog.loadTable(tableIdent).currentSnapshot().snapshotId();
          List<Object[]> result =
              sql(
                  "CALL %s.system.create_changelog_view(table => '%s', "
                      + "options => map('start-snapshot-id', '%s', 'end-snapshot-id', '%s'), %s)",
                  catalogName, tableName, startSnapshotId, endSnapshotId, UPDATE_OPTIONS);
          String viewName = (String) result.get(0)[0];

          sql("INSERT INTO %s VALUES (3, 'e')", tableName);

          assertThat(changelogRows(viewName)).containsExactlyInAnyOrderElementsOf(UPDATE_ROWS);
        });
  }

  private void assertGroupedChangelog(
      Map<String, String> confOverrides,
      String partitioning,
      String options,
      List<Row> expectedRows,
      int expectedShuffles) {

    Map<String, String> conf = Maps.newHashMap(CHANGELOG_GROUPING_CONF);
    conf.putAll(confOverrides);
    withSQLConf(
        conf,
        () -> {
          long startSnapshotId = createInitialChangelogSnapshot(partitioning);
          overwriteChangelogRows();
          assertChangelog(startSnapshotId, options, expectedRows, expectedShuffles);
        });
  }

  private long createInitialChangelogSnapshot(String partitioning) {
    // Matching rows must cross input partitions to exercise grouping before comparison.
    sql(
        "CREATE TABLE %s (id INT, data STRING) USING iceberg PARTITIONED BY (%s) TBLPROPERTIES (%s)",
        tableName, partitioning, tablePropsAsString(SINGLE_SPLIT_TABLE_PROPERTIES));
    sql("INSERT INTO %s VALUES (1, 'a'), (2, 'b')", tableName);
    return validationCatalog.loadTable(tableIdent).currentSnapshot().snapshotId();
  }

  private void overwriteChangelogRows() {
    sql("INSERT OVERWRITE %s VALUES (1, 'c'), (2, 'b')", tableName);
    sql("INSERT OVERWRITE %s VALUES (1, 'd'), (2, 'b')", tableName);
  }

  private SparkPlan assertChangelog(
      long startSnapshotId, String options, List<Row> expectedRows, int expectedShuffles) {
    List<Object[]> result =
        sql(
            "CALL %s.system.create_changelog_view(table => '%s', "
                + "options => map('start-snapshot-id', '%s'), %s)",
            catalogName, tableName, startSnapshotId, options);
    String viewName = (String) result.get(0)[0];
    Dataset<Row> changes =
        spark.sql("SELECT id, data, _change_type, _change_ordinal FROM " + viewName);

    List<Row> actualRows = Lists.newArrayList();
    SparkPlan plan = executeAndKeepPlan(() -> actualRows.addAll(changes.collectAsList()));

    assertThat(actualRows).containsExactlyInAnyOrderElementsOf(expectedRows);
    assertThat(StringUtils.countMatches(plan.toString(), "Exchange"))
        .as("Number of changelog shuffles in %s", plan)
        .isEqualTo(expectedShuffles);
    return plan;
  }

  private List<Row> changelogRows(String viewName) {
    return spark
        .table(viewName)
        .select("id", "data", "_change_type", "_change_ordinal")
        .collectAsList();
  }
}
