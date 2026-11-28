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
package org.apache.iceberg.spark.sql;

import static org.apache.iceberg.PlanningMode.DISTRIBUTED;
import static org.apache.iceberg.PlanningMode.LOCAL;
import static org.apache.spark.sql.functions.col;
import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.commons.lang3.StringUtils;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.PlanningMode;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.collect.Sets;
import org.apache.iceberg.spark.SparkCatalogConfig;
import org.apache.iceberg.spark.SparkSQLProperties;
import org.apache.iceberg.spark.SparkSchemaUtil;
import org.apache.iceberg.spark.SparkWriteOptions;
import org.apache.iceberg.spark.TestBaseWithCatalog;
import org.apache.iceberg.spark.data.RandomData;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.catalyst.analysis.NoSuchTableException;
import org.apache.spark.sql.catalyst.plans.physical.KeyGroupedPartitioning;
import org.apache.spark.sql.execution.SparkPlan;
import org.apache.spark.sql.execution.UnionExec;
import org.apache.spark.sql.execution.adaptive.QueryStageExec;
import org.apache.spark.sql.execution.datasources.v2.BatchScanExec;
import org.apache.spark.sql.internal.SQLConf;
import org.apache.spark.sql.types.StructType;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.Parameter;
import org.junit.jupiter.params.ParameterizedClass;
import scala.jdk.javaapi.CollectionConverters;

@ParameterizedClass(
    name = "catalogName = {0}, implementation = {1}, config = {2}, planningMode = {3}")
public class TestStoragePartitionedJoins extends TestBaseWithCatalog {

  public static Object[][] parameters() {
    return new Object[][] {
      {
        SparkCatalogConfig.HADOOP.catalogName(),
        SparkCatalogConfig.HADOOP.implementation(),
        SparkCatalogConfig.HADOOP.properties(),
        LOCAL
      },
      {
        SparkCatalogConfig.HADOOP.catalogName(),
        SparkCatalogConfig.HADOOP.implementation(),
        SparkCatalogConfig.HADOOP.properties(),
        DISTRIBUTED
      },
    };
  }

  private static final String OTHER_TABLE_NAME = "other_table";
  private static final String UNPARTITIONED_TABLE_NAME = "unpartitioned_table";

  // open file cost and split size are set as 16 MB to produce a split per file
  private static final Map<String, String> TABLE_PROPERTIES =
      ImmutableMap.of(
          TableProperties.SPLIT_SIZE, "16777216", TableProperties.SPLIT_OPEN_FILE_COST, "16777216");

  // only v2 bucketing and preserve data grouping properties have to be enabled to trigger SPJ
  // other properties are only to simplify testing and validation
  private static final Map<String, String> ENABLED_SPJ_SQL_CONF =
      ImmutableMap.of(
          SQLConf.V2_BUCKETING_ENABLED().key(),
          "true",
          SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED().key(),
          "true",
          SQLConf.REQUIRE_ALL_CLUSTER_KEYS_FOR_CO_PARTITION().key(),
          "false",
          SQLConf.ADAPTIVE_EXECUTION_ENABLED().key(),
          "false",
          SQLConf.AUTO_BROADCASTJOIN_THRESHOLD().key(),
          "-1",
          SparkSQLProperties.PRESERVE_DATA_GROUPING,
          "true",
          SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED().key(),
          "false",
          SQLConf.V2_BUCKETING_ALLOW_JOIN_KEYS_SUBSET_OF_PARTITION_KEYS().key(),
          "true",
          SQLConf.V2_BUCKETING_ALLOW_COMPATIBLE_TRANSFORMS().key(),
          "true");

  private static final Map<String, String> DISABLED_SPJ_SQL_CONF =
      ImmutableMap.of(
          SQLConf.V2_BUCKETING_ENABLED().key(),
          "false",
          SQLConf.REQUIRE_ALL_CLUSTER_KEYS_FOR_CO_PARTITION().key(),
          "false",
          SQLConf.ADAPTIVE_EXECUTION_ENABLED().key(),
          "false",
          SQLConf.AUTO_BROADCASTJOIN_THRESHOLD().key(),
          "-1",
          SparkSQLProperties.PRESERVE_DATA_GROUPING,
          "true");

  @Parameter(3)
  private PlanningMode planningMode;

  @BeforeAll
  public static void setupSparkConf() {
    spark.conf().set("spark.sql.shuffle.partitions", "4");
  }

  @AfterEach
  public void removeTables() {
    sql("DROP TABLE IF EXISTS %s", tableName);
    sql("DROP TABLE IF EXISTS %s", tableName(OTHER_TABLE_NAME));
    sql("DROP TABLE IF EXISTS %s", tableName(UNPARTITIONED_TABLE_NAME));
  }

  // TODO: add tests for truncate transforms once SPARK-40295 is released

  @Test
  public void testJoinsWithBucketingOnByteColumn() throws NoSuchTableException {
    checkJoin("byte_col", "TINYINT", "bucket(4, byte_col)");
  }

  @Test
  public void testJoinsWithBucketingOnShortColumn() throws NoSuchTableException {
    checkJoin("short_col", "SMALLINT", "bucket(4, short_col)");
  }

  @Test
  public void testJoinsWithBucketingOnIntColumn() throws NoSuchTableException {
    checkJoin("int_col", "INT", "bucket(16, int_col)");
  }

  @Test
  public void testJoinsWithBucketingOnLongColumn() throws NoSuchTableException {
    checkJoin("long_col", "BIGINT", "bucket(16, long_col)");
  }

  @Test
  public void testJoinsWithBucketingOnTimestampColumn() throws NoSuchTableException {
    checkJoin("timestamp_col", "TIMESTAMP", "bucket(16, timestamp_col)");
  }

  @Test
  public void testJoinsWithBucketingOnTimestampNtzColumn() throws NoSuchTableException {
    checkJoin("timestamp_col", "TIMESTAMP_NTZ", "bucket(16, timestamp_col)");
  }

  @Test
  public void testJoinsWithBucketingOnDateColumn() throws NoSuchTableException {
    checkJoin("date_col", "DATE", "bucket(8, date_col)");
  }

  @Test
  public void testJoinsWithBucketingOnDecimalColumn() throws NoSuchTableException {
    checkJoin("decimal_col", "DECIMAL(20, 2)", "bucket(8, decimal_col)");
  }

  @Test
  public void testJoinsWithBucketingOnBinaryColumn() throws NoSuchTableException {
    checkJoin("binary_col", "BINARY", "bucket(8, binary_col)");
  }

  @Test
  public void testJoinsWithYearsOnTimestampColumn() throws NoSuchTableException {
    checkJoin("timestamp_col", "TIMESTAMP", "years(timestamp_col)");
  }

  @Test
  public void testJoinsWithYearsOnTimestampNtzColumn() throws NoSuchTableException {
    checkJoin("timestamp_col", "TIMESTAMP_NTZ", "years(timestamp_col)");
  }

  @Test
  public void testJoinsWithYearsOnDateColumn() throws NoSuchTableException {
    checkJoin("date_col", "DATE", "years(date_col)");
  }

  @Test
  public void testJoinsWithMonthsOnTimestampColumn() throws NoSuchTableException {
    checkJoin("timestamp_col", "TIMESTAMP", "months(timestamp_col)");
  }

  @Test
  public void testJoinsWithMonthsOnTimestampNtzColumn() throws NoSuchTableException {
    checkJoin("timestamp_col", "TIMESTAMP_NTZ", "months(timestamp_col)");
  }

  @Test
  public void testJoinsWithMonthsOnDateColumn() throws NoSuchTableException {
    checkJoin("date_col", "DATE", "months(date_col)");
  }

  @Test
  public void testJoinsWithDaysOnTimestampColumn() throws NoSuchTableException {
    checkJoin("timestamp_col", "TIMESTAMP", "days(timestamp_col)");
  }

  @Test
  public void testJoinsWithDaysOnTimestampNtzColumn() throws NoSuchTableException {
    checkJoin("timestamp_col", "TIMESTAMP_NTZ", "days(timestamp_col)");
  }

  @Test
  public void testJoinsWithDaysOnDateColumn() throws NoSuchTableException {
    checkJoin("date_col", "DATE", "days(date_col)");
  }

  @Test
  public void testJoinsWithHoursOnTimestampColumn() throws NoSuchTableException {
    checkJoin("timestamp_col", "TIMESTAMP", "hours(timestamp_col)");
  }

  @Test
  public void testJoinsWithHoursOnTimestampNtzColumn() throws NoSuchTableException {
    checkJoin("timestamp_col", "TIMESTAMP_NTZ", "hours(timestamp_col)");
  }

  @Test
  public void testJoinsWithMultipleTransformTypes() throws NoSuchTableException {
    String createTableStmt =
        "CREATE TABLE %s ("
            + "  id BIGINT, int_col INT, date_col1 DATE, date_col2 DATE, date_col3 DATE,"
            + "  timestamp_col TIMESTAMP, string_col STRING, dep STRING)"
            + "USING iceberg "
            + "PARTITIONED BY ("
            + "  years(date_col1), months(date_col2), days(date_col3), hours(timestamp_col), "
            + "  bucket(8, int_col), dep)"
            + "TBLPROPERTIES (%s)";

    sql(createTableStmt, tableName, tablePropsAsString(TABLE_PROPERTIES));
    sql(createTableStmt, tableName(OTHER_TABLE_NAME), tablePropsAsString(TABLE_PROPERTIES));

    Table table = validationCatalog.loadTable(tableIdent);

    Dataset<Row> dataDF = randomDataDF(table.schema(), 16);

    // write to the first table 1 time to generate 1 file per partition
    append(tableName, dataDF);

    // write to the second table 2 times to generate 2 files per partition
    append(tableName(OTHER_TABLE_NAME), dataDF);
    append(tableName(OTHER_TABLE_NAME), dataDF);

    // Spark SPJ support is limited at the moment and requires all source partitioning columns,
    // which were projected in the query, to be part of the join condition
    // suppose a table is partitioned by `p1`, `bucket(8, pk)`
    // queries covering `p1` and `pk` columns must include equality predicates
    // on both `p1` and `pk` to benefit from SPJ
    // this is a temporary Spark limitation that will be removed in a future release

    assertPartitioningAwarePlan(
        1, /* expected num of shuffles with SPJ */
        3, /* expected num of shuffles without SPJ */
        "SELECT t1.id "
            + "FROM %s t1 "
            + "INNER JOIN %s t2 "
            + "ON t1.id = t2.id AND t1.dep = t2.dep "
            + "ORDER BY t1.id",
        tableName,
        tableName(OTHER_TABLE_NAME));

    assertPartitioningAwarePlan(
        1, /* expected num of shuffles with SPJ */
        3, /* expected num of shuffles without SPJ */
        "SELECT t1.id, t1.int_col, t1.date_col1 "
            + "FROM %s t1 "
            + "INNER JOIN %s t2 "
            + "ON t1.id = t2.id AND t1.int_col = t2.int_col AND t1.date_col1 = t2.date_col1 "
            + "ORDER BY t1.id, t1.int_col, t1.date_col1",
        tableName,
        tableName(OTHER_TABLE_NAME));

    assertPartitioningAwarePlan(
        1, /* expected num of shuffles with SPJ */
        3, /* expected num of shuffles without SPJ */
        "SELECT t1.id, t1.timestamp_col, t1.string_col "
            + "FROM %s t1 "
            + "INNER JOIN %s t2 "
            + "ON t1.id = t2.id AND t1.timestamp_col = t2.timestamp_col AND t1.string_col = t2.string_col "
            + "ORDER BY t1.id, t1.timestamp_col, t1.string_col",
        tableName,
        tableName(OTHER_TABLE_NAME));

    assertPartitioningAwarePlan(
        1, /* expected num of shuffles with SPJ */
        3, /* expected num of shuffles without SPJ */
        "SELECT t1.id, t1.date_col1, t1.date_col2, t1.date_col3 "
            + "FROM %s t1 "
            + "INNER JOIN %s t2 "
            + "ON t1.id = t2.id AND t1.date_col1 = t2.date_col1 AND t1.date_col2 = t2.date_col2 AND t1.date_col3 = t2.date_col3 "
            + "ORDER BY t1.id, t1.date_col1, t1.date_col2, t1.date_col3",
        tableName,
        tableName(OTHER_TABLE_NAME));

    assertPartitioningAwarePlan(
        1, /* expected num of shuffles with SPJ */
        3, /* expected num of shuffles without SPJ */
        "SELECT t1.id, t1.int_col, t1.timestamp_col, t1.dep "
            + "FROM %s t1 "
            + "INNER JOIN %s t2 "
            + "ON t1.id = t2.id AND t1.int_col = t2.int_col AND t1.timestamp_col = t2.timestamp_col AND t1.dep = t2.dep "
            + "ORDER BY t1.id, t1.int_col, t1.timestamp_col, t1.dep",
        tableName,
        tableName(OTHER_TABLE_NAME));
  }

  @Test
  public void testJoinsWithCompatibleSpecEvolution() {
    // create a table with an empty spec
    sql(
        "CREATE TABLE %s (id BIGINT, int_col INT, dep STRING)"
            + "USING iceberg "
            + "TBLPROPERTIES (%s)",
        tableName, tablePropsAsString(TABLE_PROPERTIES));

    Table table = validationCatalog.loadTable(tableIdent);

    // evolve the spec in the first table by adding `dep`
    table.updateSpec().addField("dep").commit();

    // insert data into the first table partitioned by `dep`
    sql("REFRESH TABLE %s", tableName);
    sql("INSERT INTO %s VALUES (1L, 100, 'software')", tableName);

    // evolve the spec in the first table by adding `bucket(int_col, 8)`
    table.updateSpec().addField(Expressions.bucket("int_col", 8)).commit();

    // insert data into the first table partitioned by `dep`, `bucket(8, int_col)`
    sql("REFRESH TABLE %s", tableName);
    sql("INSERT INTO %s VALUES (2L, 200, 'hr')", tableName);

    // create another table partitioned by `other_dep`
    sql(
        "CREATE TABLE %s (other_id BIGINT, other_int_col INT, other_dep STRING)"
            + "USING iceberg "
            + "PARTITIONED BY (other_dep)"
            + "TBLPROPERTIES (%s)",
        tableName(OTHER_TABLE_NAME), tablePropsAsString(TABLE_PROPERTIES));

    // insert data into the second table partitioned by 'other_dep'
    sql("INSERT INTO %s VALUES (1L, 100, 'software')", tableName(OTHER_TABLE_NAME));
    sql("INSERT INTO %s VALUES (2L, 200, 'hr')", tableName(OTHER_TABLE_NAME));

    // SPJ would apply as the grouping keys are compatible
    // the first table: `dep` (an intersection of all active partition fields across scanned specs)
    // the second table: `other_dep` (the only partition field).

    assertPartitioningAwarePlan(
        1, /* expected num of shuffles with SPJ */
        3, /* expected num of shuffles without SPJ */
        "SELECT * "
            + "FROM %s "
            + "INNER JOIN %s "
            + "ON id = other_id AND int_col = other_int_col AND dep = other_dep "
            + "ORDER BY id, int_col, dep",
        tableName,
        tableName(OTHER_TABLE_NAME));
  }

  @Test
  public void testJoinsWithIncompatibleSpecs() {
    sql(
        "CREATE TABLE %s (id BIGINT, int_col INT, dep STRING)"
            + "USING iceberg "
            + "PARTITIONED BY (dep)"
            + "TBLPROPERTIES (%s)",
        tableName, tablePropsAsString(TABLE_PROPERTIES));

    sql("INSERT INTO %s VALUES (1L, 100, 'software')", tableName);
    sql("INSERT INTO %s VALUES (2L, 200, 'software')", tableName);
    sql("INSERT INTO %s VALUES (3L, 300, 'software')", tableName);

    sql(
        "CREATE TABLE %s (id BIGINT, int_col INT, dep STRING)"
            + "USING iceberg "
            + "PARTITIONED BY (bucket(8, int_col))"
            + "TBLPROPERTIES (%s)",
        tableName(OTHER_TABLE_NAME), tablePropsAsString(TABLE_PROPERTIES));

    sql("INSERT INTO %s VALUES (1L, 100, 'software')", tableName(OTHER_TABLE_NAME));
    sql("INSERT INTO %s VALUES (2L, 200, 'software')", tableName(OTHER_TABLE_NAME));
    sql("INSERT INTO %s VALUES (3L, 300, 'software')", tableName(OTHER_TABLE_NAME));

    // queries can't benefit from SPJ as specs are not compatible
    // the first table: `dep`
    // the second table: `bucket(8, int_col)`

    assertPartitioningAwarePlan(
        3, /* expected num of shuffles with SPJ */
        3, /* expected num of shuffles with SPJ */
        "SELECT * "
            + "FROM %s t1 "
            + "INNER JOIN %s t2 "
            + "ON t1.id = t2.id AND t1.int_col = t2.int_col AND t1.dep = t2.dep "
            + "ORDER BY t1.id, t1.int_col, t1.dep, t2.id, t2.int_col, t2.dep",
        tableName,
        tableName(OTHER_TABLE_NAME));
  }

  @Test
  public void testJoinsWithUnpartitionedTables() {
    sql(
        "CREATE TABLE %s (id BIGINT, int_col INT, dep STRING)"
            + "USING iceberg "
            + "TBLPROPERTIES ("
            + "  'read.split.target-size' = 16777216,"
            + "  'read.split.open-file-cost' = 16777216)",
        tableName);

    sql("INSERT INTO %s VALUES (1L, 100, 'software')", tableName);
    sql("INSERT INTO %s VALUES (2L, 200, 'software')", tableName);
    sql("INSERT INTO %s VALUES (3L, 300, 'software')", tableName);

    sql(
        "CREATE TABLE %s (id BIGINT, int_col INT, dep STRING)"
            + "USING iceberg "
            + "TBLPROPERTIES ("
            + "  'read.split.target-size' = 16777216,"
            + "  'read.split.open-file-cost' = 16777216)",
        tableName(OTHER_TABLE_NAME));

    sql("INSERT INTO %s VALUES (1L, 100, 'software')", tableName(OTHER_TABLE_NAME));
    sql("INSERT INTO %s VALUES (2L, 200, 'software')", tableName(OTHER_TABLE_NAME));
    sql("INSERT INTO %s VALUES (3L, 300, 'software')", tableName(OTHER_TABLE_NAME));

    // queries covering unpartitioned tables can't benefit from SPJ but shouldn't fail

    assertPartitioningAwarePlan(
        3, /* expected num of shuffles with SPJ */
        3, /* expected num of shuffles without SPJ */
        "SELECT * "
            + "FROM %s t1 "
            + "INNER JOIN %s t2 "
            + "ON t1.id = t2.id AND t1.int_col = t2.int_col AND t1.dep = t2.dep "
            + "ORDER BY t1.id, t1.int_col, t1.dep, t2.id, t2.int_col, t2.dep",
        tableName,
        tableName(OTHER_TABLE_NAME));
  }

  @Test
  public void testJoinsWithEmptyTable() {
    sql(
        "CREATE TABLE %s (id BIGINT, int_col INT, dep STRING)"
            + "USING iceberg "
            + "PARTITIONED BY (dep)"
            + "TBLPROPERTIES (%s)",
        tableName, tablePropsAsString(TABLE_PROPERTIES));

    sql(
        "CREATE TABLE %s (id BIGINT, int_col INT, dep STRING)"
            + "USING iceberg "
            + "PARTITIONED BY (dep)"
            + "TBLPROPERTIES (%s)",
        tableName(OTHER_TABLE_NAME), tablePropsAsString(TABLE_PROPERTIES));

    sql("INSERT INTO %s VALUES (1L, 100, 'software')", tableName(OTHER_TABLE_NAME));
    sql("INSERT INTO %s VALUES (2L, 200, 'software')", tableName(OTHER_TABLE_NAME));
    sql("INSERT INTO %s VALUES (3L, 300, 'software')", tableName(OTHER_TABLE_NAME));

    assertPartitioningAwarePlan(
        3, /* expected num of shuffles with SPJ */
        3, /* expected num of shuffles without SPJ */
        "SELECT * "
            + "FROM %s t1 "
            + "INNER JOIN %s t2 "
            + "ON t1.id = t2.id AND t1.int_col = t2.int_col AND t1.dep = t2.dep "
            + "ORDER BY t1.id, t1.int_col, t1.dep, t2.id, t2.int_col, t2.dep",
        tableName,
        tableName(OTHER_TABLE_NAME));
  }

  @Test
  public void testJoinsWithOneSplitTables() {
    sql(
        "CREATE TABLE %s (id BIGINT, int_col INT, dep STRING)"
            + "USING iceberg "
            + "PARTITIONED BY (dep)"
            + "TBLPROPERTIES (%s)",
        tableName, tablePropsAsString(TABLE_PROPERTIES));

    sql("INSERT INTO %s VALUES (1L, 100, 'software')", tableName);

    sql(
        "CREATE TABLE %s (id BIGINT, int_col INT, dep STRING)"
            + "USING iceberg "
            + "PARTITIONED BY (dep)"
            + "TBLPROPERTIES (%s)",
        tableName(OTHER_TABLE_NAME), tablePropsAsString(TABLE_PROPERTIES));

    sql("INSERT INTO %s VALUES (1L, 100, 'software')", tableName(OTHER_TABLE_NAME));

    assertPartitioningAwarePlan(
        1, /* expected num of shuffles with SPJ */
        3, /* expected num of shuffles without SPJ */
        "SELECT * "
            + "FROM %s t1 "
            + "INNER JOIN %s t2 "
            + "ON t1.id = t2.id AND t1.int_col = t2.int_col AND t1.dep = t2.dep "
            + "ORDER BY t1.id, t1.int_col, t1.dep, t2.id, t2.int_col, t2.dep",
        tableName,
        tableName(OTHER_TABLE_NAME));
  }

  @Test
  public void testJoinsWithMismatchingPartitionKeys() {
    sql(
        "CREATE TABLE %s (id BIGINT, int_col INT, dep STRING)"
            + "USING iceberg "
            + "PARTITIONED BY (dep)"
            + "TBLPROPERTIES (%s)",
        tableName, tablePropsAsString(TABLE_PROPERTIES));

    sql("INSERT INTO %s VALUES (1L, 100, 'software')", tableName);
    sql("INSERT INTO %s VALUES (2L, 100, 'hr')", tableName);

    sql(
        "CREATE TABLE %s (id BIGINT, int_col INT, dep STRING)"
            + "USING iceberg "
            + "PARTITIONED BY (dep)"
            + "TBLPROPERTIES (%s)",
        tableName(OTHER_TABLE_NAME), tablePropsAsString(TABLE_PROPERTIES));

    sql("INSERT INTO %s VALUES (1L, 100, 'software')", tableName(OTHER_TABLE_NAME));
    sql("INSERT INTO %s VALUES (3L, 300, 'hardware')", tableName(OTHER_TABLE_NAME));

    assertPartitioningAwarePlan(
        1, /* expected num of shuffles with SPJ */
        3, /* expected num of shuffles without SPJ */
        "SELECT * "
            + "FROM %s t1 "
            + "INNER JOIN %s t2 "
            + "ON t1.id = t2.id AND t1.dep = t2.dep "
            + "ORDER BY t1.id, t1.int_col, t1.dep, t2.id, t2.int_col, t2.dep",
        tableName,
        tableName(OTHER_TABLE_NAME));
  }

  @Test
  public void testJoinsCompatibleBucketNumbers() {
    sql(
        "CREATE TABLE %s (id BIGINT, int_col INT, dep STRING)"
            + "USING iceberg "
            + "PARTITIONED BY (bucket(4, id))"
            + "TBLPROPERTIES (%s)",
        tableName, tablePropsAsString(TABLE_PROPERTIES));

    sql(
        "INSERT INTO %s VALUES "
            + "(1L, 100, 'software'),"
            + "(2L, 101, 'hr'),"
            + "(3L, 102, 'operation'),"
            + "(4L, 103, 'sales'),"
            + "(5L, 104, 'marketing'),"
            + "(6L, 105, 'pr')",
        tableName);

    sql(
        "CREATE TABLE %s (id BIGINT, int_col INT, dep STRING)"
            + "USING iceberg "
            + "PARTITIONED BY (bucket(6, id))"
            + "TBLPROPERTIES (%s)",
        tableName(OTHER_TABLE_NAME), tablePropsAsString(TABLE_PROPERTIES));

    sql(
        "INSERT INTO %s VALUES "
            + "(1L, 100, 'software'),"
            + "(3L, 300, 'hardware'),"
            + "(4L, 103, 'sales'),"
            + "(5L, 104, 'marketing'),"
            + "(6L, 105, 'pr')",
        tableName(OTHER_TABLE_NAME));

    assertPartitioningAwarePlan(
        1, /* expected num of shuffles with SPJ */
        3, /* expected num of shuffles without SPJ */
        "SELECT * "
            + "FROM %s t1 "
            + "INNER JOIN %s t2 "
            + "ON t1.id = t2.id "
            + "ORDER BY t1.id, t1.int_col, t1.dep, t2.id, t2.int_col, t2.dep",
        tableName,
        tableName(OTHER_TABLE_NAME));
  }

  @Test
  public void testJoinsWithBucketWithOneSideReducing() {
    sql(
        "CREATE TABLE %s (id BIGINT, int_col INT, dep STRING)"
            + "USING iceberg "
            + "PARTITIONED BY (bucket(4, id))"
            + "TBLPROPERTIES (%s)",
        tableName, tablePropsAsString(TABLE_PROPERTIES));

    sql(
        "INSERT INTO %s VALUES "
            + "(1L, 100, 'software'),"
            + "(2L, 101, 'hr'),"
            + "(3L, 102, 'operation'),"
            + "(4L, 103, 'sales'),"
            + "(5L, 104, 'marketing'),"
            + "(6L, 105, 'pr')",
        tableName);

    sql(
        "CREATE TABLE %s (id BIGINT, int_col INT, dep STRING)"
            + "USING iceberg "
            + "PARTITIONED BY (bucket(8, id))"
            + "TBLPROPERTIES (%s)",
        tableName(OTHER_TABLE_NAME), tablePropsAsString(TABLE_PROPERTIES));

    sql(
        "INSERT INTO %s VALUES "
            + "(1L, 100, 'software'),"
            + "(3L, 300, 'hardware'),"
            + "(4L, 103, 'sales'),"
            + "(5L, 104, 'marketing'),"
            + "(6L, 105, 'pr')",
        tableName(OTHER_TABLE_NAME));

    assertPartitioningAwarePlan(
        1, /* expected num of shuffles with SPJ */
        3, /* expected num of shuffles without SPJ */
        "SELECT * "
            + "FROM %s t1 "
            + "INNER JOIN %s t2 "
            + "ON t1.id = t2.id "
            + "ORDER BY t1.id, t1.int_col, t1.dep, t2.id, t2.int_col, t2.dep",
        tableName,
        tableName(OTHER_TABLE_NAME));
  }

  @Test
  public void testJoinsIncompatibleBucketNumbers() {
    sql(
        "CREATE TABLE %s (id BIGINT, int_col INT, dep STRING)"
            + "USING iceberg "
            + "PARTITIONED BY (bucket(3, id))"
            + "TBLPROPERTIES (%s)",
        tableName, tablePropsAsString(TABLE_PROPERTIES));

    sql(
        "INSERT INTO %s VALUES "
            + "(1L, 100, 'software'),"
            + "(2L, 101, 'hr'),"
            + "(3L, 102, 'operation'),"
            + "(4L, 103, 'sales'),"
            + "(5L, 104, 'marketing'),"
            + "(6L, 105, 'pr')",
        tableName);
    sql(
        "CREATE TABLE %s (id BIGINT, int_col INT, dep STRING)"
            + "USING iceberg "
            + "PARTITIONED BY (bucket(5, id))"
            + "TBLPROPERTIES (%s)",
        tableName(OTHER_TABLE_NAME), tablePropsAsString(TABLE_PROPERTIES));

    sql(
        "INSERT INTO %s VALUES "
            + "(1L, 100, 'software'),"
            + "(3L, 300, 'hardware'),"
            + "(4L, 103, 'sales'),"
            + "(5L, 104, 'marketing'),"
            + "(6L, 105, 'pr')",
        tableName(OTHER_TABLE_NAME));

    assertPartitioningAwarePlan(
        3, /* expected num of shuffles with SPJ */
        3, /* expected num of shuffles without SPJ */
        "SELECT * "
            + "FROM %s t1 "
            + "INNER JOIN %s t2 "
            + "ON t1.id = t2.id "
            + "ORDER BY t1.id, t1.int_col, t1.dep, t2.id, t2.int_col, t2.dep",
        tableName,
        tableName(OTHER_TABLE_NAME));
  }

  @Test
  public void testAggregates() throws NoSuchTableException {
    sql(
        "CREATE TABLE %s (id BIGINT, int_col INT, dep STRING)"
            + "USING iceberg "
            + "PARTITIONED BY (dep, bucket(8, int_col))"
            + "TBLPROPERTIES (%s)",
        tableName, tablePropsAsString(TABLE_PROPERTIES));

    // write to the table 3 times to generate 3 files per partition
    Table table = validationCatalog.loadTable(tableIdent);
    Dataset<Row> dataDF = randomDataDF(table.schema(), 100);
    append(tableName, dataDF);

    assertPartitioningAwarePlan(
        1, /* expected num of shuffles with SPJ */
        3, /* expected num of shuffles without SPJ */
        "SELECT COUNT (DISTINCT id) AS count FROM %s GROUP BY dep, int_col ORDER BY count",
        tableName,
        tableName(OTHER_TABLE_NAME));

    assertPartitioningAwarePlan(
        1, /* expected num of shuffles with SPJ */
        3, /* expected num of shuffles without SPJ */
        "SELECT COUNT (DISTINCT id) AS count FROM %s GROUP BY dep ORDER BY count",
        tableName,
        tableName(OTHER_TABLE_NAME));
  }

  @Test
  public void testJoinsHourToDays() throws NoSuchTableException {
    String createTableStmt =
        "CREATE TABLE %s ("
            + "id BIGINT, int_col INT,dep STRING,timestamp_col TIMESTAMP) "
            + "USING iceberg "
            + "PARTITIONED BY (days(timestamp_col)) "
            + "TBLPROPERTIES (%s)";

    sql(createTableStmt, tableName, tablePropsAsString(TABLE_PROPERTIES));

    sql(
        "INSERT INTO %s VALUES "
            + "(1L, 100, 'software', TIMESTAMP('2024-11-11 10:00:00')),"
            + "(2L, 101, 'hr', TIMESTAMP('2024-11-10 09:00:00')),"
            + "(3L, 102, 'operation', TIMESTAMP('2024-11-10 11:00:00')),"
            + "(4L, 103, 'sales', TIMESTAMP('2024-11-10 10:00:00')),"
            + "(5L, 104, 'marketing', TIMESTAMP('2024-11-11 10:00:00')),"
            + "(6L, 105, 'pr', TIMESTAMP('2024-11-10 10:00:00'))",
        tableName);

    String create2ndTableStmt =
        "CREATE TABLE %s ("
            + "id BIGINT, int_col INT, dep STRING, timestamp_col TIMESTAMP) "
            + "USING iceberg "
            + "PARTITIONED BY (hours(timestamp_col)) "
            + "TBLPROPERTIES (%s)";

    String otherTableName = tableName(OTHER_TABLE_NAME);

    sql(create2ndTableStmt, otherTableName, tablePropsAsString(TABLE_PROPERTIES));

    sql(
        "INSERT INTO %s VALUES "
            + "(1L, 100, 'software', TIMESTAMP('2024-11-11 10:00:00')),"
            + "(3L, 102, 'operation', TIMESTAMP('2024-11-10 11:00:00')),"
            + "(5L, 104, 'marketing', TIMESTAMP('2024-11-11 10:00:00')),"
            + "(5L, 104, 'marketing', TIMESTAMP('2024-11-11 10:00:00')),"
            + "(6L, 105, 'pr', TIMESTAMP('2024-11-10 10:00:00'))",
        otherTableName);

    assertPartitioningAwarePlan(
        1, /* expected num of shuffles with SPJ */
        3, /* expected num of shuffles without SPJ */
        "SELECT * "
            + "FROM %s t1 "
            + "INNER JOIN %s t2 "
            + "ON t1.id = t2.id and t1.timestamp_col = t2.timestamp_col "
            + "ORDER BY t1.id, t1.int_col, t1.dep, t2.id, t2.int_col, t2.dep",
        tableName,
        otherTableName);
  }

  private UnionExec findUnion(SparkPlan plan) {
    if (plan instanceof UnionExec) {
      return (UnionExec) plan;
    }

    for (SparkPlan child : CollectionConverters.asJava(plan.children())) {
      UnionExec union = findUnion(child);
      if (union != null) {
        return union;
      }
    }

    return null;
  }

  @Test
  void runtimeFilteringWithTrailingPartitionKey() {
    sql(
        "CREATE TABLE %s (store_id INT, dept_id INT, data STRING) USING iceberg "
            + "PARTITIONED BY (store_id, dept_id) TBLPROPERTIES (%s)",
        tableName, tablePropsAsString(TABLE_PROPERTIES));
    configurePlanningMode(tableName, planningMode);
    sql(
        "INSERT INTO %s VALUES (100, 1, 'aa'), (100, 2, 'ab'), (200, 1, 'ac'), (200, 3, 'ad')",
        tableName);
    sql(
        "CREATE TABLE %s (dept_id INT, data STRING) USING iceberg "
            + "PARTITIONED BY (dept_id) TBLPROPERTIES (%s)",
        tableName(OTHER_TABLE_NAME), tablePropsAsString(TABLE_PROPERTIES));
    configurePlanningMode(tableName(OTHER_TABLE_NAME), planningMode);
    sql("INSERT INTO %s VALUES (1, 'x'), (2, 'y'), (3, 'x')", tableName(OTHER_TABLE_NAME));
    // The runtime filter keeps dept_id 1 and 3, so the query only succeeds if it skips the file of
    // dept_id 2, which is deleted from disk but still in the table metadata
    deleteNotMatchingFiles(Expressions.in("dept_id", 1, 3), 1);

    String query =
        String.format(
            "SELECT /*+ MERGE(t1, t2) */ t1.store_id, t1.dept_id, t1.data, t2.data "
                + "FROM %s t1 JOIN %s t2 ON t1.dept_id = t2.dept_id "
                + "WHERE t2.data = 'x' ORDER BY t1.store_id, t1.dept_id, t1.data",
            tableName, tableName(OTHER_TABLE_NAME));

    withSQLConf(
        ImmutableMap.of(
            SQLConf.DYNAMIC_PARTITION_PRUNING_ENABLED().key(), "true",
            SQLConf.DYNAMIC_PARTITION_PRUNING_REUSE_BROADCAST_ONLY().key(), "false",
            SQLConf.DYNAMIC_PARTITION_PRUNING_FALLBACK_FILTER_RATIO().key(), "10"),
        () -> {
          withSQLConf(
              ENABLED_SPJ_SQL_CONF,
              () -> {
                Dataset<Row> df = spark.sql(query);
                SparkPlan plan = df.queryExecution().executedPlan();
                assertThat(CollectionConverters.asJava(plan.collectLeaves()))
                    .anySatisfy(
                        leaf -> {
                          assertThat(leaf).isInstanceOf(BatchScanExec.class);
                          BatchScanExec scan = (BatchScanExec) leaf;
                          assertThat(scan.runtimeFilters().isEmpty()).isFalse();
                          assertThat(scan.spjParams().joinKeyPositions().isDefined()).isTrue();
                          assertThat(
                                  CollectionConverters.asJava(
                                      scan.spjParams().joinKeyPositions().get()))
                              .containsExactly(1);
                        });
              });
          assertPartitioningAwarePlan(2, 4, query);
        });
  }

  @Test
  void oneSideShuffleWithBinaryPartitionKeys() {
    sql(
        "CREATE TABLE %s (id BINARY, data STRING) USING iceberg "
            + "PARTITIONED BY (id) TBLPROPERTIES (%s)",
        tableName, tablePropsAsString(TABLE_PROPERTIES));
    configurePlanningMode(tableName, planningMode);
    sql(
        "INSERT INTO %s VALUES (X'0101', 'a'), (X'0202', 'b'), (X'0303', 'c'), (X'0404', 'd')",
        tableName);
    sql("CREATE TABLE %s (id BINARY, price INT) USING iceberg", tableName(OTHER_TABLE_NAME));
    sql(
        "INSERT INTO %s VALUES (X'0101', 10), (X'0101', 11), (X'0202', 20), (X'0202', 21), "
            + "(X'0303', 30), (X'0303', 31), (X'0404', 40), (X'0404', 41)",
        tableName(OTHER_TABLE_NAME));

    withSQLConf(
        ImmutableMap.of(SQLConf.V2_BUCKETING_SHUFFLE_ENABLED().key(), "true"),
        () ->
            assertPartitioningAwarePlan(
                2,
                3,
                "SELECT /*+ MERGE(t1, t2) */ hex(t1.id), t1.data, t2.price "
                    + "FROM %s t1 JOIN %s t2 ON t1.id = t2.id ORDER BY t1.id, t2.price",
                tableName,
                tableName(OTHER_TABLE_NAME)));
  }

  @Test
  void successiveJoinsWithUnknownPartitionKeys() {
    sql(
        "CREATE TABLE %s (id INT) USING iceberg PARTITIONED BY (id) TBLPROPERTIES (%s)",
        tableName, tablePropsAsString(TABLE_PROPERTIES));
    configurePlanningMode(tableName, planningMode);
    sql("INSERT INTO %s VALUES (1), (2)", tableName);
    sql(
        "CREATE TABLE %s (id INT, data STRING) USING iceberg PARTITIONED BY (id) TBLPROPERTIES (%s)",
        tableName(OTHER_TABLE_NAME), tablePropsAsString(TABLE_PROPERTIES));
    configurePlanningMode(tableName(OTHER_TABLE_NAME), planningMode);
    sql("INSERT INTO %s VALUES (1, 'a'), (2, 'b'), (3, 'c')", tableName(OTHER_TABLE_NAME));
    sql("CREATE TABLE %s (id INT) USING iceberg", tableName(UNPARTITIONED_TABLE_NAME));
    sql("INSERT INTO %s VALUES (1), (2), (3)", tableName(UNPARTITIONED_TABLE_NAME));

    withSQLConf(
        ImmutableMap.of(SQLConf.V2_BUCKETING_SHUFFLE_ENABLED().key(), "true"),
        () ->
            assertPartitioningAwarePlan(
                3,
                4,
                "SELECT /*+ MERGE(r, u) */ r.id, u.data "
                    + "FROM (SELECT /*+ MERGE(a, t) */ t.id FROM %s a "
                    + "RIGHT OUTER JOIN %s t ON a.id = t.id) r "
                    + "JOIN %s u ON r.id = u.id ORDER BY r.id",
                tableName,
                tableName(UNPARTITIONED_TABLE_NAME),
                tableName(OTHER_TABLE_NAME)));
  }

  @Test
  void oneSideShuffleWithDuplicatePartitionKeyAliases() {
    sql(
        "CREATE TABLE %s (id INT, name STRING, price INT) USING iceberg "
            + "PARTITIONED BY (id, name) TBLPROPERTIES (%s)",
        tableName, tablePropsAsString(TABLE_PROPERTIES));
    configurePlanningMode(tableName, planningMode);
    sql("INSERT INTO %s VALUES (1, 'a', 10), (1, 'b', 20), (3, 'c', 30), (4, 'd', 40)", tableName);
    sql("CREATE TABLE %s (item_id INT, price INT) USING iceberg", tableName(OTHER_TABLE_NAME));
    sql("INSERT INTO %s VALUES (1, 11), (1, 12), (3, 31), (5, 51)", tableName(OTHER_TABLE_NAME));

    withSQLConf(
        ImmutableMap.of(SQLConf.V2_BUCKETING_SHUFFLE_ENABLED().key(), "true"),
        () ->
            assertPartitioningAwarePlan(
                2,
                3,
                "SELECT /*+ MERGE(i, p) */ id1, id2, name, i.price, p.price "
                    + "FROM (SELECT id AS id1, id AS id2, name, price FROM %s) i "
                    + "JOIN %s p ON i.id1 = p.item_id ORDER BY id1, i.price, p.price",
                tableName,
                tableName(OTHER_TABLE_NAME)));
  }

  @Test
  void oneSideShuffleWithDifferentPartitionKeySubsets() {
    sql(
        "CREATE TABLE %s (id INT, arrival INT, price INT) USING iceberg "
            + "PARTITIONED BY (id, arrival) TBLPROPERTIES (%s)",
        tableName, tablePropsAsString(TABLE_PROPERTIES));
    configurePlanningMode(tableName, planningMode);
    sql("INSERT INTO %s VALUES (1, 100, 10), (1, 200, 20), (3, 100, 30), (4, 100, 40)", tableName);
    sql(
        "CREATE TABLE %s (item_id INT, arrival INT, price INT) USING iceberg",
        tableName(OTHER_TABLE_NAME));
    sql(
        "INSERT INTO %s VALUES (1, 100, 11), (1, 200, 21), (3, 100, 31), (5, 100, 51)",
        tableName(OTHER_TABLE_NAME));

    withSQLConf(
        ImmutableMap.of(SQLConf.V2_BUCKETING_SHUFFLE_ENABLED().key(), "true"),
        () ->
            assertPartitioningAwarePlan(
                2,
                3,
                "SELECT /*+ MERGE(i, p) */ id, t1, t2, i.price, p.price "
                    + "FROM (SELECT id, arrival AS t1, arrival AS t2, price FROM %s) i "
                    + "JOIN %s p ON i.id = p.item_id AND i.t1 = p.arrival ORDER BY id, t1",
                tableName,
                tableName(OTHER_TABLE_NAME)));
  }

  @Test
  void columnarUnionPreservesPartitionGrouping() {
    String createTable =
        "CREATE TABLE %s (id INT) USING iceberg PARTITIONED BY (id) TBLPROPERTIES (%s)";
    sql(createTable, tableName, tablePropsAsString(TABLE_PROPERTIES));
    sql(createTable, tableName(OTHER_TABLE_NAME), tablePropsAsString(TABLE_PROPERTIES));
    configurePlanningMode(tableName, planningMode);
    configurePlanningMode(tableName(OTHER_TABLE_NAME), planningMode);
    sql("INSERT INTO %s VALUES (1), (1), (2), (2), (3), (3)", tableName);
    sql("INSERT INTO %s VALUES (1), (1), (2), (2), (3), (3)", tableName(OTHER_TABLE_NAME));
    String query =
        String.format(
            "SELECT id, count(*) FROM (SELECT id FROM %s UNION ALL SELECT id FROM %s) GROUP BY id ORDER BY id",
            tableName, tableName(OTHER_TABLE_NAME));

    withSQLConf(
        ENABLED_SPJ_SQL_CONF,
        () -> {
          Dataset<Row> df = spark.sql(query);
          UnionExec union = findUnion(df.queryExecution().executedPlan());
          assertThat(union).isNotNull();
          assertThat(union.supportsColumnar()).isTrue();
          assertThat(union.supportsRowBased()).isFalse();
          assertThat(union.outputPartitioning()).isInstanceOf(KeyGroupedPartitioning.class);
          assertThat(
                  StringUtils.countMatches(
                      df.queryExecution().executedPlan().toString(), "Exchange"))
              .isEqualTo(1);
          assertEquals(
              "Columnar union must keep rows with the same key together",
              sql("SELECT id, count(*) * 2 FROM %s GROUP BY id ORDER BY id", tableName),
              rowsToJava(df.collectAsList()));
        });
  }

  @Test
  void joinsWithCheckpointedScans() {
    sql(
        "CREATE TABLE %s (id INT, data STRING) USING iceberg "
            + "PARTITIONED BY (id) TBLPROPERTIES (%s)",
        tableName, tablePropsAsString(TABLE_PROPERTIES));
    configurePlanningMode(planningMode);
    sql("INSERT INTO %s VALUES (1, 'a'), (2, 'b'), (3, 'c')", tableName);

    sql(
        "CREATE TABLE %s (id INT, data STRING) USING iceberg "
            + "PARTITIONED BY (id) TBLPROPERTIES (%s)",
        tableName(OTHER_TABLE_NAME), tablePropsAsString(TABLE_PROPERTIES));
    configurePlanningMode(tableName(OTHER_TABLE_NAME), planningMode);
    sql("INSERT INTO %s VALUES (1, 'x'), (3, 'y'), (4, 'z')", tableName(OTHER_TABLE_NAME));

    AtomicReference<List<Object[]>> expectedRows = new AtomicReference<>();
    withSQLConf(
        DISABLED_SPJ_SQL_CONF,
        () ->
            expectedRows.set(
                sql(
                    "SELECT l.id, l.data, r.data FROM %s l JOIN %s r ON l.id = r.id ORDER BY l.id",
                    tableName, tableName(OTHER_TABLE_NAME))));

    spark.sparkContext().setCheckpointDir(temp.resolve("checkpoints").toString());
    withSQLConf(
        ENABLED_SPJ_SQL_CONF,
        () -> {
          for (boolean checkpointBothScans : new boolean[] {true, false}) {
            Dataset<Row> left = spark.read().table(tableName).checkpoint().as("l");
            Dataset<Row> right = spark.read().table(tableName(OTHER_TABLE_NAME));
            if (checkpointBothScans) {
              right = right.checkpoint();
            }

            Dataset<Row> joined =
                left.join(right.as("r"), col("l.id").equalTo(col("r.id")))
                    .selectExpr("l.id", "l.data", "r.data")
                    .orderBy("id");
            assertEquals(
                "Checkpointing must preserve join results",
                expectedRows.get(),
                rowsToJava(joined.collectAsList()));
            assertThat(
                    StringUtils.countMatches(
                        joined.queryExecution().executedPlan().toString(), "Exchange"))
                .as("Checkpointed scans require join shuffles")
                .isEqualTo(3);
          }
        });
  }

  @Test
  void broadcastJoinOrdersByExpressionAscending() {
    checkBroadcastJoinOrdering("ASC");
  }

  @Test
  void broadcastJoinOrdersByExpressionDescending() {
    checkBroadcastJoinOrdering("DESC");
  }

  @Test
  void subsetJoinKeysWithMixedPartitionTypes() {
    checkSubsetJoinKeysWithMixedPartitionTypes(false);
  }

  @Test
  void partiallyClusteredSubsetJoinKeysWithMixedPartitionTypes() {
    checkSubsetJoinKeysWithMixedPartitionTypes(true);
  }

  private void checkSubsetJoinKeysWithMixedPartitionTypes(boolean partiallyClustered) {
    sql(
        "CREATE TABLE %s (id STRING, part STRING, data STRING) USING iceberg "
            + "PARTITIONED BY (part, bucket(32, id), bucket(32, data)) TBLPROPERTIES (%s)",
        tableName, tablePropsAsString(TABLE_PROPERTIES));
    configurePlanningMode(tableName, planningMode);
    sql(
        "INSERT INTO %s VALUES ('a', '2026-05-01', 'aa'), ('a', '2026-05-02', 'cc'), "
            + "('b', '2026-05-01', 'bb'), ('c', '2026-05-02', 'aa')",
        tableName);
    sql(
        "CREATE TABLE %s (id STRING, part STRING, data STRING) USING iceberg "
            + "PARTITIONED BY (bucket(32, id)) TBLPROPERTIES (%s)",
        tableName(OTHER_TABLE_NAME), tablePropsAsString(TABLE_PROPERTIES));
    configurePlanningMode(tableName(OTHER_TABLE_NAME), planningMode);
    sql(
        "INSERT INTO %s VALUES ('a', '2026-05-01', 'xx'), ('b', '2026-05-01', 'yy'), "
            + "('d', '2026-05-01', 'zz')",
        tableName(OTHER_TABLE_NAME));
    String query =
        String.format(
            "SELECT /*+ MERGE(l, r) */ l.id, l.part, l.data, r.data FROM %s l JOIN %s r "
                + "ON l.id = r.id ORDER BY l.id, l.part, l.data, r.data",
            tableName, tableName(OTHER_TABLE_NAME));
    AtomicReference<List<Object[]>> expected = new AtomicReference<>();
    withSQLConf(DISABLED_SPJ_SQL_CONF, () -> expected.set(sql(query)));
    assertThat(expected.get()).hasSize(3);
    withSQLConf(
        ENABLED_SPJ_SQL_CONF,
        () ->
            withSQLConf(
                ImmutableMap.of(
                    SQLConf.ADAPTIVE_EXECUTION_ENABLED().key(),
                    "true",
                    SQLConf.SKEW_JOIN_ENABLED().key(),
                    "true",
                    SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED().key(),
                    Boolean.toString(partiallyClustered)),
                () -> {
                  SparkPlan plan = executeAndKeepPlan(query);
                  assertThat(plan.toString()).contains("SortMergeJoin");
                  assertThat(hasNonLeadingPartitionKeyProjection(plan, partiallyClustered))
                      .as(
                          "SPJ should project the trailing bucket join key, and partially "
                              + "cluster that side if enabled")
                      .isTrue();
                  assertEquals(
                      "SPJ must preserve rows for mixed partition types",
                      expected.get(),
                      sql(query));
                }));
  }

  private boolean hasNonLeadingPartitionKeyProjection(SparkPlan plan, boolean partiallyClustered) {
    if (plan instanceof QueryStageExec stage) {
      return hasNonLeadingPartitionKeyProjection(stage.plan(), partiallyClustered);
    }

    if (plan instanceof BatchScanExec scan
        && scan.spjParams().joinKeyPositions().isDefined()
        && CollectionConverters.asJava(scan.spjParams().joinKeyPositions().get()).equals(List.of(1))
        && scan.spjParams().applyPartialClustering() == partiallyClustered) {
      return true;
    }

    for (SparkPlan child : CollectionConverters.asJava(plan.children())) {
      if (hasNonLeadingPartitionKeyProjection(child, partiallyClustered)) {
        return true;
      }
    }

    return false;
  }

  // Deletes the data files of the table that the filter doesn't match from disk, keeping them in
  // the table metadata, so that a query that reads one of them fails.
  private void deleteNotMatchingFiles(Expression filter, int expectedDeletedFileCount) {
    Table table = validationCatalog.loadTable(tableIdent);
    FileIO io = table.io();

    Set<String> matchingFileLocations = Sets.newHashSet();
    try (CloseableIterable<FileScanTask> files = table.newScan().filter(filter).planFiles()) {
      for (FileScanTask file : files) {
        matchingFileLocations.add(file.file().location());
      }
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }

    Set<String> deletedFileLocations = Sets.newHashSet();
    try (CloseableIterable<FileScanTask> files = table.newScan().planFiles()) {
      for (FileScanTask file : files) {
        String location = file.file().location();
        if (!matchingFileLocations.contains(location)) {
          io.deleteFile(location);
          deletedFileLocations.add(location);
        }
      }
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }

    assertThat(deletedFileLocations)
        .as("Deleted unexpected number of files")
        .hasSize(expectedDeletedFileCount);
  }

  private void checkBroadcastJoinOrdering(String direction) {
    sql(
        "CREATE TABLE %s (id BIGINT) USING iceberg " + "PARTITIONED BY (id) TBLPROPERTIES (%s)",
        tableName, tablePropsAsString(TABLE_PROPERTIES));
    configurePlanningMode(planningMode);
    sql("INSERT INTO %s VALUES (-3), (-2), (-1), (1), (2), (3)", tableName);

    sql("CREATE TABLE %s (id BIGINT) USING iceberg", tableName(OTHER_TABLE_NAME));
    configurePlanningMode(tableName(OTHER_TABLE_NAME), planningMode);
    sql("INSERT INTO %s VALUES (1), (2), (3)", tableName(OTHER_TABLE_NAME));

    withSQLConf(
        ImmutableMap.of(
            SQLConf.V2_BUCKETING_SORTING_ENABLED().key(),
            "true",
            SQLConf.DYNAMIC_PARTITION_PRUNING_ENABLED().key(),
            "false"),
        () -> {
          for (String joinKey : List.of("-p.id", "4 - p.id")) {
            assertPartitioningAwarePlan(
                1,
                2,
                "SELECT /*+ BROADCAST(p) */ p.id FROM %s i JOIN %s p "
                    + "ON i.id = %s ORDER BY %s %s",
                tableName,
                tableName(OTHER_TABLE_NAME),
                joinKey,
                joinKey,
                direction);
          }
        });
  }

  private void checkJoin(String sourceColumnName, String sourceColumnType, String transform)
      throws NoSuchTableException {

    String createTableStmt =
        "CREATE TABLE %s (id BIGINT, salary INT, %s %s)"
            + "USING iceberg "
            + "PARTITIONED BY (%s)"
            + "TBLPROPERTIES (%s)";

    sql(
        createTableStmt,
        tableName,
        sourceColumnName,
        sourceColumnType,
        transform,
        tablePropsAsString(TABLE_PROPERTIES));
    configurePlanningMode(tableName, planningMode);

    sql(
        createTableStmt,
        tableName(OTHER_TABLE_NAME),
        sourceColumnName,
        sourceColumnType,
        transform,
        tablePropsAsString(TABLE_PROPERTIES));
    configurePlanningMode(tableName(OTHER_TABLE_NAME), planningMode);

    Table table = validationCatalog.loadTable(tableIdent);
    Dataset<Row> dataDF = randomDataDF(table.schema(), 200);
    append(tableName, dataDF);
    append(tableName(OTHER_TABLE_NAME), dataDF);

    assertPartitioningAwarePlan(
        1, /* expected num of shuffles with SPJ */
        3, /* expected num of shuffles without SPJ */
        "SELECT t1.id, t1.salary, t1.%s "
            + "FROM %s t1 "
            + "INNER JOIN %s t2 "
            + "ON t1.id = t2.id AND t1.%s = t2.%s "
            + "ORDER BY t1.id, t1.%s, t1.salary",
        sourceColumnName,
        tableName,
        tableName(OTHER_TABLE_NAME),
        sourceColumnName,
        sourceColumnName,
        sourceColumnName);
  }

  private void assertPartitioningAwarePlan(
      int expectedNumShufflesWithSPJ,
      int expectedNumShufflesWithoutSPJ,
      String query,
      Object... args) {

    AtomicReference<List<Object[]>> rowsWithSPJ = new AtomicReference<>();
    AtomicReference<List<Object[]>> rowsWithoutSPJ = new AtomicReference<>();

    withSQLConf(
        ENABLED_SPJ_SQL_CONF,
        () -> {
          String plan = executeAndKeepPlan(query, args).toString();
          int actualNumShuffles = StringUtils.countMatches(plan, "Exchange");
          assertThat(actualNumShuffles)
              .as("Number of shuffles with enabled SPJ must match")
              .isEqualTo(expectedNumShufflesWithSPJ);

          rowsWithSPJ.set(sql(query, args));
        });

    withSQLConf(
        DISABLED_SPJ_SQL_CONF,
        () -> {
          String plan = executeAndKeepPlan(query, args).toString();
          int actualNumShuffles = StringUtils.countMatches(plan, "Exchange");
          assertThat(actualNumShuffles)
              .as("Number of shuffles with disabled SPJ must match")
              .isEqualTo(expectedNumShufflesWithoutSPJ);

          rowsWithoutSPJ.set(sql(query, args));
        });

    assertEquals("SPJ should not change query output", rowsWithoutSPJ.get(), rowsWithSPJ.get());
  }

  private Dataset<Row> randomDataDF(Schema schema, int numRows) {
    Iterable<InternalRow> rows = RandomData.generateSpark(schema, numRows, 0);
    JavaRDD<InternalRow> rowRDD = sparkContext.parallelize(Lists.newArrayList(rows));
    StructType rowSparkType = SparkSchemaUtil.convert(schema);
    Preconditions.checkArgument(
        spark instanceof org.apache.spark.sql.classic.SparkSession,
        "Expected instance of org.apache.spark.sql.classic.SparkSession, but got: %s",
        spark.getClass().getName());

    return ((org.apache.spark.sql.classic.SparkSession) spark)
        .internalCreateDataFrame(JavaRDD.toRDD(rowRDD), rowSparkType, false);
  }

  private void append(String table, Dataset<Row> df) throws NoSuchTableException {
    // fanout writes are enabled as write-time clustering is not supported without Spark extensions
    df.coalesce(1).writeTo(table).option(SparkWriteOptions.FANOUT_ENABLED, "true").append();
  }
}
