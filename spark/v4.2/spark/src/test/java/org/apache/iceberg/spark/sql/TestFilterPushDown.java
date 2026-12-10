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
import static org.assertj.core.api.Assertions.assertThat;

import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.List;
import java.util.Locale;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.PlanningMode;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableList;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.spark.SparkCatalogConfig;
import org.apache.iceberg.spark.TestBaseWithCatalog;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.ByteBuffers;
import org.apache.iceberg.variants.ShreddedObject;
import org.apache.iceberg.variants.VariantMetadata;
import org.apache.iceberg.variants.Variants;
import org.apache.spark.sql.connector.read.SupportsReportStatistics;
import org.apache.spark.sql.execution.SparkPlan;
import org.apache.spark.sql.execution.datasources.v2.BatchScanExec;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.unsafe.types.VariantVal;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.Parameter;
import org.junit.jupiter.params.ParameterizedClass;
import scala.collection.JavaConverters;

@ParameterizedClass(
    name = "catalogName = {0}, implementation = {1}, config = {2}, planningMode = {3}")
public class TestFilterPushDown extends TestBaseWithCatalog {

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
      }
    };
  }

  @Parameter(3)
  private PlanningMode planningMode;

  @AfterEach
  public void removeTables() {
    sql("DROP TABLE IF EXISTS %s", tableName);
    sql("DROP TABLE IF EXISTS tmp_view");
  }

  @Test
  public void testFilterPushdownWithDecimalValues() {
    sql(
        "CREATE TABLE %s (id INT, salary DECIMAL(10, 2), dep STRING)"
            + "USING iceberg "
            + "PARTITIONED BY (dep)",
        tableName);
    configurePlanningMode(planningMode);

    sql("INSERT INTO %s VALUES (1, 100.01, 'd1')", tableName);
    sql("INSERT INTO %s VALUES (2, 100.05, 'd1')", tableName);

    checkFilters(
        "dep = 'd1' AND salary > 100.03" /* query predicate */,
        "isnotnull(salary) AND (salary > 100.03)" /* Spark post scan filter */,
        "dep IS NOT NULL, salary IS NOT NULL, dep = 'd1', salary > 100.03" /* Iceberg scan filters */,
        ImmutableList.of(row(2, new BigDecimal("100.05"), "d1")));
  }

  @Test
  public void testFilterPushdownWithIdentityTransform() {
    sql(
        "CREATE TABLE %s (id INT, salary INT, dep STRING)"
            + "USING iceberg "
            + "PARTITIONED BY (dep)",
        tableName);
    configurePlanningMode(planningMode);

    sql("INSERT INTO %s VALUES (1, 100, 'd1')", tableName);
    sql("INSERT INTO %s VALUES (2, 200, 'd2')", tableName);
    sql("INSERT INTO %s VALUES (3, 300, 'd3')", tableName);
    sql("INSERT INTO %s VALUES (4, 400, 'd4')", tableName);
    sql("INSERT INTO %s VALUES (5, 500, 'd5')", tableName);
    sql("INSERT INTO %s VALUES (6, 600, null)", tableName);

    checkOnlyIcebergFilters(
        "dep IS NULL" /* query predicate */,
        "dep IS NULL" /* Iceberg scan filters */,
        ImmutableList.of(row(6, 600, null)));

    checkOnlyIcebergFilters(
        "dep IS NOT NULL" /* query predicate */,
        "dep IS NOT NULL" /* Iceberg scan filters */,
        ImmutableList.of(
            row(1, 100, "d1"),
            row(2, 200, "d2"),
            row(3, 300, "d3"),
            row(4, 400, "d4"),
            row(5, 500, "d5")));

    checkOnlyIcebergFilters(
        "dep = 'd3'" /* query predicate */,
        "dep IS NOT NULL, dep = 'd3'" /* Iceberg scan filters */,
        ImmutableList.of(row(3, 300, "d3")));

    checkOnlyIcebergFilters(
        "dep > 'd3'" /* query predicate */,
        "dep IS NOT NULL, dep > 'd3'" /* Iceberg scan filters */,
        ImmutableList.of(row(4, 400, "d4"), row(5, 500, "d5")));

    checkOnlyIcebergFilters(
        "dep >= 'd5'" /* query predicate */,
        "dep IS NOT NULL, dep >= 'd5'" /* Iceberg scan filters */,
        ImmutableList.of(row(5, 500, "d5")));

    checkOnlyIcebergFilters(
        "dep < 'd2'" /* query predicate */,
        "dep IS NOT NULL, dep < 'd2'" /* Iceberg scan filters */,
        ImmutableList.of(row(1, 100, "d1")));

    checkOnlyIcebergFilters(
        "dep <= 'd2'" /* query predicate */,
        "dep IS NOT NULL, dep <= 'd2'" /* Iceberg scan filters */,
        ImmutableList.of(row(1, 100, "d1"), row(2, 200, "d2")));

    checkOnlyIcebergFilters(
        "dep <=> 'd3'" /* query predicate */,
        "dep = 'd3'" /* Iceberg scan filters */,
        ImmutableList.of(row(3, 300, "d3")));

    checkOnlyIcebergFilters(
        "dep IN (null, 'd1')" /* query predicate */,
        "dep IN ('d1')" /* Iceberg scan filters */,
        ImmutableList.of(row(1, 100, "d1")));

    checkOnlyIcebergFilters(
        "dep NOT IN ('d2', 'd4')" /* query predicate */,
        "(dep IS NOT NULL AND dep NOT IN ('d2', 'd4'))" /* Iceberg scan filters */,
        ImmutableList.of(row(1, 100, "d1"), row(3, 300, "d3"), row(5, 500, "d5")));

    checkOnlyIcebergFilters(
        "dep = 'd1' AND dep IS NOT NULL" /* query predicate */,
        "dep = 'd1', dep IS NOT NULL" /* Iceberg scan filters */,
        ImmutableList.of(row(1, 100, "d1")));

    checkOnlyIcebergFilters(
        "dep = 'd1' OR dep = 'd2' OR dep = 'd3'" /* query predicate */,
        "((dep = 'd1' OR dep = 'd2') OR dep = 'd3')" /* Iceberg scan filters */,
        ImmutableList.of(row(1, 100, "d1"), row(2, 200, "d2"), row(3, 300, "d3")));

    checkFilters(
        "dep = 'd1' AND id = 1" /* query predicate */,
        "isnotnull(id) AND (id = 1)" /* Spark post scan filter */,
        "dep IS NOT NULL, id IS NOT NULL, dep = 'd1', id = 1" /* Iceberg scan filters */,
        ImmutableList.of(row(1, 100, "d1")));

    checkFilters(
        "dep = 'd2' OR id = 1" /* query predicate */,
        "(dep = d2) OR (id = 1)" /* Spark post scan filter */,
        "(dep = 'd2' OR id = 1)" /* Iceberg scan filters */,
        ImmutableList.of(row(1, 100, "d1"), row(2, 200, "d2")));

    checkFilters(
        "dep LIKE 'd1%' AND id = 1" /* query predicate */,
        "isnotnull(id) AND (id = 1)" /* Spark post scan filter */,
        "dep IS NOT NULL, id IS NOT NULL, dep LIKE 'd1%', id = 1" /* Iceberg scan filters */,
        ImmutableList.of(row(1, 100, "d1")));

    checkFilters(
        "dep NOT LIKE 'd5%' AND (id = 1 OR id = 5)" /* query predicate */,
        "(id = 1) OR (id = 5)" /* Spark post scan filter */,
        "dep IS NOT NULL, NOT (dep LIKE 'd5%'), (id = 1 OR id = 5)" /* Iceberg scan filters */,
        ImmutableList.of(row(1, 100, "d1")));

    checkFilters(
        "dep LIKE '%d5' AND id IN (1, 5)" /* query predicate */,
        "EndsWith(dep, d5) AND id IN (1,5)" /* Spark post scan filter */,
        "dep IS NOT NULL, id IN (1, 5)" /* Iceberg scan filters */,
        ImmutableList.of(row(5, 500, "d5")));
  }

  @Test
  public void testFilterPushdownWithNegatedPredicatesOnNullPartition() {
    sql(
        "CREATE TABLE %s (id INT, salary INT, dep STRING)"
            + "USING iceberg "
            + "PARTITIONED BY (dep)",
        tableName);
    sql(
        "ALTER TABLE %s SET TBLPROPERTIES ('%s'='none')",
        tableName, TableProperties.DEFAULT_WRITE_METRICS_MODE);
    configurePlanningMode(planningMode);

    sql("INSERT INTO %s VALUES (1, 100, 'd1')", tableName);
    sql("INSERT INTO %s VALUES (2, 200, 'd2')", tableName);
    sql("INSERT INTO %s VALUES (3, 300, null)", tableName);

    for (String predicate :
        ImmutableList.of(
            "dep != 'd1' OR dep != 'd2'",
            "dep = 'd1' OR dep != 'd2'",
            "NOT (dep = 'd1' AND dep IS NULL)",
            "NOT (dep <=> 'd1')",
            "NOT (dep IN ('d1', NULL) AND dep = 'd1')",
            "dep IS NULL OR dep = 'd1'",
            "dep NOT LIKE 'd1%' OR dep = 'd1'")) {
      List<Object[]> expected =
          sql(
              "SELECT * FROM VALUES (1, 100, 'd1'), (2, 200, 'd2'), (3, 300, NULL)"
                  + " AS source(id, salary, dep) WHERE %s ORDER BY id",
              predicate);
      checkNoPostScanFilter(predicate, expected);
    }
  }

  @Test
  public void partitionPredicatePushdownWithUDF() {
    sql("CREATE TABLE %s (id INT, dep STRING) USING iceberg PARTITIONED BY (dep)", tableName);
    configurePlanningMode(planningMode);

    setSmallSplitSize();
    sql("INSERT INTO %s VALUES (1, 'd1')", tableName);
    sql("INSERT INTO %s VALUES (2, 'd2')", tableName);
    sql("INSERT INTO %s VALUES (3, 'd3')", tableName);

    spark
        .udf()
        .register(
            "is_d2", (String value) -> value != null && value.equals("d2"), DataTypes.BooleanType);

    SparkPlan plan =
        executeAndKeepPlan(
            () ->
                assertEquals(
                    "Rows must match",
                    ImmutableList.of(row(2, "d2")),
                    sql("SELECT * FROM %s WHERE is_d2(dep)", tableName)));

    assertInputPartitions(plan, 1);
  }

  @Test
  public void partitionPredicatePushdownWithUnsupportedV2Filter() {
    sql("CREATE TABLE %s (id INT, dep STRING) USING iceberg PARTITIONED BY (dep)", tableName);
    configurePlanningMode(planningMode);

    setSmallSplitSize();
    sql("INSERT INTO %s VALUES (1, 'd1')", tableName);
    sql("INSERT INTO %s VALUES (2, 'd2')", tableName);
    sql("INSERT INTO %s VALUES (3, 'd3')", tableName);

    SparkPlan plan =
        executeAndKeepPlan(
            () ->
                assertEquals(
                    "Rows must match",
                    ImmutableList.of(row(2, "d2")),
                    sql("SELECT * FROM %s WHERE dep LIKE '%%2'", tableName)));

    assertInputPartitions(plan, 1);
  }

  @Test
  void partitionPredicatePushdownForUUIDField() {
    Schema schema = new Schema(Types.NestedField.optional(1, "uuid", Types.UUIDType.get()));
    PartitionSpec spec = PartitionSpec.builderFor(schema).identity("uuid").build();
    validationCatalog.createTable(tableIdent, schema, spec);
    configurePlanningMode(planningMode);

    setSmallSplitSize();
    String matchingUuid = "00000000-0000-0000-0000-000000000001";
    String otherUuid = "00000000-0000-0000-0000-000000000002";
    sql("INSERT INTO %s VALUES ('%s')", tableName, matchingUuid);
    sql("INSERT INTO %s VALUES ('%s')", tableName, otherUuid);

    SparkPlan plan =
        executeAndKeepPlan(
            () ->
                assertThat(sql("SELECT uuid FROM %s WHERE uuid LIKE '%%1'", tableName))
                    .containsExactly(row(matchingUuid)));

    assertInputPartitions(plan, 1);
  }

  @Test
  public void partitionPredicatePushdownForNonFirstFields() {
    sql(
        "CREATE TABLE %s (p0 STRING, p1 STRING, p2 STRING, data STRING) "
            + "USING iceberg PARTITIONED BY (p0, p1, p2)",
        tableName);
    configurePlanningMode(planningMode);

    setSmallSplitSize();
    sql("INSERT INTO %s VALUES ('a', 'x', '1', 'd1')", tableName);
    sql("INSERT INTO %s VALUES ('a', 'y', '1', 'd2')", tableName);
    sql("INSERT INTO %s VALUES ('a', 'x', '2', 'd3')", tableName);
    sql("INSERT INTO %s VALUES ('b', 'x', '1', 'd4')", tableName);

    SparkPlan nonFirstFieldPlan =
        executeAndKeepPlan(
            () ->
                assertThat(sql("SELECT * FROM %s WHERE p1 LIKE '%%x'", tableName))
                    .as("Rows must match")
                    .containsExactlyInAnyOrder(
                        row("a", "x", "1", "d1"),
                        row("a", "x", "2", "d3"),
                        row("b", "x", "1", "d4")));
    assertInputPartitions(nonFirstFieldPlan, 3);

    spark
        .udf()
        .register(
            "concat_partition_fields",
            (String left, String right) -> left == null || right == null ? null : left + right,
            DataTypes.StringType);

    SparkPlan multipleFieldsPlan =
        executeAndKeepPlan(
            () ->
                assertThat(
                        sql(
                            "SELECT * FROM %s WHERE concat_partition_fields(p1, p2) = 'x1'",
                            tableName))
                    .as("Rows must match")
                    .containsExactlyInAnyOrder(row("a", "x", "1", "d1"), row("b", "x", "1", "d4")));
    assertInputPartitions(multipleFieldsPlan, 2);
  }

  @Test
  public void partitionPredicatePushdownAfterDroppingMiddlePartitionField() {
    sql(
        "CREATE TABLE %s (p0 STRING, p1 STRING, p2 STRING, data STRING) "
            + "USING iceberg PARTITIONED BY (p0, p1, p2)",
        tableName);
    configurePlanningMode(planningMode);

    setSmallSplitSize();
    sql("INSERT INTO %s VALUES ('a', 'x', 'keep', 'old-match')", tableName);
    sql("INSERT INTO %s VALUES ('a', 'y', 'drop', 'old-non-match')", tableName);

    Table table = validationCatalog.loadTable(tableIdent);
    table.updateSpec().removeField("p1").commit();
    sql("REFRESH TABLE %s", tableName);

    sql("INSERT INTO %s VALUES ('b', 'z', 'keep', 'new-match')", tableName);
    sql("INSERT INTO %s VALUES ('b', 'z', 'drop', 'new-non-match')", tableName);

    SparkPlan plan =
        executeAndKeepPlan(
            () ->
                assertThat(sql("SELECT * FROM %s WHERE p2 LIKE '%%keep'", tableName))
                    .as("Rows must match")
                    .containsExactlyInAnyOrder(
                        row("a", "x", "keep", "old-match"), row("b", "z", "keep", "new-match")));
    assertInputPartitions(plan, 2);
  }

  @Test
  public void partitionPredicatePushdownForNestedField() {
    sql(
        "CREATE TABLE %s (s STRUCT<tz: STRING, x: INT>, data STRING) "
            + "USING iceberg PARTITIONED BY (s.tz)",
        tableName);
    configurePlanningMode(planningMode);

    setSmallSplitSize();
    sql("INSERT INTO %s VALUES (named_struct('tz', 'LA', 'x', 1), 'a')", tableName);
    sql("INSERT INTO %s VALUES (named_struct('tz', 'NY', 'x', 2), 'b')", tableName);

    spark
        .udf()
        .register(
            "uppercase_tz",
            (String value) -> value != null ? value.toUpperCase(Locale.ROOT) : null,
            DataTypes.StringType);

    SparkPlan plan =
        executeAndKeepPlan(
            () ->
                assertEquals(
                    "Rows must match",
                    ImmutableList.of(row(row("LA", 1), "a")),
                    sql("SELECT * FROM %s WHERE uppercase_tz(s.tz) = 'LA'", tableName)));

    assertInputPartitions(plan, 1);
  }

  @Test
  public void testFilterPushdownWithHoursTransform() {
    sql(
        "CREATE TABLE %s (id INT, price INT, t TIMESTAMP)"
            + "USING iceberg "
            + "PARTITIONED BY (hours(t))",
        tableName);
    configurePlanningMode(planningMode);

    sql("INSERT INTO %s VALUES (1, 100, TIMESTAMP '2021-06-30T01:00:00.000Z')", tableName);
    sql("INSERT INTO %s VALUES (2, 200, TIMESTAMP '2021-06-30T02:00:00.000Z')", tableName);
    sql("INSERT INTO %s VALUES (3, 300, null)", tableName);

    withDefaultTimeZone(
        "UTC",
        () -> {
          checkOnlyIcebergFilters(
              "t IS NULL" /* query predicate */,
              "t IS NULL" /* Iceberg scan filters */,
              ImmutableList.of(row(3, 300, null)));

          // strict/inclusive projections for t < TIMESTAMP '2021-06-30T02:00:00.000Z' are equal,
          // so this filter selects entire partitions and can be pushed down completely
          checkOnlyIcebergFilters(
              "t < TIMESTAMP '2021-06-30T02:00:00.000Z'" /* query predicate */,
              "t IS NOT NULL, t < 1625018400000000" /* Iceberg scan filters */,
              ImmutableList.of(row(1, 100, timestamp("2021-06-30T01:00:00.0Z"))));

          // strict/inclusive projections for t < TIMESTAMP '2021-06-30T01:00:00.001Z' differ,
          // so this filter does NOT select entire partitions and can't be pushed down completely
          checkFilters(
              "t < TIMESTAMP '2021-06-30T01:00:00.001Z'" /* query predicate */,
              "t < 2021-06-30 01:00:00.001" /* Spark post scan filter */,
              "t IS NOT NULL, t < 1625014800001000" /* Iceberg scan filters */,
              ImmutableList.of(row(1, 100, timestamp("2021-06-30T01:00:00.0Z"))));

          // strict/inclusive projections for t <= TIMESTAMP '2021-06-30T01:00:00.000Z' differ,
          // so this filter does NOT select entire partitions and can't be pushed down completely
          checkFilters(
              "t <= TIMESTAMP '2021-06-30T01:00:00.000Z'" /* query predicate */,
              "t <= 2021-06-30 01:00:00" /* Spark post scan filter */,
              "t IS NOT NULL, t <= 1625014800000000" /* Iceberg scan filters */,
              ImmutableList.of(row(1, 100, timestamp("2021-06-30T01:00:00.0Z"))));
        });
  }

  @Test
  public void testFilterPushdownWithDaysTransform() {
    sql(
        "CREATE TABLE %s (id INT, price INT, t TIMESTAMP)"
            + "USING iceberg "
            + "PARTITIONED BY (days(t))",
        tableName);
    configurePlanningMode(planningMode);

    sql("INSERT INTO %s VALUES (1, 100, TIMESTAMP '2021-06-15T01:00:00.000Z')", tableName);
    sql("INSERT INTO %s VALUES (2, 200, TIMESTAMP '2021-06-30T02:00:00.000Z')", tableName);
    sql("INSERT INTO %s VALUES (3, 300, TIMESTAMP '2021-07-15T10:00:00.000Z')", tableName);
    sql("INSERT INTO %s VALUES (4, 400, null)", tableName);

    withDefaultTimeZone(
        "UTC",
        () -> {
          checkOnlyIcebergFilters(
              "t IS NULL" /* query predicate */,
              "t IS NULL" /* Iceberg scan filters */,
              ImmutableList.of(row(4, 400, null)));

          // strict/inclusive projections for t < TIMESTAMP '2021-07-05T00:00:00.000Z' are equal,
          // so this filter selects entire partitions and can be pushed down completely
          checkOnlyIcebergFilters(
              "t < TIMESTAMP '2021-07-05T00:00:00.000Z'" /* query predicate */,
              "t IS NOT NULL, t < 1625443200000000" /* Iceberg scan filters */,
              ImmutableList.of(
                  row(1, 100, timestamp("2021-06-15T01:00:00.000Z")),
                  row(2, 200, timestamp("2021-06-30T02:00:00.000Z"))));

          // strict/inclusive projections for t < TIMESTAMP '2021-06-30T03:00:00.000Z' differ,
          // so this filter does NOT select entire partitions and can't be pushed down completely
          checkFilters(
              "t < TIMESTAMP '2021-06-30T03:00:00.000Z'" /* query predicate */,
              "t < 2021-06-30 03:00:00" /* Spark post scan filter */,
              "t IS NOT NULL, t < 1625022000000000" /* Iceberg scan filters */,
              ImmutableList.of(
                  row(1, 100, timestamp("2021-06-15T01:00:00.000Z")),
                  row(2, 200, timestamp("2021-06-30T02:00:00.000Z"))));
        });
  }

  @Test
  public void testFilterPushdownWithMonthsTransform() {
    sql(
        "CREATE TABLE %s (id INT, price INT, t TIMESTAMP)"
            + "USING iceberg "
            + "PARTITIONED BY (months(t))",
        tableName);
    configurePlanningMode(planningMode);

    sql("INSERT INTO %s VALUES (1, 100, TIMESTAMP '2021-06-30T01:00:00.000Z')", tableName);
    sql("INSERT INTO %s VALUES (2, 200, TIMESTAMP '2021-06-30T02:00:00.000Z')", tableName);
    sql("INSERT INTO %s VALUES (3, 300, TIMESTAMP '2021-07-15T10:00:00.000Z')", tableName);
    sql("INSERT INTO %s VALUES (4, 400, null)", tableName);

    withDefaultTimeZone(
        "UTC",
        () -> {
          checkOnlyIcebergFilters(
              "t IS NULL" /* query predicate */,
              "t IS NULL" /* Iceberg scan filters */,
              ImmutableList.of(row(4, 400, null)));

          // strict/inclusive projections for t < TIMESTAMP '2021-07-01T00:00:00.000Z' are equal,
          // so this filter selects entire partitions and can be pushed down completely
          checkOnlyIcebergFilters(
              "t < TIMESTAMP '2021-07-01T00:00:00.000Z'" /* query predicate */,
              "t IS NOT NULL, t < 1625097600000000" /* Iceberg scan filters */,
              ImmutableList.of(
                  row(1, 100, timestamp("2021-06-30T01:00:00.000Z")),
                  row(2, 200, timestamp("2021-06-30T02:00:00.000Z"))));

          // strict/inclusive projections for t < TIMESTAMP '2021-06-30T03:00:00.000Z' differ,
          // so this filter does NOT select entire partitions and can't be pushed down completely
          checkFilters(
              "t < TIMESTAMP '2021-06-30T03:00:00.000Z'" /* query predicate */,
              "t < 2021-06-30 03:00:00" /* Spark post scan filter */,
              "t IS NOT NULL, t < 1625022000000000" /* Iceberg scan filters */,
              ImmutableList.of(
                  row(1, 100, timestamp("2021-06-30T01:00:00.000Z")),
                  row(2, 200, timestamp("2021-06-30T02:00:00.000Z"))));
        });
  }

  @Test
  public void testFilterPushdownWithYearsTransform() {
    sql(
        "CREATE TABLE %s (id INT, price INT, t TIMESTAMP)"
            + "USING iceberg "
            + "PARTITIONED BY (years(t))",
        tableName);
    configurePlanningMode(planningMode);

    sql("INSERT INTO %s VALUES (1, 100, TIMESTAMP '2021-06-30T01:00:00.000Z')", tableName);
    sql("INSERT INTO %s VALUES (2, 200, TIMESTAMP '2021-06-30T02:00:00.000Z')", tableName);
    sql("INSERT INTO %s VALUES (2, 200, TIMESTAMP '2022-09-25T02:00:00.000Z')", tableName);
    sql("INSERT INTO %s VALUES (3, 300, null)", tableName);

    withDefaultTimeZone(
        "UTC",
        () -> {
          checkOnlyIcebergFilters(
              "t IS NULL" /* query predicate */,
              "t IS NULL" /* Iceberg scan filters */,
              ImmutableList.of(row(3, 300, null)));

          // strict/inclusive projections for t < TIMESTAMP '2022-01-01T00:00:00.000Z' are equal,
          // so this filter selects entire partitions and can be pushed down completely
          checkOnlyIcebergFilters(
              "t < TIMESTAMP '2022-01-01T00:00:00.000Z'" /* query predicate */,
              "t IS NOT NULL, t < 1640995200000000" /* Iceberg scan filters */,
              ImmutableList.of(
                  row(1, 100, timestamp("2021-06-30T01:00:00.000Z")),
                  row(2, 200, timestamp("2021-06-30T02:00:00.000Z"))));

          // strict/inclusive projections for t < TIMESTAMP '2021-06-30T03:00:00.000Z' differ,
          // so this filter does NOT select entire partitions and can't be pushed down completely
          checkFilters(
              "t < TIMESTAMP '2021-06-30T03:00:00.000Z'" /* query predicate */,
              "t < 2021-06-30 03:00:00" /* Spark post scan filter */,
              "t IS NOT NULL, t < 1625022000000000" /* Iceberg scan filters */,
              ImmutableList.of(
                  row(1, 100, timestamp("2021-06-30T01:00:00.000Z")),
                  row(2, 200, timestamp("2021-06-30T02:00:00.000Z"))));
        });
  }

  @Test
  public void testFilterPushdownWithBucketTransform() {
    sql(
        "CREATE TABLE %s (id INT, salary INT, dep STRING)"
            + "USING iceberg "
            + "PARTITIONED BY (dep, bucket(8, id))",
        tableName);
    configurePlanningMode(planningMode);

    sql("INSERT INTO %s VALUES (1, 100, 'd1')", tableName);
    sql("INSERT INTO %s VALUES (2, 200, 'd2')", tableName);

    checkFilters(
        "dep = 'd1' AND id = 1" /* query predicate */,
        "id = 1" /* Spark post scan filter */,
        "dep IS NOT NULL, id IS NOT NULL, dep = 'd1'" /* Iceberg scan filters */,
        ImmutableList.of(row(1, 100, "d1")));
  }

  @Test
  public void testFilterPushdownWithTruncateTransform() {
    sql(
        "CREATE TABLE %s (id INT, salary INT, dep STRING)"
            + "USING iceberg "
            + "PARTITIONED BY (truncate(1, dep))",
        tableName);
    configurePlanningMode(planningMode);

    sql("INSERT INTO %s VALUES (1, 100, 'd1')", tableName);
    sql("INSERT INTO %s VALUES (2, 200, 'd2')", tableName);
    sql("INSERT INTO %s VALUES (3, 300, 'a3')", tableName);

    checkOnlyIcebergFilters(
        "dep LIKE 'd%'" /* query predicate */,
        "dep IS NOT NULL, dep LIKE 'd%'" /* Iceberg scan filters */,
        ImmutableList.of(row(1, 100, "d1"), row(2, 200, "d2")));

    checkFilters(
        "dep = 'd1'" /* query predicate */,
        "dep = d1" /* Spark post scan filter */,
        "dep IS NOT NULL" /* Iceberg scan filters */,
        ImmutableList.of(row(1, 100, "d1")));
  }

  @Test
  public void testFilterPushdownWithSpecEvolutionAndIdentityTransforms() {
    sql(
        "CREATE TABLE %s (id INT, salary INT, dep STRING, sub_dep STRING)"
            + "USING iceberg "
            + "PARTITIONED BY (dep)",
        tableName);
    configurePlanningMode(planningMode);

    sql("INSERT INTO %s VALUES (1, 100, 'd1', 'sd1')", tableName);

    // the filter can be pushed completely because all specs include identity(dep)
    checkOnlyIcebergFilters(
        "dep = 'd1'" /* query predicate */,
        "dep IS NOT NULL, dep = 'd1'" /* Iceberg scan filters */,
        ImmutableList.of(row(1, 100, "d1", "sd1")));

    Table table = validationCatalog.loadTable(tableIdent);

    table.updateSpec().addField("sub_dep").commit();
    sql("REFRESH TABLE %s", tableName);
    sql("INSERT INTO %s VALUES (2, 200, 'd2', 'sd2')", tableName);

    // the filter can be pushed completely because all specs include identity(dep)
    checkOnlyIcebergFilters(
        "dep = 'd1'" /* query predicate */,
        "dep IS NOT NULL, dep = 'd1'" /* Iceberg scan filters */,
        ImmutableList.of(row(1, 100, "d1", "sd1")));

    table.updateSpec().removeField("sub_dep").removeField("dep").commit();
    sql("REFRESH TABLE %s", tableName);
    sql("INSERT INTO %s VALUES (3, 300, 'd3', 'sd3')", tableName);

    // the filter can't be pushed completely because not all specs include identity(dep)
    checkFilters(
        "dep = 'd1'" /* query predicate */,
        "isnotnull(dep) AND (dep = d1)" /* Spark post scan filter */,
        "dep IS NOT NULL, dep = 'd1'" /* Iceberg scan filters */,
        ImmutableList.of(row(1, 100, "d1", "sd1")));
  }

  @Test
  public void testFilterPushdownWithSpecEvolutionAndTruncateTransform() {
    sql(
        "CREATE TABLE %s (id INT, salary INT, dep STRING)"
            + "USING iceberg "
            + "PARTITIONED BY (truncate(2, dep))",
        tableName);
    configurePlanningMode(planningMode);

    sql("INSERT INTO %s VALUES (1, 100, 'd1')", tableName);

    // the filter can be pushed completely because the current spec supports it
    checkOnlyIcebergFilters(
        "dep LIKE 'd1%'" /* query predicate */,
        "dep IS NOT NULL, dep LIKE 'd1%'" /* Iceberg scan filters */,
        ImmutableList.of(row(1, 100, "d1")));

    Table table = validationCatalog.loadTable(tableIdent);
    table
        .updateSpec()
        .removeField(Expressions.truncate("dep", 2))
        .addField(Expressions.truncate("dep", 1))
        .commit();
    sql("REFRESH TABLE %s", tableName);
    sql("INSERT INTO %s VALUES (2, 200, 'd2')", tableName);

    // the filter can be pushed completely because both specs support it
    checkOnlyIcebergFilters(
        "dep LIKE 'd%'" /* query predicate */,
        "dep IS NOT NULL, dep LIKE 'd%'" /* Iceberg scan filters */,
        ImmutableList.of(row(1, 100, "d1"), row(2, 200, "d2")));

    // the filter can't be pushed completely because the second spec is truncate(dep, 1) and
    // the predicate literal is d1, which is two chars
    checkFilters(
        "dep LIKE 'd1%' AND id = 1" /* query predicate */,
        "(isnotnull(id) AND StartsWith(dep, d1)) AND (id = 1)" /* Spark post scan filter */,
        "dep IS NOT NULL, id IS NOT NULL, dep LIKE 'd1%', id = 1" /* Iceberg scan filters */,
        ImmutableList.of(row(1, 100, "d1")));
  }

  @Test
  public void testFilterPushdownWithSpecEvolutionAndTimeTransforms() {
    sql(
        "CREATE TABLE %s (id INT, price INT, t TIMESTAMP)"
            + "USING iceberg "
            + "PARTITIONED BY (hours(t))",
        tableName);
    configurePlanningMode(planningMode);

    withDefaultTimeZone(
        "UTC",
        () -> {
          sql("INSERT INTO %s VALUES (1, 100, TIMESTAMP '2021-06-30T01:00:00.000Z')", tableName);

          // the filter can be pushed completely because the current spec supports it
          checkOnlyIcebergFilters(
              "t < TIMESTAMP '2021-07-01T00:00:00.000Z'" /* query predicate */,
              "t IS NOT NULL, t < 1625097600000000" /* Iceberg scan filters */,
              ImmutableList.of(row(1, 100, timestamp("2021-06-30T01:00:00.000Z"))));

          Table table = validationCatalog.loadTable(tableIdent);
          table
              .updateSpec()
              .removeField(Expressions.hour("t"))
              .addField(Expressions.month("t"))
              .commit();
          sql("REFRESH TABLE %s", tableName);
          sql("INSERT INTO %s VALUES (2, 200, TIMESTAMP '2021-05-30T01:00:00.000Z')", tableName);

          // the filter can be pushed completely because both specs support it
          checkOnlyIcebergFilters(
              "t < TIMESTAMP '2021-06-01T00:00:00.000Z'" /* query predicate */,
              "t IS NOT NULL, t < 1622505600000000" /* Iceberg scan filters */,
              ImmutableList.of(row(2, 200, timestamp("2021-05-30T01:00:00.000Z"))));
        });
  }

  @Test
  public void testFilterPushdownWithSpecialFloatingPointPartitionValues() {
    sql(
        "CREATE TABLE %s (id INT, salary DOUBLE)" + "USING iceberg " + "PARTITIONED BY (salary)",
        tableName);
    configurePlanningMode(planningMode);

    sql("INSERT INTO %s VALUES (1, 100.5)", tableName);
    sql("INSERT INTO %s VALUES (2, double('NaN'))", tableName);
    sql("INSERT INTO %s VALUES (3, double('infinity'))", tableName);
    sql("INSERT INTO %s VALUES (4, double('-infinity'))", tableName);

    checkOnlyIcebergFilters(
        "salary = 100.5" /* query predicate */,
        "salary IS NOT NULL, salary = 100.5" /* Iceberg scan filters */,
        ImmutableList.of(row(1, 100.5)));

    checkOnlyIcebergFilters(
        "salary = double('NaN')" /* query predicate */,
        "salary IS NOT NULL, is_nan(salary)" /* Iceberg scan filters */,
        ImmutableList.of(row(2, Double.NaN)));

    checkOnlyIcebergFilters(
        "salary != double('NaN')" /* query predicate */,
        "salary IS NOT NULL, NOT (is_nan(salary))" /* Iceberg scan filters */,
        ImmutableList.of(
            row(1, 100.5), row(3, Double.POSITIVE_INFINITY), row(4, Double.NEGATIVE_INFINITY)));

    checkOnlyIcebergFilters(
        "salary = double('infinity')" /* query predicate */,
        "salary IS NOT NULL, salary = Infinity" /* Iceberg scan filters */,
        ImmutableList.of(row(3, Double.POSITIVE_INFINITY)));

    checkOnlyIcebergFilters(
        "salary = double('-infinity')" /* query predicate */,
        "salary IS NOT NULL, salary = -Infinity" /* Iceberg scan filters */,
        ImmutableList.of(row(4, Double.NEGATIVE_INFINITY)));

    checkNoPostScanFilter(
        "salary > 100.5", ImmutableList.of(row(2, Double.NaN), row(3, Double.POSITIVE_INFINITY)));
  }

  @Test
  public void testFloatingPointZeroPruning() {
    sql("CREATE TABLE %s (id INT, d DOUBLE, f FLOAT) USING iceberg", tableName);
    configurePlanningMode(planningMode);

    // Separate files make an incorrectly pruned signed zero or NaN observable.
    sql("INSERT INTO %s VALUES (1, double('-0.0'), float('-0.0'))", tableName);
    sql("INSERT INTO %s VALUES (2, double('0.0'), float('0.0'))", tableName);
    sql("INSERT INTO %s VALUES (3, -1.0, -1.0)", tableName);
    sql("INSERT INTO %s VALUES (4, 1.0, 1.0)", tableName);
    sql("INSERT INTO %s VALUES (5, double('NaN'), float('NaN'))", tableName);
    sql("INSERT INTO %s VALUES (6, null, null)", tableName);

    withSQLConf(
        ImmutableMap.of("spark.sql.adaptive.enabled", "false"),
        () -> {
          for (String column : List.of("d", "f")) {
            for (String comparison :
                List.of("= 0", ">= 0", "<= 0", "> 0", "< 0", "<> 0", "IN (0, 1)")) {
              String predicate = column + " " + comparison;
              List<Object[]> expected =
                  sql(
                      "SELECT id FROM VALUES (1, double('-0.0'), float('-0.0')), "
                          + "(2, double('0.0'), float('0.0')), (3, -1.0D, -1.0F), "
                          + "(4, 1.0D, 1.0F), (5, double('NaN'), float('NaN')), (6, null, null)"
                          + " AS source(id, d, f) WHERE %s ORDER BY id",
                      predicate);
              SparkPlan plan =
                  executeAndKeepPlan(
                      () ->
                          assertEquals(
                              predicate,
                              expected,
                              sql("SELECT id FROM %s WHERE %s ORDER BY id", tableName, predicate)));
              List<SparkPlan> leaves =
                  JavaConverters.seqAsJavaListConverter(plan.collectLeaves()).asJava();
              assertThat(leaves).singleElement().isInstanceOf(BatchScanExec.class);
              BatchScanExec scan = (BatchScanExec) leaves.get(0);
              assertThat(
                      ((SupportsReportStatistics) scan.scan())
                          .estimateStatistics()
                          .numRows()
                          .getAsLong())
                  .as("Metrics should prune non-null files for %s", predicate)
                  .isLessThan(5L);
            }
          }
        });
  }

  @Test
  public void testVariantExtractFiltering() {
    sql(
        "CREATE TABLE %s (id BIGINT, data VARIANT) USING iceberg TBLPROPERTIES"
            + "('format-version'='3')",
        tableName);
    configurePlanningMode(planningMode);

    sql(
        "INSERT INTO %s VALUES "
            + "(1, parse_json('{\"field\": \"foo\", \"num\": 25}')), "
            + "(2, parse_json('{\"field\": \"bar\", \"num\": 30}')), "
            + "(3, parse_json('{\"field\": \"baz\", \"num\": 35}')), "
            + "(4, null)",
        tableName);

    withDefaultTimeZone(
        "UTC",
        () -> {
          checkFilters(
              "try_variant_get(data, '$.num', 'int') IS NOT NULL",
              "isnotnull(data) AND isnotnull(try_variant_get(data, $.num, IntegerType, false, Some(UTC)))",
              "data IS NOT NULL",
              ImmutableList.of(
                  row(1L, toSparkVariantRow("foo", 25)),
                  row(2L, toSparkVariantRow("bar", 30)),
                  row(3L, toSparkVariantRow("baz", 35))));

          checkFilters(
              "try_variant_get(data, '$.num', 'int') IS NULL",
              "isnull(try_variant_get(data, $.num, IntegerType, false, Some(UTC)))",
              "",
              ImmutableList.of(row(4L, null)));

          checkFilters(
              "try_variant_get(data, '$.num', 'int') > 30",
              "isnotnull(data) AND (try_variant_get(data, $.num, IntegerType, false, Some(UTC)) > 30)",
              "data IS NOT NULL",
              ImmutableList.of(row(3L, toSparkVariantRow("baz", 35))));

          checkFilters(
              "try_variant_get(data, '$.num', 'int') = 30",
              "isnotnull(data) AND (try_variant_get(data, $.num, IntegerType, false, Some(UTC)) = 30)",
              "data IS NOT NULL",
              ImmutableList.of(row(2L, toSparkVariantRow("bar", 30))));

          checkFilters(
              "try_variant_get(data, '$.num', 'int') IN (25, 35)",
              "try_variant_get(data, $.num, IntegerType, false, Some(UTC)) IN (25,35)",
              "",
              ImmutableList.of(
                  row(1L, toSparkVariantRow("foo", 25)), row(3L, toSparkVariantRow("baz", 35))));

          checkFilters(
              "try_variant_get(data, '$.num', 'int') != 25",
              "isnotnull(data) AND NOT (try_variant_get(data, $.num, IntegerType, false, Some(UTC)) = 25)",
              "data IS NOT NULL",
              ImmutableList.of(
                  row(2L, toSparkVariantRow("bar", 30)), row(3L, toSparkVariantRow("baz", 35))));
        });
  }

  @Test
  public void testFilterPushdownOnInitialDefaultColumnAbsentFromFile() {
    sql(
        "CREATE TABLE %s (id BIGINT, name STRING) USING iceberg "
            + "TBLPROPERTIES ('format-version' = '3')",
        tableName);
    configurePlanningMode(planningMode);

    sql("INSERT INTO %s VALUES (1, 'Alice')", tableName);

    Table table = validationCatalog.loadTable(tableIdent);
    table.updateSchema().addColumn("c", Types.StringType.get(), Expressions.lit("US")).commit();
    sql("REFRESH TABLE %s", tableName);

    sql("INSERT INTO %s VALUES (2, 'Bob', 'US'), (3, 'Eve', 'CA')", tableName);

    // the row from the first file reads c as its default 'US'
    checkFilters(
        "c = 'US'" /* query predicate */,
        "isnotnull(c) AND (c = US)" /* Spark post scan filter */,
        "c IS NOT NULL, c = 'US'" /* Iceberg scan filters */,
        ImmutableList.of(row(1L, "Alice", "US"), row(2L, "Bob", "US")));

    // Spark cannot push upper(c) but still pushes the inferred c IS NOT NULL
    checkFilters(
        "upper(c) = 'US'" /* query predicate */,
        "isnotnull(c) AND (upper(c) = US)" /* Spark post scan filter */,
        "c IS NOT NULL" /* Iceberg scan filters */,
        ImmutableList.of(row(1L, "Alice", "US"), row(2L, "Bob", "US")));

    checkOnlyIcebergFilters(
        "c IS NOT NULL" /* query predicate */,
        "c IS NOT NULL" /* Iceberg scan filters */,
        ImmutableList.of(row(1L, "Alice", "US"), row(2L, "Bob", "US"), row(3L, "Eve", "CA")));

    // the file without column c reads it as the default 'US', which matches neither predicate
    assertThat(sql("SELECT * FROM %s WHERE c = 'CA'", tableName))
        .containsExactly(row(3L, "Eve", "CA"));
    assertThat(sql("SELECT * FROM %s WHERE c IS NULL", tableName)).isEmpty();
  }

  @Test
  public void testFilterPushdownOnNestedInitialDefaultColumnAbsentFromFile() {
    sql(
        "CREATE TABLE %s (id BIGINT, loc STRUCT<city: STRING>) USING iceberg "
            + "TBLPROPERTIES ('format-version' = '3')",
        tableName);
    configurePlanningMode(planningMode);

    sql("INSERT INTO %s VALUES (1, named_struct('city', 'San Francisco')), (2, NULL)", tableName);

    Table table = validationCatalog.loadTable(tableIdent);
    table
        .updateSchema()
        .addColumn("loc", "country", Types.StringType.get(), Expressions.lit("US"))
        .commit();
    sql("REFRESH TABLE %s", tableName);

    // only the pre-add file exists; it has no loc.country column, so a row with a present loc
    // struct reads it as the initial-default 'US' and the pruning fix keeps that row group
    checkFilters(
        "loc.country = 'US'" /* query predicate */,
        "isnotnull(loc.country) AND (loc.country = US)" /* Spark post scan filter */,
        "loc.country IS NOT NULL, loc.country = 'US'" /* Iceberg scan filters */,
        ImmutableList.of(row(1L, row("San Francisco", "US"))));

    sql("INSERT INTO %s VALUES (3, named_struct('city', 'Toronto', 'country', 'CA'))", tableName);

    // the post-add file stores a real 'CA'; the pre-add row group is pruned because neither the
    // default 'US' nor null can satisfy loc.country = 'CA'
    checkFilters(
        "loc.country = 'CA'" /* query predicate */,
        "isnotnull(loc.country) AND (loc.country = CA)" /* Spark post scan filter */,
        "loc.country IS NOT NULL, loc.country = 'CA'" /* Iceberg scan filters */,
        ImmutableList.of(row(3L, row("Toronto", "CA"))));
  }

  private void checkOnlyIcebergFilters(
      String predicate, String icebergFilters, List<Object[]> expectedRows) {

    checkFilters(predicate, null, icebergFilters, expectedRows);
  }

  private void checkNoPostScanFilter(String predicate, List<Object[]> expectedRows) {
    Action check =
        () ->
            assertEquals(
                "Rows must match",
                expectedRows,
                sql("SELECT * FROM %s WHERE %s ORDER BY id", tableName, predicate));
    String planAsString = executeAndKeepPlan(check).toString();
    assertThat(planAsString).as("Should be no post scan filter").doesNotContain("Filter ");
  }

  private void setSmallSplitSize() {
    Table table = validationCatalog.loadTable(tableIdent);
    table.updateProperties().set(TableProperties.SPLIT_SIZE, "2048").commit();
  }

  private void assertInputPartitions(SparkPlan plan, int expectedNumPartitions) {
    List<SparkPlan> leaves = JavaConverters.seqAsJavaListConverter(plan.collectLeaves()).asJava();
    assertThat(leaves).singleElement().isInstanceOf(BatchScanExec.class);
    BatchScanExec scan = (BatchScanExec) leaves.get(0);
    assertThat(scan.inputPartitions().size()).isEqualTo(expectedNumPartitions);
  }

  private void checkFilters(
      String predicate, String sparkFilter, String icebergFilters, List<Object[]> expectedRows) {

    Action check =
        () -> {
          assertEquals(
              "Rows must match",
              expectedRows,
              sql("SELECT * FROM %s WHERE %s ORDER BY id", tableName, predicate));
        };
    SparkPlan sparkPlan = executeAndKeepPlan(check);
    String planAsString = sparkPlan.toString().replaceAll("#(\\d+L?)", "");

    if (sparkFilter != null) {
      assertThat(planAsString)
          .as("Post scan filter should match")
          .containsAnyOf("Filter (" + sparkFilter + ")", "Filter " + sparkFilter);
    } else {
      assertThat(planAsString).as("Should be no post scan filter").doesNotContain("Filter (");
    }

    assertThat(planAsString)
        .as("Pushed filters must match")
        .contains(", filters=" + icebergFilters + ",");
  }

  private Timestamp timestamp(String timestampAsString) {
    return Timestamp.from(Instant.parse(timestampAsString));
  }

  private VariantVal toSparkVariantRow(String field, int num) {
    VariantMetadata metadata = Variants.metadata("field", "num");

    ShreddedObject obj = Variants.object(metadata);
    obj.put("field", Variants.of(field));
    obj.put("num", Variants.of(num));

    ByteBuffer metadataBuffer =
        ByteBuffer.allocate(metadata.sizeInBytes()).order(ByteOrder.LITTLE_ENDIAN);
    metadata.writeTo(metadataBuffer, 0);

    ByteBuffer valueBuffer = ByteBuffer.allocate(obj.sizeInBytes()).order(ByteOrder.LITTLE_ENDIAN);
    obj.writeTo(valueBuffer, 0);

    return new VariantVal(
        ByteBuffers.toByteArray(valueBuffer), ByteBuffers.toByteArray(metadataBuffer));
  }
}
