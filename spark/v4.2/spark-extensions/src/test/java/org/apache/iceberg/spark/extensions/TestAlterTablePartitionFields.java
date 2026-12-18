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

import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.List;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.TestHelpers;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.spark.SparkCatalogConfig;
import org.apache.iceberg.spark.source.SparkTable;
import org.apache.spark.sql.connector.catalog.CatalogManager;
import org.apache.spark.sql.connector.catalog.Identifier;
import org.apache.spark.sql.connector.catalog.TableCatalog;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.Parameter;
import org.junit.jupiter.params.ParameterizedClass;

@ParameterizedClass(
    name = "catalogName = {0}, implementation = {1}, config = {2}, formatVersion = {3}")
public class TestAlterTablePartitionFields extends ExtensionsTestBase {

  public static Object[][] parameters() {
    return new Object[][] {
      {
        SparkCatalogConfig.HIVE.catalogName(),
        SparkCatalogConfig.HIVE.implementation(),
        SparkCatalogConfig.HIVE.properties(),
        1
      },
      {
        SparkCatalogConfig.SPARK_SESSION.catalogName(),
        SparkCatalogConfig.SPARK_SESSION.implementation(),
        SparkCatalogConfig.SPARK_SESSION.properties(),
        2
      }
    };
  }

  @Parameter(3)
  private int formatVersion;

  @AfterEach
  public void removeTable() {
    sql("DROP TABLE IF EXISTS %s", tableName);
  }

  @Test
  public void testAddIdentityPartition() {
    createTable("id bigint NOT NULL, category string, ts timestamp, data string");
    Table table = validationCatalog.loadTable(tableIdent);

    assertThat(table.spec().isUnpartitioned()).as("Table should start unpartitioned").isTrue();

    sql("ALTER TABLE %s ADD PARTITION FIELD category", tableName);

    table.refresh();

    PartitionSpec expected =
        PartitionSpec.builderFor(table.schema()).withSpecId(1).identity("category").build();

    assertThat(table.spec()).as("Should have new spec field").isEqualTo(expected);
  }

  @Test
  public void testAddBucketPartition() {
    createTable("id bigint NOT NULL, category string, ts timestamp, data string");
    Table table = validationCatalog.loadTable(tableIdent);

    assertThat(table.spec().isUnpartitioned()).as("Table should start unpartitioned").isTrue();

    sql("ALTER TABLE %s ADD PARTITION FIELD bucket(16, id)", tableName);

    table.refresh();

    PartitionSpec expected =
        PartitionSpec.builderFor(table.schema())
            .withSpecId(1)
            .bucket("id", 16, "id_bucket_16")
            .build();

    assertThat(table.spec()).as("Should have new spec field").isEqualTo(expected);
  }

  @Test
  public void testAddTruncatePartition() {
    createTable("id bigint NOT NULL, category string, ts timestamp, data string");
    Table table = validationCatalog.loadTable(tableIdent);

    assertThat(table.spec().isUnpartitioned()).as("Table should start unpartitioned").isTrue();

    sql("ALTER TABLE %s ADD PARTITION FIELD truncate(data, 4)", tableName);

    table.refresh();

    PartitionSpec expected =
        PartitionSpec.builderFor(table.schema())
            .withSpecId(1)
            .truncate("data", 4, "data_trunc_4")
            .build();

    assertThat(table.spec()).as("Should have new spec field").isEqualTo(expected);
  }

  @Test
  public void testAddYearsPartition() {
    createTable("id bigint NOT NULL, category string, ts timestamp, data string");
    Table table = validationCatalog.loadTable(tableIdent);

    assertThat(table.spec().isUnpartitioned()).as("Table should start unpartitioned").isTrue();

    sql("ALTER TABLE %s ADD PARTITION FIELD years(ts)", tableName);

    table.refresh();

    PartitionSpec expected =
        PartitionSpec.builderFor(table.schema()).withSpecId(1).year("ts").build();

    assertThat(table.spec()).as("Should have new spec field").isEqualTo(expected);
  }

  @Test
  public void testAddMonthsPartition() {
    createTable("id bigint NOT NULL, category string, ts timestamp, data string");
    Table table = validationCatalog.loadTable(tableIdent);

    assertThat(table.spec().isUnpartitioned()).as("Table should start unpartitioned").isTrue();

    sql("ALTER TABLE %s ADD PARTITION FIELD months(ts)", tableName);

    table.refresh();

    PartitionSpec expected =
        PartitionSpec.builderFor(table.schema()).withSpecId(1).month("ts").build();

    assertThat(table.spec()).as("Should have new spec field").isEqualTo(expected);
  }

  @Test
  public void testAddDaysPartition() {
    createTable("id bigint NOT NULL, category string, ts timestamp, data string");
    Table table = validationCatalog.loadTable(tableIdent);

    assertThat(table.spec().isUnpartitioned()).as("Table should start unpartitioned").isTrue();

    sql("ALTER TABLE %s ADD PARTITION FIELD days(ts)", tableName);

    table.refresh();

    PartitionSpec expected =
        PartitionSpec.builderFor(table.schema()).withSpecId(1).day("ts").build();

    assertThat(table.spec()).as("Should have new spec field").isEqualTo(expected);
  }

  @Test
  public void testAddHoursPartition() {
    createTable("id bigint NOT NULL, category string, ts timestamp, data string");
    Table table = validationCatalog.loadTable(tableIdent);

    assertThat(table.spec().isUnpartitioned()).as("Table should start unpartitioned").isTrue();

    sql("ALTER TABLE %s ADD PARTITION FIELD hours(ts)", tableName);

    table.refresh();

    PartitionSpec expected =
        PartitionSpec.builderFor(table.schema()).withSpecId(1).hour("ts").build();

    assertThat(table.spec()).as("Should have new spec field").isEqualTo(expected);
  }

  @Test
  public void testAddYearPartition() {
    createTable("id bigint NOT NULL, category string, ts timestamp, data string");
    Table table = validationCatalog.loadTable(tableIdent);

    assertThat(table.spec().isUnpartitioned()).as("Table should start unpartitioned").isTrue();

    sql("ALTER TABLE %s ADD PARTITION FIELD year(ts)", tableName);

    table.refresh();

    PartitionSpec expected =
        PartitionSpec.builderFor(table.schema()).withSpecId(1).year("ts").build();

    assertThat(table.spec()).as("Should have new spec field").isEqualTo(expected);
  }

  @Test
  public void testAddMonthPartition() {
    createTable("id bigint NOT NULL, category string, ts timestamp, data string");
    Table table = validationCatalog.loadTable(tableIdent);

    assertThat(table.spec().isUnpartitioned()).as("Table should start unpartitioned").isTrue();

    sql("ALTER TABLE %s ADD PARTITION FIELD month(ts)", tableName);

    table.refresh();

    PartitionSpec expected =
        PartitionSpec.builderFor(table.schema()).withSpecId(1).month("ts").build();

    assertThat(table.spec()).as("Should have new spec field").isEqualTo(expected);
  }

  @Test
  public void testAddDayPartition() {
    createTable("id bigint NOT NULL, category string, ts timestamp, data string");
    Table table = validationCatalog.loadTable(tableIdent);

    assertThat(table.spec().isUnpartitioned()).as("Table should start unpartitioned").isTrue();

    sql("ALTER TABLE %s ADD PARTITION FIELD day(ts)", tableName);

    table.refresh();

    PartitionSpec expected =
        PartitionSpec.builderFor(table.schema()).withSpecId(1).day("ts").build();

    assertThat(table.spec()).as("Should have new spec field").isEqualTo(expected);
  }

  @Test
  public void testAddHourPartition() {
    createTable("id bigint NOT NULL, category string, ts timestamp, data string");
    Table table = validationCatalog.loadTable(tableIdent);

    assertThat(table.spec().isUnpartitioned()).as("Table should start unpartitioned").isTrue();

    sql("ALTER TABLE %s ADD PARTITION FIELD hour(ts)", tableName);

    table.refresh();

    PartitionSpec expected =
        PartitionSpec.builderFor(table.schema()).withSpecId(1).hour("ts").build();

    assertThat(table.spec()).as("Should have new spec field").isEqualTo(expected);
  }

  @Test
  public void testAddNamedPartition() {
    createTable("id bigint NOT NULL, category string, ts timestamp, data string");
    Table table = validationCatalog.loadTable(tableIdent);

    assertThat(table.spec().isUnpartitioned()).as("Table should start unpartitioned").isTrue();

    sql("ALTER TABLE %s ADD PARTITION FIELD bucket(16, id) AS shard", tableName);

    table.refresh();

    PartitionSpec expected =
        PartitionSpec.builderFor(table.schema()).withSpecId(1).bucket("id", 16, "shard").build();

    assertThat(table.spec()).as("Should have new spec field").isEqualTo(expected);
  }

  @Test
  public void testDropIdentityPartition() {
    createTable("id bigint NOT NULL, category string, data string", "category");
    Table table = validationCatalog.loadTable(tableIdent);

    assertThat(table.spec().fields()).as("Table should start with 1 partition field").hasSize(1);

    sql("ALTER TABLE %s DROP PARTITION FIELD category", tableName);

    table.refresh();

    if (formatVersion == 1) {
      PartitionSpec expected =
          PartitionSpec.builderFor(table.schema())
              .withSpecId(1)
              .alwaysNull("category", "category")
              .build();
      assertThat(table.spec()).as("Should have new spec field").isEqualTo(expected);
    } else {
      assertThat(table.spec().isUnpartitioned()).as("New spec must be unpartitioned").isTrue();
    }
  }

  @Test
  public void testDropDaysPartition() {
    createTable("id bigint NOT NULL, ts timestamp, data string", "days(ts)");
    Table table = validationCatalog.loadTable(tableIdent);

    assertThat(table.spec().fields()).as("Table should start with 1 partition field").hasSize(1);

    sql("ALTER TABLE %s DROP PARTITION FIELD days(ts)", tableName);

    table.refresh();

    if (formatVersion == 1) {
      PartitionSpec expected =
          PartitionSpec.builderFor(table.schema()).withSpecId(1).alwaysNull("ts", "ts_day").build();
      assertThat(table.spec()).as("Should have new spec field").isEqualTo(expected);
    } else {
      assertThat(table.spec().isUnpartitioned()).as("New spec must be unpartitioned").isTrue();
    }
  }

  @Test
  public void testDropBucketPartition() {
    createTable("id bigint NOT NULL, data string", "bucket(16, id)");
    Table table = validationCatalog.loadTable(tableIdent);

    assertThat(table.spec().fields()).as("Table should start with 1 partition field").hasSize(1);

    sql("ALTER TABLE %s DROP PARTITION FIELD bucket(16, id)", tableName);

    table.refresh();

    if (formatVersion == 1) {
      PartitionSpec expected =
          PartitionSpec.builderFor(table.schema())
              .withSpecId(1)
              .alwaysNull("id", "id_bucket")
              .build();
      assertThat(table.spec()).as("Should have new spec field").isEqualTo(expected);
    } else {
      assertThat(table.spec().isUnpartitioned()).as("New spec must be unpartitioned").isTrue();
    }
  }

  @Test
  public void testDropPartitionByName() {
    createTable("id bigint NOT NULL, category string, ts timestamp, data string");
    Table table = validationCatalog.loadTable(tableIdent);

    assertThat(table.spec().isUnpartitioned()).as("Table should start unpartitioned").isTrue();

    sql("ALTER TABLE %s ADD PARTITION FIELD bucket(16, id) AS shard", tableName);

    table.refresh();

    assertThat(table.spec().fields()).as("Table should have 1 partition field").hasSize(1);

    // Should be recognized as iceberg command even with extra white spaces
    sql("ALTER TABLE %s DROP  PARTITION \n FIELD shard", tableName);

    table.refresh();

    if (formatVersion == 1) {
      PartitionSpec expected =
          PartitionSpec.builderFor(table.schema()).withSpecId(2).alwaysNull("id", "shard").build();
      assertThat(table.spec()).as("Should have new spec field").isEqualTo(expected);
    } else {
      assertThat(table.spec().isUnpartitioned()).as("New spec must be unpartitioned").isTrue();
    }
  }

  @Test
  public void testReplacePartition() {
    createTable("id bigint NOT NULL, category string, ts timestamp, data string");
    Table table = validationCatalog.loadTable(tableIdent);
    assertThat(table.spec().isUnpartitioned()).as("Table should start unpartitioned").isTrue();

    sql("ALTER TABLE %s ADD PARTITION FIELD days(ts)", tableName);
    table.refresh();
    PartitionSpec expected =
        PartitionSpec.builderFor(table.schema()).withSpecId(1).day("ts").build();
    assertThat(table.spec()).as("Should have new spec field").isEqualTo(expected);

    sql("ALTER TABLE %s REPLACE PARTITION FIELD days(ts) WITH hours(ts)", tableName);
    table.refresh();
    if (formatVersion == 1) {
      expected =
          PartitionSpec.builderFor(table.schema())
              .withSpecId(2)
              .alwaysNull("ts", "ts_day")
              .hour("ts")
              .build();
    } else {
      expected =
          TestHelpers.newExpectedSpecBuilder()
              .withSchema(table.schema())
              .withSpecId(2)
              .addField("hour", 3, 1001, "ts_hour")
              .build();
    }
    assertThat(table.spec())
        .as("Should changed from daily to hourly partitioned field")
        .isEqualTo(expected);
  }

  @Test
  public void testReplacePartitionAndRename() {
    createTable("id bigint NOT NULL, category string, ts timestamp, data string");
    Table table = validationCatalog.loadTable(tableIdent);
    assertThat(table.spec().isUnpartitioned()).as("Table should start unpartitioned").isTrue();

    sql("ALTER TABLE %s ADD PARTITION FIELD days(ts)", tableName);
    table.refresh();
    PartitionSpec expected =
        PartitionSpec.builderFor(table.schema()).withSpecId(1).day("ts").build();
    assertThat(table.spec()).as("Should have new spec field").isEqualTo(expected);

    sql("ALTER TABLE %s REPLACE PARTITION FIELD days(ts) WITH hours(ts) AS hour_col", tableName);
    table.refresh();
    if (formatVersion == 1) {
      expected =
          PartitionSpec.builderFor(table.schema())
              .withSpecId(2)
              .alwaysNull("ts", "ts_day")
              .hour("ts", "hour_col")
              .build();
    } else {
      expected =
          TestHelpers.newExpectedSpecBuilder()
              .withSchema(table.schema())
              .withSpecId(2)
              .addField("hour", 3, 1001, "hour_col")
              .build();
    }
    assertThat(table.spec())
        .as("Should changed from daily to hourly partitioned field")
        .isEqualTo(expected);
  }

  @Test
  public void testReplaceNamedPartition() {
    createTable("id bigint NOT NULL, category string, ts timestamp, data string");
    Table table = validationCatalog.loadTable(tableIdent);
    assertThat(table.spec().isUnpartitioned()).as("Table should start unpartitioned").isTrue();

    sql("ALTER TABLE %s ADD PARTITION FIELD days(ts) AS day_col", tableName);
    table.refresh();
    PartitionSpec expected =
        PartitionSpec.builderFor(table.schema()).withSpecId(1).day("ts", "day_col").build();
    assertThat(table.spec()).as("Should have new spec field").isEqualTo(expected);

    sql("ALTER TABLE %s REPLACE PARTITION FIELD day_col WITH hours(ts)", tableName);
    table.refresh();
    if (formatVersion == 1) {
      expected =
          PartitionSpec.builderFor(table.schema())
              .withSpecId(2)
              .alwaysNull("ts", "day_col")
              .hour("ts")
              .build();
    } else {
      expected =
          TestHelpers.newExpectedSpecBuilder()
              .withSchema(table.schema())
              .withSpecId(2)
              .addField("hour", 3, 1001, "ts_hour")
              .build();
    }
    assertThat(table.spec())
        .as("Should changed from daily to hourly partitioned field")
        .isEqualTo(expected);
  }

  @Test
  public void testReplaceNamedPartitionAndRenameDifferently() {
    createTable("id bigint NOT NULL, category string, ts timestamp, data string");
    Table table = validationCatalog.loadTable(tableIdent);
    assertThat(table.spec().isUnpartitioned()).as("Table should start unpartitioned").isTrue();

    sql("ALTER TABLE %s ADD PARTITION FIELD days(ts) AS day_col", tableName);
    table.refresh();
    PartitionSpec expected =
        PartitionSpec.builderFor(table.schema()).withSpecId(1).day("ts", "day_col").build();
    assertThat(table.spec()).as("Should have new spec field").isEqualTo(expected);

    sql("ALTER TABLE %s REPLACE PARTITION FIELD day_col WITH hours(ts) AS hour_col", tableName);
    table.refresh();
    if (formatVersion == 1) {
      expected =
          PartitionSpec.builderFor(table.schema())
              .withSpecId(2)
              .alwaysNull("ts", "day_col")
              .hour("ts", "hour_col")
              .build();
    } else {
      expected =
          TestHelpers.newExpectedSpecBuilder()
              .withSchema(table.schema())
              .withSpecId(2)
              .addField("hour", 3, 1001, "hour_col")
              .build();
    }
    assertThat(table.spec())
        .as("Should changed from daily to hourly partitioned field")
        .isEqualTo(expected);
  }

  @Test
  public void testSparkTableAddDropPartitions() throws Exception {
    createTable("id bigint NOT NULL, ts timestamp, data string");
    assertThat(sparkTable().partitioning()).as("spark table partition should be empty").isEmpty();

    sql("ALTER TABLE %s ADD PARTITION FIELD bucket(16, id) AS shard", tableName);
    assertPartitioningEquals(sparkTable(), 1, "bucket(16, id)");

    sql("ALTER TABLE %s ADD PARTITION FIELD truncate(data, 4)", tableName);
    assertPartitioningEquals(sparkTable(), 2, "truncate(4, data)");

    sql("ALTER TABLE %s ADD PARTITION FIELD years(ts)", tableName);
    assertPartitioningEquals(sparkTable(), 3, "years(ts)");

    sql("ALTER TABLE %s DROP PARTITION FIELD years(ts)", tableName);
    assertPartitioningEquals(sparkTable(), 2, "truncate(4, data)");

    sql("ALTER TABLE %s DROP PARTITION FIELD truncate(4, data)", tableName);
    assertPartitioningEquals(sparkTable(), 1, "bucket(16, id)");

    sql("ALTER TABLE %s DROP PARTITION FIELD shard", tableName);
    sql("DESCRIBE %s", tableName);
    assertThat(sparkTable().partitioning()).as("spark table partition should be empty").isEmpty();
  }

  @Test
  public void testDropColumnOfOldPartitionFieldV1() {
    // default table created in v1 format
    sql(
        "CREATE TABLE %s (id bigint NOT NULL, ts timestamp, day_of_ts date) USING iceberg PARTITIONED BY (day_of_ts) TBLPROPERTIES('format-version' = '1')",
        tableName);

    sql("ALTER TABLE %s REPLACE PARTITION FIELD day_of_ts WITH days(ts)", tableName);

    sql("ALTER TABLE %s DROP COLUMN day_of_ts", tableName);
  }

  @Test
  public void testDropColumnOfOldPartitionFieldV2() {
    sql(
        "CREATE TABLE %s (id bigint NOT NULL, ts timestamp, day_of_ts date) USING iceberg PARTITIONED BY (day_of_ts) TBLPROPERTIES('format-version' = '2')",
        tableName);

    sql("ALTER TABLE %s REPLACE PARTITION FIELD day_of_ts WITH days(ts)", tableName);

    sql("ALTER TABLE %s DROP COLUMN day_of_ts", tableName);
  }

  private void assertPartitioningEquals(SparkTable table, int len, String transform) {
    assertThat(table.partitioning()).as("spark table partition should be " + len).hasSize(len);
    assertThat(table.partitioning()[len - 1])
        .asString()
        .as("latest spark table partition transform should match")
        .isEqualTo(transform);
  }

  private SparkTable sparkTable() throws Exception {
    validationCatalog.loadTable(tableIdent).refresh();
    CatalogManager catalogManager = spark.sessionState().catalogManager();
    TableCatalog catalog = (TableCatalog) catalogManager.catalog(catalogName);
    Identifier identifier = Identifier.of(tableIdent.namespace().levels(), tableIdent.name());
    return (SparkTable) catalog.loadTable(identifier);
  }

  private void createTable(String schema) {
    createTable(schema, null);
  }

  private void createTable(String schema, String spec) {
    if (spec == null) {
      sql(
          "CREATE TABLE %s (%s) USING iceberg TBLPROPERTIES ('%s' '%d')",
          tableName, schema, TableProperties.FORMAT_VERSION, formatVersion);
    } else {
      sql(
          "CREATE TABLE %s (%s) USING iceberg PARTITIONED BY (%s) TBLPROPERTIES ('%s' '%d')",
          tableName, schema, spec, TableProperties.FORMAT_VERSION, formatVersion);
    }
  }

  private void runCreateAndDropPartitionField(
      String column, String partitionType, List<Object[]> expected, String predicate) {
    sql("DROP TABLE IF EXISTS %s", tableName);
    sql(
        "CREATE TABLE %s (col_int INTEGER, col_ts TIMESTAMP_NTZ, col_long BIGINT) USING ICEBERG TBLPROPERTIES ('format-version' = %d)",
        tableName, formatVersion);
    sql("INSERT INTO %s VALUES (1000, CAST('2024-03-01 19:25:00' as TIMESTAMP), 2100)", tableName);
    sql("ALTER TABLE %s ADD PARTITION FIELD %s AS col2_partition", tableName, partitionType);
    sql("INSERT INTO %s VALUES (2000, CAST('2024-04-01 19:25:00' as TIMESTAMP), 2200)", tableName);
    sql("ALTER TABLE %s DROP PARTITION FIELD col2_partition", tableName);
    sql("INSERT INTO %s VALUES (3000, CAST('2024-05-01 19:25:00' as TIMESTAMP), 2300)", tableName);
    sql("ALTER TABLE %s DROP COLUMN %s", tableName, column);

    assertThat(sql("SELECT * FROM %s WHERE %s ORDER BY col_int", tableName, predicate))
        .containsExactlyElementsOf(expected);
  }

  @Test
  public void testDropPartitionAndSourceColumnLong() {
    String predicateTs = "col_long >= 2200";
    List<Object[]> expectedTs =
        Lists.newArrayList(new Object[] {2000, 2200L}, new Object[] {3000, 2300L});
    runCreateAndDropPartitionField("col_ts", "col_ts", expectedTs, predicateTs);
    runCreateAndDropPartitionField("col_ts", "year(col_ts)", expectedTs, predicateTs);
    runCreateAndDropPartitionField("col_ts", "month(col_ts)", expectedTs, predicateTs);
    runCreateAndDropPartitionField("col_ts", "day(col_ts)", expectedTs, predicateTs);
  }

  @Test
  public void testDropPartitionAndSourceColumnTimestamp() {
    String predicate = "col_ts >= '2024-04-01 19:25:00'";
    List<Object[]> expected =
        Lists.newArrayList(
            new Object[] {2000, LocalDateTime.ofEpochSecond(1711999500, 0, ZoneOffset.UTC)},
            new Object[] {3000, LocalDateTime.ofEpochSecond(1714591500, 0, ZoneOffset.UTC)});
    runCreateAndDropPartitionField("col_long", "col_long", expected, predicate);
    runCreateAndDropPartitionField("col_long", "truncate(2, col_long)", expected, predicate);
    runCreateAndDropPartitionField("col_long", "bucket(16, col_long)", expected, predicate);
  }

  @Test
  public void deleteAfterDroppingPartitionAndSourceColumn() {
    sql("DROP TABLE IF EXISTS %s", tableName);
    sql(
        "CREATE TABLE %s (id INTEGER, data STRING) USING ICEBERG TBLPROPERTIES ('format-version' = %d)",
        tableName, formatVersion);
    sql("INSERT INTO %s VALUES (1, 'data1')", tableName);
    sql("ALTER TABLE %s ADD PARTITION FIELD data", tableName);
    sql("INSERT INTO %s VALUES (2, 'data2')", tableName);
    sql("ALTER TABLE %s DROP PARTITION FIELD data", tableName);
    sql("INSERT INTO %s VALUES (3, 'data3')", tableName);
    sql("ALTER TABLE %s DROP COLUMN data", tableName);

    assertThat(sql("SELECT * FROM %s WHERE id >= 1 ORDER BY id", tableName))
        .containsExactly(row(1), row(2), row(3));

    sql("DELETE FROM %s WHERE id >= 1", tableName);
    assertThat(sql("SELECT * FROM %s WHERE id >= 1", tableName)).isEmpty();
  }

  @Test
  public void testReaddColumnAfterIdentityPartitionDrop() {
    createTable("id bigint NOT NULL, category string, data string", "category");

    sql("ALTER TABLE %s DROP PARTITION FIELD category", tableName);
    sql("ALTER TABLE %s DROP COLUMN category", tableName);
    sql("ALTER TABLE %s ADD COLUMN category string", tableName);

    sql("INSERT INTO %s (id, category, data) VALUES (1, 'books', 'a')", tableName);
    assertThat(sql("SELECT id, category, data FROM %s ORDER BY id", tableName))
        .containsExactly(row(1L, "books", "a"));
  }

  @Test
  public void testAddPartitionFieldWithNameDifferingOnlyInCase() {
    sql("CREATE TABLE %s (id INT, v STRING) USING iceberg", tableName);
    sql("ALTER TABLE %s ADD PARTITION FIELD id AS K", tableName);

    assertThatThrownBy(() -> sql("ALTER TABLE %s ADD PARTITION FIELD v AS k", tableName))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("differs only in case");
  }

  @Test
  public void testAddPartitionFieldWithImplicitNameDifferingOnlyInCase() {
    sql("CREATE TABLE %s (id INT, v STRING) USING iceberg", tableName);
    sql("ALTER TABLE %s ADD PARTITION FIELD id AS V", tableName);

    assertThatThrownBy(() -> sql("ALTER TABLE %s ADD PARTITION FIELD v", tableName))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("differs only in case");
  }
}
