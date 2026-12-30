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
package org.apache.iceberg.spark.source;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.math.BigDecimal;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;
import org.apache.iceberg.Table;
import org.apache.iceberg.expressions.Literal;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableList;
import org.apache.iceberg.spark.Spark3Util;
import org.apache.iceberg.spark.SparkTableProperties;
import org.apache.iceberg.spark.TestBaseWithCatalog;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.apache.spark.sql.AnalysisException;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.catalyst.analysis.NoSuchTableException;
import org.apache.spark.sql.catalyst.parser.ParseException;
import org.apache.spark.sql.internal.SQLConf;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

public class TestDataFrameWriterV2 extends TestBaseWithCatalog {
  @BeforeEach
  public void createTable() {
    sql("CREATE TABLE %s (id bigint, data string) USING iceberg", tableName);
  }

  @AfterEach
  public void removeTables() {
    sql("DROP TABLE IF EXISTS %s", tableName);
  }

  @Test
  public void testMergeSchemaFailsWithoutWriterOption() throws Exception {
    sql(
        "ALTER TABLE %s SET TBLPROPERTIES ('%s'='true')",
        tableName, SparkTableProperties.WRITE_ACCEPT_ANY_SCHEMA);

    Dataset<Row> twoColDF =
        jsonToDF(
            "id bigint, data string",
            "{ \"id\": 1, \"data\": \"a\" }",
            "{ \"id\": 2, \"data\": \"b\" }");

    twoColDF.writeTo(tableName).append();

    assertEquals(
        "Should have initial 2-column rows",
        ImmutableList.of(row(1L, "a"), row(2L, "b")),
        sql("select * from %s order by id", tableName));

    Dataset<Row> threeColDF =
        jsonToDF(
            "id bigint, data string, new_col float",
            "{ \"id\": 3, \"data\": \"c\", \"new_col\": 12.06 }",
            "{ \"id\": 4, \"data\": \"d\", \"new_col\": 14.41 }");

    // this has a different error message than the case without accept-any-schema because it uses
    // Iceberg checks
    assertThatThrownBy(() -> threeColDF.writeTo(tableName).append())
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Field new_col not found in source schema");
  }

  @Test
  public void testMergeSchemaWithoutAcceptAnySchema() throws Exception {
    Dataset<Row> twoColDF =
        jsonToDF(
            "id bigint, data string",
            "{ \"id\": 1, \"data\": \"a\" }",
            "{ \"id\": 2, \"data\": \"b\" }");

    twoColDF.writeTo(tableName).append();

    assertEquals(
        "Should have initial 2-column rows",
        ImmutableList.of(row(1L, "a"), row(2L, "b")),
        sql("select * from %s order by id", tableName));

    Dataset<Row> threeColDF =
        jsonToDF(
            "id bigint, data string, new_col float",
            "{ \"id\": 3, \"data\": \"c\", \"new_col\": 12.06 }",
            "{ \"id\": 4, \"data\": \"d\", \"new_col\": 14.41 }");

    assertThatThrownBy(() -> threeColDF.writeTo(tableName).option("merge-schema", "true").append())
        .isInstanceOf(AnalysisException.class)
        .hasMessageContaining(
            "Cannot write to `testhadoop`.`default`.`table`, the reason is too many data columns");
  }

  @Test
  public void testMergeSchemaSparkProperty() throws Exception {
    sql(
        "ALTER TABLE %s SET TBLPROPERTIES ('%s'='true')",
        tableName, SparkTableProperties.WRITE_ACCEPT_ANY_SCHEMA);

    Dataset<Row> twoColDF =
        jsonToDF(
            "id bigint, data string",
            "{ \"id\": 1, \"data\": \"a\" }",
            "{ \"id\": 2, \"data\": \"b\" }");

    twoColDF.writeTo(tableName).append();

    assertEquals(
        "Should have initial 2-column rows",
        ImmutableList.of(row(1L, "a"), row(2L, "b")),
        sql("select * from %s order by id", tableName));

    Dataset<Row> threeColDF =
        jsonToDF(
            "id bigint, data string, new_col float",
            "{ \"id\": 3, \"data\": \"c\", \"new_col\": 12.06 }",
            "{ \"id\": 4, \"data\": \"d\", \"new_col\": 14.41 }");

    threeColDF.writeTo(tableName).option("mergeSchema", "true").append();

    assertEquals(
        "Should have 3-column rows",
        ImmutableList.of(
            row(1L, "a", null), row(2L, "b", null), row(3L, "c", 12.06F), row(4L, "d", 14.41F)),
        sql("select * from %s order by id", tableName));
  }

  @Test
  public void testMergeSchemaIcebergProperty() throws Exception {
    sql(
        "ALTER TABLE %s SET TBLPROPERTIES ('%s'='true')",
        tableName, SparkTableProperties.WRITE_ACCEPT_ANY_SCHEMA);

    Dataset<Row> twoColDF =
        jsonToDF(
            "id bigint, data string",
            "{ \"id\": 1, \"data\": \"a\" }",
            "{ \"id\": 2, \"data\": \"b\" }");

    twoColDF.writeTo(tableName).append();

    assertEquals(
        "Should have initial 2-column rows",
        ImmutableList.of(row(1L, "a"), row(2L, "b")),
        sql("select * from %s order by id", tableName));

    Dataset<Row> threeColDF =
        jsonToDF(
            "id bigint, data string, new_col float",
            "{ \"id\": 3, \"data\": \"c\", \"new_col\": 12.06 }",
            "{ \"id\": 4, \"data\": \"d\", \"new_col\": 14.41 }");

    threeColDF.writeTo(tableName).option("merge-schema", "true").append();

    assertEquals(
        "Should have 3-column rows",
        ImmutableList.of(
            row(1L, "a", null), row(2L, "b", null), row(3L, "c", 12.06F), row(4L, "d", 14.41F)),
        sql("select * from %s order by id", tableName));
  }

  @Test
  public void testWriteWithCaseSensitiveOption() throws NoSuchTableException, ParseException {
    SparkSession sparkSession = spark.cloneSession();
    sparkSession
        .sql(
            String.format(
                "ALTER TABLE %s SET TBLPROPERTIES ('%s'='true')",
                tableName, SparkTableProperties.WRITE_ACCEPT_ANY_SCHEMA))
        .collect();

    String schema = "ID bigint, DaTa string";
    ImmutableList<String> records =
        ImmutableList.of("{ \"id\": 1, \"data\": \"a\" }", "{ \"id\": 2, \"data\": \"b\" }");

    // disable spark.sql.caseSensitive
    sparkSession.sql(String.format("SET %s=false", SQLConf.CASE_SENSITIVE().key()));
    Dataset<String> jsonDF =
        sparkSession.createDataset(ImmutableList.copyOf(records), Encoders.STRING());
    Dataset<Row> ds = sparkSession.read().schema(schema).json(jsonDF);
    // write should succeed
    ds.writeTo(tableName).option("merge-schema", "true").option("check-ordering", "false").append();
    List<Types.NestedField> fields =
        Spark3Util.loadIcebergTable(sparkSession, tableName).schema().asStruct().fields();
    // Additional columns should not be created
    assertThat(fields).hasSize(2);

    // enable spark.sql.caseSensitive
    sparkSession.sql(String.format("SET %s=true", SQLConf.CASE_SENSITIVE().key()));
    ds.writeTo(tableName).option("merge-schema", "true").option("check-ordering", "false").append();
    fields = Spark3Util.loadIcebergTable(sparkSession, tableName).schema().asStruct().fields();
    assertThat(fields).hasSize(4);
  }

  @Test
  public void testMergeSchemaSparkConfiguration() throws Exception {
    sql(
        "ALTER TABLE %s SET TBLPROPERTIES ('%s'='true')",
        tableName, SparkTableProperties.WRITE_ACCEPT_ANY_SCHEMA);
    Dataset<Row> twoColDF =
        jsonToDF(
            "id bigint, data string",
            "{ \"id\": 1, \"data\": \"a\" }",
            "{ \"id\": 2, \"data\": \"b\" }");

    twoColDF.writeTo(tableName).append();

    assertEquals(
        "Should have initial 2-column rows",
        ImmutableList.of(row(1L, "a"), row(2L, "b")),
        sql("select * from %s order by id", tableName));
    spark.conf().set("spark.sql.iceberg.merge-schema", "true");
    Dataset<Row> threeColDF =
        jsonToDF(
            "id bigint, data string, salary float",
            "{ \"id\": 3, \"data\": \"c\", \"salary\": 120000.34 }",
            "{ \"id\": 4, \"data\": \"d\", \"salary\": 140000.56 }");

    threeColDF.writeTo(tableName).append();
    assertEquals(
        "Should have 3-column rows",
        ImmutableList.of(
            row(1L, "a", null),
            row(2L, "b", null),
            row(3L, "c", 120000.34F),
            row(4L, "d", 140000.56F)),
        sql("select * from %s order by id", tableName));
  }

  @Test
  public void testMergeSchemaIgnoreCastingLongToInt() throws Exception {
    sql(
        "ALTER TABLE %s SET TBLPROPERTIES ('%s'='true')",
        tableName, SparkTableProperties.WRITE_ACCEPT_ANY_SCHEMA);

    Dataset<Row> bigintDF =
        jsonToDF(
            "id bigint, data string",
            "{ \"id\": 1, \"data\": \"a\" }",
            "{ \"id\": 2, \"data\": \"b\" }");

    bigintDF.writeTo(tableName).append();

    assertEquals(
        "Should have initial rows with long column",
        ImmutableList.of(row(1L, "a"), row(2L, "b")),
        sql("select * from %s order by id", tableName));

    Dataset<Row> intDF =
        jsonToDF(
            "id int, data string",
            "{ \"id\": 3, \"data\": \"c\" }",
            "{ \"id\": 4, \"data\": \"d\" }");

    // merge-schema=true on writes allows table schema updates when incoming data has schema changes
    assertThatCode(() -> intDF.writeTo(tableName).option("merge-schema", "true").append())
        .doesNotThrowAnyException();

    assertEquals(
        "Should include new rows with unchanged long column type",
        ImmutableList.of(row(1L, "a"), row(2L, "b"), row(3L, "c"), row(4L, "d")),
        sql("select * from %s order by id", tableName));

    // verify the column type did not change
    Types.NestedField idField =
        Spark3Util.loadIcebergTable(spark, tableName).schema().findField("id");
    assertThat(idField.type().typeId()).isEqualTo(Type.TypeID.LONG);
  }

  @Test
  public void testMergeSchemaIgnoreCastingDoubleToFloat() throws Exception {
    removeTables();
    sql("CREATE TABLE %s (id double, data string) USING iceberg", tableName);
    sql(
        "ALTER TABLE %s SET TBLPROPERTIES ('%s'='true')",
        tableName, SparkTableProperties.WRITE_ACCEPT_ANY_SCHEMA);

    Dataset<Row> doubleDF =
        jsonToDF(
            "id double, data string",
            "{ \"id\": 1.0, \"data\": \"a\" }",
            "{ \"id\": 2.0, \"data\": \"b\" }");

    doubleDF.writeTo(tableName).append();

    assertEquals(
        "Should have initial rows with double column",
        ImmutableList.of(row(1.0, "a"), row(2.0, "b")),
        sql("select * from %s order by id", tableName));

    Dataset<Row> floatDF =
        jsonToDF(
            "id float, data string",
            "{ \"id\": 3.0, \"data\": \"c\" }",
            "{ \"id\": 4.0, \"data\": \"d\" }");

    // merge-schema=true on writes allows table schema updates when incoming data has schema changes
    assertThatCode(() -> floatDF.writeTo(tableName).option("merge-schema", "true").append())
        .doesNotThrowAnyException();

    assertEquals(
        "Should include new rows with unchanged double column type",
        ImmutableList.of(row(1.0, "a"), row(2.0, "b"), row(3.0, "c"), row(4.0, "d")),
        sql("select * from %s order by id", tableName));

    // verify the column type did not change
    Types.NestedField idField =
        Spark3Util.loadIcebergTable(spark, tableName).schema().findField("id");
    assertThat(idField.type().typeId()).isEqualTo(Type.TypeID.DOUBLE);
  }

  @Test
  public void testMergeSchemaIgnoreCastingDecimalToDecimalWithNarrowerPrecision() throws Exception {
    removeTables();
    sql("CREATE TABLE %s (id decimal(6,2), data string) USING iceberg", tableName);
    sql(
        "ALTER TABLE %s SET TBLPROPERTIES ('%s'='true')",
        tableName, SparkTableProperties.WRITE_ACCEPT_ANY_SCHEMA);

    Dataset<Row> decimalPrecision6DF =
        jsonToDF(
            "id decimal(6,2), data string",
            "{ \"id\": 1.0, \"data\": \"a\" }",
            "{ \"id\": 2.0, \"data\": \"b\" }");

    decimalPrecision6DF.writeTo(tableName).append();

    assertEquals(
        "Should have initial rows with decimal column with precision 6",
        ImmutableList.of(row(new BigDecimal("1.00"), "a"), row(new BigDecimal("2.00"), "b")),
        sql("select * from %s order by id", tableName));

    Dataset<Row> decimalPrecision4DF =
        jsonToDF(
            "id decimal(4,2), data string",
            "{ \"id\": 3.0, \"data\": \"c\" }",
            "{ \"id\": 4.0, \"data\": \"d\" }");

    // merge-schema=true on writes allows table schema updates when incoming data has schema changes
    assertThatCode(
            () -> decimalPrecision4DF.writeTo(tableName).option("merge-schema", "true").append())
        .doesNotThrowAnyException();

    assertEquals(
        "Should include new rows with unchanged decimal precision",
        ImmutableList.of(
            row(new BigDecimal("1.00"), "a"),
            row(new BigDecimal("2.00"), "b"),
            row(new BigDecimal("3.00"), "c"),
            row(new BigDecimal("4.00"), "d")),
        sql("select * from %s order by id", tableName));

    // verify the decimal column precision did not change
    Type idFieldType =
        Spark3Util.loadIcebergTable(spark, tableName).schema().findField("id").type();
    assertThat(idFieldType.typeId()).isEqualTo(Type.TypeID.DECIMAL);
    Types.DecimalType decimalType = (Types.DecimalType) idFieldType;
    assertThat(decimalType.precision()).isEqualTo(6);
  }

  @Test
  public void testMergeSchemaWritesCurrentWriteDefaultForOmittedColumns() throws Exception {
    removeTables();
    sql(
        "CREATE TABLE %s (item INT, region INT) USING iceberg PARTITIONED BY (region) "
            + "TBLPROPERTIES ('format-version'='3', 'write.format.default'='parquet', '%s'='true')",
        tableName, SparkTableProperties.WRITE_ACCEPT_ANY_SCHEMA);

    spark
        .sql("SELECT 1 AS item, 1 AS region")
        .writeTo(tableName)
        .option("mergeSchema", "true")
        .append();

    Table table = Spark3Util.loadIcebergTable(spark, tableName);
    table.updateSchema().addColumn("label", Types.StringType.get(), Literal.of("seed")).commit();
    table.updateSchema().updateColumnDefault("label", Literal.of("current")).commit();
    spark.catalog().refreshTable(tableName);

    Set<String> beforeFiles =
        sql("SELECT file_path FROM %s.data_files", tableName).stream()
            .map(row -> (String) row[0])
            .collect(Collectors.toSet());

    spark
        .sql("SELECT 2 AS item, 2 AS region")
        .writeTo(tableName)
        .option("mergeSchema", "true")
        .append();

    Set<String> afterFiles =
        sql("SELECT file_path FROM %s.data_files", tableName).stream()
            .map(row -> (String) row[0])
            .collect(Collectors.toSet());
    afterFiles.removeAll(beforeFiles);
    assertThat(afterFiles).hasSize(1);
    String newFilePath = afterFiles.iterator().next();
    assertThat(spark.read().parquet(newFilePath).columns())
        .containsExactly("item", "region", "label");

    spark
        .sql("SELECT 3 AS item, 1 AS region, CAST(NULL AS STRING) AS label")
        .writeTo(tableName)
        .option("mergeSchema", "true")
        .append();
    spark
        .sql("SELECT 4 AS item, 2 AS region, 'given' AS label, 'added' AS note")
        .writeTo(tableName)
        .option("mergeSchema", "true")
        .append();

    assertEquals(
        "Should materialize write default for omitted columns while preserving initial default, explicit null, and supplied values",
        ImmutableList.of(
            row(1, 1, "seed", null),
            row(2, 2, "current", null),
            row(3, 1, null, null),
            row(4, 2, "given", "added")),
        sql("SELECT * FROM %s ORDER BY item", tableName));
  }

  @Test
  public void testMergeSchemaWritesDefaultsForVariousTypesAndUnpartitioned() throws Exception {
    removeTables();
    sql(
        "CREATE TABLE %s (id INT) USING iceberg "
            + "TBLPROPERTIES ('format-version'='3', 'write.format.default'='parquet', '%s'='true')",
        tableName, SparkTableProperties.WRITE_ACCEPT_ANY_SCHEMA);

    spark.sql("SELECT 1 AS id").writeTo(tableName).option("mergeSchema", "true").append();

    Table table = Spark3Util.loadIcebergTable(spark, tableName);
    table
        .updateSchema()
        .addColumn("int_col", Types.IntegerType.get(), Literal.of(10))
        .addColumn("long_col", Types.LongType.get(), Literal.of(100L))
        .addColumn("bool_col", Types.BooleanType.get(), Literal.of(false))
        .addColumn("double_col", Types.DoubleType.get(), Literal.of(1.5d))
        .addColumn("dec_col", Types.DecimalType.of(10, 2), Literal.of(new BigDecimal("12.34")))
        .addColumn(
            "date_col", Types.DateType.get(), Literal.of("2024-01-01").to(Types.DateType.get()))
        .addColumn("no_default_col", Types.IntegerType.get())
        .commit();

    table
        .updateSchema()
        .updateColumnDefault("int_col", Literal.of(20))
        .updateColumnDefault("long_col", Literal.of(200L))
        .updateColumnDefault("bool_col", Literal.of(true))
        .updateColumnDefault("double_col", Literal.of(2.5d))
        .updateColumnDefault("dec_col", Literal.of(new BigDecimal("56.78")))
        .updateColumnDefault("date_col", Literal.of("2025-06-15").to(Types.DateType.get()))
        .commit();
    spark.catalog().refreshTable(tableName);

    Set<String> beforeFiles =
        sql("SELECT file_path FROM %s.data_files", tableName).stream()
            .map(row -> (String) row[0])
            .collect(Collectors.toSet());

    spark.sql("SELECT 2 AS id").writeTo(tableName).option("mergeSchema", "true").append();

    Set<String> afterFiles =
        sql("SELECT file_path FROM %s.data_files", tableName).stream()
            .map(row -> (String) row[0])
            .collect(Collectors.toSet());
    afterFiles.removeAll(beforeFiles);
    assertThat(afterFiles).hasSize(1);
    assertThat(spark.read().parquet(afterFiles.iterator().next()).columns())
        .containsExactly(
            "id",
            "int_col",
            "long_col",
            "bool_col",
            "double_col",
            "dec_col",
            "date_col",
            "no_default_col");

    assertEquals(
        "Should preserve initial defaults for row 1 and write current defaults for row 2",
        ImmutableList.of(
            row(
                1,
                10,
                100L,
                false,
                1.5d,
                new BigDecimal("12.34"),
                java.sql.Date.valueOf("2024-01-01"),
                null),
            row(
                2,
                20,
                200L,
                true,
                2.5d,
                new BigDecimal("56.78"),
                java.sql.Date.valueOf("2025-06-15"),
                null)),
        sql("SELECT * FROM %s ORDER BY id", tableName));
  }

  @Test
  public void testMergeSchemaWritesDefaultsForNestedStructFields() throws Exception {
    removeTables();
    sql(
        "CREATE TABLE %s (id INT, point STRUCT<x: INT>) USING iceberg "
            + "TBLPROPERTIES ('format-version'='3', 'write.format.default'='parquet', '%s'='true')",
        tableName, SparkTableProperties.WRITE_ACCEPT_ANY_SCHEMA);

    spark
        .sql("SELECT 1 AS id, named_struct('x', 1) AS point")
        .writeTo(tableName)
        .option("mergeSchema", "true")
        .append();

    Table table = Spark3Util.loadIcebergTable(spark, tableName);
    table.updateSchema().addColumn("point", "y", Types.IntegerType.get(), Literal.of(10)).commit();
    table.updateSchema().updateColumnDefault("point.y", Literal.of(20)).commit();
    spark.catalog().refreshTable(tableName);

    spark
        .sql(
            "SELECT 2 AS id, named_struct('x', 2) AS point "
                + "UNION ALL "
                + "SELECT 3 AS id, CAST(NULL AS STRUCT<x: INT>) AS point")
        .writeTo(tableName)
        .option("mergeSchema", "true")
        .append();

    assertEquals(
        "Should materialize nested struct write default while keeping null parent struct null",
        ImmutableList.of(row(1, row(1, 10)), row(2, row(2, 20)), row(3, null)),
        sql("SELECT * FROM %s ORDER BY id", tableName));
  }

  @Test
  public void testMergeSchemaWithRequiredColumnDefaultAndFanoutWriter() throws Exception {
    removeTables();
    sql(
        "CREATE TABLE %s (id INT, region INT) USING iceberg PARTITIONED BY (region) "
            + "TBLPROPERTIES ('format-version'='3', 'write.format.default'='parquet', '%s'='true')",
        tableName, SparkTableProperties.WRITE_ACCEPT_ANY_SCHEMA);

    spark
        .sql("SELECT 1 AS id, 1 AS region")
        .writeTo(tableName)
        .option("mergeSchema", "true")
        .append();

    Table table = Spark3Util.loadIcebergTable(spark, tableName);
    table
        .updateSchema()
        .addRequiredColumn("status", Types.StringType.get(), Literal.of("init"))
        .commit();
    table.updateSchema().updateColumnDefault("status", Literal.of("active")).commit();
    spark.catalog().refreshTable(tableName);

    spark
        .sql("SELECT 2 AS id, 2 AS region UNION ALL SELECT 3 AS id, 1 AS region")
        .writeTo(tableName)
        .option("mergeSchema", "true")
        .option("fanout-enabled", "true")
        .append();

    assertEquals(
        "Should materialize required column write default with fanout writer",
        ImmutableList.of(row(1, 1, "init"), row(2, 2, "active"), row(3, 1, "active")),
        sql("SELECT * FROM %s ORDER BY id", tableName));
  }

  @Test
  public void testAcceptAnySchemaRejectsMissingRequiredColumnWithoutDefault() throws Exception {
    removeTables();
    sql(
        "CREATE TABLE %s (id INT NOT NULL, req_col STRING NOT NULL) USING iceberg "
            + "TBLPROPERTIES ('format-version'='3', '%s'='true')",
        tableName, SparkTableProperties.WRITE_ACCEPT_ANY_SCHEMA);

    assertThatThrownBy(
            () ->
                spark
                    .sql("SELECT 1 AS id")
                    .writeTo(tableName)
                    .option("mergeSchema", "true")
                    .append())
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("req_col is required, but is missing");
  }

  @Test
  public void testMergeSchemaWritesDefaultsWithOutOfOrderColumns() throws Exception {
    removeTables();
    sql(
        "CREATE TABLE %s (a INT, c INT) USING iceberg "
            + "TBLPROPERTIES ('format-version'='3', 'write.format.default'='parquet', '%s'='true')",
        tableName, SparkTableProperties.WRITE_ACCEPT_ANY_SCHEMA);

    spark.sql("SELECT 1 AS a, 10 AS c").writeTo(tableName).option("mergeSchema", "true").append();

    Table table = Spark3Util.loadIcebergTable(spark, tableName);
    table.updateSchema().addColumn("b", Types.StringType.get(), Literal.of("old")).commit();
    table.updateSchema().updateColumnDefault("b", Literal.of("new")).commit();
    spark.catalog().refreshTable(tableName);

    // check-ordering=true should still reject out-of-order supplied columns
    assertThatThrownBy(
            () ->
                spark
                    .sql("SELECT 20 AS c, 2 AS a")
                    .writeTo(tableName)
                    .option("mergeSchema", "true")
                    .option("check-ordering", "true")
                    .append())
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("is out of order");

    // check-ordering=false should succeed and materialize write default for omitted column
    spark
        .sql("SELECT 20 AS c, 2 AS a")
        .writeTo(tableName)
        .option("mergeSchema", "true")
        .option("check-ordering", "false")
        .append();

    assertEquals(
        "Should materialize write default when supplied columns are out of order with check-ordering=false",
        ImmutableList.of(row(1, 10, "old"), row(2, 20, "new")),
        sql("SELECT * FROM %s ORDER BY a", tableName));
  }
}
