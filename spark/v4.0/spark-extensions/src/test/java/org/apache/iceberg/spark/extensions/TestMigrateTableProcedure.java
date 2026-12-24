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

import java.io.File;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import org.apache.commons.io.FileUtils;
import org.apache.iceberg.Table;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableList;
import org.apache.spark.sql.AnalysisException;
import org.apache.spark.sql.catalyst.catalog.CatalogTable;
import org.apache.spark.sql.catalyst.catalog.SessionCatalog;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

public class TestMigrateTableProcedure extends ExtensionsTestBase {
  @AfterEach
  public void removeTables() {
    sql("DROP TABLE IF EXISTS %s", tableName);
    sql("DROP TABLE IF EXISTS %s_BACKUP_", tableName);
  }

  @Test
  void migrateInPlace() {
    assumeThat(catalogName).isEqualTo("spark_catalog");
    sql(
        "CREATE TABLE %s (id bigint, data string) USING parquet PARTITIONED BY (data) LOCATION '%s'",
        tableName, temp);
    sql("INSERT INTO %s VALUES (1, 'a'), (2, 'b')", tableName);
    List<Path> files =
        Arrays.stream(spark.table(tableName).inputFiles()).map(URI::create).map(Path::of).toList();

    Object count =
        scalarSql(
            "CALL %s.system.migrate('%s', in_place => true, parallelism => 2)",
            catalogName, tableName);

    assertThat(count).isEqualTo((long) files.size());
    assertThat(spark.catalog().tableExists(tableName + "_BACKUP_")).isFalse();
    assertThat(sql("SELECT file_path FROM %s.files", tableName))
        .extracting(row -> Path.of(URI.create((String) row[0])))
        .containsExactlyInAnyOrderElementsOf(files);
    sql("INSERT INTO %s VALUES (3, 'c')", tableName);
    assertEquals(
        "Original and new rows should be readable through Iceberg",
        ImmutableList.of(row(1L, "a"), row(2L, "b"), row(3L, "c")),
        sql("SELECT id, data FROM %s ORDER BY id", tableName));
  }

  @Test
  void migrateHiveTableInPlace() throws Exception {
    assumeThat(catalogName).isEqualTo("spark_catalog");
    sql(
        "CREATE EXTERNAL TABLE %s (id bigint) STORED AS PARQUET LOCATION '%s' TBLPROPERTIES ('team' = 'analytics')",
        tableName, temp);
    sql("INSERT INTO %s VALUES (1)", tableName);
    String owner = metastore.getTable(tableIdent).getOwner();

    sql("CALL %s.system.migrate('%s', in_place => true)", catalogName, tableName);

    assertThat(metastore.getTable(tableIdent).getOwner()).isEqualTo(owner);
    assertThat(validationCatalog.loadTable(tableIdent).properties())
        .containsEntry("team", "analytics");
    assertThat(scalarSql("SELECT id FROM %s", tableName)).isEqualTo(1L);
  }

  @Test
  void restoreHiveTableBeforeFirstIcebergWrite() throws Exception {
    assumeThat(catalogName).isEqualTo("spark_catalog");
    sql("CREATE TABLE %s (id bigint) USING parquet LOCATION '%s'", tableName, temp);
    sql("INSERT INTO %s VALUES (1)", tableName);
    SessionCatalog session = spark.sessionState().catalog();
    CatalogTable original =
        session.getTableMetadata(spark.sessionState().sqlParser().parseTableIdentifier(tableName));

    sql("CALL %s.system.migrate('%s', in_place => true)", catalogName, tableName);
    assertThat(validationCatalog.tableExists(tableIdent)).isTrue();
    session.alterTable(original);
    session.refreshTable(original.identifier());
    try {
      assertThat(validationCatalog.tableExists(tableIdent)).isFalse();
      assertThat(scalarSql("SELECT id FROM %s", tableName)).isEqualTo(1L);
    } finally {
      session.invalidateCachedTable(original.identifier());
    }
  }

  @Test
  void failedInPlaceImportKeepsSourceReadable() throws IOException {
    createPartitionedTableWithMissingFiles();

    assertThatThrownBy(
            () -> sql("CALL %s.system.migrate('%s', in_place => true)", catalogName, tableName))
        .hasRootCauseInstanceOf(FileNotFoundException.class);
    assertThat(validationCatalog.tableExists(tableIdent)).isFalse();
    assertThat(scalarSql("SELECT data FROM %s WHERE id = 2", tableName)).isEqualTo("b");
  }

  @Test
  void migrateEmptyTableInPlace() {
    assumeThat(catalogName).isEqualTo("spark_catalog");
    sql("CREATE TABLE %s (id bigint) USING parquet LOCATION '%s'", tableName, temp);

    assertThat(scalarSql("CALL %s.system.migrate('%s', in_place => true)", catalogName, tableName))
        .isEqualTo(0L);
    assertThat(validationCatalog.loadTable(tableIdent).location().replace("file:", ""))
        .isEqualTo(temp.toString());
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "drop_backup => true",
        "backup_table_name => 'backup'",
        "properties => map('location', 'elsewhere')",
        "properties => map('provider', 'parquet')",
        "properties => map('write.metadata.path', 'elsewhere')"
      })
  void rejectConflictingOptionsForInPlaceMigration(String option) {
    assumeThat(catalogName).isEqualTo("spark_catalog");
    sql("CREATE TABLE %s (id bigint) USING parquet LOCATION '%s'", tableName, temp);

    assertThatThrownBy(
            () ->
                sql(
                    "CALL %s.system.migrate('%s', in_place => true, %s)",
                    catalogName, tableName, option))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("in-place migration");
    assertThat(spark.catalog().tableExists(tableName)).isTrue();
  }

  @Test
  public void testMigrate() throws IOException {
    assumeThat(catalogName).isEqualToIgnoringCase("spark_catalog");
    String location = Files.createTempDirectory(temp, "junit").toFile().toString();
    sql(
        "CREATE TABLE %s (id bigint NOT NULL, data string) USING parquet LOCATION '%s'",
        tableName, location);
    sql("INSERT INTO TABLE %s VALUES (1, 'a')", tableName);
    Object result = scalarSql("CALL %s.system.migrate('%s')", catalogName, tableName);

    assertThat(result).as("Should have added one file").isEqualTo(1L);

    Table createdTable = validationCatalog.loadTable(tableIdent);

    String tableLocation = createdTable.location().replace("file:", "");
    assertThat(tableLocation).as("Table should have original location").isEqualTo(location);

    sql("INSERT INTO TABLE %s VALUES (1, 'a')", tableName);

    assertEquals(
        "Should have expected rows",
        ImmutableList.of(row(1L, "a"), row(1L, "a")),
        sql("SELECT * FROM %s ORDER BY id", tableName));

    sql("DROP TABLE IF EXISTS %s", tableName + "_BACKUP_");
  }

  @Test
  public void testMigrateWithOptions() throws IOException {
    assumeThat(catalogName).isEqualToIgnoringCase("spark_catalog");
    String location = Files.createTempDirectory(temp, "junit").toFile().toString();
    sql(
        "CREATE TABLE %s (id bigint NOT NULL, data string) USING parquet LOCATION '%s'",
        tableName, location);
    sql("INSERT INTO TABLE %s VALUES (1, 'a')", tableName);

    Object result =
        scalarSql("CALL %s.system.migrate('%s', map('foo', 'bar'))", catalogName, tableName);

    assertThat(result).as("Should have added one file").isEqualTo(1L);

    Table createdTable = validationCatalog.loadTable(tableIdent);

    Map<String, String> props = createdTable.properties();
    assertThat(props).containsEntry("foo", "bar");

    String tableLocation = createdTable.location().replace("file:", "");
    assertThat(tableLocation).as("Table should have original location").isEqualTo(location);

    sql("INSERT INTO TABLE %s VALUES (1, 'a')", tableName);

    assertEquals(
        "Should have expected rows",
        ImmutableList.of(row(1L, "a"), row(1L, "a")),
        sql("SELECT * FROM %s ORDER BY id", tableName));

    sql("DROP TABLE IF EXISTS %s", tableName + "_BACKUP_");
  }

  @Test
  public void testMigrateWithDropBackup() throws IOException {
    assumeThat(catalogName).isEqualToIgnoringCase("spark_catalog");
    String location = Files.createTempDirectory(temp, "junit").toFile().toString();
    sql(
        "CREATE TABLE %s (id bigint NOT NULL, data string) USING parquet LOCATION '%s'",
        tableName, location);
    sql("INSERT INTO TABLE %s VALUES (1, 'a')", tableName);

    Object result =
        scalarSql(
            "CALL %s.system.migrate(table => '%s', drop_backup => true)", catalogName, tableName);
    assertThat(result).as("Should have added one file").isEqualTo(1L);
    assertThat(spark.catalog().tableExists(tableName + "_BACKUP_")).isFalse();
  }

  @Test
  public void testMigrateWithBackupTableName() throws IOException {
    assumeThat(catalogName).isEqualToIgnoringCase("spark_catalog");
    String location = Files.createTempDirectory(temp, "junit").toFile().toString();
    sql(
        "CREATE TABLE %s (id bigint NOT NULL, data string) USING parquet LOCATION '%s'",
        tableName, location);
    sql("INSERT INTO TABLE %s VALUES (1, 'a')", tableName);

    String backupTableName = "backup_table";
    Object result =
        scalarSql(
            "CALL %s.system.migrate(table => '%s', backup_table_name => '%s')",
            catalogName, tableName, backupTableName);

    assertThat(result).isEqualTo(1L);
    String dbName = tableName.split("\\.")[0];
    assertThat(spark.catalog().tableExists(dbName + "." + backupTableName)).isTrue();
  }

  @Test
  public void testMigrateWithInvalidMetricsConfig() throws IOException {
    assumeThat(catalogName).isEqualToIgnoringCase("spark_catalog");
    String location = Files.createTempDirectory(temp, "junit").toFile().toString();
    sql(
        "CREATE TABLE %s (id bigint NOT NULL, data string) USING parquet LOCATION '%s'",
        tableName, location);

    assertThatThrownBy(
            () -> {
              String props = "map('write.metadata.metrics.column.x', 'counts')";
              sql("CALL %s.system.migrate('%s', %s)", catalogName, tableName, props);
            })
        .isInstanceOf(ValidationException.class)
        .hasMessageStartingWith("Invalid metrics config");
  }

  @Test
  public void testMigrateWithConflictingProps() throws IOException {
    assumeThat(catalogName).isEqualToIgnoringCase("spark_catalog");
    String location = Files.createTempDirectory(temp, "junit").toFile().toString();
    sql(
        "CREATE TABLE %s (id bigint NOT NULL, data string) USING parquet LOCATION '%s'",
        tableName, location);
    sql("INSERT INTO TABLE %s VALUES (1, 'a')", tableName);

    Object result =
        scalarSql("CALL %s.system.migrate('%s', map('migrated', 'false'))", catalogName, tableName);
    assertThat(result).as("Should have added one file").isEqualTo(1L);

    assertEquals(
        "Should have expected rows",
        ImmutableList.of(row(1L, "a")),
        sql("SELECT * FROM %s", tableName));

    Table table = validationCatalog.loadTable(tableIdent);
    assertThat(table.properties()).containsEntry("migrated", "true");
  }

  @Test
  public void testInvalidMigrateCases() {
    assertThatThrownBy(() -> sql("CALL %s.system.migrate()", catalogName))
        .isInstanceOf(AnalysisException.class)
        .hasMessage(
            "[REQUIRED_PARAMETER_NOT_FOUND] Cannot invoke routine `migrate` because the parameter named `table` is required, but the routine call did not supply a value. Please update the routine call to supply an argument value (either positionally at index 0 or by name) and retry the query again. SQLSTATE: 4274K");

    assertThatThrownBy(() -> sql("CALL %s.system.migrate(map('foo','bar'))", catalogName))
        .isInstanceOf(AnalysisException.class)
        .hasMessageStartingWith(
            "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve CALL due to data type mismatch: The first parameter requires the \"STRING\" type, however \"map(foo, bar)\" has the type \"MAP<STRING, STRING>\". SQLSTATE: 42K09");

    assertThatThrownBy(() -> sql("CALL %s.system.migrate('')", catalogName))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Cannot handle an empty identifier for argument table");
  }

  @Test
  public void testMigratePartitionWithSpecialCharacter() throws IOException {
    assumeThat(catalogName).isEqualToIgnoringCase("spark_catalog");
    String location = Files.createTempDirectory(temp, "junit").toFile().toString();
    sql(
        "CREATE TABLE %s (id bigint NOT NULL, data string, dt date) USING parquet "
            + "PARTITIONED BY (data, dt) LOCATION '%s'",
        tableName, location);
    sql("INSERT INTO TABLE %s VALUES (1, '2023/05/30', date '2023-05-30')", tableName);
    Object result = scalarSql("CALL %s.system.migrate('%s')", catalogName, tableName);

    assertEquals(
        "Should have expected rows",
        ImmutableList.of(row(1L, "2023/05/30", java.sql.Date.valueOf("2023-05-30"))),
        sql("SELECT * FROM %s ORDER BY id", tableName));
  }

  @Test
  public void testMigrateEmptyPartitionedTable() throws Exception {
    assumeThat(catalogName).isEqualToIgnoringCase("spark_catalog");
    String location = Files.createTempDirectory(temp, "junit").toFile().toString();
    sql(
        "CREATE TABLE %s (id bigint NOT NULL, data string) USING parquet PARTITIONED BY (id) LOCATION '%s'",
        tableName, location);
    Object result = scalarSql("CALL %s.system.migrate('%s')", catalogName, tableName);
    assertThat(result).isEqualTo(0L);
  }

  @Test
  public void testMigrateEmptyTable() throws Exception {
    assumeThat(catalogName).isEqualToIgnoringCase("spark_catalog");
    String location = Files.createTempDirectory(temp, "junit").toFile().toString();
    sql(
        "CREATE TABLE %s (id bigint NOT NULL, data string) USING parquet LOCATION '%s'",
        tableName, location);
    Object result = scalarSql("CALL %s.system.migrate('%s')", catalogName, tableName);
    assertThat(result).isEqualTo(0L);
  }

  @Test
  public void testMigrateWithParallelism() throws IOException {
    assumeThat(catalogName).isEqualToIgnoringCase("spark_catalog");
    String location = Files.createTempDirectory(temp, "junit").toFile().toString();
    sql(
        "CREATE TABLE %s (id bigint NOT NULL, data string) USING parquet LOCATION '%s'",
        tableName, location);
    sql("INSERT INTO TABLE %s VALUES (1, 'a')", tableName);
    sql("INSERT INTO TABLE %s VALUES (2, 'b')", tableName);

    List<Object[]> result =
        sql("CALL %s.system.migrate(table => '%s', parallelism => %d)", catalogName, tableName, 2);
    assertEquals("Procedure output must match", ImmutableList.of(row(2L)), result);

    assertEquals(
        "Should have expected rows",
        ImmutableList.of(row(1L, "a"), row(2L, "b")),
        sql("SELECT * FROM %s ORDER BY id", tableName));
  }

  @Test
  public void testMigrateWithInvalidParallelism() throws IOException {
    assumeThat(catalogName).isEqualToIgnoringCase("spark_catalog");
    String location = Files.createTempDirectory(temp, "junit").toFile().toString();
    sql(
        "CREATE TABLE %s (id bigint NOT NULL, data string) USING parquet LOCATION '%s'",
        tableName, location);
    sql("INSERT INTO TABLE %s VALUES (1, 'a')", tableName);
    sql("INSERT INTO TABLE %s VALUES (2, 'b')", tableName);

    assertThatThrownBy(
            () ->
                sql(
                    "CALL %s.system.migrate(table => '%s', parallelism => %d)",
                    catalogName, tableName, -1))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Parallelism should be larger than 0");
  }

  @Test
  public void testMigratePartitionedWithParallelism() throws IOException {
    assumeThat(catalogName).isEqualToIgnoringCase("spark_catalog");
    String location = Files.createTempDirectory(temp, "junit").toFile().toString();
    sql(
        "CREATE TABLE %s (id bigint NOT NULL, data string) USING parquet PARTITIONED BY (id) LOCATION '%s'",
        tableName, location);
    sql("INSERT INTO TABLE %s (id, data) VALUES (1, 'a'), (2, 'b')", tableName);
    List<Object[]> result =
        sql("CALL %s.system.migrate(table => '%s', parallelism => %d)", catalogName, tableName, 2);
    assertEquals("Procedure output must match", ImmutableList.of(row(2L)), result);
    assertEquals(
        "Should have expected rows",
        ImmutableList.of(row("a", 1L), row("b", 2L)),
        sql("SELECT * FROM %s ORDER BY id", tableName));
  }

  @Test
  public void testMigrateBucketedTable() throws IOException {
    assumeThat(catalogName).isEqualToIgnoringCase("spark_catalog");
    String location = Files.createTempDirectory(temp, "junit").toFile().toString();
    sql(
        "CREATE TABLE %s (id bigint NOT NULL, data string) USING parquet "
            + "CLUSTERED BY (id) INTO 4 BUCKETS LOCATION '%s'",
        tableName, location);
    sql("INSERT INTO TABLE %s VALUES (1, 'a')", tableName);

    assertThatThrownBy(() -> sql("CALL %s.system.migrate('%s')", catalogName, tableName))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage(
            "Cannot create an Iceberg table from a bucketed source table: "
                + "4 buckets, bucket columns: [id]");
  }

  @Test
  public void testMigrateMissingFilesFailByDefault() throws IOException {
    createPartitionedTableWithMissingFiles();

    assertThatThrownBy(() -> sql("CALL %s.system.migrate('%s')", catalogName, tableName))
        .as("Migrate should fail by default when source files are missing")
        .hasRootCauseInstanceOf(FileNotFoundException.class);
  }

  @Test
  public void testMigrateIgnoreMissingFiles() throws IOException {
    createPartitionedTableWithMissingFiles();

    Object result =
        scalarSql(
            "CALL %s.system.migrate(table => '%s', ignore_missing_files => true)",
            catalogName, tableName);
    assertThat(result).as("Should have imported only the surviving partition").isEqualTo(1L);

    assertEquals(
        "Migrated table should only contain rows from the surviving partition",
        ImmutableList.of(row("b", 2L)),
        sql("SELECT * FROM %s", tableName));
  }

  private void createPartitionedTableWithMissingFiles() throws IOException {
    assumeThat(catalogName).isEqualToIgnoringCase("spark_catalog");
    String location = Files.createTempDirectory(temp, "junit").toFile().toString();
    sql(
        "CREATE TABLE %s (id bigint NOT NULL, data string) USING parquet PARTITIONED BY (id) LOCATION '%s'",
        tableName, location);
    sql("INSERT INTO TABLE %s (id, data) VALUES (1, 'a'), (2, 'b')", tableName);

    // Remove one partition's directory while leaving the catalog entry intact to simulate a
    // concurrent deletion racing with the migration.
    FileUtils.deleteDirectory(new File(location, "id=1"));
  }
}
