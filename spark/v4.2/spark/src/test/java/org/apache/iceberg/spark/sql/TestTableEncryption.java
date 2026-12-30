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

import static org.apache.iceberg.Files.localInput;
import static org.apache.iceberg.types.Types.NestedField.optional;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assumptions.assumeThat;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.ChecksumFileSystem;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.iceberg.AppendFiles;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.MetadataTableType;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SnapshotChanges;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.Transaction;
import org.apache.iceberg.actions.RewriteManifests;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.encryption.Ciphers;
import org.apache.iceberg.encryption.UnitestKMS;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.SeekableInputStream;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableList;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.relocated.com.google.common.collect.Streams;
import org.apache.iceberg.rest.RESTCatalog;
import org.apache.iceberg.spark.CatalogTestBase;
import org.apache.iceberg.spark.SparkCatalogConfig;
import org.apache.iceberg.spark.actions.SparkActions;
import org.apache.iceberg.types.Types;
import org.apache.parquet.crypto.ParquetCryptoRuntimeException;
import org.apache.spark.SparkException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.internal.util.collections.Iterables;

public class TestTableEncryption extends CatalogTestBase {
  private static final String UNENCRYPTED_TABLE = "unencrypted_table";

  private static Map<String, String> appendCatalogEncryptionProperties(Map<String, String> props) {
    Map<String, String> newProps = Maps.newHashMap();
    newProps.putAll(props);
    newProps.put(CatalogProperties.ENCRYPTION_KMS_IMPL, UnitestKMS.class.getCanonicalName());
    return newProps;
  }

  protected static Object[][] parameters() {
    return new Object[][] {
      {
        SparkCatalogConfig.HIVE.catalogName(),
        SparkCatalogConfig.HIVE.implementation(),
        appendCatalogEncryptionProperties(SparkCatalogConfig.HIVE.properties())
      },
      {
        SparkCatalogConfig.REST.catalogName(),
        SparkCatalogConfig.REST.implementation(),
        appendCatalogEncryptionProperties(
            ImmutableMap.<String, String>builder()
                .putAll(SparkCatalogConfig.REST.properties())
                .put(CatalogProperties.URI, restCatalog.properties().get(CatalogProperties.URI))
                .build())
      }
    };
  }

  @BeforeEach
  public void createTables() {
    sql(
        "CREATE TABLE %s (id bigint, data string, float float) USING iceberg "
            + "TBLPROPERTIES ( "
            + "'encryption.key-id'='%s', 'format-version'='3')",
        tableName, UnitestKMS.MASTER_KEY_NAME1);

    sql("INSERT INTO %s VALUES (1, 'a', 1.0), (2, 'b', 2.0), (3, 'c', float('NaN'))", tableName);
  }

  @AfterEach
  public void removeTables() {
    sql("DROP TABLE IF EXISTS %s", tableName);
    sql("DROP TABLE IF EXISTS %s", tableName(UNENCRYPTED_TABLE));
  }

  @Test
  public void testSelect() {
    List<Object[]> expected =
        ImmutableList.of(row(1L, "a", 1.0F), row(2L, "b", 2.0F), row(3L, "c", Float.NaN));

    assertEquals("Should return all expected rows", expected, sql("SELECT * FROM %s", tableName));
  }

  @Test
  public void testRejectsRewriteTablePath() {
    validationCatalog.initialize(catalogName, catalogConfig);
    Table table = validationCatalog.loadTable(tableIdent);
    File stagingDir = temp.resolve("rewrite-table-path-staging").toFile();

    assertThatThrownBy(
            () ->
                SparkActions.get()
                    .rewriteTablePath(table)
                    .rewriteLocationPrefix(table.location(), table.location() + "-rewritten")
                    .stagingLocation(stagingDir.getAbsolutePath())
                    .execute())
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Cannot rewrite table paths for encrypted tables");
    assertThat(stagingDir).doesNotExist();
  }

  private static List<DataFile> currentDataFiles(Table table) {
    return Streams.stream(table.newScan().planFiles())
        .map(FileScanTask::file)
        .collect(Collectors.toList());
  }

  @Test
  public void testRefresh() {
    validationCatalog.initialize(catalogName, catalogConfig);
    Table table = validationCatalog.loadTable(tableIdent);

    assertThat(currentDataFiles(table)).isNotEmpty();

    sql("INSERT INTO %s VALUES (4, 'd', 4.0), (5, 'e', 5.0), (6, 'f', float('NaN'))", tableName);

    table.refresh();
    assertThat(currentDataFiles(table)).isNotEmpty();
  }

  @Test
  public void testAppendTransaction() {
    validationCatalog.initialize(catalogName, catalogConfig);
    Table table = validationCatalog.loadTable(tableIdent);

    List<DataFile> dataFiles = currentDataFiles(table);
    Transaction transaction = table.newTransaction();
    AppendFiles append = transaction.newAppend();

    // add an arbitrary datafile
    append.appendFile(dataFiles.get(0));
    append.commit();
    transaction.commitTransaction();

    assertThat(currentDataFiles(table)).hasSize(dataFiles.size() + 1);
  }

  @Test
  void transactionCanReadAfterTableRefresh() {
    validationCatalog.initialize(catalogName, catalogConfig);
    Table table = validationCatalog.loadTable(tableIdent);
    List<DataFile> dataFiles = currentDataFiles(table);
    DataFile file = dataFiles.get(0);

    Transaction transaction = table.newTransaction();
    transaction.newFastAppend().appendFile(file).commit();

    // Refresh must preserve the keys for the transaction's uncommitted snapshot.
    table.refresh();

    assertThat(SnapshotChanges.builderFor(transaction.table()).build().addedDataFiles())
        .extracting(DataFile::location)
        .containsExactly(file.location());

    transaction.commitTransaction();

    assertThat(currentDataFiles(table)).hasSize(dataFiles.size() + 1);
  }

  @Test
  void transactionCanReadAfterMetadataCommits() {
    validationCatalog.initialize(catalogName, catalogConfig);
    Table table = validationCatalog.loadTable(tableIdent);
    List<DataFile> dataFiles = currentDataFiles(table);
    DataFile file = dataFiles.get(0);

    Transaction transaction = table.newTransaction();
    transaction.newFastAppend().appendFile(file).commit();

    // Two commits are needed. The second refreshes twice, in updateProperties() and commit(),
    // without rebuilding the encryption manager in between, and must keep the transaction's
    // manifest list key.
    table.updateProperties().set("prop", "first").commit();
    table.updateProperties().set("prop", "second").commit();

    // Only this read needs the pending manifest list key. commitTransaction() re-applies the
    // append on the refreshed table and writes a new manifest list.
    assertThat(SnapshotChanges.builderFor(transaction.table()).build().addedDataFiles())
        .extracting(DataFile::location)
        .containsExactly(file.location());

    transaction.commitTransaction();

    assertThat(currentDataFiles(table)).hasSize(dataFiles.size() + 1);
  }

  @Test
  public void testConcurrentAppendTransactions() {
    validationCatalog.initialize(catalogName, catalogConfig);
    Table table = validationCatalog.loadTable(tableIdent);

    List<DataFile> dataFiles = currentDataFiles(table);
    Transaction transaction = table.newTransaction();
    AppendFiles append = transaction.newAppend();

    // add an arbitrary datafile
    append.appendFile(dataFiles.get(0));

    // append to the table in the meantime. use a separate load to avoid shared operations
    validationCatalog.loadTable(tableIdent).newFastAppend().appendFile(dataFiles.get(0)).commit();

    append.commit();
    transaction.commitTransaction();

    assertThat(currentDataFiles(table)).hasSize(dataFiles.size() + 2);
  }

  @Test
  public void testConcurrentReplaceTransactions() {
    validationCatalog.initialize(catalogName, catalogConfig);

    Table table = validationCatalog.loadTable(tableIdent);
    DataFile file = currentDataFiles(table).get(0);
    Schema schema = table.schema();

    // Begin a replace transaction that will be committed second
    Transaction secondReplace =
        validationCatalog
            .buildTable(tableIdent, schema)
            .withProperty("encryption.key-id", UnitestKMS.MASTER_KEY_NAME1)
            .replaceTransaction();
    secondReplace.newFastAppend().appendFile(file).commit();

    // Commit another replace transaction first
    Transaction firstReplace =
        validationCatalog
            .buildTable(tableIdent, schema)
            .withProperty("encryption.key-id", UnitestKMS.MASTER_KEY_NAME1)
            .replaceTransaction();
    firstReplace.commitTransaction();

    // This second replace transaction fails but then retries after refreshing latest metadata.
    secondReplace.commitTransaction();

    Table afterSecondReplace = validationCatalog.loadTable(tableIdent);

    // This tests that encryption keys are maintained on refreshing different metadata - if
    // they are not, the table will be unreadable and this will fail.
    assertThat(currentDataFiles(afterSecondReplace)).hasSize(1);
  }

  @Test
  public void testInsertAndDelete() {
    sql("INSERT INTO %s VALUES (4, 'd', 4.0), (5, 'e', 5.0), (6, 'f', float('NaN'))", tableName);

    List<Object[]> expected =
        ImmutableList.of(
            row(1L, "a", 1.0F),
            row(2L, "b", 2.0F),
            row(3L, "c", Float.NaN),
            row(4L, "d", 4.0F),
            row(5L, "e", 5.0F),
            row(6L, "f", Float.NaN));

    assertEquals(
        "Should return all expected rows",
        expected,
        sql("SELECT * FROM %s ORDER BY id", tableName));

    sql("DELETE FROM %s WHERE id < 4", tableName);

    expected = ImmutableList.of(row(4L, "d", 4.0F), row(5L, "e", 5.0F), row(6L, "f", Float.NaN));

    assertEquals(
        "Should return all expected rows",
        expected,
        sql("SELECT * FROM %s ORDER BY id", tableName));
  }

  @Test
  public void testMetadataTamperproofing() throws IOException {
    assumeThat(validationCatalog)
        .as("RESTCatalog does not store metadata file hashes")
        .isNotInstanceOf(RESTCatalog.class);

    ChecksumFileSystem fs = ((ChecksumFileSystem) FileSystem.newInstance(new Configuration()));
    validationCatalog.initialize(catalogName, catalogConfig);

    Table table = validationCatalog.loadTable(tableIdent);
    TableMetadata currentMetadata = ((HasTableOperations) table).operations().current();
    Path metadataFile = new Path(currentMetadata.metadataFileLocation());
    Path previousMetadataFile = new Path(Iterables.firstOf(currentMetadata.previousFiles()).file());

    // manual FS tampering: replacing the current metadata file with a previous one
    Path crcPath = fs.getChecksumFile(metadataFile);
    fs.delete(crcPath, false);
    fs.delete(metadataFile, false);
    fs.rename(previousMetadataFile, metadataFile);

    assertThatThrownBy(() -> validationCatalog.loadTable(tableIdent))
        .hasMessageContaining(
            "The current metadata file %s might have been modified. Hash of metadata loaded from storage differs from HMS-stored metadata hash.",
            metadataFile);
  }

  @Test
  public void testKeyDelete() {
    assertThatThrownBy(
            () -> sql("ALTER TABLE %s UNSET TBLPROPERTIES (`encryption.key-id`)", tableName))
        .isInstanceOf(SparkException.class)
        .hasMessage(
            "[UNSUPPORTED_TABLE_CHANGE] Unsupported table change: Cannot remove key ID from an encrypted table SQLSTATE: 0A000");
  }

  @Test
  public void testKeyAlter() {
    assertThatThrownBy(
            () -> sql("ALTER TABLE %s SET TBLPROPERTIES ('encryption.key-id'='abcd')", tableName))
        .isInstanceOf(SparkException.class)
        .hasMessage(
            "[UNSUPPORTED_TABLE_CHANGE] Unsupported table change: Cannot modify key ID of an encrypted table SQLSTATE: 0A000");
  }

  @Test
  public void addKeyIdToUnencryptedTable() {
    sql("DROP TABLE %s", tableName);
    sql(
        "CREATE TABLE %s (id bigint) USING iceberg TBLPROPERTIES ('format-version'='3')",
        tableName);

    assertThatThrownBy(
            () ->
                sql(
                    "ALTER TABLE %s SET TBLPROPERTIES ('encryption.key-id'='%s')",
                    tableName, UnitestKMS.MASTER_KEY_NAME1))
        .isInstanceOf(SparkException.class)
        .hasMessage(
            "[UNSUPPORTED_TABLE_CHANGE] Unsupported table change: Cannot add key ID to an existing table SQLSTATE: 0A000");
  }

  @Test
  void tableRemainsReadableAfterRejectedKeyIdChange() {
    String unencryptedTableName = tableName(UNENCRYPTED_TABLE);
    sql(
        "CREATE TABLE %s (id bigint) USING iceberg TBLPROPERTIES ('format-version'='3')",
        unencryptedTableName);

    assertThatThrownBy(
            () ->
                sql(
                    "ALTER TABLE %s SET TBLPROPERTIES ('encryption.key-id'='%s')",
                    unencryptedTableName, UnitestKMS.MASTER_KEY_NAME1))
        .isInstanceOf(SparkException.class)
        .hasMessage(
            "[UNSUPPORTED_TABLE_CHANGE] Unsupported table change: Cannot add key ID to an existing table SQLSTATE: 0A000");

    // Write with the state left by the rejected change before reloading the table.
    sql("INSERT INTO %s VALUES (1)", unencryptedTableName);
    sql("REFRESH TABLE %s", unencryptedTableName);

    assertThat(sql("SELECT id FROM %s", unencryptedTableName)).containsExactly(row(1L));
  }

  @Test
  void tableRemainsReadableAfterRejectedKeyIdChangeInTransaction() {
    validationCatalog.initialize(catalogName, catalogConfig);
    TableIdentifier identifier = TableIdentifier.of("default", UNENCRYPTED_TABLE);
    Table table =
        validationCatalog
            .buildTable(identifier, new Schema(optional(1, "id", Types.LongType.get())))
            .withProperty(TableProperties.FORMAT_VERSION, "3")
            .create();

    // The data file need not exist because this test only reads metadata.
    DataFile dataFile =
        DataFiles.builder(table.spec())
            .withPath("/path/to/data-a.parquet")
            .withFileSizeInBytes(10)
            .withRecordCount(1)
            .build();

    Transaction transaction = table.newTransaction();
    transaction
        .updateProperties()
        .set(TableProperties.ENCRYPTION_TABLE_KEY, UnitestKMS.MASTER_KEY_NAME1)
        .commit();

    // Write a manifest list while the key change is still staged.
    transaction.newFastAppend().appendFile(dataFile).commit();
    assertThatThrownBy(transaction::commitTransaction)
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Cannot add key ID to an existing table");

    // A later write through the same table must not inherit the rejected key.
    table.newFastAppend().appendFile(dataFile).commit();

    Table reloadedTable = validationCatalog.loadTable(identifier);
    assertThat(SnapshotChanges.builderFor(reloadedTable).build().addedDataFiles())
        .extracting(DataFile::location)
        .containsExactly(dataFile.location());
  }

  @Test
  public void testReplaceKeyChange() {
    // Replacing a table with a different encryption key is disallowed
    assertThatThrownBy(
            () ->
                sql(
                    "REPLACE TABLE %s (id bigint) USING iceberg TBLPROPERTIES ('encryption.key-id'='%s')",
                    tableName, UnitestKMS.MASTER_KEY_NAME2))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Cannot modify key ID of an encrypted table");
  }

  @Test
  public void testDirectDataFileRead() {
    List<Object[]> dataFileTable =
        sql("SELECT file_path FROM %s.%s", tableName, MetadataTableType.ALL_DATA_FILES);
    List<String> dataFiles =
        Streams.concat(dataFileTable.stream())
            .map(row -> (String) row[0])
            .collect(Collectors.toList());

    if (dataFiles.isEmpty()) {
      throw new RuntimeException("No data files found for table " + tableName);
    }

    Schema schema = new Schema(optional(0, "id", Types.IntegerType.get()));
    for (String filePath : dataFiles) {
      assertThatThrownBy(
              () ->
                  Parquet.read(localInput(filePath))
                      .project(schema)
                      .callInit()
                      .build()
                      .iterator()
                      .next())
          .isInstanceOf(ParquetCryptoRuntimeException.class)
          .hasMessageContaining("Trying to read file with encrypted footer. No keys available");
    }
  }

  @Test
  public void testManifestEncryption() throws IOException {
    List<Object[]> manifestFileTable =
        sql("SELECT path FROM %s.%s", tableName, MetadataTableType.MANIFESTS);

    List<String> manifestFiles =
        Streams.concat(manifestFileTable.stream())
            .map(row -> (String) row[0])
            .collect(Collectors.toList());

    if (manifestFiles.isEmpty()) {
      throw new RuntimeException("No manifest files found for table " + tableName);
    }

    String metadataFolderPath = null;

    // Check encryption of manifest files
    for (String manifestFilePath : manifestFiles) {
      checkMetadataFileEncryption(localInput(manifestFilePath));

      if (metadataFolderPath == null) {
        metadataFolderPath = new File(manifestFilePath).getParent().replaceFirst("file:", "");
      }
    }

    if (metadataFolderPath == null) {
      throw new RuntimeException("No metadata folder found for table " + tableName);
    }

    // Find manifest list and metadata files; check their encryption
    File[] listOfMetadataFiles = new File(metadataFolderPath).listFiles();
    boolean foundManifestListFile = false;

    for (File metadataFile : listOfMetadataFiles) {
      if (metadataFile.getName().startsWith("snap-")) {
        foundManifestListFile = true;
        checkMetadataFileEncryption(localInput(metadataFile));
      }
    }

    if (!foundManifestListFile) {
      throw new RuntimeException("No manifest list files found for table " + tableName);
    }
  }

  @Test
  public void rewriteManifestsOnEncryptedTables() throws IOException {
    // append a second time, so that there is more than one manifest to rewrite
    sql("INSERT INTO %s VALUES (4, 'd', 4.0), (5, 'e', 5.0), (6, 'f', float('NaN'))", tableName);

    validationCatalog.initialize(catalogName, catalogConfig);
    Table table = validationCatalog.loadTable(tableIdent);

    RewriteManifests.Result result = SparkActions.get().rewriteManifests(table).execute();

    // guard against the action short-circuiting
    assertThat(result.rewrittenManifests()).hasSizeGreaterThan(1);
    assertThat(result.addedManifests()).isNotEmpty();

    for (ManifestFile manifest : result.addedManifests()) {
      assertThat(manifest.keyMetadata()).isNotNull();
      checkMetadataFileEncryption(localInput(manifest.path()));
    }

    // The action commits through a separate catalog instance.
    sql("REFRESH TABLE %s", tableName);

    List<Object[]> expected =
        ImmutableList.of(
            row(1L, "a", 1.0F),
            row(2L, "b", 2.0F),
            row(3L, "c", Float.NaN),
            row(4L, "d", 4.0F),
            row(5L, "e", 5.0F),
            row(6L, "f", Float.NaN));

    assertEquals(
        "Should return all expected rows",
        expected,
        sql("SELECT * FROM %s ORDER BY id", tableName));
  }

  @Test
  public void testDropTableWithPurge() {
    List<Object[]> dataFileTable =
        sql("SELECT file_path FROM %s.%s", tableName, MetadataTableType.ALL_DATA_FILES);
    List<String> dataFiles =
        Streams.concat(dataFileTable.stream())
            .map(row -> (String) row[0])
            .collect(Collectors.toList());
    assertThat(dataFiles).isNotEmpty();
    assertThat(dataFiles)
        .allSatisfy(filePath -> assertThat(localInput(filePath).exists()).isTrue());

    sql("DROP TABLE %s PURGE", tableName);

    assertThat(validationCatalog.tableExists(tableIdent)).as("Table should not exist").isFalse();
    assertThat(dataFiles)
        .allSatisfy(filePath -> assertThat(localInput(filePath).exists()).isFalse());
  }

  private void checkMetadataFileEncryption(InputFile file) throws IOException {
    SeekableInputStream stream = file.newStream();
    byte[] magic = new byte[4];
    stream.read(magic);
    stream.close();
    assertThat(magic).isEqualTo(Ciphers.GCM_STREAM_MAGIC_STRING.getBytes(StandardCharsets.UTF_8));
  }
}
