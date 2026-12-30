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
package org.apache.iceberg.spark.actions;

import static org.apache.iceberg.actions.RewriteTablePathResultAssert.assertThat;
import static org.apache.iceberg.spark.actions.RewriteTablePathSparkAction.NOT_APPLICABLE;
import static org.apache.iceberg.types.Types.NestedField.optional;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assumptions.assumeThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.io.File;
import java.io.IOException;
import java.net.URI;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import java.util.stream.StreamSupport;
import org.apache.commons.io.FileUtils;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.ExpireSnapshots.CleanupLevel;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.ManifestFiles;
import org.apache.iceberg.ManifestReader;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.RewriteTablePathUtil;
import org.apache.iceberg.RowDelta;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SnapshotChanges;
import org.apache.iceberg.StaticTableOperations;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.TestHelpers;
import org.apache.iceberg.Transaction;
import org.apache.iceberg.actions.ActionsProvider;
import org.apache.iceberg.actions.ExpireSnapshots;
import org.apache.iceberg.actions.RewriteManifests;
import org.apache.iceberg.actions.RewriteTablePath;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.FileHelpers;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.deletes.BaseDVFileWriter;
import org.apache.iceberg.deletes.DVFileWriter;
import org.apache.iceberg.exceptions.NotFoundException;
import org.apache.iceberg.hadoop.HadoopTables;
import org.apache.iceberg.io.DeleteSchemaUtil;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.io.OutputFileFactory;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableList;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.relocated.com.google.common.collect.Iterables;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.relocated.com.google.common.collect.Sets;
import org.apache.iceberg.spark.SparkCatalog;
import org.apache.iceberg.spark.TestBase;
import org.apache.iceberg.spark.source.ThreeColumnRecord;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.Pair;
import org.apache.iceberg.util.SnapshotUtil;
import org.apache.spark.SparkEnv;
import org.apache.spark.broadcast.Broadcast;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoder;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.Row;
import org.apache.spark.storage.BlockId;
import org.apache.spark.storage.BlockInfoManager;
import org.apache.spark.storage.BlockManager;
import org.apache.spark.storage.BroadcastBlockId;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.Parameter;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;
import scala.Tuple2;

@ParameterizedClass(name = "formatVersion = {0}")
@MethodSource("formatVersions")
public class TestRewriteTablePathsAction extends TestBase {

  @TempDir private Path staging;
  @TempDir private Path tableDir;
  @TempDir private Path newTableDir;
  @TempDir private Path targetTableDir;

  protected static List<Integer> formatVersions() {
    return TestHelpers.V3_AND_BELOW;
  }

  @Parameter private int formatVersion;

  protected ActionsProvider actions() {
    return SparkActions.get();
  }

  private static final HadoopTables TABLES = new HadoopTables(new Configuration());
  protected static final Schema SCHEMA =
      new Schema(
          optional(1, "c1", Types.IntegerType.get()),
          optional(2, "c2", Types.StringType.get()),
          optional(3, "c3", Types.StringType.get()));

  protected String tableLocation = null;
  private Table table = null;

  private final String ns = "testns";
  private final String backupNs = "backupns";

  @BeforeEach
  public void setupTableLocation() {
    this.tableLocation = tableDir.toFile().toURI().toString();
    this.table = createATableWith2Snapshots(tableLocation);
    createNameSpaces();
  }

  @AfterEach
  public void cleanupTableSetup() {
    dropNameSpaces();
  }

  private Table createATableWith2Snapshots(String location) {
    return createTableWithSnapshots(location, 2);
  }

  private Table createTableWithSnapshots(String location, int snapshotNumber) {
    return createTableWithSnapshots(location, snapshotNumber, Maps.newHashMap());
  }

  protected Table createTableWithSnapshots(
      String location, int snapshotNumber, Map<String, String> properties) {
    return createTableWithSnapshots(location, snapshotNumber, properties, "append");
  }

  private Table createTableWithSnapshots(
      String location, int snapshotNumber, Map<String, String> properties, String mode) {
    Table newTable =
        TABLES.create(
            SCHEMA,
            PartitionSpec.unpartitioned(),
            ImmutableMap.<String, String>builder()
                .put(TableProperties.FORMAT_VERSION, String.valueOf(formatVersion))
                .putAll(properties)
                .build(),
            location);

    List<ThreeColumnRecord> records =
        Lists.newArrayList(new ThreeColumnRecord(1, "AAAAAAAAAA", "AAAA"));

    Dataset<Row> df = spark.createDataFrame(records, ThreeColumnRecord.class).coalesce(1);

    for (int i = 0; i < snapshotNumber; i++) {
      df.select("c1", "c2", "c3").write().format("iceberg").mode(mode).save(location);
    }

    return newTable;
  }

  private void createNameSpaces() {
    sql("CREATE DATABASE IF NOT EXISTS %s", ns);
    sql("CREATE DATABASE IF NOT EXISTS %s", backupNs);
  }

  private void dropNameSpaces() {
    sql("DROP DATABASE IF EXISTS %s CASCADE", ns);
    sql("DROP DATABASE IF EXISTS %s CASCADE", backupNs);
  }

  @Test
  void positionDeleteWithRowIsRejected() throws Exception {
    assumeThat(formatVersion).as("Only v2 position deletes could carry row data").isEqualTo(2);

    String dataFileLocation =
        SnapshotChanges.builderFor(table).build().addedDataFiles().iterator().next().location();
    OutputFile deleteFile =
        table
            .io()
            .newOutputFile(
                new File(removePrefix(table.location() + "/data/deeply/nested/deletes.parquet"))
                    .toURI()
                    .toString());

    GenericRecord row = GenericRecord.create(table.schema());
    row.set(0, 1);
    row.set(1, "AAAAAAAAAA");
    row.set(2, "AAAA");
    GenericRecord posDelete =
        GenericRecord.create(DeleteSchemaUtil.posDeleteSchema(table.schema()));
    posDelete.set(0, dataFileLocation);
    posDelete.set(1, 0L);
    posDelete.set(2, row);

    DeleteFile positionDeleteWithRow =
        FileHelpers.testOnlyPosDeleteFileWithRow(
            table, deleteFile, null, ImmutableList.of(posDelete));
    table.newRowDelta().addDeletes(positionDeleteWithRow).commit();

    assertThatThrownBy(
            () ->
                actions()
                    .rewriteTablePath(table)
                    .stagingLocation(stagingLocation())
                    .rewriteLocationPrefix(table.location(), targetTableLocation())
                    .execute())
        .rootCause()
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("Cannot rewrite position delete file with row data for");
  }

  @Test
  public void testRewritePath() throws Exception {
    String targetTableLocation = targetTableLocation();

    // check the data file location before the rebuild
    List<String> validDataFiles =
        spark
            .read()
            .format("iceberg")
            .load(tableLocation + "#files")
            .select("file_path")
            .as(Encoders.STRING())
            .collectAsList();
    assertThat(validDataFiles).hasSize(2);

    RewriteTablePath.Result result =
        actions()
            .rewriteTablePath(table)
            .rewriteLocationPrefix(tableLocation, targetTableLocation)
            .endVersion("v3.metadata.json")
            .execute();

    assertThat(result)
        .hasLatestVersion("v3.metadata.json")
        .hasVersionFiles(3)
        .hasManifestLists(2)
        .hasManifests(2)
        .hasContentFiles(2)
        .hasNoOtherFiles();

    // copy the metadata files and data files
    copyTableFiles(result);
    assertManifestLengthsMatchOnDisk(TABLES.load(targetTableLocation));

    // verify the data file path after the rebuild
    List<String> validDataFilesAfterRebuilt =
        spark
            .read()
            .format("iceberg")
            .load(targetTableLocation + "#files")
            .select("file_path")
            .as(Encoders.STRING())
            .collectAsList();
    assertThat(validDataFilesAfterRebuilt)
        .hasSize(2)
        .allMatch(item -> item.startsWith(targetTableLocation));

    // verify data rows
    List<Object[]> actual = rows(targetTableLocation);
    List<Object[]> expected = rows(tableLocation);
    assertEquals("Rows should match after copy", expected, actual);
  }

  @Test
  public void testSameLocations() {
    assertThatThrownBy(
            () ->
                actions()
                    .rewriteTablePath(table)
                    .rewriteLocationPrefix(tableLocation, tableLocation)
                    .endVersion("v1.metadata.json")
                    .execute())
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("Source prefix cannot be the same as target prefix");
  }

  @Test
  void multiplePrefixesRewriteDataUnderAnotherPrefix() throws Exception {
    String sourceLocation = newTableLocation() + "table";
    String sourceDataLocation = newTableLocation() + "data";
    String targetLocation = targetTableLocation() + "table";
    String targetDataLocation = targetTableLocation() + "data";
    Table sourceTable =
        createTableWithSnapshots(
            sourceLocation,
            2,
            ImmutableMap.of(TableProperties.WRITE_DATA_LOCATION, sourceDataLocation));
    List<String> sourceDataFiles = dataFileLocations(sourceLocation);

    RewriteTablePath.Result result =
        actions()
            .rewriteTablePath(sourceTable)
            .rewriteLocationPrefixes(
                ImmutableMap.of(
                    sourceLocation, targetLocation, sourceDataLocation, targetDataLocation))
            .execute();

    assertThat(result)
        .hasVersionFiles(3)
        .hasManifestLists(2)
        .hasManifests(2)
        .hasContentFiles(2)
        .hasNoOtherFiles();
    copyTableFiles(result);
    Table targetTable = TABLES.load(targetLocation);
    assertManifestLengthsMatchOnDisk(targetTable);
    assertThat(targetTable.properties())
        .containsEntry(TableProperties.WRITE_DATA_LOCATION, targetDataLocation);
    assertThat(dataFileLocations(targetLocation))
        .containsExactlyInAnyOrderElementsOf(
            sourceDataFiles.stream()
                .map(path -> targetDataLocation + path.substring(sourceDataLocation.length()))
                .collect(Collectors.toList()));
    assertEquals("Rows should match after copy", rows(sourceLocation), rows(targetLocation));
  }

  @Test
  void multiplePrefixesRewriteDeletesReferencingDataUnderAnotherPrefix() throws Exception {
    assumeThat(formatVersion)
        .as("Delete files require format version 2+")
        .isGreaterThanOrEqualTo(2);

    String sourceLocation = newTableLocation() + "table";
    String sourceDataLocation = newTableLocation() + "data";
    String targetLocation = targetTableLocation() + "table";
    Table sourceTable = createTableWithSnapshots(sourceLocation, 2);
    sourceTable
        .updateProperties()
        .set(TableProperties.WRITE_DATA_LOCATION, sourceDataLocation)
        .commit();
    DataFile dataFile =
        SnapshotChanges.builderFor(sourceTable).build().addedDataFiles().iterator().next();
    DeleteFile deleteFile =
        FileHelpers.writeDeleteFile(
                sourceTable,
                sourceTable
                    .io()
                    .newOutputFile(sourceTable.locationProvider().newDataLocation("deletes")),
                ImmutableList.of(Pair.of(dataFile.location(), 0L)),
                formatVersion)
            .first();
    sourceTable.newRowDelta().addDeletes(deleteFile).commit();
    assertThat(deleteFile.location())
        .as("The delete file must be under another prefix than the data file it references")
        .startsWith(sourceDataLocation);
    List<Object[]> expectedRows = rows(sourceLocation);
    assertThat(expectedRows).as("The delete must apply at the source").hasSize(1);

    RewriteTablePath.Result result =
        actions()
            .rewriteTablePath(sourceTable)
            .rewriteLocationPrefixes(
                ImmutableMap.of(
                    sourceLocation,
                    targetLocation,
                    sourceDataLocation,
                    targetTableLocation() + "data"))
            .execute();

    copyTableFiles(result);
    assertManifestLengthsMatchOnDisk(TABLES.load(targetLocation));
    assertEquals("Rows should match after copy", expectedRows, rows(targetLocation));
  }

  @Test
  void multiplePrefixesRewritePositionDeletesUnderTwoPrefixes() throws Exception {
    assumeThat(formatVersion)
        .as("Only v2 position delete files hold rows for several data files")
        .isEqualTo(2);

    String sourceLocation = newTableLocation() + "b/t";
    String sourceDataLocation = newTableLocation() + "data/t";
    String targetLocation = targetTableLocation() + "t";
    Table sourceTable = createTableWithSnapshots(sourceLocation, 1);
    DataFile tableDataFile = appendDataFile(sourceTable, "a.parquet", 2);
    sourceTable
        .updateProperties()
        .set(TableProperties.WRITE_DATA_LOCATION, sourceDataLocation)
        .commit();
    DataFile dataFile = appendDataFile(sourceTable, "b.parquet", 3);
    DeleteFile deleteFile =
        FileHelpers.writeDeleteFile(
                sourceTable,
                sourceTable
                    .io()
                    .newOutputFile(sourceTable.locationProvider().newDataLocation("deletes")),
                ImmutableList.of(
                    Pair.of(tableDataFile.location(), 0L), Pair.of(dataFile.location(), 0L)),
                formatVersion)
            .first();
    sourceTable.newRowDelta().addDeletes(deleteFile).commit();
    List<Object[]> expectedRows = rows(sourceLocation);
    assertThat(expectedRows).as("The deletes must apply at the source").hasSize(1);

    RewriteTablePath.Result result =
        actions()
            .rewriteTablePath(sourceTable)
            .rewriteLocationPrefixes(
                ImmutableMap.of(
                    sourceLocation,
                    targetLocation,
                    sourceDataLocation,
                    targetTableLocation() + "t-data"))
            .execute();

    copyTableFiles(result);
    assertEquals("Rows should match after copy", expectedRows, rows(targetLocation));
  }

  @Test
  void multiplePrefixesResumeFromTargetTable() throws Exception {
    String sourceLocation = newTableLocation() + "table";
    String sourceDataLocation = newTableLocation() + "data";
    String targetLocation = targetTableLocation() + "table";
    Map<String, String> prefixes =
        ImmutableMap.of(
            sourceLocation, targetLocation, sourceDataLocation, targetTableLocation() + "data");
    Table sourceTable =
        createTableWithSnapshots(
            sourceLocation,
            2,
            ImmutableMap.of(TableProperties.WRITE_DATA_LOCATION, sourceDataLocation));
    copyTableFiles(
        actions()
            .rewriteTablePath(sourceTable)
            .rewriteLocationPrefixes(prefixes)
            .stagingLocation(stagingLocation())
            .execute());
    Table targetTable = TABLES.load(targetLocation);
    appendDataFile(sourceTable, "c.parquet", 3);

    RewriteTablePath.Result result =
        actions()
            .rewriteTablePath(sourceTable)
            .rewriteLocationPrefixes(prefixes)
            .targetTable(targetTable)
            .execute();

    assertThat(result)
        .hasVersionFiles(1)
        .hasManifestLists(1)
        .hasManifests(1)
        .hasContentFiles(1)
        .hasNoOtherFiles();
    copyTableFiles(result);
    assertManifestLengthsMatchOnDisk(TABLES.load(targetLocation));
    assertEquals(
        "Rows should match after the resumed copy",
        rowsSorted(sourceLocation, "c1"),
        rowsSorted(targetLocation, "c1"));
  }

  @Test
  void rewriteLocationPrefixAndMapIsRejected() throws Exception {
    Map<String, String> prefixes = ImmutableMap.of(tableLocation, targetTableLocation());

    assertThatThrownBy(
            () ->
                actions()
                    .rewriteTablePath(table)
                    .rewriteLocationPrefix(tableLocation, targetTableLocation())
                    .rewriteLocationPrefixes(prefixes)
                    .execute())
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage(
            "Cannot set both location prefix (%s) and location prefixes (%s)",
            tableLocation, prefixes);
  }

  @Test
  void multiplePrefixesRejectPathOutsideSourcePrefixes() throws Exception {
    String sourceLocation = newTableLocation() + "table";
    String sourceDataLocation = newTableLocation() + "data";
    String otherLocation = newTableLocation() + "other";
    Table sourceTable =
        createTableWithSnapshots(
            sourceLocation,
            1,
            ImmutableMap.of(TableProperties.WRITE_DATA_LOCATION, sourceDataLocation));
    Map<String, String> prefixes =
        ImmutableMap.of(
            sourceLocation,
            targetTableLocation() + "table",
            otherLocation,
            targetTableLocation() + "other");

    assertThatThrownBy(
            () ->
                actions().rewriteTablePath(sourceTable).rewriteLocationPrefixes(prefixes).execute())
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage(
            "Path %s does not start with any of [%s/, %s/]",
            sourceDataLocation, otherLocation, sourceLocation);
  }

  @Test
  void multiplePrefixesRejectStagingLocationContainingSourcePrefix() throws Exception {
    String sourceLocation = newTableLocation() + "table";
    Table sourceTable = createTableWithSnapshots(sourceLocation, 0);
    Map<String, String> prefixes = ImmutableMap.of(sourceLocation, targetTableLocation());

    assertThatThrownBy(
            () ->
                actions()
                    .rewriteTablePath(sourceTable)
                    .rewriteLocationPrefixes(prefixes)
                    .stagingLocation(newTableLocation())
                    .execute())
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage(
            "Invalid staging location: %s contains source prefix %s",
            newTableLocation(), sourceLocation);
  }

  @Test
  void multiplePrefixesRejectStagingLocationEqualToSourcePrefix() throws Exception {
    String sourceLocation = newTableLocation() + "table";
    Table sourceTable = createTableWithSnapshots(sourceLocation, 0);
    Map<String, String> prefixes = ImmutableMap.of(sourceLocation, targetTableLocation());

    assertThatThrownBy(
            () ->
                actions()
                    .rewriteTablePath(sourceTable)
                    .rewriteLocationPrefixes(prefixes)
                    .stagingLocation(sourceLocation)
                    .execute())
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage(
            "Invalid staging location: %s/ contains source prefix %s",
            sourceLocation, sourceLocation);
  }

  @Test
  public void testStartVersion() throws Exception {
    RewriteTablePath.Result result =
        actions()
            .rewriteTablePath(table)
            .rewriteLocationPrefix(tableLocation, targetTableLocation())
            .startVersion("v2.metadata.json")
            .execute();

    assertThat(result)
        .hasVersionFiles(1)
        .hasManifestLists(1)
        .hasManifests(1)
        .hasContentFiles(1)
        .hasNoOtherFiles();

    List<Tuple2<String, String>> paths = readPathPairList(result.fileListLocation());

    String currentSnapshotId = String.valueOf(table.currentSnapshot().snapshotId());
    assertThat(paths.stream().filter(c -> c._2().contains(currentSnapshotId)))
        .as("Should have the current snapshot file")
        .hasSize(1);

    String parentSnapshotId = String.valueOf(table.currentSnapshot().parentId());
    assertThat(paths.stream().filter(c -> c._2().contains(parentSnapshotId)))
        .as("Should NOT have the parent snapshot file")
        .isEmpty();
  }

  @Test
  public void testIncrementalRewrite() throws Exception {
    String location = newTableLocation();
    Table sourceTable =
        TABLES.create(SCHEMA, PartitionSpec.unpartitioned(), Maps.newHashMap(), location);
    List<ThreeColumnRecord> recordsA =
        Lists.newArrayList(new ThreeColumnRecord(1, "AAAAAAAAAA", "AAAA"));
    Dataset<Row> dfA = spark.createDataFrame(recordsA, ThreeColumnRecord.class).coalesce(1);

    // Write first increment to source table
    dfA.select("c1", "c2", "c3").write().format("iceberg").mode("append").save(location);
    assertThat(spark.read().format("iceberg").load(location).collectAsList()).hasSize(1);

    // Replicate first increment to target table
    RewriteTablePath.Result result =
        actions()
            .rewriteTablePath(sourceTable)
            .rewriteLocationPrefix(sourceTable.location(), targetTableLocation())
            .execute();
    copyTableFiles(result);
    assertThat(spark.read().format("iceberg").load(targetTableLocation()).collectAsList())
        .hasSize(1);

    // Write second increment to source table
    List<ThreeColumnRecord> recordsB =
        Lists.newArrayList(new ThreeColumnRecord(2, "BBBBBBBBB", "BBB"));
    Dataset<Row> dfB = spark.createDataFrame(recordsB, ThreeColumnRecord.class).coalesce(1);
    dfB.select("c1", "c2", "c3").write().format("iceberg").mode("append").save(location);
    assertThat(spark.read().format("iceberg").load(location).collectAsList()).hasSize(2);

    // Replicate second increment to target table
    sourceTable.refresh();
    Table targetTable = TABLES.load(targetTableLocation());
    String targetTableMetadata = currentMetadata(targetTable).metadataFileLocation();
    String startVersion = fileName(targetTableMetadata);
    RewriteTablePath.Result incrementalRewriteResult =
        actions()
            .rewriteTablePath(sourceTable)
            .rewriteLocationPrefix(sourceTable.location(), targetTableLocation())
            .startVersion(startVersion)
            .execute();
    copyTableFiles(incrementalRewriteResult);
    List<Object[]> actual = rowsSorted(targetTableLocation(), "c1");
    List<Object[]> expected = rowsSorted(location, "c1");
    assertEquals("Rows should match after copy", expected, actual);
  }

  @Test
  void incrementalCopyOfManifestFromSnapshotExpiredBeforeStart() throws Exception {
    String location = newTableLocation();
    Table sourceTable = createTableWithSnapshots(location, 2);
    Snapshot expiredSnapshot = sourceTable.snapshot(sourceTable.currentSnapshot().parentId());
    ManifestFile expiredSnapshotManifest =
        Iterables.getOnlyElement(expiredSnapshot.dataManifests(sourceTable.io()));
    DataFile expiredSnapshotFile =
        Iterables.getOnlyElement(
            SnapshotChanges.builderFor(sourceTable)
                .snapshot(expiredSnapshot)
                .build()
                .addedDataFiles());
    actions().expireSnapshots(sourceTable).expireSnapshotId(expiredSnapshot.snapshotId()).execute();
    sourceTable.refresh();
    copyTableFiles(
        actions()
            .rewriteTablePath(sourceTable)
            .rewriteLocationPrefix(sourceTable.location(), targetTableLocation())
            .stagingLocation(stagingLocation())
            .execute());
    String startVersion = fileName(currentMetadata(sourceTable).metadataFileLocation());

    List<ThreeColumnRecord> records =
        Lists.newArrayList(new ThreeColumnRecord(2, "BBBBBBBBBB", "BBBB"));
    spark
        .createDataFrame(records, ThreeColumnRecord.class)
        .coalesce(1)
        .select("c1", "c2", "c3")
        .write()
        .format("iceberg")
        .mode("append")
        .save(location);
    sourceTable.refresh();
    Snapshot appendSnapshot = sourceTable.currentSnapshot();
    ManifestFile appendManifest = addedManifest(sourceTable, appendSnapshot.snapshotId());
    DataFile appendedFile =
        Iterables.getOnlyElement(SnapshotChanges.builderFor(sourceTable).build().addedDataFiles());

    RewriteTablePath.Result result =
        actions()
            .rewriteTablePath(sourceTable)
            .rewriteLocationPrefix(sourceTable.location(), targetTableLocation())
            .stagingLocation(stagingLocation())
            .startVersion(startVersion)
            .execute();

    assertThat(result)
        .hasVersionFiles(1)
        .hasManifestLists(1)
        .hasManifests(1)
        .hasContentFiles(1)
        .hasNoOtherFiles();
    List<String> copiedTargets =
        readPathPairList(result.fileListLocation()).stream()
            .map(Tuple2::_2)
            .collect(Collectors.toList());
    assertThat(copiedTargets)
        .as("The new append's manifest and data file are copied")
        .contains(
            targetPath(sourceTable, appendManifest.path()),
            targetPath(sourceTable, appendedFile.location()));
    assertThat(copiedTargets)
        .as("The expired snapshot's manifest and file are already in the target")
        .doesNotContain(
            targetPath(sourceTable, expiredSnapshotManifest.path()),
            targetPath(sourceTable, expiredSnapshotFile.location()));

    copyTableFiles(result);
    assertEquals(
        "Rows should match after incremental copy",
        rowsSorted(location, "c1"),
        rowsSorted(targetTableLocation(), "c1"));
  }

  @Test
  void committedAfterDecidesTiedManifestSequenceNumbersBySnapshot() {
    ManifestFile manifest = mock(ManifestFile.class);
    when(manifest.sequenceNumber()).thenReturn(2L);
    when(manifest.snapshotId()).thenReturn(1L);

    assertThat(RewriteTablePathSparkAction.committedAfter(manifest, 2L, Set.of(1L)))
        .as("A manifest added by a start version snapshot is already in the target")
        .isFalse();
    assertThat(RewriteTablePathSparkAction.committedAfter(manifest, 2L, Set.of()))
        .as("A manifest added by another snapshot at the start's sequence number is copied")
        .isTrue();
  }

  @Test
  void incrementalCopyIncludesDeleteFileAddedAfterStart() throws Exception {
    assumeThat(formatVersion)
        .as("Delete files require format version 2+")
        .isGreaterThanOrEqualTo(2);

    String location = newTableLocation();
    Table sourceTable = createTableWithSnapshots(location, 2);
    copyTableFiles(
        actions()
            .rewriteTablePath(sourceTable)
            .rewriteLocationPrefix(sourceTable.location(), targetTableLocation())
            .stagingLocation(stagingLocation())
            .execute());
    String startVersion = fileName(currentMetadata(sourceTable).metadataFileLocation());

    DataFile dataFile =
        SnapshotChanges.builderFor(sourceTable).build().addedDataFiles().iterator().next();
    DeleteFile deleteFile =
        FileHelpers.writeDeleteFile(
                sourceTable,
                sourceTable
                    .io()
                    .newOutputFile(sourceTable.locationProvider().newDataLocation("deletes")),
                Lists.newArrayList(Pair.of((CharSequence) dataFile.location(), 0L)),
                formatVersion)
            .first();
    sourceTable.newRowDelta().addDeletes(deleteFile).commit();
    ManifestFile deleteManifest =
        Iterables.getOnlyElement(sourceTable.currentSnapshot().deleteManifests(sourceTable.io()));

    RewriteTablePath.Result result =
        actions()
            .rewriteTablePath(sourceTable)
            .rewriteLocationPrefix(sourceTable.location(), targetTableLocation())
            .stagingLocation(stagingLocation())
            .startVersion(startVersion)
            .execute();

    assertThat(result)
        .hasVersionFiles(1)
        .hasManifestLists(1)
        .hasManifests(1)
        .hasContentFiles(1)
        .hasNoOtherFiles();
    assertThat(readPathPairList(result.fileListLocation()))
        .extracting(Tuple2::_2)
        .as("The new delete manifest and delete file are copied")
        .contains(
            targetPath(sourceTable, deleteManifest.path()),
            targetPath(sourceTable, deleteFile.location()));

    copyTableFiles(result);
    assertEquals(
        "Rows should match after incremental copy",
        rowsSorted(location, "c1"),
        rowsSorted(targetTableLocation(), "c1"));
  }

  @Test
  void incrementalCopyAfterMaintenanceCopiesEveryNewFile() throws Exception {
    String location = newTableLocation();
    Table sourceTable =
        TABLES.create(
            SCHEMA,
            PartitionSpec.unpartitioned(),
            ImmutableMap.of(TableProperties.FORMAT_VERSION, String.valueOf(formatVersion)),
            location);

    DataFile fileA = appendDataFile(sourceTable, "a.parquet", 1);
    long snapshotA = sourceTable.currentSnapshot().snapshotId();
    DataFile fileB = appendDataFile(sourceTable, "b.parquet", 2);
    long snapshotB = sourceTable.currentSnapshot().snapshotId();
    sourceTable.rewriteManifests().clusterBy(file -> "all").commit();
    DataFile fileC = appendDataFile(sourceTable, "c.parquet", 3);
    long snapshotC = sourceTable.currentSnapshot().snapshotId();
    appendDataFile(sourceTable, "f.parquet", 6);
    actions()
        .expireSnapshots(sourceTable)
        .expireSnapshotId(snapshotA)
        .expireSnapshotId(snapshotB)
        .expireSnapshotId(snapshotC)
        .execute();
    sourceTable.refresh();
    copyTableFiles(
        actions()
            .rewriteTablePath(sourceTable)
            .rewriteLocationPrefix(sourceTable.location(), targetTableLocation())
            .stagingLocation(stagingLocation())
            .execute());
    String startVersion = fileName(currentMetadata(sourceTable).metadataFileLocation());

    DataFile fileD = appendDataFile(sourceTable, "d.parquet", 4);
    sourceTable.rewriteManifests().clusterBy(file -> "all").commit();
    long rewriteSnapshot = sourceTable.currentSnapshot().snapshotId();
    DataFile fileE = appendDataFile(sourceTable, "e.parquet", 5);
    long snapshotE = sourceTable.currentSnapshot().snapshotId();
    DataFile fileG = writeDataFile(sourceTable, "g.parquet", 7);
    DataFile fileH = writeDataFile(sourceTable, "h.parquet", 8);
    Transaction txn = sourceTable.newTransaction();
    txn.newFastAppend().appendFile(fileG).commit();
    long snapshotG = txn.table().currentSnapshot().snapshotId();
    txn.newFastAppend().appendFile(fileH).commit();
    long snapshotH = txn.table().currentSnapshot().snapshotId();
    txn.expireSnapshots().expireSnapshotId(snapshotG).cleanupLevel(CleanupLevel.NONE).commit();
    txn.commitTransaction();
    sourceTable.refresh();
    ExpireSnapshots expire = actions().expireSnapshots(sourceTable);
    for (Snapshot snapshot : sourceTable.snapshots()) {
      if (snapshot.snapshotId() != snapshotE && snapshot.snapshotId() != snapshotH) {
        expire = expire.expireSnapshotId(snapshot.snapshotId());
      }
    }

    expire.execute();
    sourceTable.refresh();
    List<String> newManifests =
        Lists.newArrayList(
            targetPath(sourceTable, addedManifest(sourceTable, rewriteSnapshot).path()),
            targetPath(sourceTable, addedManifest(sourceTable, snapshotE).path()),
            targetPath(sourceTable, addedManifest(sourceTable, snapshotG).path()),
            targetPath(sourceTable, addedManifest(sourceTable, snapshotH).path()));
    // every start snapshot has expired, so v1 cannot tell which files the target already has
    List<DataFile> copiedFiles =
        formatVersion == 1
            ? Lists.newArrayList(fileA, fileB, fileC, fileD, fileE, fileG, fileH)
            : Lists.newArrayList(fileD, fileE, fileG, fileH);
    List<String> expectedTargets = Lists.newArrayList(newManifests);
    for (DataFile file : copiedFiles) {
      expectedTargets.add(targetPath(sourceTable, file.location()));
    }

    RewriteTablePath.Result result =
        actions()
            .rewriteTablePath(sourceTable)
            .rewriteLocationPrefix(sourceTable.location(), targetTableLocation())
            .stagingLocation(stagingLocation())
            .startVersion(startVersion)
            .execute();

    assertThat(result)
        .hasVersionFiles(5)
        .hasManifestLists(2)
        .hasManifests(newManifests.size())
        .hasContentFiles(copiedFiles.size())
        .hasNoOtherFiles();
    assertThat(readPathPairList(result.fileListLocation()))
        .extracting(Tuple2::_2)
        .as(
            "Every new manifest and file is copied, and v1 also copies files whose snapshot expired")
        .containsAll(expectedTargets);

    copyTableFiles(result);
    assertEquals(
        "Rows should match after incremental copy",
        rowsSorted(location, "c1"),
        rowsSorted(targetTableLocation(), "c1"));
  }

  @Test
  void incrementalCopyIncludesFileAddedBySnapshotMissingFromMetadataLog() throws Exception {
    String location = newTableLocation();
    Table sourceTable = createTableWithSnapshots(location, 2);
    copyTableFiles(
        actions()
            .rewriteTablePath(sourceTable)
            .rewriteLocationPrefix(sourceTable.location(), targetTableLocation())
            .stagingLocation(stagingLocation())
            .execute());
    String startVersion = fileName(currentMetadata(sourceTable).metadataFileLocation());

    // the appending snapshot is added and expired in one commit, so no version file lists it
    DataFile fileC = writeDataFile(sourceTable, "c.parquet", 3);
    Transaction txn = sourceTable.newTransaction();
    txn.newFastAppend().appendFile(fileC).commit();
    long appendSnapshotId = txn.table().currentSnapshot().snapshotId();
    txn.rewriteManifests().clusterBy(file -> "all").commit();
    txn.expireSnapshots().expireSnapshotId(appendSnapshotId).cleanExpiredFiles(false).commit();
    txn.commitTransaction();
    sourceTable.refresh();
    ManifestFile rewrittenManifest =
        Iterables.getOnlyElement(sourceTable.currentSnapshot().dataManifests(sourceTable.io()));

    RewriteTablePath.Result result =
        actions()
            .rewriteTablePath(sourceTable)
            .rewriteLocationPrefix(sourceTable.location(), targetTableLocation())
            .stagingLocation(stagingLocation())
            .startVersion(startVersion)
            .execute();

    assertThat(result)
        .hasVersionFiles(1)
        .hasManifestLists(1)
        .hasManifests(1)
        .hasContentFiles(1)
        .hasNoOtherFiles();
    assertThat(readPathPairList(result.fileListLocation()))
        .extracting(Tuple2::_2)
        .as("The rewritten manifest and the file only it references are copied")
        .contains(
            targetPath(sourceTable, rewrittenManifest.path()),
            targetPath(sourceTable, fileC.location()));

    copyTableFiles(result);
    assertEquals(
        "Rows should match after incremental copy",
        rowsSorted(location, "c1"),
        rowsSorted(targetTableLocation(), "c1"));
  }

  @Test
  void incrementalCopyIncludesManifestAddedBySnapshotMissingFromMetadataLog() throws Exception {
    String location = newTableLocation();
    Table sourceTable = createTableWithSnapshots(location, 2);
    copyTableFiles(
        actions()
            .rewriteTablePath(sourceTable)
            .rewriteLocationPrefix(sourceTable.location(), targetTableLocation())
            .stagingLocation(stagingLocation())
            .execute());
    String startVersion = fileName(currentMetadata(sourceTable).metadataFileLocation());

    // the snapshot that added the first manifest is added and expired in one commit
    DataFile fileC = writeDataFile(sourceTable, "c.parquet", 3);
    DataFile fileD = writeDataFile(sourceTable, "d.parquet", 4);
    Transaction txn = sourceTable.newTransaction();
    txn.newFastAppend().appendFile(fileC).commit();
    long appendSnapshotId = txn.table().currentSnapshot().snapshotId();
    txn.newFastAppend().appendFile(fileD).commit();
    txn.expireSnapshots().expireSnapshotId(appendSnapshotId).cleanExpiredFiles(false).commit();
    txn.commitTransaction();
    sourceTable.refresh();
    ManifestFile expiredSnapshotManifest = addedManifest(sourceTable, appendSnapshotId);

    RewriteTablePath.Result result =
        actions()
            .rewriteTablePath(sourceTable)
            .rewriteLocationPrefix(sourceTable.location(), targetTableLocation())
            .stagingLocation(stagingLocation())
            .startVersion(startVersion)
            .execute();

    assertThat(result)
        .hasVersionFiles(1)
        .hasManifestLists(1)
        .hasManifests(2)
        .hasContentFiles(2)
        .hasNoOtherFiles();
    assertThat(readPathPairList(result.fileListLocation()))
        .extracting(Tuple2::_2)
        .as("The manifest added by the expired snapshot is copied with both new files")
        .contains(
            targetPath(sourceTable, expiredSnapshotManifest.path()),
            targetPath(sourceTable, fileC.location()),
            targetPath(sourceTable, fileD.location()));

    copyTableFiles(result);
    assertEquals(
        "Rows should match after incremental copy",
        rowsSorted(location, "c1"),
        rowsSorted(targetTableLocation(), "c1"));
  }

  @Test
  void incrementalCopyOfManifestFromRewriteExpiredBeforeStart() throws Exception {
    String location = newTableLocation();
    Table sourceTable = createTableWithSnapshots(location, 0);
    DataFile fileA = appendDataFile(sourceTable, "a.parquet", 1);
    long snapshotA = sourceTable.currentSnapshot().snapshotId();
    sourceTable.rewriteManifests().clusterBy(file -> "all").commit();
    long rewriteSnapshot = sourceTable.currentSnapshot().snapshotId();
    ManifestFile rewrittenManifest = addedManifest(sourceTable, rewriteSnapshot);
    appendDataFile(sourceTable, "b.parquet", 2);
    actions()
        .expireSnapshots(sourceTable)
        .expireSnapshotId(snapshotA)
        .expireSnapshotId(rewriteSnapshot)
        .execute();
    sourceTable.refresh();
    copyTableFiles(
        actions()
            .rewriteTablePath(sourceTable)
            .rewriteLocationPrefix(sourceTable.location(), targetTableLocation())
            .stagingLocation(stagingLocation())
            .execute());
    String startVersion = fileName(currentMetadata(sourceTable).metadataFileLocation());

    DataFile fileC = appendDataFile(sourceTable, "c.parquet", 3);
    long snapshotC = sourceTable.currentSnapshot().snapshotId();

    RewriteTablePath.Result result =
        actions()
            .rewriteTablePath(sourceTable)
            .rewriteLocationPrefix(sourceTable.location(), targetTableLocation())
            .stagingLocation(stagingLocation())
            .startVersion(startVersion)
            .execute();

    // the start version lists the rewritten manifest, whose snapshot and a's snapshot both expired
    assertThat(result)
        .hasVersionFiles(1)
        .hasManifestLists(1)
        .hasManifests(1)
        .hasContentFiles(1)
        .hasNoOtherFiles();
    assertThat(readPathPairList(result.fileListLocation()))
        .extracting(Tuple2::_2)
        .as("Only c's manifest and file are copied")
        .contains(
            targetPath(sourceTable, addedManifest(sourceTable, snapshotC).path()),
            targetPath(sourceTable, fileC.location()))
        .doesNotContain(
            targetPath(sourceTable, rewrittenManifest.path()),
            targetPath(sourceTable, fileA.location()));

    copyTableFiles(result);
    assertEquals(
        "Rows should match after incremental copy",
        rowsSorted(location, "c1"),
        rowsSorted(targetTableLocation(), "c1"));
  }

  @Test
  void incrementalCopyAfterMergeAppendSkipsFilesAlreadyInTarget() throws Exception {
    String location = newTableLocation();
    Table sourceTable =
        createTableWithSnapshots(
            location, 0, ImmutableMap.of(TableProperties.MANIFEST_MIN_MERGE_COUNT, "2"));
    DataFile fileA = writeDataFile(sourceTable, "a.parquet", 1);
    sourceTable.newAppend().appendFile(fileA).commit();
    long snapshotA = sourceTable.currentSnapshot().snapshotId();
    DataFile fileB = writeDataFile(sourceTable, "b.parquet", 2);
    sourceTable.newAppend().appendFile(fileB).commit();
    actions().expireSnapshots(sourceTable).expireSnapshotId(snapshotA).execute();
    sourceTable.refresh();
    copyTableFiles(
        actions()
            .rewriteTablePath(sourceTable)
            .rewriteLocationPrefix(sourceTable.location(), targetTableLocation())
            .stagingLocation(stagingLocation())
            .execute());
    String startVersion = fileName(currentMetadata(sourceTable).metadataFileLocation());

    // the merge moves a into a new manifest, where its entry keeps the expired snapshot's ID
    DataFile fileC = writeDataFile(sourceTable, "c.parquet", 3);
    sourceTable.newAppend().appendFile(fileC).commit();

    RewriteTablePath.Result result =
        actions()
            .rewriteTablePath(sourceTable)
            .rewriteLocationPrefix(sourceTable.location(), targetTableLocation())
            .stagingLocation(stagingLocation())
            .startVersion(startVersion)
            .execute();

    assertThat(result)
        .hasVersionFiles(1)
        .hasManifestLists(1)
        .hasManifests(1)
        .hasContentFiles(1)
        .hasNoOtherFiles();
    assertThat(readPathPairList(result.fileListLocation()))
        .extracting(Tuple2::_2)
        .contains(targetPath(sourceTable, fileC.location()))
        .doesNotContain(
            targetPath(sourceTable, fileA.location()), targetPath(sourceTable, fileB.location()));

    copyTableFiles(result);
    assertEquals(
        "Rows should match after incremental copy",
        rowsSorted(location, "c1"),
        rowsSorted(targetTableLocation(), "c1"));
  }

  @Test
  void targetTableRecordsTargetLengthOfManifestsFromEarlierCopy() throws Exception {
    String longerTargetLocation = targetTableLocation() + "a/target/prefix/longer/than/the/source";
    Table targetTable = copyToTarget(table, longerTargetLocation);
    appendDataFile(table, "c.parquet", 3);

    RewriteTablePath.Result result =
        actions()
            .rewriteTablePath(table)
            .rewriteLocationPrefix(table.location(), longerTargetLocation)
            .targetTable(targetTable)
            .execute();

    assertThat(result)
        .hasVersionFiles(1)
        .hasManifestLists(1)
        .hasManifests(1)
        .hasContentFiles(1)
        .hasNoOtherFiles();
    copyTableFiles(result);
    assertManifestLengthsMatchOnDisk(TABLES.load(longerTargetLocation));
    assertEquals(
        "Rows should match after the resumed copy",
        rowsSorted(table.location(), "c1"),
        rowsSorted(longerTargetLocation, "c1"));
  }

  @Test
  void targetTableRecordsOnDiskLengthOfManifestRecordedWithSourceLength() throws Exception {
    String longerTargetLocation = targetTableLocation() + "a/target/prefix/longer/than/the/source";
    copyToTarget(table, longerTargetLocation);
    String copiedVersion = fileName(currentMetadata(table).metadataFileLocation());
    appendDataFile(table, "c.parquet", 3);
    table.expireSnapshots().expireOlderThan(table.currentSnapshot().timestampMillis() + 1).commit();
    copyTableFiles(
        actions()
            .rewriteTablePath(table)
            .rewriteLocationPrefix(table.location(), longerTargetLocation)
            .startVersion(copiedVersion)
            .stagingLocation(stagingLocation())
            .execute());
    Table targetTable = TABLES.load(longerTargetLocation);
    assertThat(targetTable.snapshots())
        .as("no snapshot of the complete copy should be left to record the target length")
        .hasSize(1);
    long currentSnapshotId = targetTable.currentSnapshot().snapshotId();
    assertThat(targetTable.currentSnapshot().allManifests(targetTable.io()))
        .as("the copy from a start version should have recorded the source length")
        .filteredOn(manifest -> manifest.snapshotId() != currentSnapshotId)
        .isNotEmpty()
        .allSatisfy(
            manifest ->
                assertThat(manifest.length())
                    .isNotEqualTo(targetTable.io().newInputFile(manifest.path()).getLength()));
    appendDataFile(table, "d.parquet", 4);

    RewriteTablePath.Result result =
        actions()
            .rewriteTablePath(table)
            .rewriteLocationPrefix(table.location(), longerTargetLocation)
            .targetTable(targetTable)
            .execute();

    assertThat(result)
        .hasVersionFiles(1)
        .hasManifestLists(1)
        .hasManifests(1)
        .hasContentFiles(1)
        .hasNoOtherFiles();
    copyTableFiles(result);
    Table resumed = TABLES.load(longerTargetLocation);
    assertThat(resumed.currentSnapshot().allManifests(resumed.io()))
        .allSatisfy(
            manifest ->
                assertThat(manifest.length())
                    .as("manifest_length of %s must match its size at the target", manifest.path())
                    .isEqualTo(resumed.io().newInputFile(manifest.path()).getLength()));
    assertEquals(
        "Rows should match after the resumed copy",
        rowsSorted(table.location(), "c1"),
        rowsSorted(longerTargetLocation, "c1"));
  }

  @Test
  void targetTableResumesAfterItsVersionLeftSourceMetadataLog() throws Exception {
    Table targetTable = copyToTarget(table, targetTableLocation());
    table.updateProperties().set(TableProperties.METADATA_PREVIOUS_VERSIONS_MAX, "1").commit();
    appendDataFile(table, "c.parquet", 3);
    assertThat(currentMetadata(table).previousFiles())
        .as("the target table's version should have left the source metadata log")
        .extracting(entry -> fileName(entry.file()))
        .doesNotContain(fileName(currentMetadata(targetTable).metadataFileLocation()));

    RewriteTablePath.Result result =
        actions()
            .rewriteTablePath(table)
            .rewriteLocationPrefix(table.location(), targetTableLocation())
            .targetTable(targetTable)
            .execute();

    assertThat(result)
        .hasVersionFiles(2)
        .hasManifestLists(1)
        .hasManifests(1)
        .hasContentFiles(1)
        .hasNoOtherFiles();
    copyTableFiles(result);
    assertManifestLengthsMatchOnDisk(TABLES.load(targetTableLocation()));
    assertEquals(
        "Rows should match after the resumed copy",
        rowsSorted(table.location(), "c1"),
        rowsSorted(targetTableLocation(), "c1"));
  }

  @Test
  void targetTableResumesWithPrefixesAboveTableLocations() throws Exception {
    String sourcePrefix = newTableLocation();
    String targetPrefix = targetTableLocation();
    String targetLocation = targetPrefix + "db/tbl";
    Table sourceTable = createATableWith2Snapshots(sourcePrefix + "db/tbl");
    copyTableFiles(
        actions()
            .rewriteTablePath(sourceTable)
            .rewriteLocationPrefix(sourcePrefix, targetPrefix)
            .stagingLocation(stagingLocation())
            .execute());
    Table targetTable = TABLES.load(targetLocation);
    appendDataFile(sourceTable, "c.parquet", 3);

    RewriteTablePath.Result result =
        actions()
            .rewriteTablePath(sourceTable)
            .rewriteLocationPrefix(sourcePrefix, targetPrefix)
            .targetTable(targetTable)
            .execute();

    assertThat(result)
        .hasVersionFiles(1)
        .hasManifestLists(1)
        .hasManifests(1)
        .hasContentFiles(1)
        .hasNoOtherFiles();
    copyTableFiles(result);
    assertManifestLengthsMatchOnDisk(TABLES.load(targetLocation));
    assertEquals(
        "Rows should match after the resumed copy",
        rowsSorted(sourceTable.location(), "c1"),
        rowsSorted(targetLocation, "c1"));
  }

  @Test
  void targetTableCopiedFromAnotherTableIsRejected() throws Exception {
    Table otherTable = createATableWith2Snapshots(newTableLocation());
    Table targetTable = copyToTarget(otherTable, targetTableLocation());

    assertThatThrownBy(
            () ->
                actions()
                    .rewriteTablePath(table)
                    .rewriteLocationPrefix(table.location(), targetTableLocation())
                    .targetTable(targetTable)
                    .execute())
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage(
            "Cannot resume from target table %s: UUID %s does not match the source table UUID %s",
            targetTable.name(), targetTable.uuid(), table.uuid());
  }

  @Test
  void targetTableAtAnotherLocationThanTargetPrefixIsRejected() throws Exception {
    Table targetTable = copyToTarget(table, targetTableLocation());
    String otherLocation = targetTableLocation() + "other-copy";

    assertThatThrownBy(
            () ->
                actions()
                    .rewriteTablePath(table)
                    .rewriteLocationPrefix(table.location(), otherLocation)
                    .targetTable(targetTable)
                    .execute())
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage(
            "Cannot resume from target table %s: location %s does not match the rewritten source"
                + " location %s",
            targetTable.name(), targetTable.location(), otherLocation);
  }

  @Test
  void targetTableMatchingSourceVersionByNameOnlyIsRejected() throws Exception {
    Table targetTable = copyToTarget(table, targetTableLocation());
    targetTable.updateProperties().set("changed-at-target", "true").commit();
    appendDataFile(table, "c.parquet", 3);
    String targetVersion = fileName(currentMetadata(targetTable).metadataFileLocation());
    assertThat(targetVersion)
        .as("the target's own commit should have taken the name of the source's next version")
        .isEqualTo(fileName(currentMetadata(table).metadataFileLocation()));

    assertThatThrownBy(
            () ->
                actions()
                    .rewriteTablePath(table)
                    .rewriteLocationPrefix(table.location(), targetTableLocation())
                    .targetTable(targetTable)
                    .execute())
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage(
            "Cannot resume from target table %s: current snapshot %s does not match %s in source"
                + " version %s",
            targetTable.name(),
            targetTable.currentSnapshot().snapshotId(),
            table.currentSnapshot().snapshotId(),
            targetVersion);
  }

  @Test
  void targetTableMissingManifestFromEarlierCopyIsRejected() throws Exception {
    Table sourceTable = createTableWithSnapshots(newTableLocation(), 1);
    Table targetTable = copyToTarget(sourceTable, targetTableLocation());
    ManifestFile copiedManifest =
        Iterables.getOnlyElement(sourceTable.currentSnapshot().allManifests(sourceTable.io()));
    String missingManifest = targetPath(sourceTable, copiedManifest.path());
    targetTable.io().deleteFile(missingManifest);
    appendDataFile(sourceTable, "c.parquet", 3);

    assertThatThrownBy(
            () ->
                actions()
                    .rewriteTablePath(sourceTable)
                    .rewriteLocationPrefix(sourceTable.location(), targetTableLocation())
                    .targetTable(targetTable)
                    .execute())
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage(
            "Cannot resume from target table %s: missing manifest %s",
            targetTable.name(), missingManifest);
  }

  @Test
  void targetTableWithStartVersionIsRejected() {
    assertThatThrownBy(
            () ->
                actions()
                    .rewriteTablePath(table)
                    .rewriteLocationPrefix(table.location(), targetTableLocation())
                    .startVersion("v2.metadata.json")
                    .targetTable(table)
                    .execute())
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage(
            "Cannot set both start version (%s) and target table (%s)",
            "v2.metadata.json", table.name());
  }

  @Test
  void targetTableWithoutCommittedVersionIsRejected() throws IOException {
    Table uncommittedTable =
        TABLES.buildTable(targetTableLocation(), SCHEMA).createTransaction().table();

    assertThatThrownBy(
            () ->
                actions()
                    .rewriteTablePath(table)
                    .rewriteLocationPrefix(table.location(), targetTableLocation())
                    .targetTable(uncommittedTable)
                    .execute())
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage(
            "Cannot resume from target table %s: no committed metadata version",
            uncommittedTable.name());
  }

  @Test
  void targetTableAtCurrentVersionCopiesNothing() throws Exception {
    Table targetTable = copyToTarget(table, targetTableLocation());

    RewriteTablePath.Result result =
        actions()
            .rewriteTablePath(table)
            .rewriteLocationPrefix(table.location(), targetTableLocation())
            .targetTable(targetTable)
            .execute();

    assertThat(result).hasVersionFiles(0).hasNoOtherFiles();
  }

  @Test
  void startVersionAtCurrentVersionCopiesNothing() throws IOException {
    RewriteTablePath.Result result =
        actions()
            .rewriteTablePath(table)
            .rewriteLocationPrefix(table.location(), targetTableLocation())
            .startVersion(fileName(currentMetadata(table).metadataFileLocation()))
            .execute();

    assertThat(result).hasVersionFiles(0).hasNoOtherFiles();
  }

  @Test
  void targetTableWithoutSnapshotsResumesFromItsVersion() throws Exception {
    Table sourceTable = createTableWithSnapshots(newTableLocation(), 0);
    Table targetTable = copyToTarget(sourceTable, targetTableLocation());
    appendDataFile(sourceTable, "a.parquet", 1);

    RewriteTablePath.Result result =
        actions()
            .rewriteTablePath(sourceTable)
            .rewriteLocationPrefix(sourceTable.location(), targetTableLocation())
            .targetTable(targetTable)
            .execute();

    assertThat(result)
        .hasVersionFiles(1)
        .hasManifestLists(1)
        .hasManifests(1)
        .hasContentFiles(1)
        .hasNoOtherFiles();
    copyTableFiles(result);
    assertManifestLengthsMatchOnDisk(TABLES.load(targetTableLocation()));
    assertEquals(
        "Rows should match after the resumed copy",
        rowsSorted(sourceTable.location(), "c1"),
        rowsSorted(targetTableLocation(), "c1"));
  }

  private Table copyToTarget(Table sourceTable, String targetLocation) throws Exception {
    copyTableFiles(
        actions()
            .rewriteTablePath(sourceTable)
            .rewriteLocationPrefix(sourceTable.location(), targetLocation)
            .stagingLocation(stagingLocation())
            .execute());
    return TABLES.load(targetLocation);
  }

  private Table copyMetastoreTableToTarget(Table sourceTable, String sourceLocation)
      throws Exception {
    copyTableFiles(
        actions()
            .rewriteTablePath(sourceTable)
            .rewriteLocationPrefix(sourceLocation, targetTableLocation())
            .stagingLocation(stagingLocation())
            .execute());
    return newStaticTable(
        targetPath(sourceTable, currentMetadata(sourceTable).metadataFileLocation()),
        sourceTable.io());
  }

  private DataFile appendDataFile(Table tbl, String fileName, int value) throws IOException {
    DataFile file = writeDataFile(tbl, fileName, value);
    tbl.newFastAppend().appendFile(file).commit();
    return file;
  }

  private DataFile writeDataFile(Table tbl, String fileName, int value) throws IOException {
    Record record = GenericRecord.create(SCHEMA);
    return FileHelpers.writeDataFile(
        tbl,
        tbl.io().newOutputFile(tbl.locationProvider().newDataLocation(fileName)),
        ImmutableList.of(record.copy(ImmutableMap.of("c1", value, "c2", "X", "c3", "Y"))));
  }

  private ManifestFile addedManifest(Table tbl, long snapshotId) {
    return Iterables.getOnlyElement(
        tbl.currentSnapshot().dataManifests(tbl.io()).stream()
            .filter(manifest -> manifest.snapshotId() == snapshotId)
            .collect(Collectors.toList()));
  }

  private String targetPath(Table sourceTable, String sourceLocation) throws IOException {
    return RewriteTablePathUtil.newPath(
        sourceLocation, sourceTable.location(), targetTableLocation());
  }

  @Test
  public void testTableWith3Snapshots(@TempDir Path location1, @TempDir Path location2)
      throws Exception {
    String location = newTableLocation();
    Table tableWith3Snaps = createTableWithSnapshots(location, 3);
    RewriteTablePath.Result result =
        actions()
            .rewriteTablePath(tableWith3Snaps)
            .rewriteLocationPrefix(location, toAbsolute(location1))
            .startVersion("v2.metadata.json")
            .execute();

    assertThat(result)
        .hasVersionFiles(2)
        .hasManifestLists(2)
        .hasManifests(2)
        .hasContentFiles(2)
        .hasNoOtherFiles();

    // start from the first version
    RewriteTablePath.Result result1 =
        actions()
            .rewriteTablePath(tableWith3Snaps)
            .rewriteLocationPrefix(location, toAbsolute(location2))
            .startVersion("v1.metadata.json")
            .execute();

    assertThat(result1)
        .hasVersionFiles(3)
        .hasManifestLists(3)
        .hasManifests(3)
        .hasContentFiles(3)
        .hasNoOtherFiles();
  }

  @Test
  public void testFullTableRewritePath() throws Exception {
    RewriteTablePath.Result result =
        actions()
            .rewriteTablePath(table)
            .rewriteLocationPrefix(tableLocation, targetTableLocation())
            .execute();

    assertThat(result)
        .hasVersionFiles(3)
        .hasManifestLists(2)
        .hasManifests(2)
        .hasContentFiles(2)
        .hasNoOtherFiles();
  }

  @Test
  public void testManifestRewriteAndIncrementalCopy() throws Exception {
    RewriteTablePath.Result initialResult =
        actions()
            .rewriteTablePath(table)
            .rewriteLocationPrefix(table.location(), targetTableLocation())
            .stagingLocation(stagingLocation())
            .execute();
    assertThat(initialResult)
        .hasVersionFiles(3)
        .hasManifestLists(2)
        .hasManifests(2)
        .hasContentFiles(2)
        .hasNoOtherFiles();

    // rewrite manifest without change data files
    RewriteManifests.Result rewriteManifestResult = actions().rewriteManifests(table).execute();
    int addedManifest = Iterables.size(rewriteManifestResult.addedManifests());

    // only move version v4, which is the version generated by rewrite manifest
    RewriteTablePath.Result postReweiteResult =
        actions()
            .rewriteTablePath(table)
            .rewriteLocationPrefix(table.location(), targetTableLocation())
            .stagingLocation(stagingLocation())
            .startVersion("v3.metadata.json")
            .execute();

    // no data files need to move
    assertThat(postReweiteResult)
        .hasVersionFiles(1)
        .hasManifestLists(1)
        .hasManifests(addedManifest)
        .hasNoOtherFiles();
  }

  @Test
  public void testDeleteDataFile() throws Exception {
    List<String> validDataFiles =
        spark
            .read()
            .format("iceberg")
            .load(table.location() + "#files")
            .select("file_path")
            .as(Encoders.STRING())
            .collectAsList();

    table.newDelete().deleteFile(validDataFiles.stream().findFirst().get()).commit();

    RewriteTablePath.Result result =
        actions()
            .rewriteTablePath(table)
            .rewriteLocationPrefix(table.location(), targetTableLocation())
            .stagingLocation(stagingLocation())
            .execute();

    assertThat(result)
        .hasVersionFiles(4)
        .hasManifestLists(3)
        .hasManifests(3)
        .hasContentFiles(2)
        .hasNoOtherFiles();

    // copy the metadata files and data files
    copyTableFiles(result);
    assertManifestLengthsMatchOnDisk(TABLES.load(targetTableLocation()));

    // verify data rows
    Dataset<Row> resultDF = spark.read().format("iceberg").load(targetTableLocation());
    assertThat(resultDF.as(Encoders.bean(ThreeColumnRecord.class)).collectAsList())
        .as("There are only one row left since we deleted a data file")
        .hasSize(1);
  }

  @Test
  public void testPositionDeletesParquet() throws Exception {
    runPositionDeletesTest("parquet");
  }

  @Test
  public void testPositionDeletesAvro() throws Exception {
    runPositionDeletesTest("avro");
  }

  @Test
  public void testPositionDeletesOrc() throws Exception {
    runPositionDeletesTest("orc");
  }

  private void runPositionDeletesTest(String fileFormat) throws Exception {
    assumeThat(formatVersion)
        .as("Delete files require format version 2+")
        .isGreaterThanOrEqualTo(2);

    Table tableWithPosDeletes =
        createTableWithSnapshots(
            tableDir.toFile().toURI().toString().concat("tableWithPosDeletes").concat(fileFormat),
            2,
            Map.of(TableProperties.DELETE_DEFAULT_FILE_FORMAT, fileFormat));

    List<Pair<CharSequence, Long>> deletes =
        Lists.newArrayList(
            Pair.of(
                SnapshotChanges.builderFor(tableWithPosDeletes)
                    .build()
                    .addedDataFiles()
                    .iterator()
                    .next()
                    .location(),
                0L));

    File file =
        new File(
            removePrefix(
                tableWithPosDeletes.location() + "/data/deeply/nested/deletes." + fileFormat));
    DeleteFile positionDeletes =
        FileHelpers.writeDeleteFile(
                tableWithPosDeletes,
                tableWithPosDeletes.io().newOutputFile(file.toURI().toString()),
                deletes,
                formatVersion)
            .first();

    tableWithPosDeletes.newRowDelta().addDeletes(positionDeletes).commit();

    assertThat(spark.read().format("iceberg").load(tableWithPosDeletes.location()).collectAsList())
        .hasSize(1);

    RewriteTablePath.Result result =
        actions()
            .rewriteTablePath(tableWithPosDeletes)
            .stagingLocation(stagingLocation())
            .rewriteLocationPrefix(tableWithPosDeletes.location(), targetTableLocation())
            .execute();

    // We have one more snapshot, an additional manifest list, and a new (delete) manifest,
    // and an additional position delete
    assertThat(result)
        .hasVersionFiles(4)
        .hasManifestLists(3)
        .hasManifests(3)
        .hasContentFiles(3)
        .hasNoOtherFiles();

    // copy the metadata files and data files
    copyTableFiles(result);
    assertManifestLengthsMatchOnDisk(TABLES.load(targetTableLocation()));

    // Positional delete affects a single row, so only one row must remain
    assertThat(spark.read().format("iceberg").load(targetTableLocation()).collectAsList())
        .hasSize(1);
  }

  @Test
  public void testPositionDeletesAcrossFiles() throws Exception {
    assumeThat(formatVersion)
        .as("Can't write multiple deletes into a single v3 delete file")
        .isEqualTo(2);
    Stream<DataFile> allFiles =
        StreamSupport.stream(table.snapshots().spliterator(), false)
            .flatMap(
                s ->
                    StreamSupport.stream(
                        SnapshotChanges.builderFor(table)
                            .snapshot(s)
                            .build()
                            .addedDataFiles()
                            .spliterator(),
                        false));
    List<Pair<CharSequence, Long>> deletes =
        allFiles.map(f -> Pair.of((CharSequence) f.location(), 0L)).collect(Collectors.toList());

    // a single position delete with two entries
    assertThat(deletes).hasSize(2);

    File file = new File(removePrefix(table.location() + "/data/deeply/nested/file.parquet"));
    DeleteFile positionDeletes =
        FileHelpers.writeDeleteFile(
                table, table.io().newOutputFile(file.toURI().toString()), deletes, formatVersion)
            .first();

    table.newRowDelta().addDeletes(positionDeletes).commit();

    assertThat(spark.read().format("iceberg").load(table.location()).collectAsList()).isEmpty();

    RewriteTablePath.Result result =
        actions()
            .rewriteTablePath(table)
            .stagingLocation(stagingLocation())
            .rewriteLocationPrefix(table.location(), targetTableLocation())
            .execute();

    // We have one more snapshot, an additional manifest list, and a new (delete) manifest,
    // and an additional position delete
    assertThat(result)
        .hasVersionFiles(4)
        .hasManifestLists(3)
        .hasManifests(3)
        .hasContentFiles(3)
        .hasNoOtherFiles();

    // copy the metadata files and data files
    copyTableFiles(result);
    assertManifestLengthsMatchOnDisk(TABLES.load(targetTableLocation()));

    assertThat(spark.read().format("iceberg").load(targetTableLocation()).collectAsList())
        .isEmpty();
  }

  /**
   * Test for https://github.com/apache/iceberg/issues/14814
   *
   * <p>This test verifies that rewrite_table_path correctly deduplicates delete files when the same
   * delete file appears in multiple manifests. Without the DeleteFileSet fix, this test would fail
   * with AlreadyExistsException because DeleteFile objects don't override equals() and the same
   * file would be processed multiple times.
   *
   * <p>The test creates a scenario where the same delete file is added to multiple snapshots,
   * causing it to appear in multiple manifest entries. When these manifests are processed, the same
   * delete file is returned as different object instances which need proper deduplication.
   */
  @Test
  public void testPositionDeletesDeduplication() throws Exception {
    // Format versions 3 and 4 use Deletion Vectors stored in Puffin files, which have different
    // validation rules that prevent adding the same delete file multiple times
    assumeThat(formatVersion)
        .as("Format versions 3+ use DVs with different validation rules")
        .isEqualTo(2);

    Table tableWithPosDeletes =
        createTableWithSnapshots(
            tableDir.toFile().toURI().toString().concat("tableWithDuplicateDeletes"),
            2,
            Map.of(TableProperties.DELETE_DEFAULT_FILE_FORMAT, "parquet"));

    // Get a data file to create position deletes for
    DataFile dataFile =
        tableWithPosDeletes
            .currentSnapshot()
            .addedDataFiles(tableWithPosDeletes.io())
            .iterator()
            .next();

    // Create a position delete file
    List<Pair<CharSequence, Long>> deletes = Lists.newArrayList(Pair.of(dataFile.location(), 0L));
    File deleteFile =
        new File(
            removePrefix(tableWithPosDeletes.location() + "/data/deeply/nested/deletes.parquet"));
    DeleteFile positionDeletes =
        FileHelpers.writeDeleteFile(
                tableWithPosDeletes,
                tableWithPosDeletes.io().newOutputFile(deleteFile.toURI().toString()),
                deletes,
                formatVersion)
            .first();

    tableWithPosDeletes.newRowDelta().addDeletes(positionDeletes).commit();

    // Add the SAME delete file AGAIN in a second snapshot - this creates a duplicate entry
    // in a new manifest, which will cause duplicate DeleteFile objects when processing
    tableWithPosDeletes.newRowDelta().addDeletes(positionDeletes).commit();

    // This should NOT throw AlreadyExistsException
    RewriteTablePath.Result result =
        actions()
            .rewriteTablePath(tableWithPosDeletes)
            .stagingLocation(stagingLocation())
            .rewriteLocationPrefix(tableWithPosDeletes.location(), targetTableLocation())
            .execute();

    assertThat(result)
        .as("Should have rewritten exactly 1 delete file after deduplication")
        .hasRewrittenDeleteFilePaths(1);
  }

  // Regression test: when the same position delete file is referenced from manifests in different
  // snapshots, it must be rewritten once and the resulting size stamped consistently into every
  // manifest that references it. The delete file is enumerated and deduped by path before the
  // rewrite, so its measured size is shared across all referencing delete manifests.
  @Test
  public void testSharedDeleteFileSizeAcrossManifests() throws Exception {
    assumeThat(formatVersion)
        .as("Format versions 3+ use DVs with different validation rules")
        .isEqualTo(2);

    Table tableWithPosDeletes =
        createTableWithSnapshots(
            tableDir.toFile().toURI().toString().concat("tableWithSharedDelete"),
            1,
            Map.of(TableProperties.DELETE_DEFAULT_FILE_FORMAT, "parquet"));

    DataFile dataFile =
        tableWithPosDeletes
            .currentSnapshot()
            .addedDataFiles(tableWithPosDeletes.io())
            .iterator()
            .next();

    List<Pair<CharSequence, Long>> deletes = Lists.newArrayList(Pair.of(dataFile.location(), 0L));
    File deleteFile =
        new File(
            removePrefix(tableWithPosDeletes.location() + "/data/deeply/nested/deletes.parquet"));
    DeleteFile positionDeletes =
        FileHelpers.writeDeleteFile(
                tableWithPosDeletes,
                tableWithPosDeletes.io().newOutputFile(deleteFile.toURI().toString()),
                deletes,
                formatVersion)
            .first();

    tableWithPosDeletes.newRowDelta().addDeletes(positionDeletes).commit();
    tableWithPosDeletes.newRowDelta().addDeletes(positionDeletes).commit();

    RewriteTablePath.Result result =
        actions()
            .rewriteTablePath(tableWithPosDeletes)
            .stagingLocation(stagingLocation())
            .rewriteLocationPrefix(tableWithPosDeletes.location(), targetTableLocation())
            .execute();
    copyTableFiles(result);

    Table targetTable = TABLES.load(targetTableLocation());
    assertManifestLengthsMatchOnDisk(targetTable);
    List<ManifestFile> deleteManifests =
        targetTable.currentSnapshot().deleteManifests(targetTable.io());
    assertThat(deleteManifests)
        .as("Expected the shared delete file to be referenced by multiple manifests")
        .hasSizeGreaterThanOrEqualTo(2);
    for (ManifestFile manifest : deleteManifests) {
      try (ManifestReader<DeleteFile> reader =
          ManifestFiles.readDeleteManifest(manifest, targetTable.io(), targetTable.specs())) {
        for (DeleteFile df : reader) {
          long manifestSize = df.fileSizeInBytes();
          long actualSize = targetTable.io().newInputFile(df.location()).getLength();
          assertThat(manifestSize)
              .as(
                  "file_size_in_bytes in rewritten manifest should match actual file size for %s",
                  df.location())
              .isEqualTo(actualSize);
        }
      }
    }
  }

  // Regression test: a single delete manifest can reference multiple distinct position delete
  // files, and each entry must be stamped with its own rewritten size. The two delete files carry
  // a different number of records so they rewrite to different sizes, which catches a per-path size
  // map that collapses entries to a single size or falls back to the stale original size.
  @Test
  public void testMultipleDistinctDeleteFileSizesAfterRewrite() throws Exception {
    assumeThat(formatVersion)
        .as("Format versions 3+ use DVs with different validation rules")
        .isEqualTo(2);

    Table tableWithPosDeletes =
        createTableWithSnapshots(
            tableDir.toFile().toURI().toString().concat("tableWithDistinctDeletes"),
            2,
            Map.of(TableProperties.DELETE_DEFAULT_FILE_FORMAT, "parquet"));

    List<DataFile> dataFiles = Lists.newArrayList();
    tableWithPosDeletes
        .snapshots()
        .forEach(
            snapshot -> snapshot.addedDataFiles(tableWithPosDeletes.io()).forEach(dataFiles::add));
    assertThat(dataFiles).as("Expected two data files to reference from deletes").hasSize(2);

    // One delete file holds a single record, the other holds two, so they rewrite to distinct
    // on-disk sizes.
    File smallDeleteFile =
        new File(
            removePrefix(
                tableWithPosDeletes.location() + "/data/deeply/nested/deletes-small.parquet"));
    DeleteFile smallDelete =
        FileHelpers.writeDeleteFile(
                tableWithPosDeletes,
                tableWithPosDeletes.io().newOutputFile(smallDeleteFile.toURI().toString()),
                Lists.newArrayList(Pair.of(dataFiles.get(0).location(), 0L)),
                formatVersion)
            .first();

    File largeDeleteFile =
        new File(
            removePrefix(
                tableWithPosDeletes.location() + "/data/deeply/nested/deletes-large.parquet"));
    DeleteFile largeDelete =
        FileHelpers.writeDeleteFile(
                tableWithPosDeletes,
                tableWithPosDeletes.io().newOutputFile(largeDeleteFile.toURI().toString()),
                Lists.newArrayList(
                    Pair.of(dataFiles.get(0).location(), 0L),
                    Pair.of(dataFiles.get(1).location(), 0L)),
                formatVersion)
            .first();

    tableWithPosDeletes.newRowDelta().addDeletes(smallDelete).addDeletes(largeDelete).commit();

    RewriteTablePath.Result result =
        actions()
            .rewriteTablePath(tableWithPosDeletes)
            .stagingLocation(stagingLocation())
            .rewriteLocationPrefix(tableWithPosDeletes.location(), targetTableLocation())
            .execute();
    copyTableFiles(result);

    Table targetTable = TABLES.load(targetTableLocation());
    assertManifestLengthsMatchOnDisk(targetTable);
    List<Long> rewrittenSizes = Lists.newArrayList();
    for (ManifestFile manifest : targetTable.currentSnapshot().deleteManifests(targetTable.io())) {
      try (ManifestReader<DeleteFile> reader =
          ManifestFiles.readDeleteManifest(manifest, targetTable.io(), targetTable.specs())) {
        for (DeleteFile df : reader) {
          long manifestSize = df.fileSizeInBytes();
          long actualSize = targetTable.io().newInputFile(df.location()).getLength();
          assertThat(manifestSize)
              .as(
                  "file_size_in_bytes in rewritten manifest should match actual file size for %s",
                  df.location())
              .isEqualTo(actualSize);
          rewrittenSizes.add(manifestSize);
        }
      }
    }

    assertThat(rewrittenSizes)
        .as(
            "The two distinct delete files should rewrite to distinct, independently recorded sizes")
        .hasSize(2)
        .doesNotHaveDuplicates();
  }

  // Regression test: rewriting delete file paths changes the file size (since the
  // embedded data file paths may differ in length), but file_size_in_bytes in the rewritten
  // manifest was not updated. Readers that use file_size_in_bytes to elide a stat() call may
  // fail.
  @Test
  public void testDeleteFileSizeInBytesAfterRewrite() throws Exception {
    assumeThat(formatVersion)
        .as("Delete files require format version 2+")
        .isGreaterThanOrEqualTo(2);

    List<Pair<CharSequence, Long>> deletes =
        Lists.newArrayList(
            Pair.of(
                SnapshotChanges.builderFor(table)
                    .build()
                    .addedDataFiles()
                    .iterator()
                    .next()
                    .location(),
                0L));

    File file = new File(removePrefix(table.location() + "/data/deeply/nested/deletes.parquet"));
    DeleteFile positionDeletes =
        FileHelpers.writeDeleteFile(
                table, table.io().newOutputFile(file.toURI().toString()), deletes, formatVersion)
            .first();
    table.newRowDelta().addDeletes(positionDeletes).commit();

    RewriteTablePath.Result result =
        actions()
            .rewriteTablePath(table)
            .stagingLocation(stagingLocation())
            .rewriteLocationPrefix(table.location(), targetTableLocation())
            .execute();
    copyTableFiles(result);

    Table targetTable = TABLES.load(targetTableLocation());
    assertManifestLengthsMatchOnDisk(targetTable);
    for (ManifestFile manifest : targetTable.currentSnapshot().deleteManifests(targetTable.io())) {
      try (ManifestReader<DeleteFile> reader =
          ManifestFiles.readDeleteManifest(manifest, targetTable.io(), targetTable.specs())) {
        for (DeleteFile df : reader) {
          long manifestSize = df.fileSizeInBytes();
          long actualSize = targetTable.io().newInputFile(df.location()).getLength();
          assertThat(manifestSize)
              .as(
                  "file_size_in_bytes in rewritten manifest should match actual file size for %s",
                  df.location())
              .isEqualTo(actualSize);
        }
      }
    }
  }

  // Regression test: a single Puffin file can hold multiple DVs (one blob per data file)
  // referenced by distinct DeleteFile entries that share the same location. The rewrite must
  // rewrite
  // the physical Puffin file once (rather than colliding on the staging path) and stamp the
  // rewritten size into every referencing manifest entry.
  @Test
  public void testSharedPuffinDeleteFileSizeAfterRewrite() throws Exception {
    assumeThat(formatVersion)
        .as("DVs are introduced in v3; v4 writes parquet manifests the test setup cannot read")
        .isEqualTo(3);

    Table tableWithDVs =
        createTableWithSnapshots(
            tableDir.toFile().toURI().toString().concat("tableWithSharedPuffin"), 2);

    List<String> dataFilePaths = Lists.newArrayList();
    tableWithDVs
        .snapshots()
        .forEach(
            snapshot ->
                snapshot
                    .addedDataFiles(tableWithDVs.io())
                    .forEach(dataFile -> dataFilePaths.add(dataFile.location())));
    assertThat(dataFilePaths).as("Expected two data files to back two DVs").hasSize(2);

    List<DeleteFile> dvs = writeDVsForDataFiles(tableWithDVs, dataFilePaths);
    assertThat(dvs)
        .as("Both DVs should live in a single Puffin file")
        .hasSize(2)
        .allSatisfy(dv -> assertThat(dv.location()).isEqualTo(dvs.get(0).location()));

    RowDelta rowDelta = tableWithDVs.newRowDelta();
    dvs.forEach(rowDelta::addDeletes);
    rowDelta.commit();

    RewriteTablePath.Result result =
        actions()
            .rewriteTablePath(tableWithDVs)
            .stagingLocation(stagingLocation())
            .rewriteLocationPrefix(tableWithDVs.location(), targetTableLocation())
            .execute();
    assertThat(result)
        .as("Two DVs are two delete files with rewritten paths")
        .hasRewrittenDeleteFilePaths(2);
    copyTableFiles(result);

    Table targetTable = TABLES.load(targetTableLocation());
    assertManifestLengthsMatchOnDisk(targetTable);
    Set<String> rewrittenLocations = Sets.newHashSet();
    for (ManifestFile manifest : targetTable.currentSnapshot().deleteManifests(targetTable.io())) {
      try (ManifestReader<DeleteFile> reader =
          ManifestFiles.readDeleteManifest(manifest, targetTable.io(), targetTable.specs())) {
        for (DeleteFile df : reader) {
          rewrittenLocations.add(df.location());
          long actualSize = targetTable.io().newInputFile(df.location()).getLength();
          assertThat(df.fileSizeInBytes())
              .as("file_size_in_bytes should match the rewritten Puffin size for %s", df.location())
              .isEqualTo(actualSize);
        }
      }
    }
    assertThat(rewrittenLocations)
        .as("Both DVs should point at the single rewritten Puffin file")
        .hasSize(1);
  }

  // Writes one DV per data file path into a single Puffin file, returning the resulting DeleteFiles
  // (which share a location but carry distinct blob offsets).
  private List<DeleteFile> writeDVsForDataFiles(Table targetTable, List<String> dataFilePaths)
      throws IOException {
    OutputFileFactory fileFactory =
        OutputFileFactory.builderFor(targetTable, 1, 1).format(FileFormat.PUFFIN).build();
    DVFileWriter writer = new BaseDVFileWriter(fileFactory, p -> null);
    try (DVFileWriter closeableWriter = writer) {
      for (String path : dataFilePaths) {
        closeableWriter.delete(path, 0L, targetTable.spec(), (StructLike) null);
      }
    }

    return writer.result().deleteFiles();
  }

  @Test
  public void testEqualityDeletes() throws Exception {
    assumeThat(formatVersion)
        .as("Delete files require format version 2+")
        .isGreaterThanOrEqualTo(2);

    Table sourceTable = createTableWithSnapshots(newTableLocation(), 1);

    // Add more varied data
    List<ThreeColumnRecord> records =
        Lists.newArrayList(
            new ThreeColumnRecord(2, "AAAAAAAAAA", "AAAA"),
            new ThreeColumnRecord(3, "BBBBBBBBBB", "BBBB"),
            new ThreeColumnRecord(4, "CCCCCCCCCC", "CCCC"),
            new ThreeColumnRecord(5, "DDDDDDDDDD", "DDDD"));
    spark
        .createDataFrame(records, ThreeColumnRecord.class)
        .coalesce(1)
        .select("c1", "c2", "c3")
        .write()
        .format("iceberg")
        .mode("append")
        .save(newTableLocation());

    Schema deleteRowSchema = sourceTable.schema().select("c2");
    Record dataDelete = GenericRecord.create(deleteRowSchema);
    List<Record> dataDeletes =
        Lists.newArrayList(
            dataDelete.copy("c2", "AAAAAAAAAA"), dataDelete.copy("c2", "CCCCCCCCCC"));
    File file = new File(removePrefix(sourceTable.location()) + "/data/deeply/nested/file.parquet");
    DeleteFile equalityDeletes =
        FileHelpers.writeDeleteFile(
            sourceTable,
            sourceTable.io().newOutputFile(file.toURI().toString()),
            TestHelpers.Row.of(0),
            dataDeletes,
            deleteRowSchema);
    sourceTable.newRowDelta().addDeletes(equalityDeletes).commit();

    RewriteTablePath.Result result =
        actions()
            .rewriteTablePath(sourceTable)
            .stagingLocation(stagingLocation())
            .rewriteLocationPrefix(newTableLocation(), targetTableLocation())
            .execute();

    // We have four metadata files: for the table creation, for the initial snapshot, for the
    // second append here, and for commit with equality deletes. Thus, we have three manifest lists.
    // We have a data file for each snapshot (two with data, one with equality deletes)
    assertThat(result)
        .hasVersionFiles(4)
        .hasManifestLists(3)
        .hasManifests(3)
        .hasContentFiles(3)
        .hasNoOtherFiles();

    // copy the metadata files and data files
    copyTableFiles(result);
    assertManifestLengthsMatchOnDisk(TABLES.load(targetTableLocation()));

    // Equality deletes affect three rows, so just two rows must remain
    assertThat(spark.read().format("iceberg").load(targetTableLocation()).collectAsList())
        .hasSize(2);
  }

  @Test
  public void testFullTableRewritePathWithDeletedVersionFiles() throws Exception {
    String location = newTableLocation();
    Table sourceTable = createTableWithSnapshots(location, 2);
    // expire the first snapshot
    Table staticTable = newStaticTable(location + "metadata/v2.metadata.json", table.io());
    int expiredManifestListCount = 1;
    ExpireSnapshots.Result expireResult =
        actions()
            .expireSnapshots(sourceTable)
            .expireSnapshotId(staticTable.currentSnapshot().snapshotId())
            .execute();
    assertThat(expireResult.deletedManifestListsCount()).isEqualTo(expiredManifestListCount);

    // create 100 more snapshots
    List<ThreeColumnRecord> records =
        Lists.newArrayList(new ThreeColumnRecord(1, "AAAAAAAAAA", "AAAA"));
    Dataset<Row> df = spark.createDataFrame(records, ThreeColumnRecord.class).coalesce(1);
    for (int i = 0; i < 100; i++) {
      df.select("c1", "c2", "c3").write().format("iceberg").mode("append").save(location);
    }
    sourceTable.refresh();

    // each iteration generate 1 version file, 1 manifest list, 1 manifest and 1 data file
    int totalIteration = 102;
    // v1/v2/v3.metadata.json has been deleted in v104.metadata.json, and there is no way to find
    // the first snapshot
    // from the version file history
    int missingVersionFile = 1;
    // the first snapshot cannot be found, but its data file is still live and is copied
    int missingDataFile = 0;
    RewriteTablePath.Result result =
        actions()
            .rewriteTablePath(sourceTable)
            .stagingLocation(stagingLocation())
            .rewriteLocationPrefix(location, targetTableLocation())
            .execute();

    assertThat(result)
        .hasVersionFiles(totalIteration - missingVersionFile)
        .hasManifestLists(totalIteration - expiredManifestListCount)
        .hasManifests(totalIteration)
        .hasContentFiles(totalIteration - missingDataFile)
        .hasNoOtherFiles();
  }

  @Test
  public void testRewritePathWithoutSnapshot() throws Exception {
    RewriteTablePath.Result result =
        actions()
            .rewriteTablePath(table)
            .rewriteLocationPrefix(tableLocation, newTableLocation())
            .endVersion("v1.metadata.json")
            .execute();

    // the only rebuilt file is v1.metadata.json since it contains no snapshot
    assertThat(result).hasVersionFiles(1).hasNoOtherFiles();
  }

  @Test
  public void testExpireSnapshotBeforeRewrite() throws Exception {
    // expire one snapshot
    actions().expireSnapshots(table).expireSnapshotId(table.currentSnapshot().parentId()).execute();

    RewriteTablePath.Result result =
        actions()
            .rewriteTablePath(table)
            .stagingLocation(stagingLocation())
            .rewriteLocationPrefix(table.location(), targetTableLocation())
            .execute();

    assertThat(result)
        .hasVersionFiles(4)
        .hasManifestLists(1)
        .hasManifests(2)
        .hasContentFiles(2)
        .hasNoOtherFiles();
  }

  @Test
  public void testRewritePathWithNonLiveEntry() throws Exception {
    String location = newTableLocation();
    // first overwrite generate 1 manifest and 1 data file
    // each subsequent overwrite on unpartitioned table generate 2 manifests and 1 data file
    Table tableWith3Snaps = createTableWithSnapshots(location, 3, Maps.newHashMap(), "overwrite");

    Snapshot oldest = SnapshotUtil.oldestAncestor(tableWith3Snaps);
    String oldestDataFilePath =
        Iterables.getOnlyElement(
                SnapshotChanges.builderFor(tableWith3Snaps)
                    .snapshot(tableWith3Snaps.snapshot(oldest.snapshotId()))
                    .build()
                    .addedDataFiles())
            .location();
    String deletedDataFilePathInTargetLocation =
        String.format("%sdata/%s", targetTableLocation(), fileName(oldestDataFilePath));

    // expire the oldest snapshot and remove oldest DataFile
    ExpireSnapshots.Result expireResult =
        actions().expireSnapshots(tableWith3Snaps).expireSnapshotId(oldest.snapshotId()).execute();
    assertThat(expireResult)
        .as("Should deleted 1 data files in root snapshot")
        .extracting(
            ExpireSnapshots.Result::deletedManifestListsCount,
            ExpireSnapshots.Result::deletedManifestsCount,
            ExpireSnapshots.Result::deletedDataFilesCount)
        .contains(1L, 1L, 1L);

    RewriteTablePath.Result result =
        actions()
            .rewriteTablePath(tableWith3Snaps)
            .stagingLocation(stagingLocation())
            .rewriteLocationPrefix(tableWith3Snaps.location(), targetTableLocation())
            .execute();

    // 5 version files include 1 table creation 3 overwrite and 1 snapshot expiration
    // 3 overwrites generate 3 manifest list and 5 manifests with 3 data files
    // snapshot expiration removed 1 of each
    assertThat(result)
        .hasVersionFiles(5)
        .hasManifestLists(2)
        .hasManifests(4)
        .hasContentFiles(2)
        .hasNoOtherFiles();

    // copy the metadata files and data files
    copyTableFiles(result);
    assertManifestLengthsMatchOnDisk(TABLES.load(targetTableLocation()));

    // expect deleted data file is excluded from rewrite and copy
    List<String> copiedDataFiles =
        spark
            .read()
            .format("iceberg")
            .load(targetTableLocation() + "#all_files")
            .select("file_path")
            .as(Encoders.STRING())
            .collectAsList();
    assertThat(copiedDataFiles).hasSize(2).doesNotContain(deletedDataFilePathInTargetLocation);

    // expect manifest entries still contain deleted entry
    List<String> copiedEntries =
        spark
            .read()
            .format("iceberg")
            .load(targetTableLocation() + "#all_entries")
            .filter("status == 2")
            .select("data_file.file_path")
            .as(Encoders.STRING())
            .collectAsList();
    assertThat(copiedEntries).contains(deletedDataFilePathInTargetLocation);
  }

  @Test
  public void testStartSnapshotWithoutValidSnapshot() throws Exception {
    // expire one snapshot
    actions().expireSnapshots(table).expireSnapshotId(table.currentSnapshot().parentId()).execute();

    assertThat(table.snapshots()).hasSize(1);

    RewriteTablePath.Result result =
        actions()
            .rewriteTablePath(table)
            .rewriteLocationPrefix(table.location(), targetTableLocation())
            .stagingLocation(stagingLocation())
            .startVersion("v2.metadata.json")
            .execute();

    // 2 metadata.json, 1 manifest list file, 1 manifest files
    assertThat(result)
        .hasVersionFiles(2)
        .hasManifestLists(1)
        .hasManifests(1)
        .hasContentFiles(1)
        .hasNoOtherFiles();
  }

  @Test
  public void testMoveTheVersionExpireSnapshot() throws Exception {
    // expire one snapshot
    actions().expireSnapshots(table).expireSnapshotId(table.currentSnapshot().parentId()).execute();

    // only move version v4, which is the version generated by snapshot expiration
    RewriteTablePath.Result result =
        actions()
            .rewriteTablePath(table)
            .rewriteLocationPrefix(table.location(), targetTableLocation())
            .stagingLocation(stagingLocation())
            .startVersion("v3.metadata.json")
            .execute();

    // only v4.metadata.json needs to move
    assertThat(result).hasVersionFiles(1).hasNoOtherFiles();
  }

  @Test
  public void testMoveVersionWithInvalidSnapshots() {
    // expire one snapshot
    Snapshot expiredSnapshot = table.snapshot(table.currentSnapshot().parentId());
    actions().expireSnapshots(table).expireSnapshotId(expiredSnapshot.snapshotId()).execute();

    assertThatThrownBy(
            () ->
                actions()
                    .rewriteTablePath(table)
                    .rewriteLocationPrefix(table.location(), newTableLocation())
                    .stagingLocation(stagingLocation())
                    .endVersion("v3.metadata.json")
                    .execute())
        .isInstanceOf(NotFoundException.class)
        .hasMessageContaining("Failed to open input stream for file")
        .hasMessageContaining(fileName(expiredSnapshot.manifestListLocation()));
  }

  @Test
  public void testRollBack() throws Exception {
    long secondSnapshotId = table.currentSnapshot().snapshotId();

    // roll back to the first snapshot(v2)
    table.manageSnapshots().setCurrentSnapshot(table.currentSnapshot().parentId()).commit();

    // add a new snapshot
    List<ThreeColumnRecord> records =
        Lists.newArrayList(new ThreeColumnRecord(1, "AAAAAAAAAA", "AAAA"));
    Dataset<Row> df = spark.createDataFrame(records, ThreeColumnRecord.class).coalesce(1);
    df.select("c1", "c2", "c3").write().format("iceberg").mode("append").save(table.location());

    table.refresh();

    // roll back to the second snapshot(v3)
    table.manageSnapshots().setCurrentSnapshot(secondSnapshotId).commit();

    RewriteTablePath.Result result =
        actions()
            .rewriteTablePath(table)
            .rewriteLocationPrefix(table.location(), newTableLocation())
            .stagingLocation(stagingLocation())
            .execute();
    assertThat(result)
        .hasVersionFiles(6)
        .hasManifestLists(3)
        .hasManifests(3)
        .hasContentFiles(3)
        .hasNoOtherFiles();
  }

  @Test
  public void testWriteAuditPublish() throws Exception {
    // enable WAP
    table.updateProperties().set(TableProperties.WRITE_AUDIT_PUBLISH_ENABLED, "true").commit();
    spark.conf().set("spark.wap.id", "1");

    // add a new snapshot without changing the current snapshot of the table
    List<ThreeColumnRecord> records =
        Lists.newArrayList(new ThreeColumnRecord(1, "AAAAAAAAAA", "AAAA"));
    Dataset<Row> df = spark.createDataFrame(records, ThreeColumnRecord.class).coalesce(1);
    df.select("c1", "c2", "c3").write().format("iceberg").mode("append").save(table.location());

    table.refresh();

    RewriteTablePath.Result result =
        actions()
            .rewriteTablePath(table)
            .rewriteLocationPrefix(table.location(), newTableLocation())
            .stagingLocation(stagingLocation())
            .execute();

    // There are 3 snapshots in total, although the current snapshot is the second one.
    assertThat(result)
        .hasVersionFiles(5)
        .hasManifestLists(3)
        .hasManifests(3)
        .hasContentFiles(3)
        .hasNoOtherFiles();
  }

  @Test
  public void testSchemaChange() throws Exception {
    // change the schema
    table.updateSchema().addColumn("c4", Types.StringType.get()).commit();

    // copy table
    RewriteTablePath.Result result =
        actions()
            .rewriteTablePath(table)
            .rewriteLocationPrefix(table.location(), newTableLocation())
            .stagingLocation(stagingLocation())
            .execute();

    // check the result
    assertThat(result)
        .hasVersionFiles(4)
        .hasManifestLists(2)
        .hasManifests(2)
        .hasContentFiles(2)
        .hasNoOtherFiles();
  }

  @Test
  public void testSnapshotIdInheritanceEnabled() throws Exception {
    String sourceTableLocation = newTableLocation();
    Map<String, String> properties = Maps.newHashMap();
    properties.put(TableProperties.SNAPSHOT_ID_INHERITANCE_ENABLED, "true");

    Table sourceTable = createTableWithSnapshots(sourceTableLocation, 2, properties);

    RewriteTablePath.Result result =
        actions()
            .rewriteTablePath(sourceTable)
            .stagingLocation(stagingLocation())
            .rewriteLocationPrefix(sourceTableLocation, targetTableLocation())
            .execute();

    assertThat(result)
        .hasVersionFiles(3)
        .hasManifestLists(2)
        .hasManifests(2)
        .hasContentFiles(2)
        .hasNoOtherFiles();
  }

  @Test
  public void testMetadataCompression() throws Exception {
    String sourceTableLocation = newTableLocation();
    Map<String, String> properties = Maps.newHashMap();
    properties.put(TableProperties.METADATA_COMPRESSION, "gzip");
    Table sourceTable = createTableWithSnapshots(sourceTableLocation, 2, properties);

    RewriteTablePath.Result result =
        actions()
            .rewriteTablePath(sourceTable)
            .rewriteLocationPrefix(sourceTableLocation, targetTableLocation())
            .endVersion("v2.gz.metadata.json")
            .execute();

    assertThat(result)
        .hasVersionFiles(2)
        .hasManifestLists(1)
        .hasManifests(1)
        .hasContentFiles(1)
        .hasNoOtherFiles();

    result =
        actions()
            .rewriteTablePath(sourceTable)
            .rewriteLocationPrefix(sourceTableLocation, targetTableLocation())
            .startVersion("v1.gz.metadata.json")
            .execute();

    assertThat(result)
        .hasVersionFiles(2)
        .hasManifestLists(2)
        .hasManifests(2)
        .hasContentFiles(2)
        .hasNoOtherFiles();
  }

  @Test
  public void testInvalidArgs() {
    RewriteTablePath actions = actions().rewriteTablePath(table);

    assertThatThrownBy(() -> actions.rewriteLocationPrefix("", null))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("Source prefix('') cannot be empty");

    assertThatThrownBy(() -> actions.rewriteLocationPrefix(null, null))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("Source prefix('null') cannot be empty");

    assertThatThrownBy(() -> actions.rewriteLocationPrefixes(ImmutableMap.of()))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("Invalid location prefixes: {}");

    assertThatThrownBy(() -> actions.stagingLocation(""))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("Staging location('') cannot be empty");

    assertThatThrownBy(() -> actions.stagingLocation(null))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("Staging location('null') cannot be empty");

    assertThatThrownBy(() -> actions.startVersion(null))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("Start version('null') cannot be empty");

    assertThatThrownBy(() -> actions.endVersion(" "))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("End version(' ') cannot be empty");

    assertThatThrownBy(() -> actions.endVersion(null))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("End version('null') cannot be empty");

    assertThatThrownBy(() -> actions.targetTable(null))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("Invalid target table: null");
  }

  @Test
  public void testTableWithManyPartitionStatisticFile() throws IOException {
    String sourceTableLocation = newTableLocation();
    Map<String, String> properties =
        ImmutableMap.of(TableProperties.FORMAT_VERSION, String.valueOf(formatVersion));
    String tableName = String.format("v%stblwithPartStats", formatVersion);
    Table sourceTable =
        createMetastoreTable(sourceTableLocation, properties, "default", tableName, 0, "c1");

    int iterations = 10;
    for (int i = 0; i < iterations; i++) {
      sql("insert into hive.default.%s values (%s, 'AAAAAAAAAA', 'AAAA')", tableName, i);
      sourceTable.refresh();
      actions().computePartitionStats(sourceTable).execute();
    }

    sourceTable.refresh();
    assertThat(sourceTable.partitionStatisticsFiles()).hasSize(iterations);

    String targetTableLocation = targetTableLocation();
    RewriteTablePath.Result result =
        actions()
            .rewriteTablePath(sourceTable)
            .rewriteLocationPrefix(sourceTableLocation, targetTableLocation)
            .execute();
    assertThat(result)
        .hasVersionFiles(iterations * 2 + 1)
        .hasManifestLists(iterations)
        .hasManifests(iterations)
        .hasPartitionStatisticsFiles(iterations)
        .hasContentFiles(iterations)
        .hasPartitionStatisticsFilesCopiedAsIs(sourceTableLocation, targetTableLocation)
        .hasNoOtherFiles();
  }

  @Test
  public void testTableWithManyStatisticFiles() throws IOException {
    String sourceTableLocation = newTableLocation();
    Map<String, String> properties =
        ImmutableMap.of(TableProperties.FORMAT_VERSION, String.valueOf(formatVersion));
    String tableName = String.format("v%stblwithmanystats", formatVersion);
    Table sourceTable =
        createMetastoreTable(sourceTableLocation, properties, "default", tableName, 0);

    int iterations = 10;
    for (int i = 0; i < iterations; i++) {
      sql("insert into hive.default.%s values (%s, 'AAAAAAAAAA', 'AAAA')", tableName, i);
      sourceTable.refresh();
      actions().computeTableStats(sourceTable).execute();
    }

    sourceTable.refresh();
    assertThat(sourceTable.statisticsFiles()).hasSize(iterations);

    RewriteTablePath.Result result =
        actions()
            .rewriteTablePath(sourceTable)
            .rewriteLocationPrefix(sourceTableLocation, targetTableLocation())
            .execute();

    assertThat(result)
        .hasVersionFiles(iterations * 2 + 1)
        .hasManifestLists(iterations)
        .hasManifests(iterations)
        .hasStatisticsFiles(iterations)
        .hasContentFiles(iterations)
        .hasNoOtherFiles();
  }

  @Test
  public void testStatisticsFileSourcePath() throws IOException {
    String sourceTableLocation = newTableLocation();
    Map<String, String> properties =
        ImmutableMap.of(TableProperties.FORMAT_VERSION, String.valueOf(formatVersion));
    String tableName = String.format("v%stblwithstats", formatVersion);
    Table sourceTable =
        createMetastoreTable(sourceTableLocation, properties, "default", tableName, 1);

    // Compute table statistics to generate a .stats file
    actions().computeTableStats(sourceTable).execute();

    assertThat(sourceTable.statisticsFiles())
        .as("Should include 1 statistics file after compute stats")
        .hasSize(1);

    String targetTableLocation = targetTableLocation();
    RewriteTablePath.Result result =
        actions()
            .rewriteTablePath(sourceTable)
            .rewriteLocationPrefix(sourceTableLocation, targetTableLocation)
            .execute();

    assertThat(result)
        .hasVersionFiles(3)
        .hasManifestLists(1)
        .hasManifests(1)
        .hasStatisticsFiles(1)
        .hasContentFiles(1)
        .hasStatisticsFilesCopiedAsIs(sourceTableLocation, targetTableLocation)
        .hasNoOtherFiles();
  }

  @Test
  void incrementalRewriteSkipsStatisticsFilesOfStartVersion() throws IOException {
    String sourceTableLocation = newTableLocation();
    Map<String, String> properties =
        ImmutableMap.of(TableProperties.FORMAT_VERSION, String.valueOf(formatVersion));
    String tableName = String.format("v%stblwithstartstats", formatVersion);
    Table sourceTable =
        createMetastoreTable(sourceTableLocation, properties, "default", tableName, 1, "c1");
    actions().computeTableStats(sourceTable).execute();
    actions().computePartitionStats(sourceTable).execute();
    sourceTable.refresh();
    String startVersion = fileName(currentMetadata(sourceTable).metadataFileLocation());

    sql("insert into hive.default.%s values (1, 'AAAAAAAAAA', 'AAAA')", tableName);
    sourceTable.refresh();

    RewriteTablePath.Result result =
        actions()
            .rewriteTablePath(sourceTable)
            .rewriteLocationPrefix(sourceTableLocation, targetTableLocation())
            .startVersion(startVersion)
            .execute();

    assertThat(result)
        .hasVersionFiles(1)
        .hasManifestLists(1)
        .hasManifests(1)
        .hasContentFiles(1)
        .hasNoOtherFiles();
  }

  @Test
  void targetTableSkipsStatisticsFilesAlreadyAtTarget() throws Exception {
    String sourceTableLocation = newTableLocation();
    Map<String, String> properties =
        ImmutableMap.of(TableProperties.FORMAT_VERSION, String.valueOf(formatVersion));
    String tableName = String.format("v%stblwithtargetstats", formatVersion);
    Table sourceTable =
        createMetastoreTable(sourceTableLocation, properties, "default", tableName, 1, "c1");
    actions().computeTableStats(sourceTable).execute();
    actions().computePartitionStats(sourceTable).execute();
    sourceTable.refresh();
    Table targetTable = copyMetastoreTableToTarget(sourceTable, sourceTableLocation);

    sql("insert into hive.default.%s values (1, 'AAAAAAAAAA', 'AAAA')", tableName);
    sourceTable.refresh();

    RewriteTablePath.Result result =
        actions()
            .rewriteTablePath(sourceTable)
            .rewriteLocationPrefix(sourceTableLocation, targetTableLocation())
            .targetTable(targetTable)
            .execute();

    assertThat(result)
        .hasVersionFiles(1)
        .hasManifestLists(1)
        .hasManifests(1)
        .hasContentFiles(1)
        .hasNoOtherFiles();
  }

  @Test
  void targetTableIncludesNewStatisticsFilesOfExistingSnapshot() throws Exception {
    String sourceTableLocation = newTableLocation();
    Map<String, String> properties =
        ImmutableMap.of(TableProperties.FORMAT_VERSION, String.valueOf(formatVersion));
    String tableName = String.format("v%stblwithnewtargetstats", formatVersion);
    Table sourceTable =
        createMetastoreTable(sourceTableLocation, properties, "default", tableName, 1, "c1");
    Table targetTable = copyMetastoreTableToTarget(sourceTable, sourceTableLocation);

    actions().computeTableStats(sourceTable).execute();
    actions().computePartitionStats(sourceTable).execute();
    sourceTable.refresh();

    RewriteTablePath.Result result =
        actions()
            .rewriteTablePath(sourceTable)
            .rewriteLocationPrefix(sourceTableLocation, targetTableLocation())
            .targetTable(targetTable)
            .execute();

    assertThat(result)
        .hasVersionFiles(2)
        .hasStatisticsFiles(1)
        .hasPartitionStatisticsFiles(1)
        .hasNoOtherFiles();
  }

  @Test
  void incrementalRewriteIncludesNewStatisticsFilesOfExistingSnapshot() throws IOException {
    String sourceTableLocation = newTableLocation();
    Map<String, String> properties =
        ImmutableMap.of(TableProperties.FORMAT_VERSION, String.valueOf(formatVersion));
    String tableName = String.format("v%stblwithnewstats", formatVersion);
    Table sourceTable =
        createMetastoreTable(sourceTableLocation, properties, "default", tableName, 1, "c1");
    String startVersion = fileName(currentMetadata(sourceTable).metadataFileLocation());

    actions().computeTableStats(sourceTable).execute();
    actions().computePartitionStats(sourceTable).execute();
    sourceTable.refresh();

    RewriteTablePath.Result result =
        actions()
            .rewriteTablePath(sourceTable)
            .rewriteLocationPrefix(sourceTableLocation, targetTableLocation())
            .startVersion(startVersion)
            .execute();

    assertThat(result)
        .hasVersionFiles(2)
        .hasStatisticsFiles(1)
        .hasPartitionStatisticsFiles(1)
        .hasNoOtherFiles();
  }

  @Test
  void rewriteSkipsStatisticsFilesOfExpiredSnapshots() throws IOException {
    String sourceTableLocation = newTableLocation();
    Map<String, String> properties =
        ImmutableMap.of(TableProperties.FORMAT_VERSION, String.valueOf(formatVersion));
    String tableName = String.format("v%stblwithexpiredstats", formatVersion);
    Table sourceTable =
        createMetastoreTable(sourceTableLocation, properties, "default", tableName, 1, "c1");
    actions().computeTableStats(sourceTable).execute();
    actions().computePartitionStats(sourceTable).execute();

    sql("insert into hive.default.%s values (1, 'AAAAAAAAAA', 'AAAA')", tableName);
    sourceTable.refresh();
    actions()
        .expireSnapshots(sourceTable)
        .retainLast(1)
        .expireOlderThan(sourceTable.currentSnapshot().timestampMillis())
        .execute();
    sourceTable.refresh();

    RewriteTablePath.Result result =
        actions()
            .rewriteTablePath(sourceTable)
            .rewriteLocationPrefix(sourceTableLocation, targetTableLocation())
            .execute();

    assertThat(result)
        .hasVersionFiles(6)
        .hasManifestLists(1)
        .hasManifests(2)
        .hasContentFiles(2)
        .hasNoOtherFiles();
  }

  @Test
  void rewriteSkipsReplacedStatisticsFiles() throws IOException {
    String sourceTableLocation = newTableLocation();
    Map<String, String> properties =
        ImmutableMap.of(TableProperties.FORMAT_VERSION, String.valueOf(formatVersion));
    String tableName = String.format("v%stblwithreplacedstats", formatVersion);
    Table sourceTable =
        createMetastoreTable(sourceTableLocation, properties, "default", tableName, 1);
    actions().computeTableStats(sourceTable).execute();
    actions().computeTableStats(sourceTable).execute();
    sourceTable.refresh();
    String currentStatisticsFile = Iterables.getOnlyElement(sourceTable.statisticsFiles()).path();

    RewriteTablePath.Result result =
        actions()
            .rewriteTablePath(sourceTable)
            .rewriteLocationPrefix(sourceTableLocation, targetTableLocation())
            .execute();

    assertThat(result)
        .hasVersionFiles(4)
        .hasManifestLists(1)
        .hasManifests(1)
        .hasStatisticsFiles(1)
        .hasContentFiles(1)
        .hasNoOtherFiles();
    assertThat(readPathPairList(result.fileListLocation()))
        .extracting(Tuple2::_1)
        .contains(currentStatisticsFile);
  }

  @Test
  public void testMetadataCompressionWithMetastoreTable() throws Exception {
    Map<String, String> properties = Maps.newHashMap();
    properties.put(TableProperties.METADATA_COMPRESSION, "gzip");
    Table sourceTable =
        createMetastoreTable(
            newTableLocation(),
            properties,
            "default",
            String.format("v%sMetadataCompression", formatVersion),
            2);

    TableMetadata currentMetadata = currentMetadata(sourceTable);

    // set the second version as the endVersion
    String endVersion = fileName(currentMetadata.previousFiles().get(1).file());
    RewriteTablePath.Result result =
        actions()
            .rewriteTablePath(sourceTable)
            .rewriteLocationPrefix(newTableLocation(), targetTableLocation())
            .endVersion(endVersion)
            .execute();

    assertThat(result)
        .hasVersionFiles(2)
        .hasManifestLists(1)
        .hasManifests(1)
        .hasContentFiles(1)
        .hasNoOtherFiles();

    // set the first version as the lastCopiedVersion
    String firstVersion = fileName(currentMetadata.previousFiles().get(0).file());
    result =
        actions()
            .rewriteTablePath(sourceTable)
            .rewriteLocationPrefix(newTableLocation(), targetTableLocation())
            .startVersion(firstVersion)
            .execute();

    assertThat(result)
        .hasVersionFiles(2)
        .hasManifestLists(2)
        .hasManifests(2)
        .hasContentFiles(2)
        .hasNoOtherFiles();
  }

  // Metastore table tests
  @Test
  public void testMetadataLocationChange() throws Exception {
    String tableName = String.format("v%stblWithLocation", formatVersion);
    Table sourceTable =
        createMetastoreTable(newTableLocation(), Maps.newHashMap(), "default", tableName, 1);
    String metadataFilePath = currentMetadata(sourceTable).metadataFileLocation();

    String newMetadataDir = "new-metadata-dir";
    sourceTable
        .updateProperties()
        .set(TableProperties.WRITE_METADATA_LOCATION, newTableLocation() + newMetadataDir)
        .commit();

    sql("insert into hive.default.%s values (1, 'AAAAAAAAAA', 'AAAA')", tableName);
    sourceTable.refresh();

    // copy table
    RewriteTablePath.Result result =
        actions()
            .rewriteTablePath(sourceTable)
            .rewriteLocationPrefix(newTableLocation(), targetTableLocation())
            .execute();

    assertThat(result)
        .hasVersionFiles(4)
        .hasManifestLists(2)
        .hasManifests(2)
        .hasContentFiles(2)
        .hasNoOtherFiles();

    // pick up a version from the old metadata dir as the end version
    RewriteTablePath.Result result1 =
        actions()
            .rewriteTablePath(sourceTable)
            .rewriteLocationPrefix(newTableLocation(), targetTableLocation())
            .endVersion(fileName(metadataFilePath))
            .execute();

    assertThat(result1)
        .hasVersionFiles(2)
        .hasManifestLists(1)
        .hasManifests(1)
        .hasContentFiles(1)
        .hasNoOtherFiles();

    // pick up a version from the old metadata dir as the last copied version
    RewriteTablePath.Result result2 =
        actions()
            .rewriteTablePath(sourceTable)
            .rewriteLocationPrefix(newTableLocation(), targetTableLocation())
            .startVersion(fileName(metadataFilePath))
            .execute();

    assertThat(result2)
        .hasVersionFiles(2)
        .hasManifestLists(1)
        .hasManifests(1)
        .hasContentFiles(1)
        .hasNoOtherFiles();
  }

  @Test
  public void testDeleteFrom() throws Exception {
    assumeThat(formatVersion)
        .as("Delete files require format version 2+")
        .isGreaterThanOrEqualTo(2);

    Map<String, String> properties =
        ImmutableMap.of(
            TableProperties.FORMAT_VERSION,
            String.valueOf(formatVersion),
            "write.delete.mode",
            "merge-on-read");
    String tableName = String.format("v%stbl", formatVersion);
    Table sourceTable =
        createMetastoreTable(newTableLocation(), properties, "default", tableName, 0);
    // ingest data
    List<ThreeColumnRecord> records =
        Lists.newArrayList(
            new ThreeColumnRecord(1, "AAAAAAAAAA", "AAAA"),
            new ThreeColumnRecord(2, "AAAAAAAAAA", "AAAA"),
            new ThreeColumnRecord(3, "AAAAAAAAAA", "AAAA"));

    Dataset<Row> df = spark.createDataFrame(records, ThreeColumnRecord.class).coalesce(1);

    df.select("c1", "c2", "c3")
        .write()
        .format("iceberg")
        .mode("append")
        .saveAsTable("hive.default." + tableName);
    sourceTable.refresh();

    // generate position delete files
    spark.sql(String.format("delete from hive.default.%s where c1 = 1", tableName));
    sourceTable.refresh();

    List<Object[]> originalData =
        rowsToJava(
            spark
                .read()
                .format("iceberg")
                .load("hive.default." + tableName)
                .sort("c1", "c2", "c3")
                .collectAsList());
    // two rows
    assertThat(originalData).hasSize(2);

    // copy table and check the results
    RewriteTablePath.Result result =
        actions()
            .rewriteTablePath(sourceTable)
            .rewriteLocationPrefix(newTableLocation(), targetTableLocation())
            .execute();

    assertThat(result)
        .hasVersionFiles(3)
        .hasManifestLists(2)
        .hasManifests(2)
        .hasContentFiles(2)
        .hasNoOtherFiles();
    // one data and one metadata file
    copyTableFiles(result);

    // register table
    String metadataLocation = currentMetadata(sourceTable).metadataFileLocation();
    String versionFile = fileName(metadataLocation);
    String targetTableName = String.format("copiedV%sTable", formatVersion);
    TableIdentifier tableIdentifier = TableIdentifier.of("default", targetTableName);
    catalog.registerTable(tableIdentifier, targetTableLocation() + "/metadata/" + versionFile);
    assertManifestLengthsMatchOnDisk(catalog.loadTable(tableIdentifier));

    List<Object[]> copiedData =
        rowsToJava(
            spark
                .read()
                .format("iceberg")
                .load("hive.default." + targetTableName)
                .sort("c1", "c2", "c3")
                .collectAsList());

    assertEquals("Rows must match", originalData, copiedData);
  }

  @Test
  public void testKryoDeserializeBroadcastValues() {
    sparkContext.getConf().set("spark.serializer", "org.apache.spark.serializer.KryoSerializer");
    RewriteTablePathSparkAction action =
        (RewriteTablePathSparkAction) actions().rewriteTablePath(table);
    Broadcast<Table> tableBroadcast = action.tableBroadcast();
    // force deserializing broadcast values
    removeBroadcastValuesFromLocalBlockManager(tableBroadcast.id());
    assertThat(tableBroadcast.getValue().uuid()).isEqualTo(table.uuid());
  }

  @Test
  public void testNestedDirectoryStructurePreservation() throws Exception {
    assumeThat(formatVersion)
        .as("Can't add multiple DVs for the same data file in v3")
        .isEqualTo(2);
    String sourceTableLocation = newTableLocation();
    Table sourceTable = createTableWithSnapshots(sourceTableLocation, 1);

    // Create position delete files with same names in different nested directories
    // This simulates the scenario tested in
    // TestRewriteTablePathUtil.testStagingPathPreservesDirectoryStructure
    SnapshotChanges sourceChanges = SnapshotChanges.builderFor(sourceTable).build();
    List<Pair<CharSequence, Long>> deletes1 =
        Lists.newArrayList(
            Pair.of(sourceChanges.addedDataFiles().iterator().next().location(), 0L));

    List<Pair<CharSequence, Long>> deletes2 =
        Lists.newArrayList(
            Pair.of(sourceChanges.addedDataFiles().iterator().next().location(), 0L));

    // Create delete files with same name in different nested paths (hash1/ and hash2/)
    File file1 =
        new File(removePrefix(sourceTable.location() + "/data/hash1/delete_0_0_0.parquet"));
    File file2 =
        new File(removePrefix(sourceTable.location() + "/data/hash2/delete_0_0_0.parquet"));

    DeleteFile positionDeletes1 =
        FileHelpers.writeDeleteFile(
                sourceTable,
                sourceTable.io().newOutputFile(file1.toURI().toString()),
                deletes1,
                formatVersion)
            .first();

    DeleteFile positionDeletes2 =
        FileHelpers.writeDeleteFile(
                sourceTable,
                sourceTable.io().newOutputFile(file2.toURI().toString()),
                deletes2,
                formatVersion)
            .first();

    sourceTable.newRowDelta().addDeletes(positionDeletes1).commit();
    sourceTable.newRowDelta().addDeletes(positionDeletes2).commit();

    // Perform rewrite with staging location to test directory structure preservation
    RewriteTablePath.Result result =
        actions()
            .rewriteTablePath(sourceTable)
            .stagingLocation(stagingLocation())
            .rewriteLocationPrefix(sourceTableLocation, targetTableLocation())
            .execute();

    // Copy the files and verify structure is preserved
    copyTableFiles(result);
    assertManifestLengthsMatchOnDisk(TABLES.load(targetTableLocation()));

    // Read the file paths from the rewritten result to verify directory structure
    List<Tuple2<String, String>> filePaths = readPathPairList(result.fileListLocation());

    // Find the delete files in the result
    List<Tuple2<String, String>> deleteFilePaths =
        filePaths.stream()
            .filter(pair -> pair._2().contains("delete_0_0_0.parquet"))
            .collect(Collectors.toList());

    // Should have 2 delete files with different paths
    assertThat(deleteFilePaths).hasSize(2);

    // Verify that the directory structure is preserved in target paths
    assertThat(deleteFilePaths)
        .anyMatch(pair -> pair._2().contains("/hash1/delete_0_0_0.parquet"))
        .anyMatch(pair -> pair._2().contains("/hash2/delete_0_0_0.parquet"));

    // Verify that the files have different target paths (no conflicts)
    String targetPath1 = deleteFilePaths.get(0)._2();
    String targetPath2 = deleteFilePaths.get(1)._2();
    assertThat(targetPath1).isNotEqualTo(targetPath2);

    // Verify both target paths start with the target table location
    assertThat(targetPath1).startsWith(targetTableLocation());
    assertThat(targetPath2).startsWith(targetTableLocation());
  }

  @Test
  public void testRewritePathWithoutCreateFileList() throws Exception {
    String targetTableLocation = targetTableLocation();

    RewriteTablePath.Result result =
        actions()
            .rewriteTablePath(table)
            .rewriteLocationPrefix(tableLocation, targetTableLocation)
            .createFileList(false) // Disable file list creation
            .execute();

    assertThat(result)
        .hasLatestVersion("v3.metadata.json")
        .as("File list location should not be set when createFileList is false")
        .hasFileListLocation(NOT_APPLICABLE);
  }

  @Test
  public void testRewritePathWithExecutorService() throws Exception {
    String sourceLocation = newTableLocation();
    Table sourceTable = createTableWithSnapshots(sourceLocation, 50);

    ExecutorService service = Executors.newFixedThreadPool(4);
    try {
      sourceTable.refresh();
      RewriteTablePath.Result result =
          actions()
              .rewriteTablePath(sourceTable)
              .rewriteLocationPrefix(sourceLocation, targetTableLocation())
              .startVersion("v1.metadata.json")
              .executeWith(service)
              .execute();

      assertThat(result)
          .hasVersionFiles(50)
          .hasManifestLists(50)
          .hasManifests(50)
          .hasContentFiles(50)
          .hasNoOtherFiles();
    } finally {
      service.shutdown();
    }
  }

  protected String newTableLocation() throws IOException {
    return toAbsolute(newTableDir);
  }

  protected String targetTableLocation() throws IOException {
    return toAbsolute(targetTableDir);
  }

  protected String stagingLocation() throws IOException {
    return toAbsolute(staging);
  }

  protected String toAbsolute(Path relative) {
    return relative.toFile().toURI().toString();
  }

  private void assertManifestLengthsMatchOnDisk(Table targetTable) {
    FileIO io = targetTable.io();
    for (Snapshot snapshot : targetTable.snapshots()) {
      for (ManifestFile manifest : snapshot.allManifests(io)) {
        assertThat(manifest.length())
            .as(
                "manifest_length in the rewritten manifest list of snapshot %s must match the"
                    + " on-disk size of %s",
                snapshot.snapshotId(), manifest.path())
            .isEqualTo(io.newInputFile(manifest.path()).getLength());
      }
    }
  }

  private void copyTableFiles(RewriteTablePath.Result result) throws Exception {
    List<Tuple2<String, String>> filesToMove = readPathPairList(result.fileListLocation());

    for (Tuple2<String, String> pathPair : filesToMove) {
      FileUtils.copyFile(new File(URI.create(pathPair._1())), new File(URI.create(pathPair._2())));
    }
  }

  private String removePrefix(String path) {
    return path.substring(path.lastIndexOf(":") + 1);
  }

  protected Table newStaticTable(String metadataFileLocation, FileIO io) {
    StaticTableOperations ops = new StaticTableOperations(metadataFileLocation, io);
    return new BaseTable(ops, metadataFileLocation);
  }

  private List<Tuple2<String, String>> readPathPairList(String path) {
    Encoder<Tuple2<String, String>> encoder = Encoders.tuple(Encoders.STRING(), Encoders.STRING());
    return spark
        .read()
        .format("csv")
        .schema(encoder.schema())
        .load(path)
        .as(encoder)
        .collectAsList();
  }

  private Table createMetastoreTable(
      String location,
      Map<String, String> properties,
      String namespace,
      String tableName,
      int snapshotNumber) {
    return createMetastoreTable(location, properties, namespace, tableName, snapshotNumber, null);
  }

  private Table createMetastoreTable(
      String location,
      Map<String, String> properties,
      String namespace,
      String tableName,
      int snapshotNumber,
      String partitionColumn) {
    spark.conf().set("spark.sql.catalog.hive", SparkCatalog.class.getName());
    spark.conf().set("spark.sql.catalog.hive.type", "hive");
    spark.conf().set("spark.sql.catalog.hive.default-namespace", "default");
    spark.conf().set("spark.sql.catalog.hive.cache-enabled", "false");

    // Generate and execute CREATE TABLE SQL
    String createTableSQL =
        generateCreateTableSQL(location, properties, namespace, tableName, partitionColumn);
    sql(createTableSQL);

    for (int i = 0; i < snapshotNumber; i++) {
      sql("insert into hive.%s.%s values (%s, 'AAAAAAAAAA', 'AAAA')", namespace, tableName, i);
    }
    return catalog.loadTable(TableIdentifier.of(namespace, tableName));
  }

  /**
   * Generates SQL statement for creating an Iceberg table
   *
   * @param location location the storage location path for the table, can be empty
   * @param properties key-value pairs of table properties for setting table metadata
   * @param namespace the namespace (database name)
   * @param tableName the name of the table to be created
   * @param partitionColumn the partition column name, must be one of c1, c2, or c3; can be null or
   *     empty string for non-partitioned table
   * @return CREATE TABLE SQL statement string
   */
  private String generateCreateTableSQL(
      String location,
      Map<String, String> properties,
      String namespace,
      String tableName,
      String partitionColumn) {
    StringBuilder propertiesStr = new StringBuilder();
    properties.forEach((k, v) -> propertiesStr.append("'" + k + "'='" + v + "',"));
    String tblProperties =
        propertiesStr.substring(0, propertiesStr.length() > 0 ? propertiesStr.length() - 1 : 0);

    sql("DROP TABLE IF EXISTS hive.%s.%s", namespace, tableName);

    StringBuilder createTableSql = new StringBuilder();
    createTableSql
        .append("CREATE TABLE hive.")
        .append(namespace)
        .append(".")
        .append(tableName)
        .append(" (c1 bigint, c2 string, c3 string)");

    if (partitionColumn != null && !partitionColumn.isEmpty()) {
      createTableSql.append(" USING iceberg PARTITIONED BY (").append(partitionColumn).append(")");
    } else {
      createTableSql.append(" USING iceberg");
    }

    if (!location.isEmpty()) {
      createTableSql.append(" LOCATION '").append(location).append("'");
    }

    if (!tblProperties.isEmpty()) {
      createTableSql.append(" TBLPROPERTIES (").append(tblProperties).append(")");
    }

    return createTableSql.toString();
  }

  private static String fileName(String path) {
    String filename = path;
    int lastIndex = path.lastIndexOf(File.separator);
    if (lastIndex != -1) {
      filename = path.substring(lastIndex + 1);
    }
    return filename;
  }

  private TableMetadata currentMetadata(Table tbl) {
    return ((HasTableOperations) tbl).operations().current();
  }

  private List<Object[]> rows(String location) {
    return rowsToJava(spark.read().format("iceberg").load(location).collectAsList());
  }

  private List<String> dataFileLocations(String location) {
    return spark
        .read()
        .format("iceberg")
        .load(location + "#files")
        .select("file_path")
        .as(Encoders.STRING())
        .collectAsList();
  }

  private List<Object[]> rowsSorted(String location, String sortCol) {
    return rowsToJava(spark.read().format("iceberg").load(location).sort(sortCol).collectAsList());
  }

  private void removeBroadcastValuesFromLocalBlockManager(long id) {
    BlockId blockId = new BroadcastBlockId(id, "");
    SparkEnv env = SparkEnv.get();
    env.broadcastManager().cachedValues().clear();
    BlockManager blockManager = env.blockManager();
    BlockInfoManager blockInfoManager = blockManager.blockInfoManager();
    blockInfoManager.lockForWriting(blockId, true);
    blockInfoManager.removeBlock(blockId);
    blockManager.memoryStore().remove(blockId);
  }
}
