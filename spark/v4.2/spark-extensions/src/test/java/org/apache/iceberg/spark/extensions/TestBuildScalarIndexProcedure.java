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

import java.net.URI;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.List;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.index.DataFileDictionary;
import org.apache.iceberg.index.IndexCatalog;
import org.apache.iceberg.index.IndexIdentifier;
import org.apache.iceberg.index.IndexMetadata;
import org.apache.iceberg.index.LeafFileEntry;
import org.apache.iceberg.index.LeafFileReader;
import org.apache.iceberg.index.TrackingFileEntry;
import org.apache.iceberg.index.TrackingFileReader;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.spark.Spark3Util;
import org.apache.iceberg.spark.SparkIndexCatalogs;
import org.apache.iceberg.types.Types;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.apache.parquet.io.LocalInputFile;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

public class TestBuildScalarIndexProcedure extends ExtensionsTestBase {

  @AfterEach
  public void removeTable() {
    sql("DROP TABLE IF EXISTS %s", tableName);
  }

  @Test
  public void testBuildHashIndexOnStringColumn() throws Exception {
    sql("CREATE TABLE %s (id bigint NOT NULL, data string) USING iceberg", tableName);
    sql(
        "INSERT INTO TABLE %s VALUES (1, 'aaa'), (2, 'bbb'), (3, 'ccc'), (4, 'ddd'), (5, 'eee')",
        tableName);

    List<Object[]> output =
        sql(
            "CALL %s.system.build_scalar_index(table => '%s', columns => array('data'),"
                + " transform => 'HASH')",
            catalogName, tableIdent);

    assertThat(output).hasSize(1);
    Object[] row = output.get(0);
    // index_location, leaf_file_count, record_count
    assertThat((String) row[0]).isNotBlank();
    assertThat((int) row[1]).isGreaterThan(0);
    assertThat((long) row[2]).isEqualTo(5L);

    // Loaded through the Spark catalog (matching how BuildScalarIndexProcedure and
    // SparkScanBuilder both load it), not validationCatalog -- validationCatalog is a separate
    // Catalog handle configured with its own catalog name, which table.name() embeds, so a table
    // loaded through it produces a different TableIdentifier than one loaded through Spark for
    // the same physical table.
    Table table = Spark3Util.loadIcebergTable(spark, tableName);
    IndexCatalog indexCatalog = SparkIndexCatalogs.get().catalogFor(table);
    IndexIdentifier indexIdent =
        IndexIdentifier.of(
            org.apache.iceberg.catalog.TableIdentifier.parse(table.name()), "data_idx");
    assertThat(indexCatalog.indexExists(indexIdent)).isTrue();

    IndexMetadata metadata = indexCatalog.loadIndex(indexIdent);
    assertThat(metadata.type()).isEqualTo("scalar");
    assertThat(metadata.transformFunction()).isEqualTo("HASH");
    assertThat(metadata.snapshots()).hasSize(1);
  }

  @Test
  public void testBuildIdentityIndexOnLongColumn() {
    sql("CREATE TABLE %s (id bigint NOT NULL, data string) USING iceberg", tableName);
    sql("INSERT INTO TABLE %s VALUES (1, 'a'), (2, 'b'), (3, 'c')", tableName);

    List<Object[]> output =
        sql(
            "CALL %s.system.build_scalar_index(table => '%s', columns => array('id'),"
                + " transform => 'IDENTITY')",
            catalogName, tableIdent);

    assertThat(output).hasSize(1);
    assertThat((long) output.get(0)[2]).isEqualTo(3L);
  }

  @Test
  public void testIdentityRejectsStringColumn() {
    sql("CREATE TABLE %s (id bigint NOT NULL, data string) USING iceberg", tableName);
    sql("INSERT INTO TABLE %s VALUES (1, 'a')", tableName);

    assertThatThrownBy(
            () ->
                sql(
                    "CALL %s.system.build_scalar_index(table => '%s', columns => array('data'),"
                        + " transform => 'IDENTITY')",
                    catalogName, tableIdent))
        .hasMessageContaining("IDENTITY transform requires a numeric");
  }

  @Test
  public void testRejectsMultipleColumns() {
    sql("CREATE TABLE %s (id bigint NOT NULL, data string) USING iceberg", tableName);
    sql("INSERT INTO TABLE %s VALUES (1, 'a')", tableName);

    assertThatThrownBy(
            () ->
                sql(
                    "CALL %s.system.build_scalar_index(table => '%s', columns => array('id',"
                        + " 'data'), transform => 'HASH')",
                    catalogName, tableIdent))
        .hasMessageContaining("HASH transform requires exactly one key column");
  }

  @Test
  public void testBuildZorderIndexOnMultipleColumns() {
    sql("CREATE TABLE %s (id bigint NOT NULL, data string) USING iceberg", tableName);
    sql("INSERT INTO TABLE %s VALUES (1, 'a'), (2, 'b'), (3, 'c')", tableName);

    List<Object[]> output =
        sql(
            "CALL %s.system.build_scalar_index(table => '%s', columns => array('id', 'data'),"
                + " transform => 'ZORDER')",
            catalogName, tableIdent);

    assertThat(output).hasSize(1);
    assertThat((int) output.get(0)[1]).isGreaterThanOrEqualTo(1);
    assertThat((long) output.get(0)[2]).isEqualTo(3L);
  }

  @Test
  public void testCustomBucketCountOption() {
    sql("CREATE TABLE %s (id bigint NOT NULL, data string) USING iceberg", tableName);
    sql("INSERT INTO TABLE %s VALUES (1, 'a'), (2, 'b'), (3, 'c'), (4, 'd')", tableName);

    List<Object[]> output =
        sql(
            "CALL %s.system.build_scalar_index(table => '%s', columns => array('data'),"
                + " transform => 'HASH', options => map('hash.num-buckets', '8',"
                + " 'target-leaf-files', '2'))",
            catalogName, tableIdent);

    assertThat((long) output.get(0)[2]).isEqualTo(4L);
  }

  @Test
  public void testBuildOnPartitionColumnWarnsButDoesNotReject() {
    // Redundant (partitioning already prunes this column) but not wrong -- the index build must
    // still succeed, matching the "always advisory, never required, never rejected" design.
    sql(
        "CREATE TABLE %s (id bigint NOT NULL, data string) USING iceberg PARTITIONED BY (data)",
        tableName);
    sql("INSERT INTO TABLE %s VALUES (1, 'a'), (2, 'b')", tableName);

    List<Object[]> output =
        sql(
            "CALL %s.system.build_scalar_index(table => '%s', columns => array('data'),"
                + " transform => 'HASH')",
            catalogName, tableIdent);

    assertThat((long) output.get(0)[2]).isEqualTo(2L);
  }

  @Test
  public void testIncrementalBuildIndexesOnlyNewRows() throws Exception {
    sql("CREATE TABLE %s (id bigint NOT NULL, data string) USING iceberg", tableName);
    sql("INSERT INTO TABLE %s VALUES (1, 'aaa'), (2, 'bbb')", tableName);

    sql(
        "CALL %s.system.build_scalar_index(table => '%s', columns => array('data'),"
            + " transform => 'HASH')",
        catalogName, tableIdent);

    // A new commit after the full build -- the incremental build should only process this row,
    // not re-scan the whole table.
    sql("INSERT INTO TABLE %s VALUES (3, 'ccc')", tableName);

    List<Object[]> output =
        sql(
            "CALL %s.system.build_scalar_index(table => '%s', columns => array('data'),"
                + " transform => 'HASH', options => map('mode', 'incremental'))",
            catalogName, tableIdent);

    assertThat(output).hasSize(1);
    // record_count reported by an incremental build is the running total (existing + new), not
    // just the newly indexed rows, matching what a full rebuild would report for the same table.
    assertThat((long) output.get(0)[2]).isEqualTo(3L);

    Table table = Spark3Util.loadIcebergTable(spark, tableName);
    IndexCatalog indexCatalog = SparkIndexCatalogs.get().catalogFor(table);
    IndexIdentifier indexIdent =
        IndexIdentifier.of(
            org.apache.iceberg.catalog.TableIdentifier.parse(table.name()), "data_idx");
    IndexMetadata metadata = indexCatalog.loadIndex(indexIdent);
    // One snapshot from the full build, one from the incremental build.
    assertThat(metadata.snapshots()).hasSize(2);
    // The incremental commit refreshed the index to exactly the current table snapshot, so the
    // read side resolves this without needing the covered/uncovered-files staleness fallback.
    assertThat(metadata.currentSnapshot().sourceTableSnapshotId())
        .isEqualTo(table.currentSnapshot().snapshotId());

    // Both the original and the newly-indexed row resolve correctly.
    List<Object[]> original = sql("SELECT id FROM %s WHERE data = 'aaa'", tableName);
    assertThat(original).hasSize(1);
    assertThat(original.get(0)[0]).isEqualTo(1L);

    List<Object[]> added = sql("SELECT id FROM %s WHERE data = 'ccc'", tableName);
    assertThat(added).hasSize(1);
    assertThat(added.get(0)[0]).isEqualTo(3L);
  }

  @Test
  public void testIncrementalBuildFallsBackToFullWhenNoExistingIndex() {
    // No prior build_scalar_index call for this column -- "incremental" mode has nothing to
    // build on, so this must silently behave like a full build rather than fail.
    sql("CREATE TABLE %s (id bigint NOT NULL, data string) USING iceberg", tableName);
    sql("INSERT INTO TABLE %s VALUES (1, 'aaa'), (2, 'bbb')", tableName);

    List<Object[]> output =
        sql(
            "CALL %s.system.build_scalar_index(table => '%s', columns => array('data'),"
                + " transform => 'HASH', options => map('mode', 'incremental'))",
            catalogName, tableIdent);

    assertThat((long) output.get(0)[2]).isEqualTo(2L);
  }

  @Test
  public void testIncrementalBuildNoOpWhenAlreadyFresh() throws Exception {
    sql("CREATE TABLE %s (id bigint NOT NULL, data string) USING iceberg", tableName);
    sql("INSERT INTO TABLE %s VALUES (1, 'aaa'), (2, 'bbb')", tableName);

    sql(
        "CALL %s.system.build_scalar_index(table => '%s', columns => array('data'),"
            + " transform => 'HASH')",
        catalogName, tableIdent);

    // No new commits since the full build -- the index is already fresh, so this should be a
    // no-op rather than create a redundant new index snapshot.
    List<Object[]> output =
        sql(
            "CALL %s.system.build_scalar_index(table => '%s', columns => array('data'),"
                + " transform => 'HASH', options => map('mode', 'incremental'))",
            catalogName, tableIdent);

    assertThat((long) output.get(0)[2]).isEqualTo(2L);

    Table table = Spark3Util.loadIcebergTable(spark, tableName);
    IndexCatalog indexCatalog = SparkIndexCatalogs.get().catalogFor(table);
    IndexIdentifier indexIdent =
        IndexIdentifier.of(
            org.apache.iceberg.catalog.TableIdentifier.parse(table.name()), "data_idx");
    assertThat(indexCatalog.loadIndex(indexIdent).snapshots()).hasSize(1);
  }

  @Test
  public void smallLeafFileSizeWritesMoreLeafFiles() {
    sql("CREATE TABLE %s (id bigint NOT NULL, data string) USING iceberg", tableName);
    sql("INSERT INTO TABLE %s SELECT id, concat('row-', id) FROM range(1, 41)", tableName);

    // One entry is estimated at 32 bytes, so a 32 byte target asks for a leaf file per entry.
    List<Object[]> output =
        sql(
            "CALL %s.system.build_scalar_index(table => '%s', columns => array('id'),"
                + " transform => 'IDENTITY', options => map('target-leaf-file-size-bytes', '32'))",
            catalogName, tableIdent);

    assertThat(output).hasSize(1);
    assertThat((int) output.get(0)[1]).isGreaterThan(4);
    assertThat((long) output.get(0)[2]).isEqualTo(40L);

    List<Object[]> result = sql("SELECT data FROM %s WHERE id = 17", tableName);
    assertThat(result).hasSize(1);
    assertThat(result.get(0)[0]).isEqualTo("row-17");
  }

  @Test
  public void smallTablesKeepTheDefaultLeafFileCount() {
    sql("CREATE TABLE %s (id bigint NOT NULL, data string) USING iceberg", tableName);
    sql("INSERT INTO TABLE %s VALUES (1, 'a'), (2, 'b'), (3, 'c'), (4, 'd'), (5, 'e')", tableName);

    List<Object[]> output =
        sql(
            "CALL %s.system.build_scalar_index(table => '%s', columns => array('id'),"
                + " transform => 'IDENTITY')",
            catalogName, tableIdent);

    assertThat((int) output.get(0)[1]).isBetween(1, 4);
  }

  private List<String> leafLocations() throws Exception {
    Table table = Spark3Util.loadIcebergTable(spark, tableName);
    IndexCatalog indexCatalog = SparkIndexCatalogs.get().catalogFor(table);
    IndexIdentifier indexIdent = IndexIdentifier.of(TableIdentifier.parse(table.name()), "id_idx");
    String trackingFile = indexCatalog.loadIndex(indexIdent).currentSnapshot().trackingFile();

    List<String> locations = Lists.newArrayList();
    for (TrackingFileEntry leaf :
        TrackingFileReader.readAll(table.io().newInputFile(trackingFile))) {
      locations.add(leaf.location());
    }

    return locations;
  }

  private List<LeafFileEntry> leafEntries() throws Exception {
    Table table = Spark3Util.loadIcebergTable(spark, tableName);
    Types.NestedField key = table.schema().findField("id");

    List<LeafFileEntry> entries = Lists.newArrayList();
    for (String location : leafLocations()) {
      entries.addAll(LeafFileReader.readAll(table.io().newInputFile(location), key));
    }

    return entries;
  }

  private List<CompressionCodecName> leafCodecs() throws Exception {
    List<CompressionCodecName> codecs = Lists.newArrayList();
    for (String location : leafLocations()) {
      Path path =
          location.startsWith("file:") ? Paths.get(URI.create(location)) : Paths.get(location);
      try (ParquetFileReader reader = ParquetFileReader.open(new LocalInputFile(path))) {
        codecs.add(reader.getFooter().getBlocks().get(0).getColumns().get(0).getCodec());
      }
    }

    return codecs;
  }

  private void createFiveRows() {
    sql("CREATE TABLE %s (id bigint NOT NULL, data string) USING iceberg", tableName);
    sql("INSERT INTO TABLE %s VALUES (1, 'a'), (2, 'b'), (3, 'c'), (4, 'd'), (5, 'e')", tableName);
  }

  @Test
  public void positionsAreStoredByDefault() throws Exception {
    createFiveRows();

    sql(
        "CALL %s.system.build_scalar_index(table => '%s', columns => array('id'),"
            + " transform => 'IDENTITY')",
        catalogName, tableIdent);

    assertThat(leafEntries())
        .hasSize(5)
        .allSatisfy(entry -> assertThat(entry.position()).isNotNull());
  }

  @Test
  public void positionCanBeLeftOut() throws Exception {
    createFiveRows();

    sql(
        "CALL %s.system.build_scalar_index(table => '%s', columns => array('id'),"
            + " transform => 'IDENTITY', options => map('include-position', 'false'))",
        catalogName, tableIdent);

    assertThat(leafEntries())
        .hasSize(5)
        .allSatisfy(
            entry -> {
              assertThat(entry.position()).isNull();
              assertThat(entry.filePath()).isNotBlank();
            });

    List<Object[]> result = sql("SELECT data FROM %s WHERE id = 3", tableName);
    assertThat(result).hasSize(1);
    assertThat(result.get(0)[0]).isEqualTo("c");
  }

  @Test
  public void leafFilesAreGzipByDefault() throws Exception {
    createFiveRows();

    sql(
        "CALL %s.system.build_scalar_index(table => '%s', columns => array('id'),"
            + " transform => 'IDENTITY')",
        catalogName, tableIdent);

    assertThat(leafCodecs()).isNotEmpty().containsOnly(CompressionCodecName.GZIP);
  }

  @Test
  public void leafCompressionCodecCanBeChosen() throws Exception {
    createFiveRows();

    sql(
        "CALL %s.system.build_scalar_index(table => '%s', columns => array('id'),"
            + " transform => 'IDENTITY', options => map('leaf.compression-codec', 'zstd'))",
        catalogName, tableIdent);

    assertThat(leafCodecs()).isNotEmpty().containsOnly(CompressionCodecName.ZSTD);
    assertThat(leafEntries()).hasSize(5);
    List<Object[]> result = sql("SELECT data FROM %s WHERE id = 4", tableName);
    assertThat(result).hasSize(1);
    assertThat(result.get(0)[0]).isEqualTo("d");
  }

  @Test
  public void unsupportedLeafCompressionCodecIsRejected() {
    createFiveRows();

    assertThatThrownBy(
            () ->
                sql(
                    "CALL %s.system.build_scalar_index(table => '%s', columns => array('id'),"
                        + " transform => 'IDENTITY', options => map('leaf.compression-codec',"
                        + " 'lzo'))",
                    catalogName, tableIdent))
        .hasMessageContaining("leaf.compression-codec");
  }

  @Test
  public void lookupsFindKeysInLeafFilesHoldingManyBuckets() {
    sql("CREATE TABLE %s (id bigint NOT NULL, data string) USING iceberg", tableName);
    sql(
        "INSERT INTO TABLE %s SELECT id, concat('key-', CAST(id AS STRING)) FROM range(1, 3001)",
        tableName);
    // 256 buckets in 2 leaf files with small row groups, so every row group mixes buckets and only
    // the transform-value bounds can skip the row groups of other buckets
    sql(
        "CALL %s.system.build_scalar_index(table => '%s', columns => array('data'),"
            + " transform => 'HASH', options => map('target-leaf-files', '2',"
            + " 'leaf.row-group-size-bytes', '2048'))",
        catalogName, tableIdent);

    for (long id = 1; id <= 3000; id += 149) {
      assertThat(sql("SELECT id FROM %s WHERE data = 'key-%d'", tableName, id))
          .as("Lookup for key-%d", id)
          .containsExactly(row(id));
    }

    assertThat(sql("SELECT id FROM %s WHERE data IN ('key-7', 'key-1500', 'key-2999')", tableName))
        .containsExactlyInAnyOrder(row(7L), row(1500L), row(2999L));
    assertThat(sql("SELECT id FROM %s WHERE data = 'absent'", tableName)).isEmpty();
  }

  @Test
  public void fileIdIndexAnswersLookups() throws Exception {
    createStringRowsInFiles(4);
    buildStringIndex("map('leaf.file-reference', 'id')");

    IndexMetadata metadata = dataIndexMetadata();
    assertThat(metadata.properties()).containsEntry("leaf.file-reference", "id");
    assertThat(metadata.currentSnapshot().dataFileDictionary()).isNotNull();
    assertThat(metadata.currentSnapshot().dataFileCount()).isEqualTo(dataFileCount());
    assertEveryStringKeyIsFound();
    assertThat(sql("SELECT id FROM %s WHERE data IN ('key-3', 'key-17', 'absent')", tableName))
        .containsExactlyInAnyOrder(row(3L), row(17L));
    assertThat(sql("SELECT id FROM %s WHERE data = 'absent'", tableName)).isEmpty();
  }

  @Test
  public void incrementalFileIdBuildKeepsExistingIds() throws Exception {
    createStringRowsInFiles(4);
    buildStringIndex("map('leaf.file-reference', 'id')");
    Table table = Spark3Util.loadIcebergTable(spark, tableName);
    List<String> before =
        DataFileDictionary.read(
            table.io().newInputFile(dataIndexMetadata().currentSnapshot().dataFileDictionary()));

    sql("INSERT INTO TABLE %s VALUES (21, 'key-21'), (22, 'key-22')", tableName);
    buildStringIndex("map('mode', 'incremental')");

    IndexMetadata metadata = dataIndexMetadata();
    List<String> after =
        DataFileDictionary.read(
            table.io().newInputFile(metadata.currentSnapshot().dataFileDictionary()));
    assertThat(metadata.snapshots()).hasSize(2);
    assertThat(after).hasSizeGreaterThan(before.size()).startsWith(before.toArray(new String[0]));
    assertEveryStringKeyIsFound();
    assertThat(sql("SELECT id FROM %s WHERE data = 'key-22'", tableName)).containsExactly(row(22L));
  }

  @Test
  public void missingDictionaryFallsBackToNormalPlanning() throws Exception {
    createStringRowsInFiles(4);
    buildStringIndex("map('leaf.file-reference', 'id')");
    Table table = Spark3Util.loadIcebergTable(spark, tableName);
    table.io().deleteFile(dataIndexMetadata().currentSnapshot().dataFileDictionary());

    assertEveryStringKeyIsFound();
  }

  @Test
  public void dictionaryWithTheWrongCountFallsBackToNormalPlanning() throws Exception {
    createStringRowsInFiles(4);
    buildStringIndex("map('leaf.file-reference', 'id')");
    Table table = Spark3Util.loadIcebergTable(spark, tableName);
    String dictionary = dataIndexMetadata().currentSnapshot().dataFileDictionary();
    // Drops the last path, so the last file's IDs would have no path
    List<String> paths = DataFileDictionary.read(table.io().newInputFile(dictionary));
    DataFileDictionary.write(
        table.io().newOutputFile(dictionary), paths.subList(0, paths.size() - 1));

    assertEveryStringKeyIsFound();
  }

  @Test
  public void fileIdIndexIsSmallerThanPathIndex() throws Exception {
    sql("CREATE TABLE %s (id bigint NOT NULL, data string) USING iceberg", tableName);
    sql(
        "INSERT INTO TABLE %s SELECT /*+ REPARTITION(200) */ id, concat('key-', CAST(id AS STRING))"
            + " FROM range(0, 20000)",
        tableName);

    buildStringIndex("map('target-leaf-files', '4')");
    long pathBytes = leafBytes();
    buildStringIndex("map('target-leaf-files', '4', 'leaf.file-reference', 'id')");
    long idBytes = leafBytes();

    System.out.printf(
        "SCALAR leaf bytes over %d data files: paths %,d, file IDs %,d%n",
        dataFileCount(), pathBytes, idBytes);
    assertThat(dataIndexMetadata().snapshots()).hasSize(1);
    assertThat(idBytes).isLessThan(pathBytes);
  }

  private void createStringRowsInFiles(int files) {
    sql("CREATE TABLE %s (id bigint NOT NULL, data string) USING iceberg", tableName);
    for (int file = 0; file < files; file++) {
      int first = file * 5 + 1;
      sql(
          "INSERT INTO TABLE %s SELECT id, concat('key-', CAST(id AS STRING)) FROM range(%d, %d)",
          tableName, first, first + 5);
    }
  }

  private void buildStringIndex(String options) {
    sql(
        "CALL %s.system.build_scalar_index(table => '%s', columns => array('data'),"
            + " transform => 'HASH', options => %s)",
        catalogName, tableIdent, options);
  }

  private IndexMetadata dataIndexMetadata() throws Exception {
    Table table = Spark3Util.loadIcebergTable(spark, tableName);
    IndexCatalog indexCatalog = SparkIndexCatalogs.get().catalogFor(table);
    return indexCatalog.loadIndex(
        IndexIdentifier.of(TableIdentifier.parse(table.name()), "data_idx"));
  }

  private void assertEveryStringKeyIsFound() {
    for (long id = 1; id <= 20; id++) {
      assertThat(sql("SELECT id FROM %s WHERE data = 'key-%d'", tableName, id))
          .as("Lookup for key-%d", id)
          .containsExactly(row(id));
    }
  }

  private int dataFileCount() throws Exception {
    Table table = Spark3Util.loadIcebergTable(spark, tableName);
    int count = 0;
    try (CloseableIterable<FileScanTask> tasks = table.newScan().planFiles()) {
      for (FileScanTask ignored : tasks) {
        count++;
      }
    }
    return count;
  }

  private long leafBytes() throws Exception {
    Table table = Spark3Util.loadIcebergTable(spark, tableName);
    long bytes = 0;
    for (TrackingFileEntry leaf :
        TrackingFileReader.readAll(
            table.io().newInputFile(dataIndexMetadata().currentSnapshot().trackingFile()))) {
      bytes += leaf.fileSizeInBytes();
    }
    return bytes;
  }
}
