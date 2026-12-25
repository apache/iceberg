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
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.File;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.Files;
import org.apache.iceberg.NullOrder;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.ReplaceSortOrder;
import org.apache.iceberg.RowLevelOperationMode;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.TableUtil;
import org.apache.iceberg.TestHelpers;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.FileHelpers;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableList;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.spark.Spark3Util;
import org.apache.iceberg.spark.SparkReadOptions;
import org.apache.iceberg.spark.SparkSQLProperties;
import org.apache.iceberg.spark.TestBaseWithCatalog;
import org.apache.iceberg.types.Conversions;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.Pair;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.catalyst.analysis.NoSuchTableException;
import org.apache.spark.sql.connector.expressions.Expression;
import org.apache.spark.sql.connector.expressions.LiteralValue;
import org.apache.spark.sql.connector.expressions.SortOrder;
import org.apache.spark.sql.connector.expressions.filter.Predicate;
import org.apache.spark.sql.connector.read.InputPartition;
import org.apache.spark.sql.connector.read.PartitionReader;
import org.apache.spark.sql.connector.read.PartitionReaderFactory;
import org.apache.spark.sql.connector.read.Scan;
import org.apache.spark.sql.connector.read.ScanBuilder;
import org.apache.spark.sql.connector.read.SupportsReportOrdering;
import org.apache.spark.sql.execution.CommandResultExec;
import org.apache.spark.sql.execution.SortExec;
import org.apache.spark.sql.execution.SparkPlan;
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanHelper;
import org.apache.spark.sql.execution.datasources.v2.BatchScanExec;
import org.apache.spark.sql.internal.SQLConf;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.sql.util.CaseInsensitiveStringMap;
import org.apache.spark.sql.vectorized.ColumnarBatch;
import org.apache.spark.unsafe.types.UTF8String;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import scala.PartialFunction;
import scala.collection.Seq;
import scala.jdk.javaapi.CollectionConverters;

class TestSupportsReportOrdering extends TestBaseWithCatalog {

  private static final AdaptiveSparkPlanHelper SPARK_HELPER = new AdaptiveSparkPlanHelper() {};
  private static final long MB = 1024L * 1024L;
  private static final String OTHER_TABLE = "other_table";
  private static final String BUCKETED_8 = "bucketed_8";
  private static final String BUCKETED_4 = "bucketed_4";
  private static final Map<String, String> ORDERING_ENABLED = orderingConf(true);
  private static final Map<String, String> ORDERING_DISABLED = orderingConf(false);

  private static Map<String, String> orderingConf(boolean preserveOrdering) {
    return ImmutableMap.<String, String>builder()
        .put(SparkSQLProperties.PRESERVE_DATA_ORDERING, String.valueOf(preserveOrdering))
        .put(SparkSQLProperties.PRESERVE_DATA_GROUPING, "true")
        .put(SQLConf.AUTO_BROADCASTJOIN_THRESHOLD().key(), "-1")
        .put(SQLConf.ADAPTIVE_EXECUTION_ENABLED().key(), "false")
        .put(SQLConf.V2_BUCKETING_ENABLED().key(), "true")
        .put(SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED().key(), "true")
        .put(SQLConf.REQUIRE_ALL_CLUSTER_KEYS_FOR_CO_PARTITION().key(), "false")
        .put(SQLConf.REPLACE_HASH_WITH_SORT_AGG_ENABLED().key(), "true")
        .buildOrThrow();
  }

  private static Map<String, String> orderingEnabledWith(String key, String value) {
    return withConf(ORDERING_ENABLED, key, value);
  }

  private static Map<String, String> orderingDisabledWith(String key, String value) {
    return withConf(ORDERING_DISABLED, key, value);
  }

  private static Map<String, String> withConf(Map<String, String> base, String key, String value) {
    Map<String, String> conf = Maps.newHashMap(base);
    conf.put(key, value);
    return conf;
  }

  @AfterEach
  void removeTables() {
    sql("DROP TABLE IF EXISTS %s", tableName);
    sql("DROP TABLE IF EXISTS %s", tableName(OTHER_TABLE));
    sql("DROP TABLE IF EXISTS %s", tableName(BUCKETED_8));
    sql("DROP TABLE IF EXISTS %s", tableName(BUCKETED_4));
  }

  @Test
  void windowUsesReportedOrdering() {
    createPartitionedTable(tableName);

    assertSortRemovedAndResultUnchanged(
        "SELECT p, id, row_number() OVER (PARTITION BY p ORDER BY id) AS rn FROM %s", tableName);
  }

  @Test
  void partitionSplitAcrossTaskGroupsKeepsSortWithoutSortedMerge() {
    createPartitionedTable(tableName);
    sql("ALTER TABLE %s SET TBLPROPERTIES ('%s' = '1')", tableName, TableProperties.SPLIT_SIZE);

    assertSortKeptAndResultUnchanged(
        "SELECT p, id, row_number() OVER (PARTITION BY p ORDER BY id) AS rn FROM %s", tableName);
  }

  @Test
  void partitionSplitAcrossTaskGroupsUsesReportedOrderingWithSortedMerge() {
    createPartitionedTable(tableName);
    sql("ALTER TABLE %s SET TBLPROPERTIES ('%s' = '1')", tableName, TableProperties.SPLIT_SIZE);

    assertSortRemovedAndResultUnchanged(
        orderingEnabledWith(
            SQLConf.V2_BUCKETING_PRESERVE_ORDERING_ON_COALESCE_ENABLED().key(), "true"),
        "SELECT p, id, row_number() OVER (PARTITION BY p ORDER BY id) AS rn FROM %s",
        tableName);
  }

  @Test
  void partitionWithMultiFileTaskGroupsUsesReportedOrdering() {
    createPartitionedTable(tableName);
    sql("INSERT INTO %s VALUES (0, 'z', 'A'), (4, 'd', 'A')", tableName);
    sql("INSERT INTO %s VALUES (2, 'y', 'A'), (7, 'g', 'A')", tableName);
    // every file costs 1 MB to open, so a 2 MB split holds exactly two files
    sql(
        "ALTER TABLE %s SET TBLPROPERTIES ('%s' = '%d', '%s' = '%d')",
        tableName, TableProperties.SPLIT_OPEN_FILE_COST, MB, TableProperties.SPLIT_SIZE, 2 * MB);

    withSQLConf(
        ORDERING_ENABLED,
        () ->
            assertThat(buildScan(tableIdent, ImmutableMap.of(), null).taskGroups())
                .hasSize(3)
                .allSatisfy(taskGroup -> assertThat(taskGroup.tasks()).hasSize(2)));
    assertSortRemovedAndResultUnchanged(
        orderingEnabledWith(
            SQLConf.V2_BUCKETING_PRESERVE_ORDERING_ON_COALESCE_ENABLED().key(), "true"),
        "SELECT p, id, row_number() OVER (PARTITION BY p ORDER BY id) AS rn FROM %s",
        tableName);
  }

  @Test
  void partitionKeyOrderingIsKeptWhenOrderingIsNotReported() {
    createPartitionedTable(tableName);
    createPartitionedTable(tableName(OTHER_TABLE));
    Map<String, String> conf =
        orderingDisabledWith(SQLConf.V2_BUCKETING_PARTITION_KEY_ORDERING_ENABLED().key(), "true");
    String query = "SELECT a.p, a.id, b.id FROM %s a JOIN %s b ON a.p = b.p";

    assertSortRemovedAndResultUnchanged(conf, query, tableName, tableName(OTHER_TABLE));
  }

  @Test
  void incrementalAppendScanReportsOrdering() {
    createPartitionedTable(tableName);
    Table table = validationCatalog.loadTable(tableIdent);
    Map<String, String> options =
        ImmutableMap.of(
            SparkReadOptions.START_SNAPSHOT_ID,
            String.valueOf(table.currentSnapshot().parentId()),
            SparkReadOptions.END_SNAPSHOT_ID,
            String.valueOf(table.currentSnapshot().snapshotId()));

    withSQLConf(
        ORDERING_ENABLED,
        () -> {
          SparkPartitioningAwareScan<?> scan = buildScan(tableIdent, options, null);
          assertThat(scan).isInstanceOf(SparkIncrementalAppendScan.class);
          assertThat(scan.description())
              .contains("orderedBy=p ASC NULLS FIRST, id ASC NULLS FIRST");
        });
  }

  @Test
  void sortOrderWithoutPartitionColumnReportsPartitionKeysFirst() {
    sql(
        "CREATE TABLE %s (id INT, data STRING, p STRING) USING iceberg PARTITIONED BY (p)",
        tableName);
    setSortOrder(tableIdent, "id");
    sql("INSERT INTO %s VALUES (1, 'a', 'A'), (3, 'c', 'A'), (10, 'j', 'B')", tableName);
    sql("INSERT INTO %s VALUES (2, 'b', 'A'), (3, 'x', 'A'), (11, 'k', 'B')", tableName);

    withSQLConf(
        ORDERING_ENABLED,
        () ->
            assertThat(reportedOrdering(tableIdent))
                .extracting(SortOrder::describe)
                .containsExactly("p ASC NULLS FIRST", "id ASC NULLS FIRST"));
    assertSortRemovedAndResultUnchanged(
        "SELECT p, id, row_number() OVER (PARTITION BY p ORDER BY id) AS rn FROM %s", tableName);
  }

  @Test
  void sortOrderWithSomePartitionColumnsReportsAllPartitionColumnsFirst() {
    sql(
        "CREATE TABLE %s (id INT, data STRING, p STRING, q STRING) "
            + "USING iceberg PARTITIONED BY (p, q)",
        tableName);
    setSortOrder(tableIdent, "p", "id");
    sql(
        "INSERT INTO %s VALUES (1, 'a', 'A', 'x'), (4, 'd', 'A', 'y'), (5, 'e', 'A', 'x')",
        tableName);
    sql(
        "INSERT INTO %s VALUES (2, 'b', 'A', 'x'), (3, 'c', 'A', 'y'), (6, 'f', 'A', 'y')",
        tableName);

    withSQLConf(
        ORDERING_ENABLED,
        () ->
            assertThat(reportedOrdering(tableIdent))
                .extracting(SortOrder::describe)
                .containsExactly("p ASC NULLS FIRST", "q ASC NULLS FIRST", "id ASC NULLS FIRST"));
    assertSortRemovedAndResultUnchanged(
        "SELECT p, q, id, row_number() OVER (PARTITION BY p, q ORDER BY id) AS rn FROM %s",
        tableName);
  }

  @Test
  void partitionColumnLaterInSortOrderReportsPartitionColumnFirst() {
    sql(
        "CREATE TABLE %s (id INT, data STRING, p STRING) USING iceberg PARTITIONED BY (p)",
        tableName);
    setSortOrder(tableIdent, "id", "p");
    sql("INSERT INTO %s VALUES (1, 'a', 'A'), (3, 'c', 'A'), (10, 'j', 'B')", tableName);
    sql("INSERT INTO %s VALUES (2, 'b', 'A'), (3, 'x', 'A'), (11, 'k', 'B')", tableName);

    withSQLConf(
        ORDERING_ENABLED,
        () ->
            assertThat(reportedOrdering(tableIdent))
                .extracting(SortOrder::describe)
                .containsExactly("p ASC NULLS FIRST", "id ASC NULLS FIRST"));
    assertSortRemovedAndResultUnchanged(
        "SELECT p, id, row_number() OVER (PARTITION BY p ORDER BY id) AS rn FROM %s", tableName);
  }

  @Test
  void vectorizedReaderRejectsTaskGroupsThatNeedMerging() {
    createPartitionedTable(tableName);
    sql(
        "CREATE TABLE %s (id INT, data STRING, p STRING) USING iceberg PARTITIONED BY (p)",
        tableName(OTHER_TABLE));
    setSortOrder(identifier(tableName(OTHER_TABLE)), "p", "id");
    sql("INSERT INTO %s VALUES (1, 'a', 'A'), (10, 'j', 'B')", tableName(OTHER_TABLE));

    withSQLConf(
        ORDERING_ENABLED,
        () -> {
          PartitionReaderFactory vectorizedFactory =
              buildScan(identifier(tableName(OTHER_TABLE)), ImmutableMap.of(), null)
                  .toBatch()
                  .createReaderFactory();
          assertThat(vectorizedFactory).isInstanceOf(SparkColumnarReaderFactory.class);
          InputPartition partitionA =
              Arrays.stream(
                      buildScan(tableIdent, ImmutableMap.of(), null)
                          .toBatch()
                          .planInputPartitions())
                  .filter(
                      partition ->
                          SparkOrderingUtil.needsMerging(
                              ((SparkInputPartition) partition).taskGroup()))
                  .findFirst()
                  .orElseThrow();

          assertThatThrownBy(() -> vectorizedFactory.createColumnarReader(partitionA))
              .isInstanceOf(IllegalStateException.class)
              .hasMessage(
                  "Cannot use vectorized reads for a task group that must be merged in sort order: 2 tasks");
        });
  }

  @Test
  void runtimeFilterKeepsGroupsReadableByReaderFactoryCreatedBeforeFiltering()
      throws NoSuchTableException {
    // one manifest keeps the planning order fixed, and appending the larger file last plans it
    // first, so only the re-plan after the filter could pack both files of partition A together
    sql(
        "CREATE TABLE %s (id BIGINT, data STRING, p STRING) USING iceberg PARTITIONED BY (p) "
            + "TBLPROPERTIES ('write.distribution-mode'='none', "
            + "'write.parquet.compression-codec'='uncompressed', "
            + "'write.parquet.row-group-size-bytes'='%d', '%s'='%d', '%s'='1', '%s'='1')",
        tableName,
        4 * MB,
        TableProperties.SPLIT_SIZE,
        20 * MB,
        TableProperties.SPLIT_OPEN_FILE_COST,
        TableProperties.MANIFEST_MIN_MERGE_COUNT);
    setSortOrder(tableIdent, "p", "id");
    long smallFileRows = 45_000L;
    long largeFileRows = 240_000L;
    rows("A", 10, 1, smallFileRows).writeTo(tableName).append();
    rows("B", 2, 0, 280_000L).writeTo(tableName).append();
    rows("A", 2, 0, largeFileRows).writeTo(tableName).append();

    withSQLConf(
        orderingEnabledWith(SparkSQLProperties.READ_ADAPTIVE_SPLIT_SIZE_PARALLELISM, "3"),
        () -> {
          SparkBatchQueryScan scan =
              (SparkBatchQueryScan) buildScan(tableIdent, ImmutableMap.of(), null);
          assertThat(scan.outputOrdering()).hasSize(2);
          PartitionReaderFactory readerFactory = scan.toBatch().createReaderFactory();
          assertThat(readerFactory).isInstanceOf(SparkColumnarReaderFactory.class);

          SparkBatchQueryScan replanned =
              (SparkBatchQueryScan) buildScan(tableIdent, ImmutableMap.of(), null);
          replanned.filter(new Predicate[] {partitionEquals("A")});
          assertThat(replanned.taskGroups())
              .as("Re-planning after the filter must pack both partition A files into one group")
              .anyMatch(SparkOrderingUtil::needsMerging);

          scan.filter(new Predicate[] {partitionEquals("A")});

          long numRows = 0;
          for (InputPartition partition : scan.toBatch().planInputPartitions()) {
            List<Long> ids = readIds(readerFactory, partition);
            assertThat(ids).isSorted();
            numRows += ids.size();
          }

          assertThat(numRows).isEqualTo(smallFileRows + largeFileRows);
        });
  }

  @Test
  void partitionColumnsInSortOrderAreReportedInPartitionOrder() {
    sql(
        "CREATE TABLE %s (id INT, data STRING, p STRING, q STRING) "
            + "USING iceberg PARTITIONED BY (p, q)",
        tableName);
    setSortOrder(tableIdent, "q", "p", "id");
    sql(
        "INSERT INTO %s VALUES (1, 'a', 'A', 'x'), (4, 'd', 'A', 'y'), (5, 'e', 'A', 'x')",
        tableName);
    sql(
        "INSERT INTO %s VALUES (2, 'b', 'A', 'x'), (3, 'c', 'A', 'y'), (6, 'f', 'A', 'y')",
        tableName);

    withSQLConf(
        ORDERING_ENABLED,
        () ->
            assertThat(reportedOrdering(tableIdent))
                .extracting(SortOrder::describe)
                .containsExactly("p ASC NULLS FIRST", "q ASC NULLS FIRST", "id ASC NULLS FIRST"));
    assertSortRemovedAndResultUnchanged(
        "SELECT p, q, id, row_number() OVER (PARTITION BY p, q ORDER BY id) AS rn FROM %s",
        tableName);
  }

  @Test
  void descendingPartitionColumnIsReportedAscending() {
    sql(
        "CREATE TABLE %s (id INT, data STRING, p STRING) USING iceberg PARTITIONED BY (p)",
        tableName);
    validationCatalog.loadTable(tableIdent).replaceSortOrder().desc("p").asc("id").commit();
    sql("INSERT INTO %s VALUES (1, 'a', 'A'), (3, 'c', 'A'), (10, 'j', 'B')", tableName);
    sql("INSERT INTO %s VALUES (2, 'b', 'A'), (3, 'x', 'A'), (11, 'k', 'B')", tableName);

    withSQLConf(
        ORDERING_ENABLED,
        () ->
            assertThat(reportedOrdering(tableIdent))
                .extracting(SortOrder::describe)
                .containsExactly("p ASC NULLS FIRST", "id ASC NULLS FIRST"));
    assertSortRemovedAndResultUnchanged(
        "SELECT p, id, row_number() OVER (PARTITION BY p ORDER BY id) AS rn FROM %s", tableName);
  }

  @Test
  void bucketPartitionColumnIsNotReportedAsConstant() {
    sql(
        "CREATE TABLE %s (id INT, data STRING, p STRING) "
            + "USING iceberg PARTITIONED BY (p, bucket(4, id))",
        tableName);
    setSortOrder(tableIdent, "data");
    sql("INSERT INTO %s VALUES (1, 'a', 'A'), (2, 'c', 'A'), (3, 'e', 'B')", tableName);
    sql("INSERT INTO %s VALUES (1, 'b', 'A'), (2, 'd', 'A'), (3, 'f', 'B')", tableName);

    withSQLConf(
        ORDERING_ENABLED,
        () ->
            assertThat(reportedOrdering(tableIdent))
                .extracting(SortOrder::describe)
                .containsExactly("p ASC NULLS FIRST", "data ASC NULLS FIRST"));
  }

  @Test
  void partitionColumnsAloneAreReportedWithoutMerging() {
    createPartitionedTable(tableName);
    StructType projection =
        new StructType().add("data", DataTypes.StringType).add("p", DataTypes.StringType);

    withSQLConf(
        ORDERING_ENABLED,
        () -> {
          SparkBatchQueryScan scan =
              (SparkBatchQueryScan) buildScan(tableIdent, ImmutableMap.of(), projection);
          assertThat(scan.outputOrdering())
              .extracting(SortOrder::describe)
              .containsExactly("p ASC NULLS FIRST");
          assertThat(scan.taskGroups()).noneMatch(SparkOrderingUtil::needsMerging);
          assertThat(scan.toBatch().createReaderFactory())
              .isInstanceOf(SparkColumnarReaderFactory.class);

          scan.filter(new Predicate[] {partitionEquals("A")});

          assertThat(scan.taskGroups())
              .singleElement()
              .satisfies(taskGroup -> assertThat(taskGroup.tasks()).hasSize(2));
          assertThat(scan.taskGroups()).noneMatch(SparkOrderingUtil::needsMerging);
        });
  }

  @Test
  void partitionColumnsAloneIgnoreTheFileLimit() {
    createPartitionedTable(tableName);
    sql("INSERT INTO %s VALUES (7, 'g', 'A')", tableName);
    StructType projection =
        new StructType().add("data", DataTypes.StringType).add("p", DataTypes.StringType);

    withSQLConf(
        orderingEnabledWith(SparkSQLProperties.PRESERVE_DATA_ORDERING_MAX_FILES_PER_SPLIT, "2"),
        () ->
            assertThat(buildScan(tableIdent, ImmutableMap.of(), projection).outputOrdering())
                .extracting(SortOrder::describe)
                .containsExactly("p ASC NULLS FIRST"));
  }

  @Test
  void floatingPointSortKeyWithNegativeNaNKeepsSparkOrder() throws IOException {
    sql(
        "CREATE TABLE %s (id INT, score DOUBLE, p STRING) USING iceberg PARTITIONED BY (p)",
        tableName);
    setSortOrder(tableIdent, "p", "score");
    Table table = validationCatalog.loadTable(tableIdent);

    // the table spec's sort order puts a NaN with the sign bit set first
    double negativeNaN = Double.longBitsToDouble(0xfff8000000000000L);
    DataFile file1 =
        sortedDataFile(
            table,
            scoreRecord(table, 1, negativeNaN),
            scoreRecord(table, 2, 1.0),
            scoreRecord(table, 3, 3.0));
    DataFile file2 = sortedDataFile(table, scoreRecord(table, 4, 2.0));
    table.newAppend().appendFile(file1).appendFile(file2).commit();

    withSQLConf(
        ORDERING_ENABLED,
        () ->
            assertThat(reportedOrdering(tableIdent))
                .extracting(SortOrder::describe)
                .containsExactly("p ASC NULLS FIRST"));
    assertResultUnchanged(
        ORDERING_ENABLED,
        "SELECT id, row_number() OVER (PARTITION BY p ORDER BY score) AS rn FROM %s",
        tableName);
  }

  @Test
  void timeTravelAfterSortColumnRenameUsesSnapshotColumnNames() {
    createPartitionedTable(tableName);
    long snapshotId = validationCatalog.loadTable(tableIdent).currentSnapshot().snapshotId();
    sql("ALTER TABLE %s RENAME COLUMN id TO ident", tableName);

    assertSortRemovedAndResultUnchanged(
        "SELECT p, id, row_number() OVER (PARTITION BY p ORDER BY id) AS rn "
            + "FROM %s VERSION AS OF %d",
        tableName, snapshotId);
  }

  @Test
  void scanDescriptionShowsReportedOrdering() {
    createPartitionedTable(tableName);

    withSQLConf(
        ORDERING_ENABLED,
        () ->
            assertThat(buildScan(tableIdent, ImmutableMap.of(), null).description())
                .contains("orderedBy=p ASC NULLS FIRST, id ASC NULLS FIRST"));
  }

  @Test
  void scanDescriptionShowsNoOrderingWhenNotReported() {
    createPartitionedTable(tableName);

    withSQLConf(
        ORDERING_DISABLED,
        () ->
            assertThat(buildScan(tableIdent, ImmutableMap.of(), null).description())
                .endsWith("orderedBy=)"));
  }

  @Test
  void sortMergeJoinUsesReportedOrdering() {
    createPartitionedTable(tableName);
    createPartitionedTable(tableName(OTHER_TABLE));

    assertSortRemovedAndResultUnchanged(
        "SELECT a.p, a.id, b.data FROM %s a JOIN %s b ON a.p = b.p AND a.id = b.id",
        tableName, tableName(OTHER_TABLE));
  }

  @Test
  void sortAggregateUsesReportedOrdering() {
    createPartitionedTable(tableName);

    assertSortRemovedAndResultUnchanged(
        "SELECT p, id, max(data), count(*) FROM %s GROUP BY p, id", tableName);
  }

  @Test
  void scanReturnsRowsInSortOrder() {
    createPartitionedTable(tableName);
    List<Object[]> expected = sql("SELECT id, data FROM %s WHERE p = 'A'", tableName);

    List<Object[]> rows =
        sqlWithConf(
            ORDERING_ENABLED, String.format("SELECT id, data FROM %s WHERE p = 'A'", tableName));

    assertThat(rows).containsExactlyInAnyOrderElementsOf(expected);
    assertThat(rows.stream().map(row -> (Integer) row[0]).toList()).isSorted();
  }

  @Test
  void unprojectedSortKeyMergesAllRows() {
    createPartitionedTable(tableName);

    assertSortRemovedAndResultUnchanged(
        "SELECT p, count(*), max(data) FROM %s GROUP BY p", tableName);
  }

  @Test
  void positionDeletesKeepReportedOrdering() throws IOException {
    createPartitionedTable(tableName);
    sql("INSERT INTO %s VALUES (4, 'd', 'A'), (7, 'g', 'A')", tableName);
    Table table = validationCatalog.loadTable(tableIdent);
    DataFile firstFile = dataFile(table, "A", 1);
    List<Pair<CharSequence, Long>> deletes = Lists.newArrayList();
    for (long pos = 0; pos < firstFile.recordCount(); pos += 1) {
      deletes.add(Pair.of(firstFile.location(), pos));
    }

    DeleteFile posDeletes =
        FileHelpers.writeDeleteFile(
                table,
                Files.localOutput(File.createTempFile("junit", null, temp.toFile())),
                TestHelpers.Row.of("A"),
                deletes,
                TableUtil.formatVersion(table))
            .first();
    table.newRowDelta().addDeletes(posDeletes).commit();

    withSQLConf(
        ORDERING_ENABLED, () -> assertThat(reportedOrdering(tableIdent)).hasSize(numSortFields()));
    assertSortRemovedAndResultUnchanged(
        "SELECT p, id, row_number() OVER (PARTITION BY p ORDER BY id) AS rn FROM %s", tableName);
  }

  @Test
  void unsortedTableKeepsSplitPlanning() {
    sql(
        "CREATE TABLE %s (id INT, data STRING, p STRING) USING iceberg PARTITIONED BY (p)",
        tableName);
    sql("INSERT INTO %s VALUES (1, 'a', 'A'), (10, 'j', 'B')", tableName);
    sql("INSERT INTO %s VALUES (2, 'b', 'A'), (11, 'k', 'B')", tableName);
    Map<String, String> options = ImmutableMap.of(SparkReadOptions.SPLIT_SIZE, "1");

    withSQLConf(
        ORDERING_ENABLED,
        () -> {
          SparkPartitioningAwareScan<?> scan = buildScan(tableIdent, options, null);
          assertThat(scan.outputOrdering()).isEmpty();
          assertThat(scan.taskGroups()).hasSize(numDataFiles());
        });
  }

  @Test
  void bucketedSelfJoinUsesReportedOrdering() {
    createBucketedTable(tableName(BUCKETED_8), 8);

    assertSortRemovedAndResultUnchanged(
        "SELECT a.id, b.data FROM %s a JOIN %s b ON a.id = b.id",
        tableName(BUCKETED_8), tableName(BUCKETED_8));
  }

  @Test
  void bucketedThreeWayJoinUsesReportedOrdering() {
    createBucketedTable(tableName(BUCKETED_8), 8);
    createBucketedTable(tableName(OTHER_TABLE), 8);

    assertSortRemovedAndResultUnchanged(
        "SELECT a.id, b.data, c.data FROM %s a JOIN %s b ON a.id = b.id JOIN %s c ON b.id = c.id",
        tableName(BUCKETED_8), tableName(OTHER_TABLE), tableName(BUCKETED_8));
  }

  @Test
  void bucketedJoinWithSkewedKeyIsCorrect() {
    createBucketedTable(tableName(BUCKETED_8), 8);
    createBucketedTable(tableName(OTHER_TABLE), 8);
    // ids 8 and 16 add four files to each of their buckets
    for (int file = 0; file < 4; file += 1) {
      sql("INSERT INTO %s VALUES (%d, 'skew'), (%d, 'skew')", tableName(OTHER_TABLE), 8, 16);
    }
    // at split size 1 every file is its own task group, so every bucket has several splits
    sql(
        "ALTER TABLE %s SET TBLPROPERTIES ('%s' = '1')",
        tableName(OTHER_TABLE), TableProperties.SPLIT_SIZE);
    withSQLConf(
        ORDERING_ENABLED,
        () -> {
          SparkPartitioningAwareScan<?> skewedScan =
              buildScan(identifier(tableName(OTHER_TABLE)), ImmutableMap.of(), null);
          assertThat(skewedScan.taskGroups()).hasSizeGreaterThan(8);
          assertThat(skewedScan.outputOrdering()).hasSize(1);
          assertThat(reportedOrdering(identifier(tableName(BUCKETED_8)))).hasSize(1);
        });

    assertResultUnchanged(
        orderingEnabledWith(
            SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED().key(), "true"),
        "SELECT a.id, b.data FROM %s a JOIN %s b ON a.id = b.id",
        tableName(BUCKETED_8),
        tableName(OTHER_TABLE));
  }

  @Test
  void compatibleBucketTransformsKeepReportedOrdering() {
    createBucketedTable(tableName(BUCKETED_8), 8);
    createBucketedTable(tableName(BUCKETED_4), 4);
    Map<String, String> conf =
        orderingEnabledWith(SQLConf.V2_BUCKETING_ALLOW_COMPATIBLE_TRANSFORMS().key(), "true");

    withSQLConf(
        conf, () -> assertThat(reportedOrdering(identifier(tableName(BUCKETED_8)))).hasSize(1));
    assertResultUnchanged(
        conf,
        "SELECT a.id, b.data FROM %s a JOIN %s b ON a.id = b.id",
        tableName(BUCKETED_8),
        tableName(BUCKETED_4));
  }

  @Test
  void compatibleBucketTransformsUseReportedOrderingWithSortedMerge() {
    createBucketedTable(tableName(BUCKETED_8), 8);
    createBucketedTable(tableName(BUCKETED_4), 4);
    Map<String, String> conf =
        withConf(
            orderingEnabledWith(SQLConf.V2_BUCKETING_ALLOW_COMPATIBLE_TRANSFORMS().key(), "true"),
            SQLConf.V2_BUCKETING_PRESERVE_ORDERING_ON_COALESCE_ENABLED().key(),
            "true");

    assertSortRemovedAndResultUnchanged(
        conf,
        "SELECT a.id, b.data FROM %s a JOIN %s b ON a.id = b.id",
        tableName(BUCKETED_8),
        tableName(BUCKETED_4));
  }

  @Test
  void joinKeysSubsetOfPartitionKeysKeepJoinCorrect() {
    createTwoKeyTable(tableName);
    createTwoKeyTable(tableName(OTHER_TABLE));
    Map<String, String> conf =
        orderingEnabledWith(
            SQLConf.V2_BUCKETING_ALLOW_JOIN_KEYS_SUBSET_OF_PARTITION_KEYS().key(), "true");

    withSQLConf(conf, () -> assertThat(reportedOrdering(tableIdent)).hasSize(numSortFields()));
    assertResultUnchanged(
        conf,
        "SELECT a.p, a.id, b.data FROM %s a JOIN %s b ON a.p = b.p AND a.id = b.id",
        tableName,
        tableName(OTHER_TABLE));
  }

  @Test
  void joinKeysSubsetOfPartitionKeysKeepWindowCorrect() {
    createTwoKeyTable(tableName);
    Map<String, String> conf =
        orderingEnabledWith(
            SQLConf.V2_BUCKETING_ALLOW_JOIN_KEYS_SUBSET_OF_PARTITION_KEYS().key(), "true");

    withSQLConf(conf, () -> assertThat(reportedOrdering(tableIdent)).hasSize(numSortFields()));
    assertResultUnchanged(
        conf,
        "SELECT p, q, id, row_number() OVER (PARTITION BY p ORDER BY id, q, data) AS rn FROM %s",
        tableName);
  }

  @Test
  void unpartitionedTableDoesNotReportOrdering() {
    sql("CREATE TABLE %s (id INT, data STRING) USING iceberg", tableName);
    setSortOrder(tableIdent, "id");
    sql("INSERT INTO %s VALUES (1, 'a'), (3, 'c')", tableName);
    sql("INSERT INTO %s VALUES (2, 'b'), (4, 'd')", tableName);

    withSQLConf(ORDERING_ENABLED, () -> assertThat(reportedOrdering(tableIdent)).isEmpty());
  }

  @Test
  void emptyTableReportsNoOrdering() {
    sql(
        "CREATE TABLE %s (id INT, data STRING, p STRING) USING iceberg PARTITIONED BY (p)",
        tableName);
    setSortOrder(tableIdent, "p", "id");

    withSQLConf(ORDERING_ENABLED, () -> assertThat(reportedOrdering(tableIdent)).isEmpty());
    assertResultUnchanged(
        ORDERING_ENABLED,
        "SELECT p, id, row_number() OVER (PARTITION BY p ORDER BY id) AS rn FROM %s",
        tableName);
  }

  @Test
  void orderingWithoutGroupingIsIgnored() {
    createPartitionedTable(tableName);
    Map<String, String> conf =
        orderingEnabledWith(SparkSQLProperties.PRESERVE_DATA_GROUPING, "false");

    withSQLConf(conf, () -> assertThat(reportedOrdering(tableIdent)).isEmpty());
    assertResultUnchanged(
        conf,
        "SELECT p, id, row_number() OVER (PARTITION BY p ORDER BY id) AS rn FROM %s",
        tableName);
  }

  @Test
  void uuidSortKeyDoesNotReportOrdering() {
    Schema schema =
        new Schema(
            Types.NestedField.optional(1, "u", Types.UUIDType.get()),
            Types.NestedField.optional(2, "p", Types.StringType.get()));
    validationCatalog.createTable(
        tableIdent, schema, PartitionSpec.builderFor(schema).identity("p").build());
    setSortOrder(tableIdent, "p", "u");
    sql("INSERT INTO %s VALUES ('%s', 'A')", tableName, "00000000-0000-0000-0000-000000000001");
    sql("INSERT INTO %s VALUES ('%s', 'A')", tableName, "ffffffff-0000-0000-0000-000000000001");

    withSQLConf(ORDERING_ENABLED, () -> assertThat(reportedOrdering(tableIdent)).isEmpty());
  }

  @Test
  void olderSortOrderDoesNotReportOrdering() {
    createPartitionedTable(tableName);
    setSortOrder(tableIdent, "p", "data");

    withSQLConf(ORDERING_ENABLED, () -> assertThat(reportedOrdering(tableIdent)).isEmpty());
  }

  @Test
  void equalityDeletesDoNotReportOrdering() throws IOException {
    createPartitionedTable(tableName);
    Table table = validationCatalog.loadTable(tableIdent);
    Schema deleteSchema = table.schema().select("data");
    Record delete = GenericRecord.create(deleteSchema);
    DeleteFile eqDeletes =
        FileHelpers.writeDeleteFile(
            table,
            Files.localOutput(File.createTempFile("junit", null, temp.toFile())),
            TestHelpers.Row.of("A"),
            ImmutableList.of(delete.copy("data", "c")),
            deleteSchema);
    table.newRowDelta().addDeletes(eqDeletes).commit();

    withSQLConf(ORDERING_ENABLED, () -> assertThat(reportedOrdering(tableIdent)).isEmpty());
    assertResultUnchanged(
        ORDERING_ENABLED,
        "SELECT p, id, row_number() OVER (PARTITION BY p ORDER BY id) AS rn FROM %s",
        tableName);
  }

  @Test
  void tooManyFilesPerSplitDisablesOrdering() {
    createPartitionedTable(tableName);
    sql("INSERT INTO %s VALUES (7, 'g', 'A')", tableName);

    withSQLConf(
        orderingEnabledWith(SparkSQLProperties.PRESERVE_DATA_ORDERING_MAX_FILES_PER_SPLIT, "2"),
        () -> {
          SparkPartitioningAwareScan<?> scan = buildScan(tableIdent, ImmutableMap.of(), null);
          assertThat(scan.outputOrdering()).isEmpty();
          assertThat(scan.taskGroups())
              .extracting(taskGroup -> taskGroup.tasks().size())
              .containsExactlyInAnyOrder(3, 2);
        });
  }

  @Test
  void filesPerSplitAtLimitReportOrdering() {
    createPartitionedTable(tableName);

    withSQLConf(
        orderingEnabledWith(SparkSQLProperties.PRESERVE_DATA_ORDERING_MAX_FILES_PER_SPLIT, "2"),
        () -> {
          SparkPartitioningAwareScan<?> scan = buildScan(tableIdent, ImmutableMap.of(), null);
          assertThat(scan.outputOrdering()).hasSize(numSortFields());
          assertThat(scan.taskGroups())
              .extracting(taskGroup -> taskGroup.tasks().size())
              .containsExactly(2, 2);
        });
  }

  @Test
  void splitTaskGroupsReportOrdering() {
    createPartitionedTable(tableName);
    Map<String, String> options = ImmutableMap.of(SparkReadOptions.SPLIT_SIZE, "1");

    withSQLConf(
        orderingEnabledWith(SparkSQLProperties.PRESERVE_DATA_ORDERING_MAX_FILES_PER_SPLIT, "2"),
        () -> {
          SparkPartitioningAwareScan<?> scan = buildScan(tableIdent, options, null);
          assertThat(scan.outputOrdering()).hasSize(numSortFields());
          // at split size 1 every file is its own task group
          assertThat(scan.taskGroups()).hasSize(numDataFiles());
        });
  }

  @Test
  void unprojectedSortKeyTrimsReportedOrdering() {
    sql(
        "CREATE TABLE %s (id INT, data STRING, p STRING) USING iceberg PARTITIONED BY (p)",
        tableName);
    setSortOrder(tableIdent, "p", "id", "data");
    sql("INSERT INTO %s VALUES (1, 'a', 'A'), (3, 'c', 'A')", tableName);
    sql("INSERT INTO %s VALUES (2, 'b', 'A'), (4, 'd', 'A')", tableName);
    StructType projection =
        new StructType().add("id", DataTypes.IntegerType).add("p", DataTypes.StringType);

    withSQLConf(
        ORDERING_ENABLED,
        () -> {
          SortOrder[] ordering =
              buildScan(tableIdent, ImmutableMap.of(), projection).outputOrdering();
          assertThat(ordering)
              .extracting(order -> order.expression().describe())
              .containsExactly("p", "id");
        });
  }

  @Test
  void runtimeFilterKeepsReportedOrdering() {
    createPartitionedTable(tableName);

    withSQLConf(
        ORDERING_ENABLED,
        () -> {
          SparkBatchQueryScan scan =
              (SparkBatchQueryScan) buildScan(tableIdent, ImmutableMap.of(), null);
          SortOrder[] ordering = scan.outputOrdering();
          assertThat(ordering).hasSize(numSortFields());

          scan.filter(new Predicate[] {partitionEquals("A")});

          assertThat(scan.outputOrdering()).isEqualTo(ordering);
          assertThat(scan.taskGroups()).hasSize(1);
          assertThat(SparkOrderingUtil.needsMerging(scan.taskGroups().get(0))).isTrue();
          assertThat(scan.taskGroups().get(0).tasks()).hasSize(2);
        });
  }

  @Test
  void runtimeFilterKeepsRejectedOrdering() {
    createPartitionedTable(tableName);
    sql("INSERT INTO %s VALUES (7, 'g', 'A')", tableName);
    withSQLConf(
        orderingEnabledWith(SparkSQLProperties.PRESERVE_DATA_ORDERING_MAX_FILES_PER_SPLIT, "2"),
        () -> {
          SparkBatchQueryScan scan =
              (SparkBatchQueryScan) buildScan(tableIdent, ImmutableMap.of(), null);
          assertThat(scan.outputOrdering()).isEmpty();

          // partition B alone is within the limit, but the decision must not change
          scan.filter(new Predicate[] {partitionEquals("B")});

          assertThat(scan.outputOrdering()).isEmpty();
          assertThat(scan.taskGroups())
              .singleElement()
              .satisfies(taskGroup -> assertThat(taskGroup.tasks()).hasSize(2));
          assertThat(scan.taskGroups()).noneMatch(SparkOrderingUtil::needsMerging);
        });
  }

  @Test
  void singleFileTasksKeepVectorizedReads() {
    sql(
        "CREATE TABLE %s (id INT, data STRING, p STRING) USING iceberg PARTITIONED BY (p)",
        tableName);
    setSortOrder(tableIdent, "p", "id");
    sql("INSERT INTO %s VALUES (1, 'a', 'A'), (2, 'b', 'A'), (10, 'j', 'B')", tableName);

    withSQLConf(
        ORDERING_ENABLED,
        () -> {
          SparkPartitioningAwareScan<?> scan = buildScan(tableIdent, ImmutableMap.of(), null);
          assertThat(scan.outputOrdering()).hasSize(numSortFields());
          assertThat(scan.toBatch().createReaderFactory())
              .isInstanceOf(SparkColumnarReaderFactory.class);
        });
  }

  @Test
  void multiFileTasksUseRowReads() {
    createPartitionedTable(tableName);

    withSQLConf(
        ORDERING_ENABLED,
        () -> {
          SparkPartitioningAwareScan<?> scan = buildScan(tableIdent, ImmutableMap.of(), null);
          assertThat(scan.outputOrdering()).hasSize(numSortFields());
          assertThat(scan.toBatch().createReaderFactory())
              .isInstanceOf(SparkRowReaderFactory.class);
        });
  }

  @Test
  void multiFileOrcTasksUseRowReads() {
    sql(
        "CREATE TABLE %s (id INT, data STRING, p STRING) USING iceberg PARTITIONED BY (p) "
            + "TBLPROPERTIES ('%s'='orc', '%s'='true')",
        tableName, TableProperties.DEFAULT_FILE_FORMAT, TableProperties.ORC_VECTORIZATION_ENABLED);
    setSortOrder(tableIdent, "p", "id");
    sql("INSERT INTO %s VALUES (1, 'a', 'A'), (3, 'c', 'A'), (10, 'j', 'B')", tableName);
    sql("INSERT INTO %s VALUES (2, 'b', 'A'), (4, 'd', 'A'), (11, 'k', 'B')", tableName);

    withSQLConf(
        ORDERING_ENABLED,
        () -> {
          SparkPartitioningAwareScan<?> scan = buildScan(tableIdent, ImmutableMap.of(), null);
          assertThat(scan.outputOrdering()).hasSize(numSortFields());
          assertThat(scan.toBatch().createReaderFactory())
              .isInstanceOf(SparkRowReaderFactory.class);
        });
    assertSortRemovedAndResultUnchanged(
        "SELECT p, id, row_number() OVER (PARTITION BY p ORDER BY id) AS rn FROM %s", tableName);
  }

  @Test
  void copyOnWriteMergeIsCorrect() {
    assertMergeIsCorrect(RowLevelOperationMode.COPY_ON_WRITE);
  }

  @Test
  void mergeOnReadMergeIsCorrect() {
    assertMergeIsCorrect(RowLevelOperationMode.MERGE_ON_READ);
  }

  @Test
  void mergeOnReadDeleteIsCorrect() {
    createBucketedTable(tableName, 4);
    setRowLevelMode(RowLevelOperationMode.MERGE_ON_READ);
    List<Object[]> expected = sql("SELECT id, data FROM %s WHERE id %% 7 != 0", tableName);

    withSQLConf(
        ORDERING_ENABLED,
        () -> {
          SparkPlan plan = executeAndKeepPlan("DELETE FROM %s WHERE id %% 7 = 0", tableName);
          assertTargetScanIsOrdered(plan, SparkBatchQueryScan.class);
        });

    assertThat(sql("SELECT id, data FROM %s", tableName))
        .containsExactlyInAnyOrderElementsOf(expected);
  }

  @Test
  void descendingSortOrderUsesReportedOrdering() {
    sql(
        "CREATE TABLE %s (id INT, data STRING, p STRING) USING iceberg PARTITIONED BY (p)",
        tableName);
    validationCatalog.loadTable(tableIdent).replaceSortOrder().asc("p").desc("id").commit();
    sql("INSERT INTO %s VALUES (5, 'e', 'A'), (3, 'c', 'A'), (1, 'a', 'A')", tableName);
    sql("INSERT INTO %s VALUES (6, 'f', 'A'), (4, 'd', 'A'), (2, 'b', 'A')", tableName);

    assertSortRemovedAndResultUnchanged(
        "SELECT p, id, row_number() OVER (PARTITION BY p ORDER BY id DESC) AS rn FROM %s",
        tableName);
  }

  @Test
  void nullsFirstSortOrderUsesReportedOrdering() {
    createTableWithNullIds(NullOrder.NULLS_FIRST);

    assertSortRemovedAndResultUnchanged(
        "SELECT p, id, row_number() OVER (PARTITION BY p ORDER BY id ASC NULLS FIRST) AS rn "
            + "FROM %s",
        tableName);
  }

  @Test
  void nullsLastSortOrderUsesReportedOrdering() {
    createTableWithNullIds(NullOrder.NULLS_LAST);

    assertSortRemovedAndResultUnchanged(
        "SELECT p, id, row_number() OVER (PARTITION BY p ORDER BY id ASC NULLS LAST) AS rn "
            + "FROM %s",
        tableName);
  }

  @Test
  void mismatchedNullOrderKeepsSort() {
    createTableWithNullIds(NullOrder.NULLS_LAST);

    assertSortKeptAndResultUnchanged(
        "SELECT p, id, row_number() OVER (PARTITION BY p ORDER BY id ASC NULLS FIRST) AS rn "
            + "FROM %s",
        tableName);
  }

  private Dataset<Row> rows(String partition, long idStep, long idOffset, long numRows) {
    String id = "id * " + idStep + " + " + idOffset;
    return spark
        .range(0, numRows)
        .selectExpr(
            id + " AS id",
            "sha2(cast(" + id + " AS STRING), 256) AS data",
            "'" + partition + "' AS p")
        .coalesce(1);
  }

  private static List<Long> readIds(PartitionReaderFactory factory, InputPartition partition) {
    List<Long> ids = Lists.newArrayList();
    try (PartitionReader<ColumnarBatch> reader = factory.createColumnarReader(partition)) {
      while (reader.next()) {
        ColumnarBatch batch = reader.get();
        for (int row = 0; row < batch.numRows(); row += 1) {
          ids.add(batch.column(0).getLong(row));
        }
      }
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }

    return ids;
  }

  private DataFile sortedDataFile(Table table, Record... records) throws IOException {
    DataFile file =
        FileHelpers.writeDataFile(
            table,
            Files.localOutput(File.createTempFile("junit", null, temp.toFile())),
            TestHelpers.Row.of("A"),
            Arrays.asList(records));
    return DataFiles.builder(table.spec()).copy(file).withSortOrder(table.sortOrder()).build();
  }

  private static Record scoreRecord(Table table, int id, double score) {
    Record record = GenericRecord.create(table.schema());
    record.setField("id", id);
    record.setField("score", score);
    record.setField("p", "A");
    return record;
  }

  // rows of partition A are split across two files with interleaved and duplicate IDs
  private void createPartitionedTable(String name) {
    sql("CREATE TABLE %s (id INT, data STRING, p STRING) USING iceberg PARTITIONED BY (p)", name);
    setSortOrder(identifier(name), "p", "id");
    sql("INSERT INTO %s VALUES (1, 'a', 'A'), (3, 'c', 'A'), (5, 'e', 'A'), (10, 'j', 'B')", name);
    sql("INSERT INTO %s VALUES (2, 'b', 'A'), (3, 'x', 'A'), (6, 'f', 'A'), (11, 'k', 'B')", name);
  }

  // each bucket has three files with interleaved IDs
  private void createBucketedTable(String name, int numBuckets) {
    sql(
        "CREATE TABLE %s (id INT, data STRING) USING iceberg PARTITIONED BY (bucket(%d, id))",
        name, numBuckets);
    setSortOrder(identifier(name), "id");
    for (int file = 0; file < 3; file += 1) {
      StringBuilder values = new StringBuilder();
      for (int id = file; id < 60; id += 3) {
        values
            .append(values.length() == 0 ? "" : ", ")
            .append(String.format("(%d, 'd%d')", id, id));
      }

      sql("INSERT INTO %s VALUES %s", name, values);
    }
  }

  // each (p, q) partition holds rows from both files, and p spans two values of q
  private void createTwoKeyTable(String name) {
    sql(
        "CREATE TABLE %s (id INT, data STRING, p STRING, q STRING) "
            + "USING iceberg PARTITIONED BY (p, q)",
        name);
    setSortOrder(identifier(name), "p", "q", "id");
    sql(
        "INSERT INTO %s VALUES (1, 'a', 'A', 'x'), (4, 'd', 'A', 'y'), (5, 'e', 'A', 'x'), "
            + "(10, 'j', 'B', 'x')",
        name);
    sql(
        "INSERT INTO %s VALUES (2, 'b', 'A', 'x'), (3, 'c', 'A', 'y'), (6, 'f', 'A', 'y'), "
            + "(11, 'k', 'B', 'y')",
        name);
  }

  private TableIdentifier identifier(String name) {
    return TableIdentifier.of("default", name.substring(name.lastIndexOf('.') + 1));
  }

  private void setSortOrder(TableIdentifier ident, String... columns) {
    ReplaceSortOrder sortOrder = validationCatalog.loadTable(ident).replaceSortOrder();
    for (String column : columns) {
      sortOrder = sortOrder.asc(column);
    }

    sortOrder.commit();
  }

  private SortOrder[] reportedOrdering(TableIdentifier ident) {
    return buildScan(ident, ImmutableMap.of(), null).outputOrdering();
  }

  private void assertTargetScanIsOrdered(SparkPlan plan, Class<?> scanClass) {
    SparkPlan commandPlan = ((CommandResultExec) plan).commandPhysicalPlan();
    List<Scan> orderedScans =
        collectPlans(commandPlan, BatchScanExec.class).stream()
            .map(BatchScanExec::scan)
            .filter(scan -> ((SupportsReportOrdering) scan).outputOrdering().length > 0)
            .collect(Collectors.toList());

    assertThat(orderedScans)
        .singleElement()
        .isInstanceOf(scanClass)
        .satisfies(scan -> assertThat(scan.description()).contains("orderedBy=id ASC NULLS FIRST"));
  }

  private static <T extends SparkPlan> List<T> collectPlans(SparkPlan plan, Class<T> planClass) {
    Seq<T> plans =
        SPARK_HELPER.collect(
            plan,
            new PartialFunction<SparkPlan, T>() {
              @Override
              public T apply(SparkPlan node) {
                return planClass.cast(node);
              }

              @Override
              public boolean isDefinedAt(SparkPlan node) {
                return planClass.isInstance(node);
              }
            });
    return CollectionConverters.asJava(plans);
  }

  private SparkPartitioningAwareScan<?> buildScan(
      TableIdentifier ident, Map<String, String> options, StructType projection) {
    SparkTable sparkTable = SparkTable.create(validationCatalog.loadTable(ident), (String) null);
    ScanBuilder builder = sparkTable.newScanBuilder(new CaseInsensitiveStringMap(options));
    if (projection != null) {
      ((SparkScanBuilder) builder).pruneColumns(projection);
    }

    return (SparkPartitioningAwareScan<?>) builder.build();
  }

  private static Predicate partitionEquals(String value) {
    return new Predicate(
        "=",
        new Expression[] {
          Spark3Util.toNamedReference("p"),
          new LiteralValue<>(UTF8String.fromString(value), DataTypes.StringType)
        });
  }

  private void assertMergeIsCorrect(RowLevelOperationMode mode) {
    createBucketedTable(tableName, 4);
    setRowLevelMode(mode);
    sql("CREATE TABLE %s (id INT, data STRING) USING iceberg", tableName(OTHER_TABLE));
    sql("INSERT INTO %s VALUES (1, 'new1'), (4, 'new4'), (100, 'new100')", tableName(OTHER_TABLE));
    List<Object[]> expected =
        sql(
            "SELECT coalesce(s.id, t.id), coalesce(s.data, t.data) "
                + "FROM %s t FULL OUTER JOIN %s s ON t.id = s.id",
            tableName, tableName(OTHER_TABLE));

    Class<?> targetScanClass =
        mode == RowLevelOperationMode.COPY_ON_WRITE
            ? SparkCopyOnWriteScan.class
            : SparkBatchQueryScan.class;

    withSQLConf(
        ORDERING_ENABLED,
        () -> {
          SparkPlan plan =
              executeAndKeepPlan(
                  "MERGE INTO %s t USING %s s ON t.id = s.id "
                      + "WHEN MATCHED THEN UPDATE SET t.data = s.data "
                      + "WHEN NOT MATCHED THEN INSERT *",
                  tableName, tableName(OTHER_TABLE));
          assertTargetScanIsOrdered(plan, targetScanClass);
        });

    assertThat(sql("SELECT id, data FROM %s", tableName))
        .containsExactlyInAnyOrderElementsOf(expected);
  }

  private void setRowLevelMode(RowLevelOperationMode mode) {
    sql(
        "ALTER TABLE %s SET TBLPROPERTIES (%s)",
        tableName,
        tablePropsAsString(
            ImmutableMap.of(
                TableProperties.DELETE_MODE, mode.modeName(),
                TableProperties.UPDATE_MODE, mode.modeName(),
                TableProperties.MERGE_MODE, mode.modeName())));
  }

  // each file is sorted with nulls where the sort order puts them
  private void createTableWithNullIds(NullOrder nullOrder) {
    sql(
        "CREATE TABLE %s (id INT, data STRING, p STRING) USING iceberg PARTITIONED BY (p)",
        tableName);
    validationCatalog
        .loadTable(tableIdent)
        .replaceSortOrder()
        .asc("p")
        .asc("id", nullOrder)
        .commit();
    String nullsFirst = nullOrder == NullOrder.NULLS_FIRST ? "(null, 'x', 'A'), " : "";
    String nullsLast = nullOrder == NullOrder.NULLS_LAST ? ", (null, 'x', 'A')" : "";
    sql("INSERT INTO %s VALUES %s(1, 'a', 'A'), (3, 'c', 'A')%s", tableName, nullsFirst, nullsLast);
    nullsFirst = nullOrder == NullOrder.NULLS_FIRST ? "(null, 'y', 'A'), " : "";
    nullsLast = nullOrder == NullOrder.NULLS_LAST ? ", (null, 'y', 'A')" : "";
    sql("INSERT INTO %s VALUES %s(2, 'b', 'A'), (4, 'd', 'A')%s", tableName, nullsFirst, nullsLast);
  }

  private int numSortFields() {
    return validationCatalog.loadTable(tableIdent).sortOrder().fields().size();
  }

  private int numDataFiles() {
    Table table = validationCatalog.loadTable(tableIdent);
    try (CloseableIterable<FileScanTask> tasks = table.newScan().planFiles()) {
      return Lists.newArrayList(tasks).size();
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  private List<Object[]> sqlWithConf(Map<String, String> conf, String query) {
    AtomicReference<List<Object[]>> rows = new AtomicReference<>();
    withSQLConf(conf, () -> rows.set(sql(query)));
    return rows.get();
  }

  private DataFile dataFile(Table table, String partition, int id) {
    try (CloseableIterable<FileScanTask> tasks =
        table
            .newScan()
            .includeColumnStats()
            .filter(Expressions.equal("p", partition))
            .planFiles()) {
      for (FileScanTask task : tasks) {
        if (task.file().lowerBounds() != null
            && Conversions.<Integer>fromByteBuffer(
                    Types.IntegerType.get(), task.file().lowerBounds().get(1))
                == id) {
          return task.file();
        }
      }
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }

    throw new IllegalStateException("No file in partition " + partition + " starts with " + id);
  }

  private void assertSortRemovedAndResultUnchanged(String query, Object... args) {
    assertSortRemovedAndResultUnchanged(ORDERING_ENABLED, query, args);
  }

  private void assertSortRemovedAndResultUnchanged(
      Map<String, String> conf, String query, Object... args) {
    String formattedQuery = String.format(query, args);

    withSQLConf(
        conf,
        () ->
            assertThat(collectPlans(executeAndKeepPlan(formattedQuery), SortExec.class)).isEmpty());
    withSQLConf(
        ORDERING_DISABLED,
        () ->
            assertThat(collectPlans(executeAndKeepPlan(formattedQuery), SortExec.class))
                .isNotEmpty());
    assertResultUnchanged(conf, query, args);
  }

  private void assertSortKeptAndResultUnchanged(String query, Object... args) {
    String formattedQuery = String.format(query, args);

    withSQLConf(
        ORDERING_ENABLED,
        () -> {
          assertThat(reportedOrdering(tableIdent)).hasSize(numSortFields());
          assertThat(collectPlans(executeAndKeepPlan(formattedQuery), SortExec.class)).isNotEmpty();
        });
    assertResultUnchanged(ORDERING_ENABLED, query, args);
  }

  private void assertResultUnchanged(Map<String, String> conf, String query, Object... args) {
    String formattedQuery = String.format(query, args);
    AtomicReference<List<Object[]>> actual = new AtomicReference<>();
    AtomicReference<List<Object[]>> expected = new AtomicReference<>();

    withSQLConf(conf, () -> actual.set(sql(formattedQuery)));
    withSQLConf(ORDERING_DISABLED, () -> expected.set(sql(formattedQuery)));

    assertThat(actual.get()).containsExactlyInAnyOrderElementsOf(expected.get());
  }
}
