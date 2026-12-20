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
package org.apache.iceberg.spark;

import static org.apache.iceberg.RowLevelOperationMode.COPY_ON_WRITE;
import static org.apache.iceberg.RowLevelOperationMode.MERGE_ON_READ;
import static org.assertj.core.api.Assertions.assertThat;

import java.io.File;
import java.io.IOException;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.ContentScanTask;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.Files;
import org.apache.iceberg.RowLevelOperationMode;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.actions.RewriteDataFiles;
import org.apache.iceberg.actions.SizeBasedFileRewritePlanner;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.FileHelpers;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.exceptions.RuntimeIOException;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.io.SeekableInputStream;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableList;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.relocated.com.google.common.collect.Iterables;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.spark.SparkExecutorCache.CacheValue;
import org.apache.iceberg.spark.SparkExecutorCache.Conf;
import org.apache.iceberg.spark.actions.RewriteDataFilesSparkAction;
import org.apache.iceberg.spark.actions.SparkActions;
import org.apache.iceberg.util.CharSequenceSet;
import org.apache.iceberg.util.Pair;
import org.apache.spark.SparkEnv;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.catalyst.analysis.NoSuchTableException;
import org.apache.spark.sql.internal.SQLConf;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

public class TestSparkExecutorCache extends TestBaseWithCatalog {

  protected static Object[][] parameters() {
    return new Object[][] {
      {
        "testhive",
        SparkCatalog.class.getName(),
        ImmutableMap.of(
            "type",
            "hive",
            CatalogProperties.FILE_IO_IMPL,
            CustomFileIO.class.getName(),
            "default-namespace",
            "default")
      },
    };
  }

  private static final String UPDATES_VIEW_NAME = "updates";
  private static final AtomicInteger JOB_COUNTER = new AtomicInteger();
  private static final Map<String, CustomInputFile> INPUT_FILES =
      Collections.synchronizedMap(Maps.newHashMap());

  private String targetTableName;
  private TableIdentifier targetTableIdent;

  @BeforeEach
  public void configureTargetTableName() {
    String name = "target_exec_cache_" + JOB_COUNTER.incrementAndGet();
    this.targetTableName = tableName(name);
    this.targetTableIdent = TableIdentifier.of(Namespace.of("default"), name);
  }

  @AfterEach
  public void releaseResources() {
    sql("DROP TABLE IF EXISTS %s", targetTableName);
    sql("DROP TABLE IF EXISTS %s", UPDATES_VIEW_NAME);
    INPUT_FILES.clear();
  }

  @Test
  public void testCacheValueWeightOverflow() {
    CacheValue cacheValue = new CacheValue("v", Integer.MAX_VALUE + 1L);
    assertThat(cacheValue.weight()).isEqualTo(Integer.MAX_VALUE);
  }

  @Test
  public void testCacheEnabledConfig() {
    withSQLConf(
        ImmutableMap.of(SparkSQLProperties.EXECUTOR_CACHE_ENABLED, "true"),
        () -> {
          Conf conf = new Conf();
          assertThat(conf.cacheEnabled()).isTrue();
        });

    withSQLConf(
        ImmutableMap.of(SparkSQLProperties.EXECUTOR_CACHE_ENABLED, "false"),
        () -> {
          Conf conf = new Conf();
          assertThat(conf.cacheEnabled()).isFalse();
        });
  }

  @Test
  public void testTimeoutConfig() {
    withSQLConf(
        ImmutableMap.of(SparkSQLProperties.EXECUTOR_CACHE_TIMEOUT, "10s"),
        () -> {
          Conf conf = new Conf();
          assertThat(conf.timeout()).hasSeconds(10);
        });

    withSQLConf(
        ImmutableMap.of(SparkSQLProperties.EXECUTOR_CACHE_TIMEOUT, "2m"),
        () -> {
          Conf conf = new Conf();
          assertThat(conf.timeout()).hasMinutes(2);
        });
  }

  @Test
  public void testMaxEntrySizeConfig() {
    withSQLConf(
        ImmutableMap.of(SparkSQLProperties.EXECUTOR_CACHE_MAX_ENTRY_SIZE, "128"),
        () -> {
          Conf conf = new Conf();
          assertThat(conf.maxEntrySize()).isEqualTo(128L);
        });
  }

  @Test
  public void testMaxTotalSizeConfig() {
    withSQLConf(
        ImmutableMap.of(SparkSQLProperties.EXECUTOR_CACHE_MAX_TOTAL_SIZE, "512"),
        () -> {
          Conf conf = new Conf();
          assertThat(conf.maxTotalSize()).isEqualTo(512L);
        });
  }

  @Test
  public void testDeleteFilesCacheDisabledConfig() throws Exception {
    createAndInitTable(TableProperties.DELETE_MODE, COPY_ON_WRITE);
    Table table = validationCatalog.loadTable(targetTableIdent);

    withSQLConf(
        ImmutableMap.of(
            SparkSQLProperties.EXECUTOR_CACHE_ENABLED, "true",
            SparkSQLProperties.EXECUTOR_CACHE_DELETE_FILES_ENABLED, "false"),
        () -> {
          SparkReadConf readConf = new SparkReadConf(spark, table);
          assertThat(readConf.cacheDeleteFilesOnExecutors()).isFalse();
        });

    withSQLConf(
        ImmutableMap.of(
            SparkSQLProperties.EXECUTOR_CACHE_ENABLED, "true",
            SparkSQLProperties.EXECUTOR_CACHE_DELETE_FILES_ENABLED, "true"),
        () -> {
          SparkReadConf readConf = new SparkReadConf(spark, table);
          assertThat(readConf.cacheDeleteFilesOnExecutors()).isTrue();
        });

    withSQLConf(
        ImmutableMap.of(
            SparkSQLProperties.EXECUTOR_CACHE_ENABLED, "false",
            SparkSQLProperties.EXECUTOR_CACHE_DELETE_FILES_ENABLED, "true"),
        () -> {
          SparkReadConf readConf = new SparkReadConf(spark, table);
          assertThat(readConf.cacheDeleteFilesOnExecutors()).isFalse();
        });
  }

  @Test
  void cacheDeleteFilesDisabledByDefault() throws Exception {
    List<DeleteFile> deleteFiles = createAndInitTable(TableProperties.DELETE_MODE, MERGE_ON_READ);

    RewriteDataFiles.Result result =
        SparkActions.get(spark)
            .rewriteDataFiles(Spark3Util.loadIcebergTable(spark, targetTableName))
            .option(SizeBasedFileRewritePlanner.REWRITE_ALL, "true")
            .execute();

    assertThat(result.rewrittenDataFilesCount()).isEqualTo(2);

    // both delete files apply to both data files and the cache is off, so each is opened per file
    assertThat(deleteFiles).allMatch(deleteFile -> streamCount(deleteFile) == 2);
  }

  @Test
  void cacheDeleteFilesEnabledByOption() throws Exception {
    List<DeleteFile> deleteFiles = createAndInitTable(TableProperties.DELETE_MODE, MERGE_ON_READ);

    RewriteDataFiles.Result result =
        SparkActions.get(spark)
            .rewriteDataFiles(Spark3Util.loadIcebergTable(spark, targetTableName))
            .option(SizeBasedFileRewritePlanner.REWRITE_ALL, "true")
            .option(RewriteDataFilesSparkAction.CACHE_DELETE_FILES, "true")
            .execute();

    assertThat(result.rewrittenDataFilesCount()).isEqualTo(2);

    assertThat(deleteFiles).allMatch(deleteFile -> streamCount(deleteFile) == 1);
  }

  @Test
  public void testConcurrentAccess() throws Exception {
    SparkExecutorCache cache = SparkExecutorCache.getOrCreate();
    String group = "concurrent";
    AtomicInteger loads = new AtomicInteger();
    int threadCount = 10;
    ExecutorService executor = Executors.newFixedThreadPool(threadCount);
    try {
      List<Future<Integer>> futures = Lists.newArrayList();
      for (int i = 0; i < threadCount; i++) {
        futures.add(
            executor.submit(() -> cache.getOrLoad(group, "key", loads::incrementAndGet, 100L)));
      }

      for (Future<Integer> future : futures) {
        assertThat(future.get(1, TimeUnit.MINUTES)).isEqualTo(1);
      }

      assertThat(loads).hasValue(1);
    } finally {
      executor.shutdownNow();
      cache.invalidate(group);
    }
  }

  @Test
  void invalidateOnlyMatchingGroups() {
    SparkExecutorCache cache = SparkExecutorCache.getOrCreate();
    String table = "db.orders";
    String otherTable = "db.orders_deletes";
    String dvGroup = "dv_orders";
    try {
      cache.getOrLoad(table, "deletes_key", () -> "first", 100L);
      cache.getOrLoad(otherTable, "key", () -> "second", 100L);
      cache.getOrLoad(dvGroup, "key", () -> "dv", 100L);

      assertThat(cache.<String>getIfPresent(table, "deletes_key")).isEqualTo("first");
      assertThat(cache.<String>getIfPresent(otherTable, "key")).isEqualTo("second");
      assertThat(cache.<String>getIfPresent(dvGroup, "key")).isEqualTo("dv");

      cache.invalidateGroups(Set.of(table, dvGroup));

      assertThat(cache.<String>getIfPresent(table, "deletes_key")).isNull();
      assertThat(cache.<String>getIfPresent(dvGroup, "key")).isNull();
      assertThat(cache.<String>getIfPresent(otherTable, "key")).isEqualTo("second");
    } finally {
      cache.invalidateGroups(Set.of(table, otherTable, dvGroup));
    }
  }

  @Test
  public void testCopyOnWriteDelete() throws Exception {
    checkDelete(COPY_ON_WRITE);
  }

  @Test
  public void testMergeOnReadDelete() throws Exception {
    checkDelete(MERGE_ON_READ);
  }

  @ParameterizedTest
  @CsvSource({"true, 2", "false, 4"})
  void reuseDeletionVectors(String cacheEnabled, int expectedReads) throws Exception {
    sql(
        "CREATE TABLE %s (id INT, dep STRING) USING iceberg "
            + "TBLPROPERTIES ('%s' '3', '%s' '%s', '%s' '%s', '%s' '%s', '%s' '%s')",
        targetTableName,
        TableProperties.FORMAT_VERSION,
        TableProperties.DELETE_MODE,
        MERGE_ON_READ.modeName(),
        TableProperties.MERGE_MODE,
        MERGE_ON_READ.modeName(),
        TableProperties.WRITE_METADATA_LOCATION,
        temp,
        TableProperties.WRITE_DATA_LOCATION,
        temp);
    append(targetTableName, new Employee(1, "hr"), new Employee(2, "hr"), new Employee(3, "hr"));
    append(targetTableName, new Employee(4, "hr"), new Employee(5, "hr"), new Employee(6, "hr"));
    withSQLConf(
        Map.of(SQLConf.SHUFFLE_PARTITIONS().key(), "1"),
        () -> sql("DELETE FROM %s WHERE id IN (1, 5)", targetTableName));

    Table table = validationCatalog.loadTable(targetTableIdent);
    List<DeleteFile> dvs =
        ImmutableList.copyOf(table.currentSnapshot().addedDeleteFiles(table.io()));
    assertThat(dvs).hasSize(2);
    assertThat(dvs.get(1).location()).isEqualTo(dvs.get(0).location());
    clearTableBroadcasts();

    withSQLConf(
        Map.of(SparkSQLProperties.EXECUTOR_CACHE_DELETE_FILES_ENABLED, cacheEnabled),
        () -> {
          sql(
              "MERGE INTO %s t USING (SELECT 3 AS id UNION ALL SELECT 6 AS id) s "
                  + "ON t.id = s.id WHEN MATCHED THEN DELETE",
              targetTableName);

          assertThat(streamCount(dvs.get(0))).isEqualTo(expectedReads);
          assertThat(sql("SELECT id FROM %s ORDER BY id", targetTableName))
              .containsExactly(row(2), row(4));
        });
  }

  private void checkDelete(RowLevelOperationMode mode) throws Exception {
    List<DeleteFile> deleteFiles = createAndInitTable(TableProperties.DELETE_MODE, mode);

    sql("DELETE FROM %s WHERE id = 1 OR id = 4", targetTableName);

    // there are 2 data files and 2 delete files that apply to both of them
    // in CoW, the target table will be scanned 2 times (main query + runtime filter)
    // the runtime filter may invalidate the cache so check at least some requests were hits
    // in MoR, the target table will be scanned only once
    // so each delete file must be opened once
    int maxRequestCount = mode == COPY_ON_WRITE ? 3 : 1;
    assertThat(deleteFiles).allMatch(deleteFile -> streamCount(deleteFile) <= maxRequestCount);

    // verify the final set of records is correct
    assertEquals(
        "Should have expected rows",
        ImmutableList.of(),
        sql("SELECT * FROM %s ORDER BY id ASC", targetTableName));
  }

  @Test
  public void testCopyOnWriteUpdate() throws Exception {
    checkUpdate(COPY_ON_WRITE);
  }

  @Test
  public void testMergeOnReadUpdate() throws Exception {
    checkUpdate(MERGE_ON_READ);
  }

  private void checkUpdate(RowLevelOperationMode mode) throws Exception {
    List<DeleteFile> deleteFiles = createAndInitTable(TableProperties.UPDATE_MODE, mode);

    Dataset<Integer> updateDS = spark.createDataset(ImmutableList.of(1, 4), Encoders.INT());
    updateDS.createOrReplaceTempView(UPDATES_VIEW_NAME);

    sql("UPDATE %s SET id = -1 WHERE id IN (SELECT * FROM %s)", targetTableName, UPDATES_VIEW_NAME);

    // there are 2 data files and 2 delete files that apply to both of them
    // in CoW, the target table will be scanned 3 times (2 in main query + runtime filter)
    // the runtime filter may invalidate the cache so check at least some requests were hits
    // in MoR, the target table will be scanned only once
    // so each delete file must be opened once
    int maxRequestCount = mode == COPY_ON_WRITE ? 5 : 1;
    assertThat(deleteFiles).allMatch(deleteFile -> streamCount(deleteFile) <= maxRequestCount);

    // verify the final set of records is correct
    assertEquals(
        "Should have expected rows",
        ImmutableList.of(row(-1, "hr"), row(-1, "hr")),
        sql("SELECT * FROM %s ORDER BY id ASC", targetTableName));
  }

  @Test
  public void testCopyOnWriteMerge() throws Exception {
    checkMerge(COPY_ON_WRITE);
  }

  @Test
  public void testMergeOnReadMerge() throws Exception {
    checkMerge(MERGE_ON_READ);
  }

  private void checkMerge(RowLevelOperationMode mode) throws Exception {
    List<DeleteFile> deleteFiles = createAndInitTable(TableProperties.MERGE_MODE, mode);

    Dataset<Integer> updateDS = spark.createDataset(ImmutableList.of(1, 4), Encoders.INT());
    updateDS.createOrReplaceTempView(UPDATES_VIEW_NAME);

    sql(
        "MERGE INTO %s t USING %s s "
            + "ON t.id == s.value "
            + "WHEN MATCHED THEN "
            + "  UPDATE SET id = 100 "
            + "WHEN NOT MATCHED THEN "
            + "  INSERT (id, dep) VALUES (-1, 'unknown')",
        targetTableName, UPDATES_VIEW_NAME);

    // there are 2 data files and 2 delete files that apply to both of them
    // in CoW, the target table will be scanned 2 times (main query + runtime filter)
    // the runtime filter may invalidate the cache so check at least some requests were hits
    // in MoR, the target table will be scanned only once
    // so each delete file must be opened once
    int maxRequestCount = mode == COPY_ON_WRITE ? 3 : 1;
    assertThat(deleteFiles).allMatch(deleteFile -> streamCount(deleteFile) <= maxRequestCount);

    // verify the final set of records is correct
    assertEquals(
        "Should have expected rows",
        ImmutableList.of(row(100, "hr"), row(100, "hr")),
        sql("SELECT * FROM %s ORDER BY id ASC", targetTableName));
  }

  @Test
  public void testCopyOnWriteDeleteWithDeleteFileCacheDisabled() {
    checkDeleteWithDeleteFilesCacheDisabled(COPY_ON_WRITE);
  }

  @Test
  public void testMergeOnReadDeleteWithDeleteFileCacheDisabled() {
    checkDeleteWithDeleteFilesCacheDisabled(MERGE_ON_READ);
  }

  private void checkDeleteWithDeleteFilesCacheDisabled(RowLevelOperationMode mode) {
    withSQLConf(
        ImmutableMap.of(
            SparkSQLProperties.EXECUTOR_CACHE_ENABLED, "true",
            SparkSQLProperties.EXECUTOR_CACHE_DELETE_FILES_ENABLED, "false"),
        () -> {
          try {
            List<DeleteFile> deleteFiles = createAndInitTable(TableProperties.DELETE_MODE, mode);

            sql("DELETE FROM %s WHERE id = 1 OR id = 4", targetTableName);

            // When cache is disabled, delete files should be opened multiple times
            // The cached CoW test has a maximum of 3 scans, so we expect more than that when
            // disabled.
            // The cached MoR test has a maximum of 1 scan, so we expect more than that when
            // disabled.
            int expectedMinStreamCount = mode == COPY_ON_WRITE ? 4 : 2;
            assertThat(deleteFiles)
                .allMatch(deleteFile -> streamCount(deleteFile) >= expectedMinStreamCount);

            assertEquals(
                "Should have expected rows",
                ImmutableList.of(),
                sql("SELECT * FROM %s ORDER BY id ASC", targetTableName));
          } catch (Exception e) {
            throw new RuntimeException(e);
          }
        });
  }

  @Test
  public void testCopyOnWriteUpdateWithDeleteFilesCacheDisabled() throws Exception {
    checkUpdateWithDeleteFilesCacheDisabled(COPY_ON_WRITE);
  }

  @Test
  public void testMergeOnReadUpdateWithDeleteFilesCacheDisabled() throws Exception {
    checkUpdateWithDeleteFilesCacheDisabled(MERGE_ON_READ);
  }

  private void checkUpdateWithDeleteFilesCacheDisabled(RowLevelOperationMode mode)
      throws Exception {
    withSQLConf(
        ImmutableMap.of(
            SparkSQLProperties.EXECUTOR_CACHE_ENABLED, "true",
            SparkSQLProperties.EXECUTOR_CACHE_DELETE_FILES_ENABLED, "false"),
        () -> {
          try {
            List<DeleteFile> deleteFiles = createAndInitTable(TableProperties.UPDATE_MODE, mode);

            Dataset<Integer> updateDS = spark.createDataset(ImmutableList.of(1, 4), Encoders.INT());
            updateDS.createOrReplaceTempView(UPDATES_VIEW_NAME);

            sql(
                "UPDATE %s SET id = -1 WHERE id IN (SELECT * FROM %s)",
                targetTableName, UPDATES_VIEW_NAME);

            // When cache is disabled, delete files should be opened multiple times
            // Both CoW and MoR should open delete files at least 2 times without caching
            int expectedMinStreamCount = 2;
            assertThat(deleteFiles)
                .allMatch(deleteFile -> streamCount(deleteFile) >= expectedMinStreamCount);

            assertEquals(
                "Should have expected rows",
                ImmutableList.of(row(-1, "hr"), row(-1, "hr")),
                sql("SELECT * FROM %s", targetTableName));
          } catch (Exception e) {
            throw new RuntimeException(e);
          }
        });
  }

  @Test
  public void testCopyOnWriteMergeWithDeleteFilesCacheDisabled() throws Exception {
    checkMergeWithDeleteFilesCacheDisabled(COPY_ON_WRITE);
  }

  @Test
  public void testMergeOnReadMergeWithDeleteFilesCacheDisabled() throws Exception {
    checkMergeWithDeleteFilesCacheDisabled(MERGE_ON_READ);
  }

  private void checkMergeWithDeleteFilesCacheDisabled(RowLevelOperationMode mode) throws Exception {
    withSQLConf(
        ImmutableMap.of(
            SparkSQLProperties.EXECUTOR_CACHE_ENABLED, "true",
            SparkSQLProperties.EXECUTOR_CACHE_DELETE_FILES_ENABLED, "false"),
        () -> {
          try {
            List<DeleteFile> deleteFiles = createAndInitTable(TableProperties.MERGE_MODE, mode);

            Dataset<Integer> updateDS = spark.createDataset(ImmutableList.of(1, 4), Encoders.INT());
            updateDS.createOrReplaceTempView(UPDATES_VIEW_NAME);

            sql(
                "MERGE INTO %s t USING %s s "
                    + "ON t.id == s.value "
                    + "WHEN MATCHED THEN "
                    + "  UPDATE SET id = 100 "
                    + "WHEN NOT MATCHED THEN "
                    + "  INSERT (id, dep) VALUES (-1, 'unknown')",
                targetTableName, UPDATES_VIEW_NAME);

            // When the cache is disabled, delete files are opened more often because each Spark
            // task reads them.
            // The cached CoW MERGE test allows up to 3 scans, so we require at least 4 to confirm
            // the cache is disabled.
            // For MoR MERGE, the cached test allows 1 scan, so we require at least 2 to confirm the
            // cache is disabled.
            int expectedMinStreamCount = mode == COPY_ON_WRITE ? 4 : 2;
            assertThat(deleteFiles)
                .allMatch(deleteFile -> streamCount(deleteFile) >= expectedMinStreamCount);

            assertEquals(
                "Should have expected rows",
                ImmutableList.of(row(100, "hr"), row(100, "hr")),
                sql("SELECT * FROM %s", targetTableName));
          } catch (Exception e) {
            throw new RuntimeException(e);
          }
        });
  }

  private int streamCount(DeleteFile deleteFile) {
    CustomInputFile inputFile = INPUT_FILES.get(deleteFile.location());
    return inputFile.streamCount();
  }

  private List<DeleteFile> createAndInitTable(String operation, RowLevelOperationMode mode)
      throws Exception {
    sql(
        "CREATE TABLE %s (id INT, dep STRING) "
            + "USING iceberg "
            + "TBLPROPERTIES ('%s' '%s', '%s' '%s', '%s' '%s')",
        targetTableName,
        TableProperties.WRITE_METADATA_LOCATION,
        temp.toString().replaceFirst("file:", ""),
        TableProperties.WRITE_DATA_LOCATION,
        temp.toString().replaceFirst("file:", ""),
        operation,
        mode.modeName());

    append(targetTableName, new Employee(0, "hr"), new Employee(1, "hr"), new Employee(2, "hr"));
    append(targetTableName, new Employee(3, "hr"), new Employee(4, "hr"), new Employee(5, "hr"));

    Table table = validationCatalog.loadTable(targetTableIdent);

    List<Pair<CharSequence, Long>> posDeletes =
        dataFiles(table).stream()
            .map(dataFile -> Pair.of((CharSequence) dataFile.location(), 0L))
            .collect(Collectors.toList());
    Pair<DeleteFile, CharSequenceSet> posDeleteResult = writePosDeletes(table, posDeletes);
    DeleteFile posDeleteFile = posDeleteResult.first();
    CharSequenceSet referencedDataFiles = posDeleteResult.second();

    DeleteFile eqDeleteFile = writeEqDeletes(table, "id", 2, 5);

    table
        .newRowDelta()
        .validateFromSnapshot(table.currentSnapshot().snapshotId())
        .validateDataFilesExist(referencedDataFiles)
        .addDeletes(posDeleteFile)
        .addDeletes(eqDeleteFile)
        .commit();

    sql("REFRESH TABLE %s", targetTableName);

    clearTableBroadcasts();

    return ImmutableList.of(posDeleteFile, eqDeleteFile);
  }

  private DeleteFile writeEqDeletes(Table table, String col, Object... values) throws IOException {
    Schema deleteSchema = table.schema().select(col);

    Record delete = GenericRecord.create(deleteSchema);
    List<Record> deletes = Lists.newArrayList();
    for (Object value : values) {
      deletes.add(delete.copy(col, value));
    }

    OutputFile out = Files.localOutput(new File(temp.toFile(), "eq-deletes-" + UUID.randomUUID()));
    return FileHelpers.writeDeleteFile(table, out, null, deletes, deleteSchema);
  }

  private Pair<DeleteFile, CharSequenceSet> writePosDeletes(
      Table table, List<Pair<CharSequence, Long>> deletes) throws IOException {
    OutputFile out = Files.localOutput(new File(temp.toFile(), "pos-deletes-" + UUID.randomUUID()));
    return FileHelpers.writeDeleteFile(table, out, null, deletes);
  }

  private void append(String target, Employee... employees) throws NoSuchTableException {
    List<Employee> input = Arrays.asList(employees);
    Dataset<Row> inputDF = spark.createDataFrame(input, Employee.class);
    inputDF.coalesce(1).writeTo(target).append();
  }

  private Collection<DataFile> dataFiles(Table table) {
    try (CloseableIterable<FileScanTask> tasks = table.newScan().planFiles()) {
      return ImmutableList.copyOf(Iterables.transform(tasks, ContentScanTask::file));
    } catch (IOException e) {
      throw new RuntimeIOException(e);
    }
  }

  private static void clearTableBroadcasts() {
    SparkEnv.get().blockManager().memoryStore().clear();
  }

  public static class CustomFileIO implements FileIO {

    public CustomFileIO() {}

    @Override
    public InputFile newInputFile(String path) {
      return INPUT_FILES.computeIfAbsent(path, key -> new CustomInputFile(path));
    }

    @Override
    public OutputFile newOutputFile(String path) {
      return Files.localOutput(path);
    }

    @Override
    public void deleteFile(String path) {
      File file = new File(path);
      if (!file.delete()) {
        throw new RuntimeIOException("Failed to delete file: " + path);
      }
    }
  }

  public static class CustomInputFile implements InputFile {
    private final InputFile delegate;
    private final AtomicInteger streamCount;

    public CustomInputFile(String path) {
      this.delegate = Files.localInput(path);
      this.streamCount = new AtomicInteger();
    }

    @Override
    public long getLength() {
      return delegate.getLength();
    }

    @Override
    public SeekableInputStream newStream() {
      streamCount.incrementAndGet();
      return delegate.newStream();
    }

    public int streamCount() {
      return streamCount.get();
    }

    @Override
    public String location() {
      return delegate.location();
    }

    @Override
    public boolean exists() {
      return delegate.exists();
    }
  }
}
