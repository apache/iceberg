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

import static org.apache.hadoop.hive.conf.HiveConf.ConfVars.METASTOREURIS;
import static org.apache.iceberg.spark.source.SparkSQLExecutionHelper.lastExecutedMetricValue;
import static org.apache.iceberg.types.Types.NestedField.optional;
import static org.apache.iceberg.types.Types.NestedField.required;
import static org.apache.spark.sql.types.DataTypes.IntegerType;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assumptions.assumeThat;

import java.io.File;
import java.io.IOException;
import java.time.LocalDate;
import java.util.List;
import java.util.Set;
import javax.annotation.Nonnull;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hive.conf.HiveConf;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.CombinedScanTask;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.Files;
import org.apache.iceberg.MetadataColumns;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.PlanningMode;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableOperations;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.TestHelpers;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.DeleteReadTests;
import org.apache.iceberg.data.FileHelpers;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.InternalRecordWrapper;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.exceptions.AlreadyExistsException;
import org.apache.iceberg.hive.HiveCatalog;
import org.apache.iceberg.hive.TestHiveMetastore;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.FileAppender;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.parquet.ParquetSchemaUtil;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.collect.Sets;
import org.apache.iceberg.spark.ImmutableParquetBatchReadConf;
import org.apache.iceberg.spark.ParquetBatchReadConf;
import org.apache.iceberg.spark.SparkSchemaUtil;
import org.apache.iceberg.spark.SparkStructLike;
import org.apache.iceberg.spark.TestBase;
import org.apache.iceberg.spark.data.RandomData;
import org.apache.iceberg.spark.data.SparkParquetWriters;
import org.apache.iceberg.spark.source.metrics.NumDeletes;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.ArrayUtil;
import org.apache.iceberg.util.CharSequenceSet;
import org.apache.iceberg.util.Pair;
import org.apache.iceberg.util.StructLikeSet;
import org.apache.iceberg.util.TableScanUtil;
import org.apache.parquet.hadoop.ParquetFileWriter;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.execution.SparkPlan;
import org.apache.spark.sql.internal.SQLConf;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.sql.vectorized.ColumnarBatch;
import org.assertj.core.groups.Tuple;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.Parameter;
import org.junit.jupiter.params.ParameterizedClass;
import scala.collection.JavaConverters;

@ParameterizedClass(
    name = "fileFormat = {0}, formatVersion = {1}, vectorized = {2}, planningMode = {3}")
public class TestSparkReaderDeletes extends DeleteReadTests {
  private static TestHiveMetastore metastore = null;
  protected static SparkSession spark = null;
  protected static HiveCatalog catalog = null;

  @Parameter(2)
  private boolean vectorized;

  @Parameter(3)
  private PlanningMode planningMode;

  public static Object[][] parameters() {
    List<Object[]> parameters = Lists.newArrayList();
    for (int version : TestHelpers.V2_AND_V3) {
      parameters.add(new Object[] {FileFormat.PARQUET, version, false, PlanningMode.DISTRIBUTED});
      parameters.add(new Object[] {FileFormat.PARQUET, version, true, PlanningMode.LOCAL});
      if (version == 2) {
        parameters.add(new Object[] {FileFormat.ORC, version, false, PlanningMode.DISTRIBUTED});
        parameters.add(new Object[] {FileFormat.AVRO, version, false, PlanningMode.LOCAL});
      }
    }
    return parameters.toArray(new Object[0][]);
  }

  @BeforeAll
  public static void startMetastoreAndSpark() {
    metastore = new TestHiveMetastore();
    metastore.start();
    HiveConf hiveConf = metastore.hiveConf();

    spark =
        SparkSession.builder()
            .master("local[2]")
            .config("spark.appStateStore.asyncTracking.enable", false)
            .config("spark.ui.liveUpdate.period", 0)
            .config(SQLConf.PARTITION_OVERWRITE_MODE().key(), "dynamic")
            .config("spark.hadoop." + METASTOREURIS.varname, hiveConf.get(METASTOREURIS.varname))
            .config(TestBase.DISABLE_UI)
            .enableHiveSupport()
            .getOrCreate();

    catalog =
        (HiveCatalog)
            CatalogUtil.loadCatalog(
                HiveCatalog.class.getName(), "hive", ImmutableMap.of(), hiveConf);

    try {
      catalog.createNamespace(Namespace.of("default"));
    } catch (AlreadyExistsException ignored) {
      // the default namespace already exists. ignore the create error
    }
  }

  @AfterAll
  public static void stopMetastoreAndSpark() throws Exception {
    catalog = null;
    metastore.stop();
    metastore = null;
    spark.stop();
    spark = null;
  }

  private static final String EQ_CACHE_TABLE = "test_eq_cache_ordering";
  private static final String NESTED_TABLE = "test_nested_eq_deletes";

  @AfterEach
  @Override
  public void cleanup() throws IOException {
    super.cleanup();
    dropTable("test3");
    dropTable(EQ_CACHE_TABLE);
    dropTable(NESTED_TABLE);
  }

  @Override
  protected Table createTable(String name, Schema schema, PartitionSpec spec) {
    return createTable(name, schema, formatVersion);
  }

  @Override
  protected void dropTable(String name) {
    catalog.dropTable(TableIdentifier.of("default", name));
  }

  protected boolean countDeletes() {
    return true;
  }

  @Override
  protected long deleteCount() {
    return Long.parseLong(lastExecutedMetricValue(spark, NumDeletes.DISPLAY_STRING));
  }

  @Override
  public StructLikeSet rowSet(String name, Table table, String... columns) {
    return rowSet(name, table.schema().select(columns).asStruct(), columns);
  }

  public StructLikeSet rowSet(String name, Types.StructType projection, String... columns) {
    Dataset<Row> df =
        spark
            .read()
            .format("iceberg")
            .load(TableIdentifier.of("default", name).toString())
            .selectExpr(columns);

    StructLikeSet set = StructLikeSet.create(projection);
    df.collectAsList()
        .forEach(
            row -> {
              SparkStructLike rowWrapper = new SparkStructLike(projection);
              set.add(rowWrapper.wrap(row));
            });

    return set;
  }

  @Test
  public void testEqualityDeleteWithFilter() throws IOException {
    String tableName = table.name().substring(table.name().lastIndexOf(".") + 1);
    Schema deleteRowSchema = table.schema().select("data");
    Record dataDelete = GenericRecord.create(deleteRowSchema);
    List<Record> dataDeletes =
        Lists.newArrayList(
            dataDelete.copy("data", "a"), // id = 29
            dataDelete.copy("data", "d"), // id = 89
            dataDelete.copy("data", "g") // id = 122
            );

    DeleteFile eqDeletes =
        FileHelpers.writeDeleteFile(
            table,
            Files.localOutput(File.createTempFile("junit", null, temp.toFile())),
            TestHelpers.Row.of(0),
            dataDeletes,
            deleteRowSchema);

    table.newRowDelta().addDeletes(eqDeletes).commit();

    Types.StructType projection = table.schema().select("*").asStruct();
    Dataset<Row> df =
        spark
            .read()
            .format("iceberg")
            .load(TableIdentifier.of("default", tableName).toString())
            .filter("data = 'a'") // select a deleted row
            .selectExpr("*");

    StructLikeSet actual = StructLikeSet.create(projection);
    df.collectAsList()
        .forEach(
            row -> {
              SparkStructLike rowWrapper = new SparkStructLike(projection);
              actual.add(rowWrapper.wrap(row));
            });

    assertThat(actual).as("Table should contain no rows").hasSize(0);
  }

  @Test
  public void testReadEqualityDeleteRows() throws IOException {
    Schema deleteSchema1 = table.schema().select("data");
    Record dataDelete = GenericRecord.create(deleteSchema1);
    List<Record> dataDeletes =
        Lists.newArrayList(
            dataDelete.copy("data", "a"), // id = 29
            dataDelete.copy("data", "d") // id = 89
            );

    Schema deleteSchema2 = table.schema().select("id");
    Record idDelete = GenericRecord.create(deleteSchema2);
    List<Record> idDeletes =
        Lists.newArrayList(
            idDelete.copy("id", 121), // id = 121
            idDelete.copy("id", 122) // id = 122
            );

    DeleteFile eqDelete1 =
        FileHelpers.writeDeleteFile(
            table,
            Files.localOutput(File.createTempFile("junit", null, temp.toFile())),
            TestHelpers.Row.of(0),
            dataDeletes,
            deleteSchema1);

    DeleteFile eqDelete2 =
        FileHelpers.writeDeleteFile(
            table,
            Files.localOutput(File.createTempFile("junit", null, temp.toFile())),
            TestHelpers.Row.of(0),
            idDeletes,
            deleteSchema2);

    table.newRowDelta().addDeletes(eqDelete1).addDeletes(eqDelete2).commit();

    StructLikeSet expectedRowSet = rowSetWithIds(29, 89, 121, 122);

    Types.StructType type = table.schema().asStruct();
    StructLikeSet actualRowSet = StructLikeSet.create(type);

    CloseableIterable<CombinedScanTask> tasks =
        TableScanUtil.planTasks(
            table.newScan().planFiles(),
            TableProperties.METADATA_SPLIT_SIZE_DEFAULT,
            TableProperties.SPLIT_LOOKBACK_DEFAULT,
            TableProperties.SPLIT_OPEN_FILE_COST_DEFAULT);

    for (CombinedScanTask task : tasks) {
      try (EqualityDeleteRowReader reader =
          new EqualityDeleteRowReader(task, table, table.io(), table.schema(), false, true)) {
        while (reader.next()) {
          actualRowSet.add(
              new InternalRowWrapper(
                      SparkSchemaUtil.convert(table.schema()), table.schema().asStruct())
                  .wrap(reader.get().copy()));
        }
      }
    }

    assertThat(actualRowSet).as("should include 4 deleted row").hasSize(4);
    assertThat(actualRowSet).as("deleted row should be matched").isEqualTo(expectedRowSet);
  }

  @Test
  public void testPosDeletesAllRowsInBatch() throws IOException {
    // read.parquet.vectorization.batch-size is set to 4, so the 4 rows in the first batch are all
    // deleted.
    List<Pair<CharSequence, Long>> deletes =
        Lists.newArrayList(
            Pair.of(dataFile.location(), 0L), // id = 29
            Pair.of(dataFile.location(), 1L), // id = 43
            Pair.of(dataFile.location(), 2L), // id = 61
            Pair.of(dataFile.location(), 3L) // id = 89
            );

    Pair<DeleteFile, CharSequenceSet> posDeletes =
        FileHelpers.writeDeleteFile(
            table,
            Files.localOutput(File.createTempFile("junit", null, temp.toFile())),
            TestHelpers.Row.of(0),
            deletes,
            formatVersion);

    table
        .newRowDelta()
        .addDeletes(posDeletes.first())
        .validateDataFilesExist(posDeletes.second())
        .commit();

    StructLikeSet expected = rowSetWithoutIds(table, records, 29, 43, 61, 89);
    StructLikeSet actual = rowSet(tableName, table, "*");

    assertThat(actual).as("Table should contain expected rows").isEqualTo(expected);
    checkDeleteCount(4L);
  }

  @Test
  void posDeletesOnStructColumn() throws IOException {
    Schema structSchema =
        new Schema(
            required(1, "id", Types.IntegerType.get()),
            optional(
                2,
                "struct_col",
                Types.StructType.of(
                    required(3, "nested_id", Types.LongType.get()),
                    optional(4, "nested_data", Types.StringType.get()))));

    String structTableName = "test_struct_pos_deletes";
    dropTable(structTableName);
    Table structTable = createTable(structTableName, structSchema, PartitionSpec.unpartitioned());

    Types.StructType nestedType = structSchema.findField("struct_col").type().asStructType();
    GenericRecord nested = GenericRecord.create(nestedType);
    GenericRecord row = GenericRecord.create(structSchema);
    List<Record> structRecords = Lists.newArrayList();
    for (int idx = 0; idx < 7; idx++) {
      // rows 2 and 6 hold a null struct, one in each 4-row vectorized batch
      Record structValue =
          idx == 2 || idx == 6
              ? null
              : nested.copy("nested_id", (long) (idx * 10), "nested_data", "v" + idx);
      structRecords.add(row.copy("id", idx, "struct_col", structValue));
    }

    DataFile structDataFile =
        FileHelpers.writeDataFile(
            structTable,
            Files.localOutput(File.createTempFile("junit", null, temp.toFile())),
            structRecords);
    structTable.newAppend().appendFile(structDataFile).commit();

    // delete positions 0 and 5 (ids 0 and 5), spanning the 4-row vectorized batch boundary
    List<Pair<CharSequence, Long>> deletes =
        Lists.newArrayList(
            Pair.of(structDataFile.location(), 0L), Pair.of(structDataFile.location(), 5L));

    Pair<DeleteFile, CharSequenceSet> posDeletes =
        FileHelpers.writeDeleteFile(
            structTable,
            Files.localOutput(File.createTempFile("junit", null, temp.toFile())),
            TestHelpers.Row.of(),
            deletes,
            formatVersion);

    structTable
        .newRowDelta()
        .addDeletes(posDeletes.first())
        .validateDataFilesExist(posDeletes.second())
        .commit();

    StructLikeSet expected = rowSetWithoutIds(structTable, structRecords, 0, 5);
    StructLikeSet actual = rowSet(structTableName, structTable, "*");

    assertThat(actual)
        .as("Struct column rows should survive positional deletes")
        .isEqualTo(expected);
    checkDeleteCount(2L);

    Dataset<Row> df =
        spark
            .read()
            .format("iceberg")
            .load(TableIdentifier.of("default", structTableName).toString());
    List<SparkPlan> leaves =
        JavaConverters.seqAsJavaList(df.queryExecution().executedPlan().collectLeaves());
    assertThat(leaves)
        .singleElement()
        .satisfies(
            scan ->
                assertThat(scan.supportsColumnar())
                    .as("Struct scan should be columnar only when vectorization is enabled")
                    .isEqualTo(vectorized));

    dropTable(structTableName);
  }

  @Test
  public void testPosDeletesWithDeletedColumn() throws IOException {
    // read.parquet.vectorization.batch-size is set to 4, so the 4 rows in the first batch are all
    // deleted.
    List<Pair<CharSequence, Long>> deletes =
        Lists.newArrayList(
            Pair.of(dataFile.location(), 0L), // id = 29
            Pair.of(dataFile.location(), 1L), // id = 43
            Pair.of(dataFile.location(), 2L), // id = 61
            Pair.of(dataFile.location(), 3L) // id = 89
            );

    Pair<DeleteFile, CharSequenceSet> posDeletes =
        FileHelpers.writeDeleteFile(
            table,
            Files.localOutput(File.createTempFile("junit", null, temp.toFile())),
            TestHelpers.Row.of(0),
            deletes,
            formatVersion);

    table
        .newRowDelta()
        .addDeletes(posDeletes.first())
        .validateDataFilesExist(posDeletes.second())
        .commit();

    StructLikeSet expected = expectedRowSet(29, 43, 61, 89);
    StructLikeSet actual =
        rowSet(tableName, PROJECTION_SCHEMA.asStruct(), "id", "data", "_deleted");

    assertThat(actual).as("Table should contain expected row").isEqualTo(expected);
    checkDeleteCount(4L);
  }

  @Test
  public void sharedPositionDeletesAreRetainedDuringPartialDVReplacement() throws IOException {
    assumeThat(format).isEqualTo(FileFormat.PARQUET);
    assumeThat(formatVersion).isEqualTo(3);

    String tableName = "test3";
    Table table = createTable(tableName, SCHEMA, 2);

    GenericRecord record = GenericRecord.create(table.schema());
    List<Record> firstFileRecords =
        Lists.newArrayList(
            record.copy("id", 1, "data", "a"),
            record.copy("id", 2, "data", "b"),
            record.copy("id", 3, "data", "c"));
    List<Record> secondFileRecords =
        Lists.newArrayList(
            record.copy("id", 4, "data", "d"),
            record.copy("id", 5, "data", "e"),
            record.copy("id", 6, "data", "f"));

    DataFile firstDataFile =
        FileHelpers.writeDataFile(
            table,
            Files.localOutput(temp.resolve("junit" + System.nanoTime()).toFile()),
            TestHelpers.Row.of(),
            firstFileRecords);
    DataFile secondDataFile =
        FileHelpers.writeDataFile(
            table,
            Files.localOutput(temp.resolve("junit" + System.nanoTime()).toFile()),
            TestHelpers.Row.of(),
            secondFileRecords);
    table.newAppend().appendFile(firstDataFile).appendFile(secondDataFile).commit();

    Pair<DeleteFile, CharSequenceSet> sharedPositionDeletes =
        FileHelpers.writeDeleteFile(
            table,
            Files.localOutput(temp.resolve("junit" + System.nanoTime()).toFile()),
            TestHelpers.Row.of(),
            Lists.newArrayList(
                Pair.of(firstDataFile.location(), 0L),
                Pair.of(firstDataFile.location(), 1L),
                Pair.of(secondDataFile.location(), 0L)),
            2);
    table
        .newRowDelta()
        .addDeletes(sharedPositionDeletes.first())
        .validateDataFilesExist(sharedPositionDeletes.second())
        .commit();

    table.updateProperties().set(TableProperties.FORMAT_VERSION, "3").commit();

    Pair<DeleteFile, CharSequenceSet> secondFileDV =
        FileHelpers.writeDeleteFile(
            table,
            Files.localOutput(temp.resolve("junit" + System.nanoTime()).toFile()),
            TestHelpers.Row.of(),
            Lists.newArrayList(
                Pair.of(secondDataFile.location(), 0L), Pair.of(secondDataFile.location(), 1L)),
            3);
    table
        .newRowDelta()
        .addDeletes(secondFileDV.first())
        .validateDataFilesExist(secondFileDV.second())
        .commit();

    StructLikeSet actual = rowSet(tableName, table, "*");
    StructLikeSet expected = rowSetWithoutIds(table, firstFileRecords, 1, 2);
    expected.addAll(rowSetWithoutIds(table, secondFileRecords, 4, 5));
    assertThat(actual).as("Table should contain expected rows").isEqualTo(expected);

    try (CloseableIterable<FileScanTask> tasks = table.newScan().planFiles()) {
      List<FileScanTask> fileTasks = Lists.newArrayList(tasks);
      assertThat(fileTasks).hasSize(2);
      assertThat(fileTasks).allSatisfy(task -> assertThat(task.deletes()).hasSize(1));
      assertThat(fileTasks)
          .extracting(task -> task.file().location(), task -> task.deletes().get(0).format())
          .containsExactlyInAnyOrder(
              Tuple.tuple(firstDataFile.location(), FileFormat.PARQUET),
              Tuple.tuple(secondDataFile.location(), FileFormat.PUFFIN));
    }
  }

  @Test
  public void testEqualityDeleteWithDeletedColumn() throws IOException {
    String tableName = table.name().substring(table.name().lastIndexOf(".") + 1);
    Schema deleteRowSchema = table.schema().select("data");
    Record dataDelete = GenericRecord.create(deleteRowSchema);
    List<Record> dataDeletes =
        Lists.newArrayList(
            dataDelete.copy("data", "a"), // id = 29
            dataDelete.copy("data", "d"), // id = 89
            dataDelete.copy("data", "g") // id = 122
            );

    DeleteFile eqDeletes =
        FileHelpers.writeDeleteFile(
            table,
            Files.localOutput(File.createTempFile("junit", null, temp.toFile())),
            TestHelpers.Row.of(0),
            dataDeletes,
            deleteRowSchema);

    table.newRowDelta().addDeletes(eqDeletes).commit();

    StructLikeSet expected = expectedRowSet(29, 89, 122);
    StructLikeSet actual =
        rowSet(tableName, PROJECTION_SCHEMA.asStruct(), "id", "data", "_deleted");

    assertThat(actual).as("Table should contain expected row").isEqualTo(expected);
    checkDeleteCount(3L);
  }

  @Test
  public void testMixedPosAndEqDeletesWithDeletedColumn() throws IOException {
    Schema dataSchema = table.schema().select("data");
    Record dataDelete = GenericRecord.create(dataSchema);
    List<Record> dataDeletes =
        Lists.newArrayList(
            dataDelete.copy("data", "a"), // id = 29
            dataDelete.copy("data", "d"), // id = 89
            dataDelete.copy("data", "g") // id = 122
            );

    DeleteFile eqDeletes =
        FileHelpers.writeDeleteFile(
            table,
            Files.localOutput(File.createTempFile("junit", null, temp.toFile())),
            TestHelpers.Row.of(0),
            dataDeletes,
            dataSchema);

    List<Pair<CharSequence, Long>> deletes =
        Lists.newArrayList(
            Pair.of(dataFile.location(), 3L), // id = 89
            Pair.of(dataFile.location(), 5L) // id = 121
            );

    Pair<DeleteFile, CharSequenceSet> posDeletes =
        FileHelpers.writeDeleteFile(
            table,
            Files.localOutput(File.createTempFile("junit", null, temp.toFile())),
            TestHelpers.Row.of(0),
            deletes,
            formatVersion);

    table
        .newRowDelta()
        .addDeletes(eqDeletes)
        .addDeletes(posDeletes.first())
        .validateDataFilesExist(posDeletes.second())
        .commit();

    StructLikeSet expected = expectedRowSet(29, 89, 121, 122);
    StructLikeSet actual =
        rowSet(tableName, PROJECTION_SCHEMA.asStruct(), "id", "data", "_deleted");

    assertThat(actual).as("Table should contain expected row").isEqualTo(expected);
    checkDeleteCount(4L);
  }

  @Test
  public void testFilterOnDeletedMetadataColumn() throws IOException {
    List<Pair<CharSequence, Long>> deletes =
        Lists.newArrayList(
            Pair.of(dataFile.location(), 0L), // id = 29
            Pair.of(dataFile.location(), 1L), // id = 43
            Pair.of(dataFile.location(), 2L), // id = 61
            Pair.of(dataFile.location(), 3L) // id = 89
            );

    Pair<DeleteFile, CharSequenceSet> posDeletes =
        FileHelpers.writeDeleteFile(
            table,
            Files.localOutput(File.createTempFile("junit", null, temp.toFile())),
            TestHelpers.Row.of(0),
            deletes,
            formatVersion);

    table
        .newRowDelta()
        .addDeletes(posDeletes.first())
        .validateDataFilesExist(posDeletes.second())
        .commit();

    StructLikeSet expected = expectedRowSetWithNonDeletesOnly(29, 43, 61, 89);

    // get non-deleted rows
    Dataset<Row> df =
        spark
            .read()
            .format("iceberg")
            .load(TableIdentifier.of("default", tableName).toString())
            .select("id", "data", "_deleted")
            .filter("_deleted = false");

    Types.StructType projection = PROJECTION_SCHEMA.asStruct();
    StructLikeSet actual = StructLikeSet.create(projection);
    df.collectAsList()
        .forEach(
            row -> {
              SparkStructLike rowWrapper = new SparkStructLike(projection);
              actual.add(rowWrapper.wrap(row));
            });

    assertThat(actual).as("Table should contain expected row").isEqualTo(expected);

    StructLikeSet expectedDeleted = expectedRowSetWithDeletesOnly(29, 43, 61, 89);

    // get deleted rows
    df =
        spark
            .read()
            .format("iceberg")
            .load(TableIdentifier.of("default", tableName).toString())
            .select("id", "data", "_deleted")
            .filter("_deleted = true");

    StructLikeSet actualDeleted = StructLikeSet.create(projection);
    df.collectAsList()
        .forEach(
            row -> {
              SparkStructLike rowWrapper = new SparkStructLike(projection);
              actualDeleted.add(rowWrapper.wrap(row));
            });

    assertThat(actualDeleted).as("Table should contain expected row").isEqualTo(expectedDeleted);
  }

  @Test
  public void testIsDeletedColumnWithoutDeleteFile() {
    StructLikeSet expected = expectedRowSet();
    StructLikeSet actual =
        rowSet(tableName, PROJECTION_SCHEMA.asStruct(), "id", "data", "_deleted");
    assertThat(actual).as("Table should contain expected row").isEqualTo(expected);
    checkDeleteCount(0L);
  }

  @Test
  public void testPosDeletesOnParquetFileWithMultipleRowGroups() throws IOException {
    assumeThat(format).isEqualTo(FileFormat.PARQUET);

    String tblName = "test3";
    Table tbl = createTable(tblName, SCHEMA, PartitionSpec.unpartitioned());

    List<Path> fileSplits = Lists.newArrayList();
    StructType sparkSchema = SparkSchemaUtil.convert(SCHEMA);
    Configuration conf = new Configuration();
    File testFile = File.createTempFile("junit", null, temp.toFile());
    assertThat(testFile.delete()).as("Delete should succeed").isTrue();
    Path testFilePath = new Path(testFile.getAbsolutePath());

    // Write a Parquet file with more than one row group
    ParquetFileWriter parquetFileWriter =
        new ParquetFileWriter(conf, ParquetSchemaUtil.convert(SCHEMA, "test3Schema"), testFilePath);
    parquetFileWriter.start();
    for (int i = 0; i < 2; i += 1) {
      File split = File.createTempFile("junit", null, temp.toFile());
      assertThat(split.delete()).as("Delete should succeed").isTrue();
      Path splitPath = new Path(split.getAbsolutePath());
      fileSplits.add(splitPath);
      try (FileAppender<InternalRow> writer =
          Parquet.write(Files.localOutput(split))
              .createWriterFunc(msgType -> SparkParquetWriters.buildWriter(sparkSchema, msgType))
              .schema(SCHEMA)
              .overwrite()
              .build()) {
        Iterable<InternalRow> records = RandomData.generateSpark(SCHEMA, 100, 34 * i + 37);
        writer.addAll(records);
      }
      parquetFileWriter.appendFile(
          org.apache.parquet.hadoop.util.HadoopInputFile.fromPath(splitPath, conf));
    }
    parquetFileWriter.end(
        ParquetFileWriter.mergeMetadataFiles(fileSplits, conf)
            .getFileMetaData()
            .getKeyValueMetaData());

    // Add the file to the table
    DataFile dataFile =
        DataFiles.builder(PartitionSpec.unpartitioned())
            .withInputFile(org.apache.iceberg.hadoop.HadoopInputFile.fromPath(testFilePath, conf))
            .withFormat("parquet")
            .withRecordCount(200)
            .build();
    tbl.newAppend().appendFile(dataFile).commit();

    // Add positional deletes to the table
    List<Pair<CharSequence, Long>> deletes =
        Lists.newArrayList(
            Pair.of(dataFile.location(), 97L),
            Pair.of(dataFile.location(), 98L),
            Pair.of(dataFile.location(), 99L),
            Pair.of(dataFile.location(), 101L),
            Pair.of(dataFile.location(), 103L),
            Pair.of(dataFile.location(), 107L),
            Pair.of(dataFile.location(), 109L));
    Pair<DeleteFile, CharSequenceSet> posDeletes =
        FileHelpers.writeDeleteFile(
            table,
            Files.localOutput(File.createTempFile("junit", null, temp.toFile())),
            deletes,
            formatVersion);
    tbl.newRowDelta()
        .addDeletes(posDeletes.first())
        .validateDataFilesExist(posDeletes.second())
        .commit();

    assertThat(rowSet(tblName, tbl, "*")).hasSize(193);
  }

  @Test
  public void testEqualityDeleteWithDifferentScanAndDeleteColumns() throws IOException {
    assumeThat(format).isEqualTo(FileFormat.PARQUET);
    initDateTable();

    Schema deleteRowSchema = dateTable.schema().select("dt");
    Record dataDelete = GenericRecord.create(deleteRowSchema);
    List<Record> dataDeletes =
        Lists.newArrayList(
            dataDelete.copy("dt", LocalDate.parse("2021-09-01")),
            dataDelete.copy("dt", LocalDate.parse("2021-09-02")),
            dataDelete.copy("dt", LocalDate.parse("2021-09-03")));

    DeleteFile eqDeletes =
        FileHelpers.writeDeleteFile(
            dateTable,
            Files.localOutput(File.createTempFile("junit", null, temp.toFile())),
            TestHelpers.Row.of(0),
            dataDeletes.subList(0, 3),
            deleteRowSchema);

    dateTable.newRowDelta().addDeletes(eqDeletes).commit();

    CloseableIterable<CombinedScanTask> tasks =
        TableScanUtil.planTasks(
            dateTable.newScan().planFiles(),
            TableProperties.METADATA_SPLIT_SIZE_DEFAULT,
            TableProperties.SPLIT_LOOKBACK_DEFAULT,
            TableProperties.SPLIT_OPEN_FILE_COST_DEFAULT);

    ParquetBatchReadConf conf = ImmutableParquetBatchReadConf.builder().batchSize(7).build();

    for (CombinedScanTask task : tasks) {
      try (BatchDataReader reader =
          new BatchDataReader(
              // expected column is id, while the equality filter column is dt
              dateTable,
              dateTable.io(),
              task,
              dateTable.schema().select("id"),
              false,
              conf,
              null,
              true)) {
        while (reader.next()) {
          ColumnarBatch columnarBatch = reader.get();
          int numOfCols = columnarBatch.numCols();
          assertThat(numOfCols).as("Number of columns").isEqualTo(1);
          assertThat(columnarBatch.column(0).dataType()).as("Column type").isEqualTo(IntegerType);
        }
      }
    }
  }

  @Test
  public void testEqualityDeleteWithSchemaEvolution() throws IOException {
    assumeThat(format).isEqualTo(FileFormat.PARQUET);

    String tableName = table.name().substring(table.name().lastIndexOf(".") + 1);

    // add column `status`
    table.updateSchema().addColumn("status", Types.StringType.get()).commit();

    // add data with `status` column
    GenericRecord recordWithStatus = GenericRecord.create(table.schema());
    List<Record> recordsWithStatus =
        Lists.newArrayList(
            recordWithStatus.copy("id", 200, "data", "h", "status", "ACTIVE"),
            recordWithStatus.copy("id", 201, "data", "i", "status", "INACTIVE"),
            recordWithStatus.copy("id", 202, "data", "j", "status", "ACTIVE"));
    DataFile dataFileWithStatus =
        FileHelpers.writeDataFile(
            table,
            Files.localOutput(temp.resolve("junit-v2-" + System.nanoTime()).toFile()),
            TestHelpers.Row.of(0),
            recordsWithStatus);
    table.newAppend().appendFile(dataFileWithStatus).commit();

    // issue equality delete on `status` column
    Schema deleteSchema = table.schema().select("status");
    Record deleteRecordWithStatus = GenericRecord.create(deleteSchema);
    List<Record> deleteRecordsWithStatus =
        Lists.newArrayList(deleteRecordWithStatus.copy("status", "INACTIVE"));
    DeleteFile eqDeleteFileWithStatus =
        FileHelpers.writeDeleteFile(
            table,
            Files.localOutput(temp.resolve("junit-deletes-" + System.nanoTime()).toFile()),
            TestHelpers.Row.of(0),
            deleteRecordsWithStatus,
            deleteSchema);
    table.newRowDelta().addDeletes(eqDeleteFileWithStatus).commit();

    // drop `status` column
    table.updateSchema().deleteColumn("status").commit();

    // verify reading of equality deletes even though schema doesn't contain `status` column
    // only 1 of 3 records with status got removed
    StructLikeSet actual = rowSet(tableName, table, "id", "data");
    int expectedRecordCount = records.size() + 2;
    assertThat(actual).hasSize(expectedRecordCount);
  }

  /**
   * Covers a bug where equality deletes columns are appended to the required schema in a different
   * order than the table schema, which can cause different deleteSchema orderings, poisoning the
   * cache.
   */
  @Test
  public void testEqualityDeletesAppliedWithCachedFieldReordering() throws IOException {
    Schema eqDeleteTestSchema =
        new Schema(
            Types.NestedField.optional(1, "id", Types.IntegerType.get()),
            Types.NestedField.optional(2, "a", Types.IntegerType.get()),
            Types.NestedField.optional(3, "b", Types.IntegerType.get()));
    Table eqTestTable =
        createTable(EQ_CACHE_TABLE, eqDeleteTestSchema, PartitionSpec.unpartitioned());

    GenericRecord record = GenericRecord.create(eqDeleteTestSchema);
    List<Record> data = Lists.newArrayList();
    for (int i = 0; i < 10; i++) {
      data.add(record.copy("id", i, "a", i * 10, "b", i * 100));
    }

    DataFile dataFile =
        FileHelpers.writeDataFile(
            eqTestTable,
            Files.localOutput(File.createTempFile("junit", null, temp.toFile())),
            data);
    eqTestTable.newAppend().appendFile(dataFile).commit();

    Schema deleteSchema =
        new Schema(
            Types.NestedField.optional(3, "b", Types.IntegerType.get()),
            Types.NestedField.optional(2, "a", Types.IntegerType.get()));

    Record eqDel = GenericRecord.create(deleteSchema);
    List<Record> deletes =
        Lists.newArrayList(
            eqDel.copy("b", 0, "a", 0),
            eqDel.copy("b", 100, "a", 10),
            eqDel.copy("b", 200, "a", 20));

    DeleteFile eqFile =
        FileHelpers.writeDeleteFile(
            eqTestTable,
            Files.localOutput(File.createTempFile("junit", null, temp.toFile())),
            deletes,
            deleteSchema);
    eqTestTable.newRowDelta().addDeletes(eqFile).commit();

    String tableRef = TableIdentifier.of("default", EQ_CACHE_TABLE).toString();
    int expectedRows = data.size() - deletes.size();

    // Narrow projection: Spark will not request a or b columns, so the delete columns are appended
    // in identifier fields definition order [b, a]
    long narrowCount =
        spark.read().format("iceberg").load(tableRef).select("id").collectAsList().size();

    // Wide projection: Spark will request all columns, so the delete columns are already present in
    // table schema order [a, b].
    long wideCount =
        spark.read().format("iceberg").load(tableRef).select("*").collectAsList().size();

    assertThat(narrowCount)
        .as("Narrow projection should return %d rows after equality deletes", expectedRows)
        .isEqualTo(expectedRows);
    assertThat(wideCount)
        .as("Wide projection should return %d rows after equality deletes", expectedRows)
        .isEqualTo(expectedRows);
  }

  /**
   * Equality deletes on fields of a struct with several children and a second nesting level, read
   * with projections that select the struct in full, in part, or not at all.
   */
  @Test
  public void testEqualityDeletesOnNestedFieldsWithPartialProjections() throws IOException {
    Schema nestedSchema =
        new Schema(
            Types.NestedField.optional(1, "id", Types.IntegerType.get()),
            Types.NestedField.optional(
                2,
                "st",
                Types.StructType.of(
                    Types.NestedField.optional(3, "k", Types.IntegerType.get()),
                    Types.NestedField.optional(4, "s", Types.StringType.get()),
                    Types.NestedField.optional(
                        5,
                        "inner",
                        Types.StructType.of(
                            Types.NestedField.optional(6, "a", Types.IntegerType.get()),
                            Types.NestedField.optional(7, "b", Types.StringType.get()))))));
    Table nestedTable = createTable(NESTED_TABLE, nestedSchema, PartitionSpec.unpartitioned());
    Schema schema = nestedTable.schema();
    Types.StructType stType = schema.findType("st").asStructType();
    Types.StructType innerType = schema.findType("st.inner").asStructType();

    // st is null for ids 0 and 6, st.inner is null for ids 4 and 8
    List<Record> data = Lists.newArrayList();
    for (int i = 0; i < 12; i++) {
      Record row = GenericRecord.create(schema);
      row.setField("id", i);
      if (i % 6 != 0) {
        Record st = GenericRecord.create(stType);
        st.setField("k", i % 3);
        st.setField("s", "s" + i);
        if (i % 4 != 0) {
          Record inner = GenericRecord.create(innerType);
          inner.setField("a", i % 5);
          inner.setField("b", "b" + i);
          st.setField("inner", inner);
        }
        row.setField("st", st);
      }
      data.add(row);
    }

    DataFile dataFile =
        FileHelpers.writeDataFile(
            nestedTable,
            Files.localOutput(File.createTempFile("junit", null, temp.toFile())),
            data);
    nestedTable.newAppend().appendFile(dataFile).commit();

    // delete st.k = 1 (ids 1, 4, 7 and 10) and st.inner.a = 2 (ids 2 and 7)
    Schema kSchema = schema.select("st.k");
    Record kStruct = GenericRecord.create(kSchema.findType("st").asStructType());
    kStruct.setField("k", 1);
    Record kDelete = GenericRecord.create(kSchema);
    kDelete.setField("st", kStruct);

    Schema aSchema = schema.select("st.inner.a");
    Types.StructType aStType = aSchema.findType("st").asStructType();
    Record aInner = GenericRecord.create(aSchema.findType("st.inner").asStructType());
    aInner.setField("a", 2);
    Record aStruct = GenericRecord.create(aStType);
    aStruct.setField("inner", aInner);
    Record aDelete = GenericRecord.create(aSchema);
    aDelete.setField("st", aStruct);

    nestedTable
        .newRowDelta()
        .addDeletes(
            FileHelpers.writeDeleteFile(
                nestedTable,
                Files.localOutput(File.createTempFile("junit", null, temp.toFile())),
                null,
                Lists.newArrayList(kDelete),
                kSchema,
                kSchema.findField("st.k").fieldId()))
        .addDeletes(
            FileHelpers.writeDeleteFile(
                nestedTable,
                Files.localOutput(File.createTempFile("junit", null, temp.toFile())),
                null,
                Lists.newArrayList(aDelete),
                aSchema,
                aSchema.findField("st.inner.a").fieldId()))
        .commit();

    Set<Integer> deletedIds = Sets.newHashSet(1, 2, 4, 7, 10);
    List<Record> remaining = Lists.newArrayList();
    for (Record row : data) {
      if (!deletedIds.contains((Integer) row.getField("id"))) {
        remaining.add(row);
      }
    }

    String tableRef = TableIdentifier.of("default", NESTED_TABLE).toString();
    List<String[]> projections =
        Lists.newArrayList(
            new String[] {"id"},
            new String[] {"st.s"},
            new String[] {"id", "st.s"},
            new String[] {"id", "st.k"},
            new String[] {"id", "st.inner.a"},
            new String[] {"id", "st.inner.b"},
            new String[] {"st.s", "st.inner.b"},
            new String[] {"id", "st.k", "st.s", "st.inner.a", "st.inner.b"});

    for (String[] columns : projections) {
      List<List<Object>> expected = Lists.newArrayList();
      for (Record row : remaining) {
        List<Object> values = Lists.newArrayList();
        for (String column : columns) {
          values.add(valueAt(row, column));
        }
        expected.add(values);
      }

      List<List<Object>> actual = Lists.newArrayList();
      for (Row row :
          spark.read().format("iceberg").load(tableRef).selectExpr(columns).collectAsList()) {
        List<Object> values = Lists.newArrayList();
        for (int i = 0; i < row.size(); i++) {
          values.add(row.get(i));
        }
        actual.add(values);
      }

      assertThat(actual)
          .as("Rows for projection %s", String.join(", ", columns))
          .containsExactlyInAnyOrderElementsOf(expected);
    }
  }

  private static Object valueAt(Record row, String path) {
    Object value = row;
    for (String name : path.split("\\.")) {
      if (value == null) {
        return null;
      }
      value = ((Record) value).getField(name);
    }
    return value;
  }

  private static final Schema PROJECTION_SCHEMA =
      new Schema(
          required(1, "id", Types.IntegerType.get()),
          required(2, "data", Types.StringType.get()),
          MetadataColumns.IS_DELETED);

  private static StructLikeSet expectedRowSet(int... idsToRemove) {
    return expectedRowSet(false, false, idsToRemove);
  }

  private static StructLikeSet expectedRowSetWithDeletesOnly(int... idsToRemove) {
    return expectedRowSet(false, true, idsToRemove);
  }

  private static StructLikeSet expectedRowSetWithNonDeletesOnly(int... idsToRemove) {
    return expectedRowSet(true, false, idsToRemove);
  }

  private static StructLikeSet expectedRowSet(
      boolean removeDeleted, boolean removeNonDeleted, int... idsToRemove) {
    Set<Integer> deletedIds = Sets.newHashSet(ArrayUtil.toIntList(idsToRemove));
    List<Record> records = recordsWithDeletedColumn();
    // mark rows deleted
    records.forEach(
        record -> {
          if (deletedIds.contains(record.getField("id"))) {
            record.setField(MetadataColumns.IS_DELETED.name(), true);
          }
        });

    records.removeIf(record -> deletedIds.contains(record.getField("id")) && removeDeleted);
    records.removeIf(record -> !deletedIds.contains(record.getField("id")) && removeNonDeleted);

    StructLikeSet set = StructLikeSet.create(PROJECTION_SCHEMA.asStruct());
    records.forEach(
        record -> set.add(new InternalRecordWrapper(PROJECTION_SCHEMA.asStruct()).wrap(record)));

    return set;
  }

  @Nonnull
  private static List recordsWithDeletedColumn() {
    List records = Lists.newArrayList();

    // records all use IDs that are in bucket id_bucket=0
    GenericRecord record = GenericRecord.create(PROJECTION_SCHEMA);
    records.add(record.copy("id", 29, "data", "a", "_deleted", false));
    records.add(record.copy("id", 43, "data", "b", "_deleted", false));
    records.add(record.copy("id", 61, "data", "c", "_deleted", false));
    records.add(record.copy("id", 89, "data", "d", "_deleted", false));
    records.add(record.copy("id", 100, "data", "e", "_deleted", false));
    records.add(record.copy("id", 121, "data", "f", "_deleted", false));
    records.add(record.copy("id", 122, "data", "g", "_deleted", false));
    return records;
  }

  private Table createTable(String name, Schema schema, int tableFormatVersion) {
    Table table = catalog.createTable(TableIdentifier.of("default", name), schema);
    TableOperations ops = ((BaseTable) table).operations();
    TableMetadata meta = ops.current();
    ops.commit(meta, meta.upgradeToFormatVersion(tableFormatVersion));
    table
        .updateProperties()
        .set(TableProperties.DEFAULT_FILE_FORMAT, format.name())
        .set(TableProperties.DATA_PLANNING_MODE, planningMode.modeName())
        .set(TableProperties.DELETE_PLANNING_MODE, planningMode.modeName())
        .set(TableProperties.FORMAT_VERSION, String.valueOf(tableFormatVersion))
        .commit();
    if (format.equals(FileFormat.PARQUET) || format.equals(FileFormat.ORC)) {
      String vectorizationEnabled =
          format.equals(FileFormat.PARQUET)
              ? TableProperties.PARQUET_VECTORIZATION_ENABLED
              : TableProperties.ORC_VECTORIZATION_ENABLED;
      String batchSize =
          format.equals(FileFormat.PARQUET)
              ? TableProperties.PARQUET_BATCH_SIZE
              : TableProperties.ORC_BATCH_SIZE;
      table.updateProperties().set(vectorizationEnabled, String.valueOf(vectorized)).commit();
      if (vectorized) {
        // split 7 records to two batches to cover more code paths
        table.updateProperties().set(batchSize, "4").commit();
      }
    }
    return table;
  }
}
