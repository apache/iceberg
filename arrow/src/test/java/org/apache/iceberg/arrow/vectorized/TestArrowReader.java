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
package org.apache.iceberg.arrow.vectorized;

import static org.apache.iceberg.Files.localInput;
import static org.apache.parquet.schema.Types.primitive;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.File;
import java.io.IOException;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.BiFunction;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.BitVector;
import org.apache.arrow.vector.DateDayVector;
import org.apache.arrow.vector.DecimalVector;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.FixedSizeBinaryVector;
import org.apache.arrow.vector.Float4Vector;
import org.apache.arrow.vector.Float8Vector;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.TimeMicroVector;
import org.apache.arrow.vector.TimeStampMicroTZVector;
import org.apache.arrow.vector.TimeStampMicroVector;
import org.apache.arrow.vector.TimeStampNanoTZVector;
import org.apache.arrow.vector.TimeStampNanoVector;
import org.apache.arrow.vector.VarBinaryVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.types.Types.MinorType;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.Files;
import org.apache.iceberg.OverwriteFiles;
import org.apache.iceberg.PartitionKey;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.TableScan;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.hadoop.HadoopTables;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.CloseableIterator;
import org.apache.iceberg.io.FileAppender;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.parquet.ParquetUtil;
import org.apache.iceberg.parquet.TypeWithSchemaVisitor;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableList;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableSet;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.UUIDUtil;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.hadoop.metadata.BlockMetaData;
import org.apache.parquet.hadoop.util.HadoopInputFile;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.PrimitiveType;
import org.apache.parquet.schema.Type;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Test cases for {@link ArrowReader}.
 *
 * <p>All tests create a table with monthly partitions and write 1 year of data to the table.
 */
public class TestArrowReader {

  private static final int NUM_ROWS_PER_MONTH = 20;
  private static final ImmutableList<String> ALL_COLUMNS =
      ImmutableList.of(
          "timestamp",
          "timestamp_nullable",
          "boolean",
          "boolean_nullable",
          "int",
          "int_nullable",
          "long",
          "long_nullable",
          "float",
          "float_nullable",
          "double",
          "double_nullable",
          "timestamp_tz",
          "timestamp_tz_nullable",
          "string",
          "string_nullable",
          "bytes",
          "bytes_nullable",
          "date",
          "date_nullable",
          "int_promotion",
          "time",
          "time_nullable",
          "uuid",
          "uuid_nullable",
          "decimal",
          "decimal_nullable",
          "fixed",
          "fixed_nullable",
          "timestamp_nano",
          "timestamp_nano_nullable",
          "timestamp_nano_tz",
          "timestamp_nano_tz_nullable");
  @TempDir private File tempDir;

  private HadoopTables tables;
  private String tableLocation;
  private List<GenericRecord> rowsWritten;

  @BeforeEach
  public void before() {
    tableLocation = tempDir.toURI().toString();
  }

  /**
   * Read all rows and columns from the table without any filter. The test asserts that the Arrow
   * {@link VectorSchemaRoot} contains the expected schema and expected vector types. Then the test
   * asserts that the vectors contains expected values. The test also asserts the total number of
   * rows match the expected value.
   */
  @Test
  public void testReadAll() throws Exception {
    writeTableWithIncrementalRecords();
    Table table = tables.load(tableLocation);
    readAndCheckQueryResult(
        table.newScan(), NUM_ROWS_PER_MONTH, 12 * NUM_ROWS_PER_MONTH, ALL_COLUMNS);
  }

  /**
   * This test writes each partition with constant value rows. The Arrow vectors returned are mostly
   * of type int32 which is unexpected. This is happening because of dictionary encoding at the
   * storage level. The test asserts that the Arrow {@link VectorSchemaRoot} contains the expected
   * schema and expected vector types. Then the test asserts that the vectors contains expected
   * values. The test also asserts the total number of rows match the expected value.
   */
  @Test
  public void testReadAllWithConstantRecords() throws Exception {
    writeTableWithConstantRecords();
    Table table = tables.load(tableLocation);
    readAndCheckQueryResult(
        table.newScan(), NUM_ROWS_PER_MONTH, 12 * NUM_ROWS_PER_MONTH, ALL_COLUMNS);
  }

  /**
   * Read all rows and columns from the table without any filter. The test uses a batch size smaller
   * than the number of rows in a partition. The test asserts that the Arrow {@link
   * VectorSchemaRoot} contains the expected schema and expected vector types. Then the test asserts
   * that the vectors contains expected values. The test also asserts the total number of rows match
   * the expected value.
   */
  @Test
  public void testReadAllWithSmallerBatchSize() throws Exception {
    writeTableWithIncrementalRecords();
    Table table = tables.load(tableLocation);
    TableScan scan = table.newScan();
    readAndCheckQueryResult(scan, 10, 12 * NUM_ROWS_PER_MONTH, ALL_COLUMNS);
  }

  /**
   * Read selected rows and all columns from the table using a time range row filter. The test
   * asserts that the Arrow {@link VectorSchemaRoot} contains the expected schema and expected
   * vector types. Then the test asserts that the vectors contains expected values. The test also
   * asserts the total number of rows match the expected value.
   */
  @Test
  public void testReadRangeFilter() throws Exception {
    writeTableWithIncrementalRecords();
    Table table = tables.load(tableLocation);
    LocalDateTime beginTime = LocalDateTime.of(2020, 1, 1, 0, 0, 0);
    LocalDateTime endTime = LocalDateTime.of(2020, 2, 1, 0, 0, 0);
    TableScan scan =
        table
            .newScan()
            .filter(
                Expressions.and(
                    Expressions.greaterThanOrEqual("timestamp", timestampToMicros(beginTime)),
                    Expressions.lessThan("timestamp", timestampToMicros(endTime))));
    readAndCheckQueryResult(scan, NUM_ROWS_PER_MONTH, NUM_ROWS_PER_MONTH, ALL_COLUMNS);
  }

  /**
   * Read selected rows and all columns from the table using a time range row filter. The test
   * asserts that the result is empty.
   */
  @Test
  public void testReadRangeFilterEmptyResult() throws Exception {
    writeTableWithIncrementalRecords();
    Table table = tables.load(tableLocation);
    LocalDateTime beginTime = LocalDateTime.of(2021, 1, 1, 0, 0, 0);
    LocalDateTime endTime = LocalDateTime.of(2021, 2, 1, 0, 0, 0);
    TableScan scan =
        table
            .newScan()
            .filter(
                Expressions.and(
                    Expressions.greaterThanOrEqual("timestamp", timestampToMicros(beginTime)),
                    Expressions.lessThan("timestamp", timestampToMicros(endTime))));
    int numRoots = 0;
    try (VectorizedTableScanIterable itr =
        new VectorizedTableScanIterable(scan, NUM_ROWS_PER_MONTH, false)) {
      for (ColumnarBatch batch : itr) {
        numRoots++;
      }
    }
    assertThat(numRoots).isZero();
  }

  /**
   * Read all rows and selected columns from the table with a column selection filter. The test
   * asserts that the Arrow {@link VectorSchemaRoot} contains the expected schema and expected
   * vector types. Then the test asserts that the vectors contains expected values. The test also
   * asserts the total number of rows match the expected value.
   */
  @Test
  public void testReadColumnFilter1() throws Exception {
    writeTableWithIncrementalRecords();
    Table table = tables.load(tableLocation);
    TableScan scan = table.newScan().select("timestamp", "int", "string");
    readAndCheckQueryResult(
        scan,
        NUM_ROWS_PER_MONTH,
        12 * NUM_ROWS_PER_MONTH,
        ImmutableList.of("timestamp", "int", "string"));
  }

  /**
   * Read all rows and a single column from the table with a column selection filter. The test
   * asserts that the Arrow {@link VectorSchemaRoot} contains the expected schema and expected
   * vector types. Then the test asserts that the vectors contains expected values. The test also
   * asserts the total number of rows match the expected value.
   */
  @Test
  public void testReadColumnFilter2() throws Exception {
    writeTableWithIncrementalRecords();
    Table table = tables.load(tableLocation);
    TableScan scan = table.newScan().select("timestamp");
    readAndCheckQueryResult(
        scan, NUM_ROWS_PER_MONTH, 12 * NUM_ROWS_PER_MONTH, ImmutableList.of("timestamp"));
  }

  /**
   * The test asserts that {@link CloseableIterator#hasNext()} returned by the {@link ArrowReader}
   * is idempotent.
   */
  @Test
  public void testHasNextIsIdempotent() throws Exception {
    writeTableWithIncrementalRecords();
    Table table = tables.load(tableLocation);
    TableScan scan = table.newScan();
    // Call hasNext() 0 extra times.
    readAndCheckHasNextIsIdempotent(
        scan, NUM_ROWS_PER_MONTH, 12 * NUM_ROWS_PER_MONTH, 0, ALL_COLUMNS);
    // Call hasNext() 1 extra time.
    readAndCheckHasNextIsIdempotent(
        scan, NUM_ROWS_PER_MONTH, 12 * NUM_ROWS_PER_MONTH, 1, ALL_COLUMNS);
    // Call hasNext() 2 extra times.
    readAndCheckHasNextIsIdempotent(
        scan, NUM_ROWS_PER_MONTH, 12 * NUM_ROWS_PER_MONTH, 2, ALL_COLUMNS);
  }

  /**
   * Tests that VectorizedArrowReader correctly reads Parquet files with TIMESTAMP_MILLIS logical
   * type. The test writes a Parquet file with millisecond-precision timestamps using the low-level
   * Parquet API, then reads it via VectorizedArrowReader.
   */
  @Test
  public void testTimestampMillisAreReadCorrectly() throws Exception {
    tables = new HadoopTables();
    Schema schema =
        new Schema(Types.NestedField.required(1, "ts_millis", Types.TimestampType.withZone()));

    Table table = tables.create(schema, tableLocation);

    File testFile = new File(tempDir, "timestamp-millis-test.parquet");
    List<Long> millisValues = Lists.newArrayList(1609459200000L, 1640995200000L, 1672531200000L);

    MessageType parquetSchema =
        new MessageType(
            "test",
            primitive(PrimitiveType.PrimitiveTypeName.INT64, Type.Repetition.REQUIRED)
                .as(
                    LogicalTypeAnnotation.timestampType(
                        true, LogicalTypeAnnotation.TimeUnit.MILLIS))
                .id(1)
                .named("ts_millis"));

    try (ParquetWriter<Group> writer =
        ExampleParquetWriter.builder(new Path(testFile.toURI())).withType(parquetSchema).build()) {

      SimpleGroupFactory factory = new SimpleGroupFactory(parquetSchema);

      for (Long millis : millisValues) {
        Group group = factory.newGroup();
        group.add("ts_millis", millis);
        writer.write(group);
      }
    }

    DataFile dataFile =
        DataFiles.builder(PartitionSpec.unpartitioned())
            .withPath(testFile.getAbsolutePath())
            .withFileSizeInBytes(testFile.length())
            .withFormat(FileFormat.PARQUET)
            .withRecordCount(millisValues.size())
            .build();

    table.newAppend().appendFile(dataFile).commit();

    int totalRowsRead = 0;
    int rowIndex = 0;
    try (VectorizedTableScanIterable vectorizedReader =
        new VectorizedTableScanIterable(table.newScan(), 1024, false)) {
      for (ColumnarBatch batch : vectorizedReader) {
        VectorSchemaRoot root = batch.createVectorSchemaRootFromVectors();

        FieldVector tsVector = root.getVector("ts_millis");
        assertThat(tsVector)
            .as("TIMESTAMP_MILLIS should be read as BigIntVector")
            .isInstanceOf(BigIntVector.class);

        BigIntVector bigIntVector = (BigIntVector) tsVector;

        for (int i = 0; i < root.getRowCount(); i++) {
          long actualMicros = bigIntVector.get(i);
          long expectedMicros = millisValues.get(rowIndex) * 1000L;

          assertThat(actualMicros)
              .as("Row %d: timestamp should be converted to microseconds", rowIndex)
              .isEqualTo(expectedMicros);

          rowIndex++;
        }

        totalRowsRead += root.getRowCount();
        root.close();
      }
    }

    assertThat(totalRowsRead).as("Should read all rows").isEqualTo(millisValues.size());
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void testDictionaryEncodedTimestampMillisAreReadCorrectly(boolean adjustToUTC)
      throws Exception {
    tables = new HadoopTables();
    Types.TimestampType timestampType =
        adjustToUTC ? Types.TimestampType.withZone() : Types.TimestampType.withoutZone();
    Table table =
        tables.create(
            new Schema(Types.NestedField.required(1, "ts_millis", timestampType)), tableLocation);

    File testFile = new File(tempDir, "timestamp-millis-dictionary.parquet");
    MessageType parquetSchema =
        new MessageType(
            "test",
            primitive(PrimitiveType.PrimitiveTypeName.INT64, Type.Repetition.REQUIRED)
                .as(
                    LogicalTypeAnnotation.timestampType(
                        adjustToUTC, LogicalTypeAnnotation.TimeUnit.MILLIS))
                .id(1)
                .named("ts_millis"));

    // repeating a few values keeps every page dictionary-encoded
    List<Long> millisValues = Lists.newArrayList(1609459200000L, 1640995200000L);
    int rowCount = 1000;
    List<Long> expectedMicros = Lists.newArrayList();
    try (ParquetWriter<Group> writer =
        ExampleParquetWriter.builder(new Path(testFile.toURI()))
            .withType(parquetSchema)
            .withDictionaryEncoding(true)
            .build()) {
      SimpleGroupFactory factory = new SimpleGroupFactory(parquetSchema);
      for (int i = 0; i < rowCount; i += 1) {
        long millis = millisValues.get(i % millisValues.size());
        Group group = factory.newGroup();
        group.add("ts_millis", millis);
        writer.write(group);
        expectedMicros.add(millis * 1000L);
      }
    }

    try (ParquetFileReader reader =
        ParquetFileReader.open(
            HadoopInputFile.fromPath(new Path(testFile.toURI()), new Configuration()))) {
      assertThat(reader.getFooter().getBlocks())
          .flatExtracting(BlockMetaData::getColumns)
          .noneMatch(ParquetUtil::hasNonDictionaryPages);
    }

    table
        .newAppend()
        .appendFile(
            DataFiles.builder(PartitionSpec.unpartitioned())
                .withPath(testFile.getAbsolutePath())
                .withFileSizeInBytes(testFile.length())
                .withFormat(FileFormat.PARQUET)
                .withRecordCount(rowCount)
                .build())
        .commit();

    List<Long> actualMicros = Lists.newArrayList();
    try (VectorizedTableScanIterable vectorizedReader =
        new VectorizedTableScanIterable(table.newScan(), 1024, false)) {
      for (ColumnarBatch batch : vectorizedReader) {
        for (int i = 0; i < batch.numRows(); i += 1) {
          actualMicros.add(batch.column(0).getLong(i));
        }
      }
    }

    assertThat(actualMicros).isEqualTo(expectedMicros);
  }

  /**
   * Reads a decimal(38, 0) column whose values exceed Long.MAX_VALUE. Decimals with precision &gt;=
   * 19 are stored as a FIXED_LEN_BYTE_ARRAY, and reading them must not narrow the unscaled value
   * through {@code BigInteger.longValue()}. This reproduces a bug where the binary-backed decimal
   * accessor silently truncated such values.
   */
  @Test
  public void testHighPrecisionDecimalIsReadCorrectly() throws Exception {
    tables = new HadoopTables();
    int precision = 38;
    int scale = 0;
    Schema schema =
        new Schema(
            Types.NestedField.required(1, "decimal", Types.DecimalType.of(precision, scale)));
    Table table = tables.create(schema, tableLocation);

    // Both values have an unscaled magnitude well beyond Long.MAX_VALUE (~9.2e18).
    List<BigDecimal> values =
        Lists.newArrayList(
            new BigDecimal(new BigInteger("12345678901234567890"), scale),
            new BigDecimal(new BigInteger("99999999999999999999999999999999999999"), scale));

    List<GenericRecord> records = Lists.newArrayListWithCapacity(values.size());
    for (BigDecimal value : values) {
      GenericRecord record = GenericRecord.create(schema);
      record.setField("decimal", value);
      records.add(record);
    }

    File parquetFile = File.createTempFile("decimal", ".parquet", tempDir);
    assertThat(parquetFile.delete()).isTrue();
    FileAppender<GenericRecord> appender =
        Parquet.write(Files.localOutput(parquetFile))
            .schema(schema)
            .createWriterFunc(GenericParquetWriter::create)
            .build();
    try {
      appender.addAll(records);
    } finally {
      appender.close();
    }

    DataFile dataFile =
        DataFiles.builder(PartitionSpec.unpartitioned())
            .withInputFile(localInput(parquetFile))
            .withMetrics(appender.metrics())
            .withFormat(FileFormat.PARQUET)
            .build();
    table.newAppend().appendFile(dataFile).commit();

    int rowIndex = 0;
    try (VectorizedTableScanIterable vectorizedReader =
        new VectorizedTableScanIterable(table.newScan(), 1024, false)) {
      for (ColumnarBatch batch : vectorizedReader) {
        for (int i = 0; i < batch.numRows(); i++) {
          assertThat(batch.column(0).getDecimal(i, precision, scale))
              .as("decimal(%d, %d) value at row %d must not be truncated", precision, scale, i)
              .isEqualTo(values.get(rowIndex));
          rowIndex++;
        }
      }
    }

    assertThat(rowIndex).isEqualTo(values.size());
  }

  @ParameterizedTest
  @MethodSource("rejectedUnsignedIntegerCases")
  public void testUnsignedIntegerColumnThrowsException(
      int unsignedBitWidth,
      PrimitiveType.PrimitiveTypeName physicalType,
      Schema schema,
      String expectedMessage)
      throws Exception {
    Table table = createSingleRowUnsignedIntTable(schema, physicalType, unsignedBitWidth, 100L);

    assertThatThrownBy(
            () -> {
              try (VectorizedTableScanIterable vectorizedReader =
                  new VectorizedTableScanIterable(table.newScan(), 1024, false)) {
                for (ColumnarBatch batch : vectorizedReader) {
                  batch.createVectorSchemaRootFromVectors().close();
                }
              }
            })
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining(expectedMessage);
  }

  @ParameterizedTest
  @MethodSource("acceptedUnsignedSmallIntegerCases")
  public void testUnsignedSmallIntegerColumnRoundtrips(int unsignedBitWidth, int value)
      throws Exception {
    Schema schema = new Schema(Types.NestedField.optional(1, "col", Types.IntegerType.get()));
    Table table =
        createSingleRowUnsignedIntTable(
            schema, PrimitiveType.PrimitiveTypeName.INT32, unsignedBitWidth, value);

    int totalRows = 0;
    try (VectorizedTableScanIterable vectorizedReader =
        new VectorizedTableScanIterable(table.newScan(), 1024, false)) {
      for (ColumnarBatch batch : vectorizedReader) {
        VectorSchemaRoot root = batch.createVectorSchemaRootFromVectors();
        assertThat(((IntVector) root.getVector("col")).get(0))
            .as("UINT%d value should round-trip through int", unsignedBitWidth)
            .isEqualTo(value);
        totalRows += root.getRowCount();
        root.close();
      }
    }

    assertThat(totalRows).isEqualTo(1);
  }

  /**
   * Tests that the vectorized reader correctly handles int-to-long type promotion when the Parquet
   * file has an INT(32, true) logical type annotation. This reproduces a bug where reading a file
   * written with INT(32) logical type after an ALTER TABLE promoting the column from int to long
   * causes a ClassCastException (BigIntVector cannot be cast to IntVector).
   *
   * <p>The vector remains an IntVector (matching the physical storage), and the accessor handles
   * widening to long on read.
   */
  @Test
  public void testIntToLongPromotionWithLogicalType() throws Exception {
    tables = new HadoopTables();
    Schema schema = new Schema(Types.NestedField.required(1, "col", Types.IntegerType.get()));
    Table table = tables.create(schema, tempDir.toURI() + "/int-promotion-logical");

    // Write a Parquet file with INT(32, signed) logical type annotation.
    // This is what non-Iceberg writers (PyArrow, Spark native, etc.) typically produce.
    MessageType parquetSchema =
        new MessageType(
            "test",
            primitive(PrimitiveType.PrimitiveTypeName.INT32, Type.Repetition.REQUIRED)
                .as(LogicalTypeAnnotation.intType(32, true))
                .id(1)
                .named("col"));

    File testFile = new File(tempDir, "int-logical-type-promotion.parquet");
    List<Integer> values = ImmutableList.of(1, 2, 3, Integer.MAX_VALUE);
    try (ParquetWriter<Group> writer =
        ExampleParquetWriter.builder(new Path(testFile.toURI())).withType(parquetSchema).build()) {
      SimpleGroupFactory factory = new SimpleGroupFactory(parquetSchema);
      for (int val : values) {
        Group group = factory.newGroup();
        group.add("col", val);
        writer.write(group);
      }
    }

    DataFile dataFile =
        DataFiles.builder(PartitionSpec.unpartitioned())
            .withPath(testFile.getAbsolutePath())
            .withFileSizeInBytes(testFile.length())
            .withFormat(FileFormat.PARQUET)
            .withRecordCount(values.size())
            .build();
    table.newAppend().appendFile(dataFile).commit();

    // Promote the column type from int to long (simulates ALTER TABLE)
    table.updateSchema().updateColumn("col", Types.LongType.get()).commit();
    table = tables.load(tempDir.toURI() + "/int-promotion-logical");

    // Read with the vectorized reader — the underlying vector is IntVector (physical type),
    // but the accessor correctly widens to long when getLong() is called.
    try (VectorizedTableScanIterable vectorizedReader =
        new VectorizedTableScanIterable(table.newScan(), 1024, false)) {
      for (ColumnarBatch batch : vectorizedReader) {
        assertThat(batch.numRows()).isEqualTo(values.size());

        FieldVector vector = batch.column(0).getArrowVector();
        assertThat(vector)
            .as("Vector should be IntVector matching the physical Parquet type")
            .isInstanceOf(IntVector.class);

        for (int i = 0; i < batch.numRows(); i++) {
          assertThat(batch.column(0).getLong(i))
              .as("Accessor should widen int to long for row %d", i)
              .isEqualTo((long) values.get(i));
        }
      }
    }
  }

  /**
   * Tests that the vectorized reader correctly handles int-to-long type promotion when the Parquet
   * file has a bare INT32 without any logical type annotation.
   *
   * <p>The vector remains an IntVector (matching the physical storage), and the accessor handles
   * widening to long on read.
   */
  @Test
  public void testIntToLongPromotionWithoutLogicalType() throws Exception {
    tables = new HadoopTables();
    Schema schema = new Schema(Types.NestedField.required(1, "col", Types.IntegerType.get()));
    Table table = tables.create(schema, tempDir.toURI() + "/int-promotion-no-logical");

    // Write via Iceberg's writer which produces bare INT32 (no logical type annotation)
    List<GenericRecord> records = Lists.newArrayList();
    int[] values = new int[] {1, 2, 3, Integer.MAX_VALUE};
    for (int val : values) {
      GenericRecord rec = GenericRecord.create(schema);
      rec.setField("col", val);
      records.add(rec);
    }

    File testFile = new File(tempDir, "int-no-logical-type-promotion.parquet");
    FileAppender<GenericRecord> appender =
        Parquet.write(Files.localOutput(testFile))
            .schema(schema)
            .createWriterFunc(GenericParquetWriter::create)
            .build();
    try {
      appender.addAll(records);
    } finally {
      appender.close();
    }

    DataFile dataFile =
        DataFiles.builder(PartitionSpec.unpartitioned())
            .withPath(testFile.getAbsolutePath())
            .withFileSizeInBytes(testFile.length())
            .withFormat(FileFormat.PARQUET)
            .withRecordCount(records.size())
            .build();
    table.newAppend().appendFile(dataFile).commit();

    // Promote the column type from int to long
    table.updateSchema().updateColumn("col", Types.LongType.get()).commit();
    table = tables.load(tempDir.toURI() + "/int-promotion-no-logical");

    // Read with the vectorized reader — the underlying vector is IntVector (physical type),
    // but the accessor correctly widens to long when getLong() is called.
    try (VectorizedTableScanIterable vectorizedReader =
        new VectorizedTableScanIterable(table.newScan(), 1024, false)) {
      for (ColumnarBatch batch : vectorizedReader) {
        assertThat(batch.numRows()).isEqualTo(values.length);

        FieldVector vector = batch.column(0).getArrowVector();
        assertThat(vector)
            .as("Vector should be IntVector matching the physical Parquet type")
            .isInstanceOf(IntVector.class);

        for (int i = 0; i < batch.numRows(); i++) {
          assertThat(batch.column(0).getLong(i))
              .as("Accessor should widen int to long for row %d", i)
              .isEqualTo((long) values[i]);
        }
      }
    }
  }

  /**
   * Tests that int-to-long promotion works correctly when values larger than Integer.MAX_VALUE are
   * written after the promotion and reuseContainers is true. This verifies that reading a mix of
   * pre-promotion (int-range) and post-promotion (long-range) files works correctly.
   */
  @Test
  public void testIntToLongPromotionWithLargeValuesAndReuseContainers() throws Exception {
    tables = new HadoopTables();
    Schema schema = new Schema(Types.NestedField.required(1, "col", Types.IntegerType.get()));
    Table table = tables.create(schema, tempDir.toURI() + "/int-promotion-large-values");

    // Write a Parquet file with INT(32, signed) logical type (pre-promotion data)
    MessageType parquetSchema =
        new MessageType(
            "test",
            primitive(PrimitiveType.PrimitiveTypeName.INT32, Type.Repetition.REQUIRED)
                .as(LogicalTypeAnnotation.intType(32, true))
                .id(1)
                .named("col"));

    File prePromotionFile = new File(tempDir, "pre-promotion.parquet");
    List<Integer> intValues = ImmutableList.of(1, 2, Integer.MAX_VALUE);
    try (ParquetWriter<Group> writer =
        ExampleParquetWriter.builder(new Path(prePromotionFile.toURI()))
            .withType(parquetSchema)
            .build()) {
      SimpleGroupFactory factory = new SimpleGroupFactory(parquetSchema);
      for (int val : intValues) {
        Group group = factory.newGroup();
        group.add("col", val);
        writer.write(group);
      }
    }

    DataFile prePromotionDataFile =
        DataFiles.builder(PartitionSpec.unpartitioned())
            .withPath(prePromotionFile.getAbsolutePath())
            .withFileSizeInBytes(prePromotionFile.length())
            .withFormat(FileFormat.PARQUET)
            .withRecordCount(intValues.size())
            .build();
    table.newAppend().appendFile(prePromotionDataFile).commit();

    // Promote the column type from int to long
    table.updateSchema().updateColumn("col", Types.LongType.get()).commit();
    table = tables.load(tempDir.toURI() + "/int-promotion-large-values");

    // Write a second file with long values > Integer.MAX_VALUE (post-promotion data)
    List<GenericRecord> longRecords = Lists.newArrayList();
    long[] longValues = new long[] {(long) Integer.MAX_VALUE + 1L, Long.MAX_VALUE};
    for (long val : longValues) {
      GenericRecord rec = GenericRecord.create(table.schema());
      rec.setField("col", val);
      longRecords.add(rec);
    }

    File postPromotionFile = new File(tempDir, "post-promotion.parquet");
    FileAppender<GenericRecord> appender =
        Parquet.write(Files.localOutput(postPromotionFile))
            .schema(table.schema())
            .createWriterFunc(GenericParquetWriter::create)
            .build();
    try {
      appender.addAll(longRecords);
    } finally {
      appender.close();
    }

    DataFile postPromotionDataFile =
        DataFiles.builder(PartitionSpec.unpartitioned())
            .withPath(postPromotionFile.getAbsolutePath())
            .withFileSizeInBytes(postPromotionFile.length())
            .withFormat(FileFormat.PARQUET)
            .withRecordCount(longRecords.size())
            .build();
    table.newAppend().appendFile(postPromotionDataFile).commit();
    table = tables.load(tempDir.toURI() + "/int-promotion-large-values");

    // Read with reuseContainers=true and validate all values
    List<Long> allExpectedValues = Lists.newArrayList();
    for (int v : intValues) {
      allExpectedValues.add((long) v);
    }
    for (long v : longValues) {
      allExpectedValues.add(v);
    }

    List<Long> actualValues = Lists.newArrayList();
    try (VectorizedTableScanIterable vectorizedReader =
        new VectorizedTableScanIterable(table.newScan(), 1024, true)) {
      for (ColumnarBatch batch : vectorizedReader) {
        for (int i = 0; i < batch.numRows(); i++) {
          actualValues.add(batch.column(0).getLong(i));
        }
      }
    }

    assertThat(actualValues).containsExactlyInAnyOrderElementsOf(allExpectedValues);
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  public void testDictionaryEncodedGetArrowVectorDoesNotLeakMemory(boolean reuseContainers)
      throws Exception {
    Schema schema =
        new Schema(
            Types.NestedField.required(1, "dict_str", Types.StringType.get()),
            Types.NestedField.required(2, "plain_int", Types.IntegerType.get()));
    File parquetFile = writeDictionaryEncodedParquetFile(schema, 40);

    try (RootAllocator allocator = new RootAllocator(Long.MAX_VALUE);
        AutoCloseable closeChildren =
            () ->
                Lists.newArrayList(allocator.getChildAllocators())
                    .forEach(BufferAllocator::close)) {
      int rowsRead = 0;
      try (CloseableIterable<ColumnarBatch> batches =
          newArrowBatchReader(parquetFile, schema, 10, reuseContainers, allocator)) {
        for (ColumnarBatch batch : batches) {
          assertThat(batch.column(0).getFieldVector()).isInstanceOf(IntVector.class);

          VectorSchemaRoot root = batch.createVectorSchemaRootFromVectors();
          assertThat(allocator.getAllocatedMemory()).isPositive();
          VarCharVector strVector = (VarCharVector) root.getVector("dict_str");
          IntVector intVector = (IntVector) root.getVector("plain_int");
          for (int i = 0; i < batch.numRows(); i += 1) {
            assertThat(new String(strVector.get(i), StandardCharsets.UTF_8))
                .isEqualTo("dict-value-" + ((rowsRead + i) % 2));
            assertThat(intVector.get(i)).isEqualTo(rowsRead + i);
          }

          rowsRead += batch.numRows();
        }
      }

      assertThat(rowsRead).isEqualTo(40);
      assertThat(allocator.getAllocatedMemory())
          .as("All direct memory should be released after closing the reader")
          .isZero();
    }
  }

  @Test
  public void testDictionaryEncodedGetArrowVectorCachesDecodedVector() throws Exception {
    Schema schema = new Schema(Types.NestedField.required(1, "dict_str", Types.StringType.get()));
    File parquetFile = writeDictionaryEncodedParquetFile(schema, 20);

    try (RootAllocator allocator = new RootAllocator(Long.MAX_VALUE);
        AutoCloseable closeChildren =
            () ->
                Lists.newArrayList(allocator.getChildAllocators())
                    .forEach(BufferAllocator::close)) {
      try (CloseableIterable<ColumnarBatch> batches =
          newArrowBatchReader(parquetFile, schema, 20, false, allocator)) {
        for (ColumnarBatch batch : batches) {
          ColumnVector column = batch.column(0);
          assertThat(column.getFieldVector()).isInstanceOf(IntVector.class);

          long allocatedBeforeDecode = allocator.getAllocatedMemory();
          FieldVector first = column.getArrowVector();
          long allocatedAfterFirst = allocator.getAllocatedMemory();
          FieldVector second = column.getArrowVector();

          assertThat(first).isInstanceOf(VarCharVector.class);
          assertThat(allocatedAfterFirst).isGreaterThan(allocatedBeforeDecode);
          assertThat(second).isSameAs(first);
          assertThat(allocator.getAllocatedMemory()).isEqualTo(allocatedAfterFirst);

          column.close();
          assertThat(allocator.getAllocatedMemory())
              .as("All direct memory should be released after closing the column vector")
              .isZero();
        }
      }

      assertThat(allocator.getAllocatedMemory()).isZero();
    }
  }

  @Test
  public void testColumnarBatchCloseReleasesDecodedVectors() throws Exception {
    Schema schema =
        new Schema(
            Types.NestedField.required(1, "dict_str", Types.StringType.get()),
            Types.NestedField.required(2, "plain_int", Types.IntegerType.get()));
    File parquetFile = writeDictionaryEncodedParquetFile(schema, 20);

    try (RootAllocator allocator = new RootAllocator(Long.MAX_VALUE);
        AutoCloseable closeChildren =
            () ->
                Lists.newArrayList(allocator.getChildAllocators())
                    .forEach(BufferAllocator::close)) {
      try (CloseableIterable<ColumnarBatch> batches =
          newArrowBatchReader(parquetFile, schema, 20, false, allocator)) {
        for (ColumnarBatch batch : batches) {
          assertThat(batch.column(0).getFieldVector()).isInstanceOf(IntVector.class);
          VectorSchemaRoot root = batch.createVectorSchemaRootFromVectors();
          assertThat(root.getVector("dict_str")).isInstanceOf(VarCharVector.class);
          assertThat(root.getVector("plain_int")).isInstanceOf(IntVector.class);
          assertThat(allocator.getAllocatedMemory()).isPositive();

          batch.close();
          assertThat(allocator.getAllocatedMemory())
              .as("All direct memory should be released after closing the columnar batch")
              .isZero();

          batch.close();
        }
      }

      assertThat(allocator.getAllocatedMemory()).isZero();
    }
  }

  @Test
  public void testColumnVectorDoubleCloseIsSafe() throws Exception {
    Schema schema =
        new Schema(
            Types.NestedField.required(1, "dict_str", Types.StringType.get()),
            Types.NestedField.required(2, "plain_int", Types.IntegerType.get()));
    File parquetFile = writeDictionaryEncodedParquetFile(schema, 20);

    try (RootAllocator allocator = new RootAllocator(Long.MAX_VALUE);
        AutoCloseable closeChildren =
            () ->
                Lists.newArrayList(allocator.getChildAllocators())
                    .forEach(BufferAllocator::close)) {
      try (CloseableIterable<ColumnarBatch> batches =
          newArrowBatchReader(parquetFile, schema, 20, false, allocator)) {
        for (ColumnarBatch batch : batches) {
          ColumnVector dictColumn = batch.column(0);
          ColumnVector plainColumn = batch.column(1);

          assertThat(dictColumn.getArrowVector()).isInstanceOf(VarCharVector.class);
          assertThat(plainColumn.getArrowVector()).isInstanceOf(IntVector.class);
          assertThat(allocator.getAllocatedMemory()).isPositive();

          dictColumn.close();
          dictColumn.close();
          plainColumn.close();
          plainColumn.close();

          assertThat(allocator.getAllocatedMemory()).isZero();
        }
      }

      assertThat(allocator.getAllocatedMemory()).isZero();
    }
  }

  private File writeDictionaryEncodedParquetFile(Schema schema, int numRows) throws IOException {
    File parquetFile = File.createTempFile("dict-leak-test", ".parquet", tempDir);
    assertThat(parquetFile.delete()).isTrue();

    List<GenericRecord> records = Lists.newArrayListWithCapacity(numRows);
    for (int i = 0; i < numRows; i += 1) {
      GenericRecord record = GenericRecord.create(schema);
      record.setField("dict_str", "dict-value-" + (i % 2));
      if (schema.findField("plain_int") != null) {
        record.setField("plain_int", i);
      }

      records.add(record);
    }

    try (FileAppender<GenericRecord> appender =
        Parquet.write(Files.localOutput(parquetFile))
            .schema(schema)
            .createWriterFunc(GenericParquetWriter::create)
            .build()) {
      appender.addAll(records);
    }

    try (ParquetFileReader reader =
        ParquetFileReader.open(
            HadoopInputFile.fromPath(new Path(parquetFile.toURI()), new Configuration()))) {
      assertThat(reader.getFooter().getBlocks())
          .flatExtracting(BlockMetaData::getColumns)
          .filteredOn(col -> col.getPath().toDotString().equals("dict_str"))
          .noneMatch(ParquetUtil::hasNonDictionaryPages);
    }

    return parquetFile;
  }

  private CloseableIterable<ColumnarBatch> newArrowBatchReader(
      File parquetFile,
      Schema schema,
      int batchSize,
      boolean reuseContainers,
      BufferAllocator allocator) {
    Parquet.ReadBuilder readBuilder =
        Parquet.read(Files.localInput(parquetFile))
            .project(schema)
            .recordsPerBatch(batchSize)
            .createBatchedReaderFunc(
                fileSchema ->
                    TypeWithSchemaVisitor.visit(
                        schema.asStruct(),
                        fileSchema,
                        new VectorizedReaderBuilder(
                            schema,
                            fileSchema,
                            true,
                            ImmutableMap.of(),
                            ArrowBatchReader::new,
                            allocator)));
    if (reuseContainers) {
      readBuilder.reuseContainers();
    }

    return readBuilder.build();
  }

  private static Stream<Arguments> rejectedUnsignedIntegerCases() {
    return Stream.of(
        Arguments.of(
            32,
            PrimitiveType.PrimitiveTypeName.INT32,
            new Schema(Types.NestedField.optional(1, "col", Types.IntegerType.get())),
            "Cannot read UINT32 as an int value"),
        Arguments.of(
            64,
            PrimitiveType.PrimitiveTypeName.INT64,
            new Schema(Types.NestedField.optional(1, "col", Types.LongType.get())),
            "Cannot read UINT64 as a long value"));
  }

  private static Stream<Arguments> acceptedUnsignedSmallIntegerCases() {
    return Stream.of(Arguments.of(8, 250), Arguments.of(16, 50000));
  }

  private Table createSingleRowUnsignedIntTable(
      Schema schema, PrimitiveType.PrimitiveTypeName physicalType, int unsignedBitWidth, long value)
      throws IOException {
    tables = new HadoopTables();
    Table table = tables.create(schema, tempDir.toURI() + "/uint" + unsignedBitWidth);

    MessageType parquetSchema =
        new MessageType(
            "test",
            primitive(physicalType, Type.Repetition.OPTIONAL)
                .as(LogicalTypeAnnotation.intType(unsignedBitWidth, false))
                .id(1)
                .named("col"));

    File testFile =
        new File(tempDir, "unsigned-int" + unsignedBitWidth + "-" + System.nanoTime() + ".parquet");
    try (ParquetWriter<Group> writer =
        ExampleParquetWriter.builder(new Path(testFile.toURI())).withType(parquetSchema).build()) {
      SimpleGroupFactory factory = new SimpleGroupFactory(parquetSchema);
      Group group = factory.newGroup();
      if (physicalType == PrimitiveType.PrimitiveTypeName.INT64) {
        group.add("col", value);
      } else {
        group.add("col", (int) value);
      }
      writer.write(group);
    }

    DataFile dataFile =
        DataFiles.builder(PartitionSpec.unpartitioned())
            .withPath(testFile.getAbsolutePath())
            .withFileSizeInBytes(testFile.length())
            .withFormat(FileFormat.PARQUET)
            .withRecordCount(1)
            .build();
    table.newAppend().appendFile(dataFile).commit();
    return table;
  }

  /**
   * Run the following verifications:
   *
   * <ol>
   *   <li>Read the data and verify that the returned ColumnarBatches match expected rows.
   *   <li>Read the data and verify that the returned Arrow VectorSchemaRoots match expected rows.
   * </ol>
   */
  private void readAndCheckQueryResult(
      TableScan scan, int numRowsPerRoot, int expectedTotalRows, List<String> columns)
      throws IOException {
    // Read the data and verify that the returned ColumnarBatches match expected rows.
    readAndCheckColumnarBatch(scan, numRowsPerRoot, columns);
    // Read the data and verify that the returned Arrow VectorSchemaRoots match expected rows.
    readAndCheckArrowResult(scan, numRowsPerRoot, expectedTotalRows, columns);
  }

  private void readAndCheckColumnarBatch(TableScan scan, int numRowsPerRoot, List<String> columns)
      throws IOException {
    int rowIndex = 0;
    try (VectorizedTableScanIterable itr =
        new VectorizedTableScanIterable(scan, numRowsPerRoot, false)) {
      for (ColumnarBatch batch : itr) {
        List<GenericRecord> expectedRows = rowsWritten.subList(rowIndex, rowIndex + numRowsPerRoot);
        checkColumnarBatch(numRowsPerRoot, expectedRows, batch, columns);
        rowIndex += numRowsPerRoot;
      }
    }
  }

  private void readAndCheckArrowResult(
      TableScan scan, int numRowsPerRoot, int expectedTotalRows, List<String> columns)
      throws IOException {
    Set<String> columnSet = ImmutableSet.copyOf(columns);
    int rowIndex = 0;
    int totalRows = 0;
    try (VectorizedTableScanIterable itr =
        new VectorizedTableScanIterable(scan, numRowsPerRoot, false)) {
      for (ColumnarBatch batch : itr) {
        List<GenericRecord> expectedRows = rowsWritten.subList(rowIndex, rowIndex + numRowsPerRoot);
        VectorSchemaRoot root = batch.createVectorSchemaRootFromVectors();
        assertThat(root.getSchema()).isEqualTo(createExpectedArrowSchema(columnSet));
        checkAllVectorTypes(root, columnSet);
        checkAllVectorValues(numRowsPerRoot, expectedRows, root, columnSet);
        rowIndex += numRowsPerRoot;
        totalRows += root.getRowCount();
      }
    }
    assertThat(totalRows).isEqualTo(expectedTotalRows);
  }

  private void readAndCheckHasNextIsIdempotent(
      TableScan scan,
      int numRowsPerRoot,
      int expectedTotalRows,
      int numExtraCallsToHasNext,
      List<String> columns)
      throws IOException {
    Set<String> columnSet = ImmutableSet.copyOf(columns);
    int rowIndex = 0;
    int totalRows = 0;
    try (VectorizedTableScanIterable itr =
        new VectorizedTableScanIterable(scan, numRowsPerRoot, false)) {
      CloseableIterator<ColumnarBatch> iterator = itr.iterator();
      while (iterator.hasNext()) {
        // Call hasNext() a few extra times.
        // This should not affect the total number of rows read.
        for (int i = 0; i < numExtraCallsToHasNext; i++) {
          assertThat(iterator).hasNext();
        }

        ColumnarBatch batch = iterator.next();
        VectorSchemaRoot root = batch.createVectorSchemaRootFromVectors();
        assertThat(root.getSchema()).isEqualTo(createExpectedArrowSchema(columnSet));
        checkAllVectorTypes(root, columnSet);
        List<GenericRecord> expectedRows = rowsWritten.subList(rowIndex, rowIndex + numRowsPerRoot);
        checkAllVectorValues(numRowsPerRoot, expectedRows, root, columnSet);
        rowIndex += numRowsPerRoot;
        totalRows += root.getRowCount();
      }
    }
    assertThat(totalRows).isEqualTo(expectedTotalRows);
  }

  @SuppressWarnings("MethodLength")
  private void checkColumnarBatch(
      int expectedNumRows,
      List<GenericRecord> expectedRows,
      ColumnarBatch batch,
      List<String> columns) {

    Map<String, Integer> columnNameToIndex = Maps.newHashMap();
    for (int i = 0; i < columns.size(); i++) {
      columnNameToIndex.put(columns.get(i), i);
    }
    Set<String> columnSet = columnNameToIndex.keySet();

    assertThat(batch.numRows()).isEqualTo(expectedNumRows);
    assertThat(batch.numCols()).isEqualTo(columns.size());

    checkColumnarArrayValues(
        expectedNumRows,
        expectedRows,
        batch,
        columnNameToIndex.get("timestamp"),
        columnSet,
        "timestamp",
        (records, i) -> records.get(i).getField("timestamp"),
        (array, i) -> timestampFromMicros(array.getLong(i)));

    checkColumnarArrayValues(
        expectedNumRows,
        expectedRows,
        batch,
        columnNameToIndex.get("timestamp_nullable"),
        columnSet,
        "timestamp_nullable",
        (records, i) -> records.get(i).getField("timestamp_nullable"),
        (array, i) -> timestampFromMicros(array.getLong(i)));
    checkColumnarArrayValues(
        expectedNumRows,
        expectedRows,
        batch,
        columnNameToIndex.get("boolean"),
        columnSet,
        "boolean",
        (records, i) -> records.get(i).getField("boolean"),
        ColumnVector::getBoolean);
    checkColumnarArrayValues(
        expectedNumRows,
        expectedRows,
        batch,
        columnNameToIndex.get("boolean_nullable"),
        columnSet,
        "boolean_nullable",
        (records, i) -> records.get(i).getField("boolean_nullable"),
        ColumnVector::getBoolean);
    checkColumnarArrayValues(
        expectedNumRows,
        expectedRows,
        batch,
        columnNameToIndex.get("int"),
        columnSet,
        "int",
        (records, i) -> records.get(i).getField("int"),
        ColumnVector::getInt);
    checkColumnarArrayValues(
        expectedNumRows,
        expectedRows,
        batch,
        columnNameToIndex.get("int_nullable"),
        columnSet,
        "int_nullable",
        (records, i) -> records.get(i).getField("int_nullable"),
        ColumnVector::getInt);
    checkColumnarArrayValues(
        expectedNumRows,
        expectedRows,
        batch,
        columnNameToIndex.get("long"),
        columnSet,
        "long",
        (records, i) -> records.get(i).getField("long"),
        ColumnVector::getLong);
    checkColumnarArrayValues(
        expectedNumRows,
        expectedRows,
        batch,
        columnNameToIndex.get("long_nullable"),
        columnSet,
        "long_nullable",
        (records, i) -> records.get(i).getField("long_nullable"),
        ColumnVector::getLong);
    checkColumnarArrayValues(
        expectedNumRows,
        expectedRows,
        batch,
        columnNameToIndex.get("float"),
        columnSet,
        "float",
        (records, i) -> Float.floatToIntBits((float) records.get(i).getField("float")),
        (array, i) -> Float.floatToIntBits(array.getFloat(i)));
    checkColumnarArrayValues(
        expectedNumRows,
        expectedRows,
        batch,
        columnNameToIndex.get("float_nullable"),
        columnSet,
        "float_nullable",
        (records, i) -> Float.floatToIntBits((float) records.get(i).getField("float_nullable")),
        (array, i) -> Float.floatToIntBits(array.getFloat(i)));
    checkColumnarArrayValues(
        expectedNumRows,
        expectedRows,
        batch,
        columnNameToIndex.get("double"),
        columnSet,
        "double",
        (records, i) -> Double.doubleToLongBits((double) records.get(i).getField("double")),
        (array, i) -> Double.doubleToLongBits(array.getDouble(i)));
    checkColumnarArrayValues(
        expectedNumRows,
        expectedRows,
        batch,
        columnNameToIndex.get("double_nullable"),
        columnSet,
        "double_nullable",
        (records, i) ->
            Double.doubleToLongBits((double) records.get(i).getField("double_nullable")),
        (array, i) -> Double.doubleToLongBits(array.getDouble(i)));
    checkColumnarArrayValues(
        expectedNumRows,
        expectedRows,
        batch,
        columnNameToIndex.get("timestamp_tz"),
        columnSet,
        "timestamp_tz",
        (records, i) -> timestampToMicros((OffsetDateTime) records.get(i).getField("timestamp_tz")),
        ColumnVector::getLong);
    checkColumnarArrayValues(
        expectedNumRows,
        expectedRows,
        batch,
        columnNameToIndex.get("timestamp_tz_nullable"),
        columnSet,
        "timestamp_tz_nullable",
        (records, i) ->
            timestampToMicros((OffsetDateTime) records.get(i).getField("timestamp_tz_nullable")),
        ColumnVector::getLong);
    checkColumnarArrayValues(
        expectedNumRows,
        expectedRows,
        batch,
        columnNameToIndex.get("string"),
        columnSet,
        "string",
        (records, i) -> records.get(i).getField("string"),
        ColumnVector::getString);
    checkColumnarArrayValues(
        expectedNumRows,
        expectedRows,
        batch,
        columnNameToIndex.get("string_nullable"),
        columnSet,
        "string_nullable",
        (records, i) -> records.get(i).getField("string_nullable"),
        ColumnVector::getString);
    checkColumnarArrayValues(
        expectedNumRows,
        expectedRows,
        batch,
        columnNameToIndex.get("bytes"),
        columnSet,
        "bytes",
        (records, i) -> records.get(i).getField("bytes"),
        (array, i) -> ByteBuffer.wrap(array.getBinary(i)));
    checkColumnarArrayValues(
        expectedNumRows,
        expectedRows,
        batch,
        columnNameToIndex.get("bytes_nullable"),
        columnSet,
        "bytes_nullable",
        (records, i) -> records.get(i).getField("bytes_nullable"),
        (array, i) -> ByteBuffer.wrap(array.getBinary(i)));
    checkColumnarArrayValues(
        expectedNumRows,
        expectedRows,
        batch,
        columnNameToIndex.get("date"),
        columnSet,
        "date",
        (records, i) -> records.get(i).getField("date"),
        (array, i) -> dateFromDay(array.getInt(i)));
    checkColumnarArrayValues(
        expectedNumRows,
        expectedRows,
        batch,
        columnNameToIndex.get("date_nullable"),
        columnSet,
        "date_nullable",
        (records, i) -> records.get(i).getField("date_nullable"),
        (array, i) -> dateFromDay(array.getInt(i)));
    checkColumnarArrayValues(
        expectedNumRows,
        expectedRows,
        batch,
        columnNameToIndex.get("int_promotion"),
        columnSet,
        "int_promotion",
        (records, i) -> records.get(i).getField("int_promotion"),
        ColumnVector::getInt);

    checkColumnarArrayValues(
        expectedNumRows,
        expectedRows,
        batch,
        columnNameToIndex.get("uuid"),
        columnSet,
        "uuid",
        (records, i) -> records.get(i).getField("uuid"),
        (array, i) -> UUIDUtil.convert(array.getBinary(i)));

    checkColumnarArrayValues(
        expectedNumRows,
        expectedRows,
        batch,
        columnNameToIndex.get("uuid_nullable"),
        columnSet,
        "uuid_nullable",
        (records, i) -> records.get(i).getField("uuid_nullable"),
        (array, i) -> UUIDUtil.convert(array.getBinary(i)));

    checkColumnarArrayValues(
        expectedNumRows,
        expectedRows,
        batch,
        columnNameToIndex.get("time"),
        columnSet,
        "time",
        (records, i) -> records.get(i).getField("time"),
        (array, i) -> LocalTime.ofNanoOfDay(array.getLong(i) * 1000));
    checkColumnarArrayValues(
        expectedNumRows,
        expectedRows,
        batch,
        columnNameToIndex.get("time_nullable"),
        columnSet,
        "time_nullable",
        (records, i) -> records.get(i).getField("time_nullable"),
        (array, i) -> LocalTime.ofNanoOfDay(array.getLong(i) * 1000));

    checkColumnarArrayValues(
        expectedNumRows,
        expectedRows,
        batch,
        columnNameToIndex.get("decimal"),
        columnSet,
        "decimal",
        (records, i) -> records.get(i).getField("decimal"),
        (array, i) -> array.getDecimal(i, 9, 2));

    checkColumnarArrayValues(
        expectedNumRows,
        expectedRows,
        batch,
        columnNameToIndex.get("decimal_nullable"),
        columnSet,
        "decimal_nullable",
        (records, i) -> records.get(i).getField("decimal_nullable"),
        (array, i) -> array.getDecimal(i, 9, 2));

    checkColumnarArrayValues(
        expectedNumRows,
        expectedRows,
        batch,
        columnNameToIndex.get("fixed"),
        columnSet,
        "fixed",
        (records, i) -> records.get(i).getField("fixed"),
        (array, i) -> array.getBinary(i));

    checkColumnarArrayValues(
        expectedNumRows,
        expectedRows,
        batch,
        columnNameToIndex.get("fixed_nullable"),
        columnSet,
        "fixed_nullable",
        (records, i) -> records.get(i).getField("fixed_nullable"),
        (array, i) -> array.getBinary(i));

    checkColumnarArrayValues(
        expectedNumRows,
        expectedRows,
        batch,
        columnNameToIndex.get("timestamp_nano"),
        columnSet,
        "timestamp_nano",
        (records, i) -> records.get(i).getField("timestamp_nano"),
        (array, i) -> timestampFromNanos(array.getLong(i)));
    checkColumnarArrayValues(
        expectedNumRows,
        expectedRows,
        batch,
        columnNameToIndex.get("timestamp_nano_nullable"),
        columnSet,
        "timestamp_nano_nullable",
        (records, i) -> records.get(i).getField("timestamp_nano_nullable"),
        (array, i) -> timestampFromNanos(array.getLong(i)));
    checkColumnarArrayValues(
        expectedNumRows,
        expectedRows,
        batch,
        columnNameToIndex.get("timestamp_nano_tz"),
        columnSet,
        "timestamp_nano_tz",
        (records, i) ->
            timestampToNanos((OffsetDateTime) records.get(i).getField("timestamp_nano_tz")),
        ColumnVector::getLong);
    checkColumnarArrayValues(
        expectedNumRows,
        expectedRows,
        batch,
        columnNameToIndex.get("timestamp_nano_tz_nullable"),
        columnSet,
        "timestamp_nano_tz_nullable",
        (records, i) ->
            timestampToNanos(
                (OffsetDateTime) records.get(i).getField("timestamp_nano_tz_nullable")),
        ColumnVector::getLong);
  }

  private static void checkColumnarArrayValues(
      int expectedNumRows,
      List<GenericRecord> expectedRows,
      ColumnarBatch columnBatch,
      Integer columnIndex,
      Set<String> columnSet,
      String columnName,
      BiFunction<List<GenericRecord>, Integer, Object> expectedValueExtractor,
      BiFunction<ColumnVector, Integer, Object> vectorValueExtractor) {
    if (columnSet.contains(columnName)) {
      ColumnVector columnVector = columnBatch.column(columnIndex);
      for (int i = 0; i < expectedNumRows; i++) {
        Object expectedValue = expectedValueExtractor.apply(expectedRows, i);
        Object actualValue = vectorValueExtractor.apply(columnVector, i);
        // we need to use assertThat() here because it does a java.util.Objects.deepEquals() and
        // that
        // is relevant for byte[]
        assertThat(actualValue).as("Row#" + i + " mismatches").isEqualTo(expectedValue);
      }
    }
  }

  private void writeTableWithConstantRecords() throws Exception {
    writeTable(true);
  }

  private void writeTableWithIncrementalRecords() throws Exception {
    writeTable(false);
  }

  private void writeTable(boolean constantRecords) throws Exception {
    rowsWritten = Lists.newArrayList();
    tables = new HadoopTables();
    tableLocation = tempDir.toURI().toString();

    Schema schema =
        new Schema(
            Types.NestedField.required(1, "timestamp", Types.TimestampType.withoutZone()),
            Types.NestedField.optional(2, "timestamp_nullable", Types.TimestampType.withoutZone()),
            Types.NestedField.required(3, "boolean", Types.BooleanType.get()),
            Types.NestedField.optional(4, "boolean_nullable", Types.BooleanType.get()),
            Types.NestedField.required(5, "int", Types.IntegerType.get()),
            Types.NestedField.optional(6, "int_nullable", Types.IntegerType.get()),
            Types.NestedField.required(7, "long", Types.LongType.get()),
            Types.NestedField.optional(8, "long_nullable", Types.LongType.get()),
            Types.NestedField.required(9, "float", Types.FloatType.get()),
            Types.NestedField.optional(10, "float_nullable", Types.FloatType.get()),
            Types.NestedField.required(11, "double", Types.DoubleType.get()),
            Types.NestedField.optional(12, "double_nullable", Types.DoubleType.get()),
            Types.NestedField.required(13, "timestamp_tz", Types.TimestampType.withZone()),
            Types.NestedField.optional(14, "timestamp_tz_nullable", Types.TimestampType.withZone()),
            Types.NestedField.required(15, "string", Types.StringType.get()),
            Types.NestedField.optional(16, "string_nullable", Types.StringType.get()),
            Types.NestedField.required(17, "bytes", Types.BinaryType.get()),
            Types.NestedField.optional(18, "bytes_nullable", Types.BinaryType.get()),
            Types.NestedField.required(19, "date", Types.DateType.get()),
            Types.NestedField.optional(20, "date_nullable", Types.DateType.get()),
            Types.NestedField.required(21, "int_promotion", Types.IntegerType.get()),
            Types.NestedField.required(22, "time", Types.TimeType.get()),
            Types.NestedField.optional(23, "time_nullable", Types.TimeType.get()),
            Types.NestedField.required(24, "uuid", Types.UUIDType.get()),
            Types.NestedField.optional(25, "uuid_nullable", Types.UUIDType.get()),
            Types.NestedField.required(26, "decimal", Types.DecimalType.of(9, 2)),
            Types.NestedField.optional(27, "decimal_nullable", Types.DecimalType.of(9, 2)),
            Types.NestedField.required(28, "fixed", Types.FixedType.ofLength(7)),
            Types.NestedField.optional(29, "fixed_nullable", Types.FixedType.ofLength(7)),
            Types.NestedField.required(30, "timestamp_nano", Types.TimestampNanoType.withoutZone()),
            Types.NestedField.optional(
                31, "timestamp_nano_nullable", Types.TimestampNanoType.withoutZone()),
            Types.NestedField.required(32, "timestamp_nano_tz", Types.TimestampNanoType.withZone()),
            Types.NestedField.optional(
                33, "timestamp_nano_tz_nullable", Types.TimestampNanoType.withZone()));

    PartitionSpec spec = PartitionSpec.builderFor(schema).month("timestamp").build();

    Table table =
        tables.create(
            schema, spec, ImmutableMap.of(TableProperties.FORMAT_VERSION, "3"), tableLocation);

    OverwriteFiles overwrite = table.newOverwrite();
    for (int i = 1; i <= 12; i++) {
      final List<GenericRecord> records;
      if (constantRecords) {
        records =
            createConstantRecordsForDate(table.schema(), LocalDateTime.of(2020, i, 1, 0, 0, 0));
      } else {
        records =
            createIncrementalRecordsForDate(table.schema(), LocalDateTime.of(2020, i, 1, 0, 0, 0));
      }
      overwrite.addFile(writeParquetFile(table, records));
    }
    overwrite.commit();
  }

  private static org.apache.arrow.vector.types.pojo.Schema createExpectedArrowSchema(
      Set<String> columnSet) {
    List<Field> allFields =
        ImmutableList.of(
            new Field(
                "timestamp", new FieldType(false, MinorType.TIMESTAMPMICRO.getType(), null), null),
            new Field(
                "timestamp_nullable",
                new FieldType(true, MinorType.TIMESTAMPMICRO.getType(), null),
                null),
            new Field("boolean", new FieldType(false, MinorType.BIT.getType(), null), null),
            new Field("boolean_nullable", new FieldType(true, MinorType.BIT.getType(), null), null),
            new Field("int", new FieldType(false, MinorType.INT.getType(), null), null),
            new Field("int_nullable", new FieldType(true, MinorType.INT.getType(), null), null),
            new Field("long", new FieldType(false, MinorType.BIGINT.getType(), null), null),
            new Field("long_nullable", new FieldType(true, MinorType.BIGINT.getType(), null), null),
            new Field("float", new FieldType(false, MinorType.FLOAT4.getType(), null), null),
            new Field(
                "float_nullable", new FieldType(true, MinorType.FLOAT4.getType(), null), null),
            new Field("double", new FieldType(false, MinorType.FLOAT8.getType(), null), null),
            new Field(
                "double_nullable", new FieldType(true, MinorType.FLOAT8.getType(), null), null),
            new Field(
                "timestamp_tz",
                new FieldType(
                    false,
                    new ArrowType.Timestamp(
                        org.apache.arrow.vector.types.TimeUnit.MICROSECOND, "UTC"),
                    null),
                null),
            new Field(
                "timestamp_tz_nullable",
                new FieldType(
                    true,
                    new ArrowType.Timestamp(
                        org.apache.arrow.vector.types.TimeUnit.MICROSECOND, "UTC"),
                    null),
                null),
            new Field("string", new FieldType(false, MinorType.VARCHAR.getType(), null), null),
            new Field(
                "string_nullable", new FieldType(true, MinorType.VARCHAR.getType(), null), null),
            new Field("bytes", new FieldType(false, MinorType.VARBINARY.getType(), null), null),
            new Field(
                "bytes_nullable", new FieldType(true, MinorType.VARBINARY.getType(), null), null),
            new Field("date", new FieldType(false, MinorType.DATEDAY.getType(), null), null),
            new Field(
                "date_nullable", new FieldType(true, MinorType.DATEDAY.getType(), null), null),
            new Field("int_promotion", new FieldType(false, MinorType.INT.getType(), null), null),
            new Field("time", new FieldType(false, MinorType.TIMEMICRO.getType(), null), null),
            new Field(
                "time_nullable", new FieldType(true, MinorType.TIMEMICRO.getType(), null), null),
            new Field("uuid", new FieldType(false, new ArrowType.FixedSizeBinary(16), null), null),
            new Field(
                "uuid_nullable",
                new FieldType(true, new ArrowType.FixedSizeBinary(16), null),
                null),
            new Field(
                "decimal", new FieldType(false, new ArrowType.Decimal(9, 2, 128), null), null),
            new Field(
                "decimal_nullable",
                new FieldType(true, new ArrowType.Decimal(9, 2, 128), null),
                null),
            new Field("fixed", new FieldType(false, new ArrowType.FixedSizeBinary(7), null), null),
            new Field(
                "fixed_nullable",
                new FieldType(true, new ArrowType.FixedSizeBinary(7), null),
                null),
            new Field(
                "timestamp_nano",
                new FieldType(false, MinorType.TIMESTAMPNANO.getType(), null),
                null),
            new Field(
                "timestamp_nano_nullable",
                new FieldType(true, MinorType.TIMESTAMPNANO.getType(), null),
                null),
            new Field(
                "timestamp_nano_tz",
                new FieldType(
                    false,
                    new ArrowType.Timestamp(
                        org.apache.arrow.vector.types.TimeUnit.NANOSECOND, "UTC"),
                    null),
                null),
            new Field(
                "timestamp_nano_tz_nullable",
                new FieldType(
                    true,
                    new ArrowType.Timestamp(
                        org.apache.arrow.vector.types.TimeUnit.NANOSECOND, "UTC"),
                    null),
                null));
    List<Field> filteredFields =
        allFields.stream()
            .filter(f -> columnSet.contains(f.getName()))
            .collect(Collectors.toList());
    return new org.apache.arrow.vector.types.pojo.Schema(filteredFields);
  }

  private List<GenericRecord> createIncrementalRecordsForDate(
      Schema schema, LocalDateTime datetime) {
    List<GenericRecord> records = Lists.newArrayList();
    for (int i = 0; i < NUM_ROWS_PER_MONTH; i++) {
      GenericRecord rec = GenericRecord.create(schema);
      rec.setField("timestamp", datetime.plus(i, ChronoUnit.DAYS));
      rec.setField("timestamp_nullable", datetime.plus(i, ChronoUnit.DAYS));
      rec.setField("boolean", i % 2 == 0);
      rec.setField("boolean_nullable", i % 2 == 0);
      rec.setField("int", i);
      rec.setField("int_nullable", i);
      rec.setField("long", (long) i * 2);
      rec.setField("long_nullable", (long) i * 2);
      rec.setField("float", (float) i * 3);
      rec.setField("float_nullable", (float) i * 3);
      rec.setField("double", (double) i * 4);
      rec.setField("double_nullable", (double) i * 4);
      rec.setField("timestamp_tz", datetime.plus(i, ChronoUnit.MINUTES).atOffset(ZoneOffset.UTC));
      rec.setField(
          "timestamp_tz_nullable", datetime.plus(i, ChronoUnit.MINUTES).atOffset(ZoneOffset.UTC));
      rec.setField("string", "String-" + i);
      rec.setField("string_nullable", "String-" + i);
      rec.setField("bytes", ByteBuffer.wrap(("Bytes-" + i).getBytes(StandardCharsets.UTF_8)));
      rec.setField(
          "bytes_nullable", ByteBuffer.wrap(("Bytes-" + i).getBytes(StandardCharsets.UTF_8)));
      rec.setField("date", LocalDate.of(2020, 1, 1).plus(i, ChronoUnit.DAYS));
      rec.setField("date_nullable", LocalDate.of(2020, 1, 1).plus(i, ChronoUnit.DAYS));
      rec.setField("int_promotion", i);
      rec.setField("time", LocalTime.of(11, i));
      rec.setField("time_nullable", LocalTime.of(11, i));
      UUID uuid = UUID.randomUUID();
      rec.setField("uuid", uuid);
      rec.setField("uuid_nullable", uuid);
      rec.setField("decimal", new BigDecimal("14.0" + i % 10));
      rec.setField("decimal_nullable", new BigDecimal("14.0" + i % 10));
      rec.setField("fixed", ("abcdef" + i % 7).getBytes(StandardCharsets.UTF_8));
      rec.setField("fixed_nullable", ("abcdef" + i % 7).getBytes(StandardCharsets.UTF_8));
      rec.setField("timestamp_nano", datetime.plus(i, ChronoUnit.DAYS).plusNanos(i));
      rec.setField("timestamp_nano_nullable", datetime.plus(i, ChronoUnit.DAYS).plusNanos(i));
      rec.setField(
          "timestamp_nano_tz",
          datetime.plus(i, ChronoUnit.MINUTES).plusNanos(i).atOffset(ZoneOffset.UTC));
      rec.setField(
          "timestamp_nano_tz_nullable",
          datetime.plus(i, ChronoUnit.MINUTES).plusNanos(i).atOffset(ZoneOffset.UTC));
      records.add(rec);
    }
    return records;
  }

  private List<GenericRecord> createConstantRecordsForDate(Schema schema, LocalDateTime datetime) {
    List<GenericRecord> records = Lists.newArrayList();
    for (int i = 0; i < NUM_ROWS_PER_MONTH; i++) {
      GenericRecord rec = GenericRecord.create(schema);
      rec.setField("timestamp", datetime);
      rec.setField("timestamp_nullable", datetime);
      rec.setField("boolean", true);
      rec.setField("boolean_nullable", true);
      rec.setField("int", 1);
      rec.setField("int_nullable", 1);
      rec.setField("long", 2L);
      rec.setField("long_nullable", 2L);
      rec.setField("float", 3.0f);
      rec.setField("float_nullable", 3.0f);
      rec.setField("double", 4.0);
      rec.setField("double_nullable", 4.0);
      rec.setField("timestamp_tz", datetime.atOffset(ZoneOffset.UTC));
      rec.setField("timestamp_tz_nullable", datetime.atOffset(ZoneOffset.UTC));
      rec.setField("string", "String");
      rec.setField("string_nullable", "String");
      rec.setField("bytes", ByteBuffer.wrap("Bytes".getBytes(StandardCharsets.UTF_8)));
      rec.setField("bytes_nullable", ByteBuffer.wrap("Bytes".getBytes(StandardCharsets.UTF_8)));
      rec.setField("date", LocalDate.of(2020, 1, 1));
      rec.setField("date_nullable", LocalDate.of(2020, 1, 1));
      rec.setField("int_promotion", 1);
      rec.setField("time", LocalTime.of(11, 30));
      rec.setField("time_nullable", LocalTime.of(11, 30));
      UUID uuid = UUID.fromString("abcd91cf-08d0-4223-b145-f64030b3077f");
      rec.setField("uuid", uuid);
      rec.setField("uuid_nullable", uuid);
      rec.setField("decimal", new BigDecimal("14.20"));
      rec.setField("decimal_nullable", new BigDecimal("14.20"));
      rec.setField("fixed", "abcdefg".getBytes(StandardCharsets.UTF_8));
      rec.setField("fixed_nullable", "abcdefg".getBytes(StandardCharsets.UTF_8));
      rec.setField("timestamp_nano", datetime);
      rec.setField("timestamp_nano_nullable", datetime);
      rec.setField("timestamp_nano_tz", datetime.atOffset(ZoneOffset.UTC));
      rec.setField("timestamp_nano_tz_nullable", datetime.atOffset(ZoneOffset.UTC));
      records.add(rec);
    }
    return records;
  }

  private DataFile writeParquetFile(Table table, List<GenericRecord> records) throws IOException {
    rowsWritten.addAll(records);
    File parquetFile = File.createTempFile("junit", null, tempDir);
    assertThat(parquetFile.delete()).isTrue();
    FileAppender<GenericRecord> appender =
        Parquet.write(Files.localOutput(parquetFile))
            .schema(table.schema())
            .createWriterFunc(GenericParquetWriter::create)
            .build();
    try {
      appender.addAll(records);
    } finally {
      appender.close();
    }

    PartitionKey partitionKey = new PartitionKey(table.spec(), table.schema());
    partitionKey.partition(new LocalDateTimeToLongMicros(records.get(0)));

    return DataFiles.builder(table.spec())
        .withPartition(partitionKey)
        .withInputFile(localInput(parquetFile))
        .withMetrics(appender.metrics())
        .withFormat(FileFormat.PARQUET)
        .build();
  }

  private static long timestampToMicros(LocalDateTime value) {
    Instant instant = value.toInstant(ZoneOffset.UTC);
    return ChronoUnit.MICROS.between(Instant.EPOCH, instant);
  }

  private static long timestampToMicros(OffsetDateTime value) {
    Instant instant = value.toInstant();
    return ChronoUnit.MICROS.between(Instant.EPOCH, instant);
  }

  private static long timestampToNanos(OffsetDateTime value) {
    Instant instant = value.toInstant();
    return ChronoUnit.NANOS.between(Instant.EPOCH, instant);
  }

  private static LocalDateTime timestampFromMicros(long micros) {
    return LocalDateTime.ofEpochSecond(
        TimeUnit.MICROSECONDS.toSeconds(micros),
        (int) TimeUnit.MICROSECONDS.toNanos(micros % 1000),
        ZoneOffset.UTC);
  }

  private static LocalDateTime timestampFromNanos(long nanos) {
    return LocalDateTime.ofEpochSecond(
        TimeUnit.NANOSECONDS.toSeconds(nanos),
        (int) TimeUnit.NANOSECONDS.toNanos(nanos % 1000),
        ZoneOffset.UTC);
  }

  private static LocalDate dateFromDay(int day) {
    return LocalDate.ofEpochDay(day);
  }

  private void checkAllVectorTypes(VectorSchemaRoot root, Set<String> columnSet) {
    assertEqualsForField(root, columnSet, "timestamp", TimeStampMicroVector.class);
    assertEqualsForField(root, columnSet, "timestamp_nullable", TimeStampMicroVector.class);
    assertEqualsForField(root, columnSet, "boolean", BitVector.class);
    assertEqualsForField(root, columnSet, "boolean_nullable", BitVector.class);
    assertEqualsForField(root, columnSet, "int", IntVector.class);
    assertEqualsForField(root, columnSet, "int_nullable", IntVector.class);
    assertEqualsForField(root, columnSet, "long", BigIntVector.class);
    assertEqualsForField(root, columnSet, "long_nullable", BigIntVector.class);
    assertEqualsForField(root, columnSet, "float", Float4Vector.class);
    assertEqualsForField(root, columnSet, "float_nullable", Float4Vector.class);
    assertEqualsForField(root, columnSet, "double", Float8Vector.class);
    assertEqualsForField(root, columnSet, "double_nullable", Float8Vector.class);
    assertEqualsForField(root, columnSet, "timestamp_tz", TimeStampMicroTZVector.class);
    assertEqualsForField(root, columnSet, "timestamp_tz_nullable", TimeStampMicroTZVector.class);
    assertEqualsForField(root, columnSet, "string", VarCharVector.class);
    assertEqualsForField(root, columnSet, "string_nullable", VarCharVector.class);
    assertEqualsForField(root, columnSet, "bytes", VarBinaryVector.class);
    assertEqualsForField(root, columnSet, "bytes_nullable", VarBinaryVector.class);
    assertEqualsForField(root, columnSet, "date", DateDayVector.class);
    assertEqualsForField(root, columnSet, "date_nullable", DateDayVector.class);
    assertEqualsForField(root, columnSet, "time", TimeMicroVector.class);
    assertEqualsForField(root, columnSet, "time_nullable", TimeMicroVector.class);
    assertEqualsForField(root, columnSet, "uuid", FixedSizeBinaryVector.class);
    assertEqualsForField(root, columnSet, "uuid_nullable", FixedSizeBinaryVector.class);
    assertEqualsForField(root, columnSet, "int_promotion", IntVector.class);
    assertEqualsForField(root, columnSet, "decimal", DecimalVector.class);
    assertEqualsForField(root, columnSet, "decimal_nullable", DecimalVector.class);
    assertEqualsForField(root, columnSet, "fixed", FixedSizeBinaryVector.class);
    assertEqualsForField(root, columnSet, "fixed_nullable", FixedSizeBinaryVector.class);
    assertEqualsForField(root, columnSet, "timestamp_nano", TimeStampNanoVector.class);
    assertEqualsForField(root, columnSet, "timestamp_nano_nullable", TimeStampNanoVector.class);
    assertEqualsForField(root, columnSet, "timestamp_nano_tz", TimeStampNanoTZVector.class);
    assertEqualsForField(
        root, columnSet, "timestamp_nano_tz_nullable", TimeStampNanoTZVector.class);
  }

  private void assertEqualsForField(
      VectorSchemaRoot root, Set<String> columnSet, String columnName, Class<?> expected) {
    if (columnSet.contains(columnName)) {
      assertThat(root.getVector(columnName).getClass()).isEqualTo(expected);
    }
  }

  @SuppressWarnings("MethodLength")
  private void checkAllVectorValues(
      int expectedNumRows,
      List<GenericRecord> expectedRows,
      VectorSchemaRoot root,
      Set<String> columnSet) {
    assertThat(root.getRowCount()).isEqualTo(expectedNumRows);

    checkVectorValues(
        expectedNumRows,
        expectedRows,
        root,
        columnSet,
        "timestamp",
        (records, i) -> records.get(i).getField("timestamp"),
        (vector, i) -> timestampFromMicros(((TimeStampMicroVector) vector).get(i)));
    checkVectorValues(
        expectedNumRows,
        expectedRows,
        root,
        columnSet,
        "timestamp_nullable",
        (records, i) -> records.get(i).getField("timestamp_nullable"),
        (vector, i) -> timestampFromMicros(((TimeStampMicroVector) vector).get(i)));
    checkVectorValues(
        expectedNumRows,
        expectedRows,
        root,
        columnSet,
        "boolean",
        (records, i) -> records.get(i).getField("boolean"),
        (vector, i) -> ((BitVector) vector).get(i) == 1);
    checkVectorValues(
        expectedNumRows,
        expectedRows,
        root,
        columnSet,
        "boolean_nullable",
        (records, i) -> records.get(i).getField("boolean_nullable"),
        (vector, i) -> ((BitVector) vector).get(i) == 1);
    checkVectorValues(
        expectedNumRows,
        expectedRows,
        root,
        columnSet,
        "int",
        (records, i) -> records.get(i).getField("int"),
        (vector, i) -> ((IntVector) vector).get(i));
    checkVectorValues(
        expectedNumRows,
        expectedRows,
        root,
        columnSet,
        "int_nullable",
        (records, i) -> records.get(i).getField("int_nullable"),
        (vector, i) -> ((IntVector) vector).get(i));
    checkVectorValues(
        expectedNumRows,
        expectedRows,
        root,
        columnSet,
        "long",
        (records, i) -> records.get(i).getField("long"),
        (vector, i) -> ((BigIntVector) vector).get(i));
    checkVectorValues(
        expectedNumRows,
        expectedRows,
        root,
        columnSet,
        "long_nullable",
        (records, i) -> records.get(i).getField("long_nullable"),
        (vector, i) -> ((BigIntVector) vector).get(i));
    checkVectorValues(
        expectedNumRows,
        expectedRows,
        root,
        columnSet,
        "float",
        (records, i) -> Float.floatToIntBits((float) records.get(i).getField("float")),
        (vector, i) -> Float.floatToIntBits(((Float4Vector) vector).get(i)));
    checkVectorValues(
        expectedNumRows,
        expectedRows,
        root,
        columnSet,
        "float_nullable",
        (records, i) -> Float.floatToIntBits((float) records.get(i).getField("float_nullable")),
        (vector, i) -> Float.floatToIntBits(((Float4Vector) vector).get(i)));
    checkVectorValues(
        expectedNumRows,
        expectedRows,
        root,
        columnSet,
        "double",
        (records, i) -> Double.doubleToLongBits((double) records.get(i).getField("double")),
        (vector, i) -> Double.doubleToLongBits(((Float8Vector) vector).get(i)));
    checkVectorValues(
        expectedNumRows,
        expectedRows,
        root,
        columnSet,
        "double_nullable",
        (records, i) ->
            Double.doubleToLongBits((double) records.get(i).getField("double_nullable")),
        (vector, i) -> Double.doubleToLongBits(((Float8Vector) vector).get(i)));
    checkVectorValues(
        expectedNumRows,
        expectedRows,
        root,
        columnSet,
        "timestamp_tz",
        (records, i) -> timestampToMicros((OffsetDateTime) records.get(i).getField("timestamp_tz")),
        (vector, i) -> ((TimeStampMicroTZVector) vector).get(i));
    checkVectorValues(
        expectedNumRows,
        expectedRows,
        root,
        columnSet,
        "timestamp_tz_nullable",
        (records, i) ->
            timestampToMicros((OffsetDateTime) records.get(i).getField("timestamp_tz_nullable")),
        (vector, i) -> ((TimeStampMicroTZVector) vector).get(i));
    checkVectorValues(
        expectedNumRows,
        expectedRows,
        root,
        columnSet,
        "string",
        (records, i) -> records.get(i).getField("string"),
        (vector, i) -> new String(((VarCharVector) vector).get(i), StandardCharsets.UTF_8));
    checkVectorValues(
        expectedNumRows,
        expectedRows,
        root,
        columnSet,
        "string_nullable",
        (records, i) -> records.get(i).getField("string_nullable"),
        (vector, i) -> new String(((VarCharVector) vector).get(i), StandardCharsets.UTF_8));
    checkVectorValues(
        expectedNumRows,
        expectedRows,
        root,
        columnSet,
        "bytes",
        (records, i) -> records.get(i).getField("bytes"),
        (vector, i) -> ByteBuffer.wrap(((VarBinaryVector) vector).get(i)));
    checkVectorValues(
        expectedNumRows,
        expectedRows,
        root,
        columnSet,
        "bytes_nullable",
        (records, i) -> records.get(i).getField("bytes_nullable"),
        (vector, i) -> ByteBuffer.wrap(((VarBinaryVector) vector).get(i)));
    checkVectorValues(
        expectedNumRows,
        expectedRows,
        root,
        columnSet,
        "date",
        (records, i) -> records.get(i).getField("date"),
        (vector, i) -> dateFromDay(((DateDayVector) vector).get(i)));
    checkVectorValues(
        expectedNumRows,
        expectedRows,
        root,
        columnSet,
        "date_nullable",
        (records, i) -> records.get(i).getField("date_nullable"),
        (vector, i) -> dateFromDay(((DateDayVector) vector).get(i)));
    checkVectorValues(
        expectedNumRows,
        expectedRows,
        root,
        columnSet,
        "int_promotion",
        (records, i) -> records.get(i).getField("int_promotion"),
        (vector, i) -> ((IntVector) vector).get(i));

    checkVectorValues(
        expectedNumRows,
        expectedRows,
        root,
        columnSet,
        "uuid",
        (records, i) -> records.get(i).getField("uuid"),
        (vector, i) -> UUIDUtil.convert(((FixedSizeBinaryVector) vector).get(i)));

    checkVectorValues(
        expectedNumRows,
        expectedRows,
        root,
        columnSet,
        "uuid_nullable",
        (records, i) -> records.get(i).getField("uuid_nullable"),
        (vector, i) -> UUIDUtil.convert(((FixedSizeBinaryVector) vector).get(i)));

    checkVectorValues(
        expectedNumRows,
        expectedRows,
        root,
        columnSet,
        "time",
        (records, i) -> records.get(i).getField("time"),
        (vector, i) -> LocalTime.ofNanoOfDay(((TimeMicroVector) vector).get(i) * 1000));
    checkVectorValues(
        expectedNumRows,
        expectedRows,
        root,
        columnSet,
        "time_nullable",
        (records, i) -> records.get(i).getField("time_nullable"),
        (vector, i) -> LocalTime.ofNanoOfDay(((TimeMicroVector) vector).get(i) * 1000));

    checkVectorValues(
        expectedNumRows,
        expectedRows,
        root,
        columnSet,
        "decimal",
        (records, i) -> records.get(i).getField("decimal"),
        (vector, i) -> ((DecimalVector) vector).getObject(i));

    checkVectorValues(
        expectedNumRows,
        expectedRows,
        root,
        columnSet,
        "decimal_nullable",
        (records, i) -> records.get(i).getField("decimal_nullable"),
        (vector, i) -> ((DecimalVector) vector).getObject(i));

    checkVectorValues(
        expectedNumRows,
        expectedRows,
        root,
        columnSet,
        "fixed",
        (records, i) -> records.get(i).getField("fixed"),
        (vector, i) -> ((FixedSizeBinaryVector) vector).getObject(i));

    checkVectorValues(
        expectedNumRows,
        expectedRows,
        root,
        columnSet,
        "fixed_nullable",
        (records, i) -> records.get(i).getField("fixed_nullable"),
        (vector, i) -> ((FixedSizeBinaryVector) vector).getObject(i));

    checkVectorValues(
        expectedNumRows,
        expectedRows,
        root,
        columnSet,
        "timestamp_nano",
        (records, i) -> records.get(i).getField("timestamp_nano"),
        (vector, i) -> ((TimeStampNanoVector) vector).getObject(i));
    checkVectorValues(
        expectedNumRows,
        expectedRows,
        root,
        columnSet,
        "timestamp_nano_nullable",
        (records, i) -> records.get(i).getField("timestamp_nano_nullable"),
        (vector, i) -> ((TimeStampNanoVector) vector).getObject(i));
    checkVectorValues(
        expectedNumRows,
        expectedRows,
        root,
        columnSet,
        "timestamp_nano_tz",
        (records, i) ->
            timestampToNanos((OffsetDateTime) records.get(i).getField("timestamp_nano_tz")),
        (vector, i) -> ((TimeStampNanoTZVector) vector).get(i));
    checkVectorValues(
        expectedNumRows,
        expectedRows,
        root,
        columnSet,
        "timestamp_nano_tz_nullable",
        (records, i) ->
            timestampToNanos(
                (OffsetDateTime) records.get(i).getField("timestamp_nano_tz_nullable")),
        (vector, i) -> ((TimeStampNanoTZVector) vector).get(i));
  }

  private static void checkVectorValues(
      int expectedNumRows,
      List<GenericRecord> expectedRows,
      VectorSchemaRoot root,
      Set<String> columnSet,
      String columnName,
      BiFunction<List<GenericRecord>, Integer, Object> expectedValueExtractor,
      BiFunction<FieldVector, Integer, Object> vectorValueExtractor) {
    if (columnSet.contains(columnName)) {
      FieldVector vector = root.getVector(columnName);
      assertThat(vector.getValueCount()).isEqualTo(expectedNumRows);
      for (int i = 0; i < expectedNumRows; i++) {
        Object expectedValue = expectedValueExtractor.apply(expectedRows, i);
        Object actualValue = vectorValueExtractor.apply(vector, i);
        // we need to use assertThat() here because it does a java.util.Objects.deepEquals() and
        // that
        // is relevant for byte[]
        assertThat(actualValue).as("Row#" + i + " mismatches").isEqualTo(expectedValue);
      }
    }
  }

  private static final class LocalDateTimeToLongMicros implements StructLike {

    private final Record row;

    LocalDateTimeToLongMicros(Record row) {
      this.row = row;
    }

    @Override
    public int size() {
      return row.size();
    }

    @Override
    public <T> T get(int pos, Class<T> javaClass) {
      Object value = row.get(pos);
      if (value instanceof LocalDateTime) {
        @SuppressWarnings("unchecked")
        T result = (T) (Long) timestampToMicros((LocalDateTime) value);
        return result;
      } else if (value instanceof OffsetDateTime) {
        @SuppressWarnings("unchecked")
        T result = (T) (Long) timestampToMicros(((OffsetDateTime) value).toLocalDateTime());
        return result;
      } else if (value != null) {
        throw new IllegalArgumentException("Unsupported value type: " + value.getClass());
      } else {
        throw new IllegalArgumentException("Don't know how to handle null value");
      }
    }

    @Override
    public <T> void set(int pos, T value) {
      row.set(pos, value);
    }
  }
}
