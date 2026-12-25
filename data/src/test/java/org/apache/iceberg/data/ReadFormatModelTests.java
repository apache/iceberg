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
package org.apache.iceberg.data;

import static org.apache.iceberg.MetadataColumns.DELETE_FILE_PATH;
import static org.apache.iceberg.MetadataColumns.DELETE_FILE_POS;
import static org.apache.iceberg.TestBase.SCHEMA;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assumptions.assumeThat;

import java.io.File;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.time.OffsetDateTime;
import java.util.Arrays;
import java.util.Collection;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.function.BiConsumer;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.apache.iceberg.ContentFile;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.MetadataColumns;
import org.apache.iceberg.MetricsConfig;
import org.apache.iceberg.MetricsModes;
import org.apache.iceberg.MetricsModes.MetricsMode;
import org.apache.iceberg.PartitionData;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.TestTables;
import org.apache.iceberg.deletes.EqualityDeleteWriter;
import org.apache.iceberg.deletes.PositionDelete;
import org.apache.iceberg.deletes.PositionDeleteWriter;
import org.apache.iceberg.encryption.EncryptedFiles;
import org.apache.iceberg.encryption.EncryptedOutputFile;
import org.apache.iceberg.encryption.EncryptionKeyMetadata;
import org.apache.iceberg.exceptions.NotFoundException;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.expressions.Literal;
import org.apache.iceberg.formats.FileWriterBuilder;
import org.apache.iceberg.formats.FormatModelRegistry;
import org.apache.iceberg.formats.ReadBuilder;
import org.apache.iceberg.geospatial.GeospatialBound;
import org.apache.iceberg.inmemory.InMemoryFileIO;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.DataWriter;
import org.apache.iceberg.io.DeleteSchemaUtil;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.mapping.MappingUtil;
import org.apache.iceberg.mapping.NameMapping;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableList;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.types.Comparators;
import org.apache.iceberg.types.Conversions;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.TypeUtil;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.DateTimeUtil;
import org.apache.iceberg.util.RandomUtil;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.FieldSource;

/**
 * Tests for the read side of the format model API.
 *
 * <p>Engines that support writing should extend {@link BaseFormatModelTests}, which adds the write
 * tests on top of these.
 *
 * @param <T> the engine's record type
 */
public abstract class ReadFormatModelTests<T> {

  @TempDir private File tableDir;

  protected abstract Class<T> engineType();

  protected abstract Object engineSchema(Schema schema);

  protected abstract T convertToEngine(Record record, Schema schema);

  protected abstract void assertEquals(Schema schema, List<T> expected, List<T> actual);

  protected abstract Object convertConstantToEngine(Type type, Object value);

  protected boolean supportsStructDefaults() {
    return true;
  }

  protected boolean supportsBatchReads() {
    return false;
  }

  protected void assertRecordsEqual(
      Schema schema, List<Record> expected, CloseableIterable<T> actual) {
    int rowOffset = 0;

    for (T recordOrBatch : actual) {
      int numRows = countRows(List.of(recordOrBatch));
      assertThat(rowOffset + numRows).isLessThanOrEqualTo(expected.size());
      assertEquals(
          schema,
          convertToEngineRecords(expected.subList(rowOffset, rowOffset + numRows), schema),
          List.of(recordOrBatch));

      rowOffset += numRows;
    }

    assertThat(rowOffset).isEqualTo(expected.size());
  }

  /**
   * Returns the set of type IDs that this engine cannot handle. The base implementation returns an
   * empty collection, engines override to declare which types should be filtered from test schemas
   * or cause tests to be skipped.
   */
  protected Collection<Type.TypeID> unsupportedTypeIds() {
    return Set.of();
  }

  /**
   * Types unsupported by this engine for the given file format. Defaults to the format-independent
   * set.
   */
  protected Collection<Type.TypeID> unsupportedTypeIds(FileFormat fileFormat) {
    return unsupportedTypeIds();
  }

  /** Returns true if the schema contains any of the given types, ignoring the root struct. */
  protected static boolean containsType(Schema schema, Collection<Type.TypeID> typeIds) {
    Types.StructType root = schema.asStruct();
    return TypeUtil.find(schema, type -> type != root && typeIds.contains(type.typeId())) != null;
  }

  private Schema filterUnsupported(FileFormat fileFormat, Schema schema) {
    Collection<Type.TypeID> unsupportedTypeIds = unsupportedTypeIds(fileFormat);
    if (unsupportedTypeIds.isEmpty()) {
      return schema;
    }

    List<Types.NestedField> kept =
        schema.columns().stream()
            .filter(
                col ->
                    TypeUtil.find(col.type(), t -> unsupportedTypeIds.contains(t.typeId())) == null)
            .toList();
    return kept.size() == schema.columns().size() ? schema : new Schema(kept);
  }

  protected void assumeSupportedTypes(FileFormat fileFormat, Schema schema) {
    assumeThat(containsType(schema, unsupportedTypeIds(fileFormat)))
        .as("Schema contains a type unsupported by this engine")
        .isFalse();
  }

  /**
   * Returns the number of rows in the read result, batch engines override to sum across batches.
   */
  protected int countRows(List<T> records) {
    return records.size();
  }

  private ReadBuilder<T, ?> readBuilder(FileFormat fileFormat, InputFile inputFile) {
    ReadBuilder<T, ?> builder =
        FormatModelRegistry.readBuilder(fileFormat, engineType(), inputFile);
    return supportsBatchReads() ? builder.recordsPerBatch(3) : builder;
  }

  protected void assertContainersNotReused(T first, T second) {
    assertThat(second).isNotSameAs(first);
  }

  protected void assertContainersReused(T first, T second) {
    assertThat(second).isSameAs(first);
  }

  protected Schema supportedSchema(FileFormat fileFormat, DataGenerator generator) {
    Schema filtered = filterUnsupported(fileFormat, generator.schema());
    assumeThat(filtered.columns())
        .as("All columns of %s are unsupported by this engine", generator)
        .isNotEmpty();
    return filtered;
  }

  protected static List<Record> project(List<Record> records, Schema targetSchema) {
    if (records.isEmpty()) {
      return records;
    }

    return records.stream()
        .map(
            source -> {
              Record result = GenericRecord.create(targetSchema);
              for (Types.NestedField col : targetSchema.columns()) {
                result.setField(col.name(), source.getField(col.name()));
              }

              return result;
            })
        .toList();
  }

  static final String FEATURE_FILTER = "filter";
  static final String FEATURE_CASE_SENSITIVE = "caseSensitive";
  static final String FEATURE_SPLIT = "split";
  static final String FEATURE_READER_DEFAULT = "readerDefault";
  static final String FEATURE_REUSE_CONTAINERS = "reuseContainers";
  static final String FEATURE_COLUMN_LEVEL_METRICS = "columnLevelMetrics";
  static final String FEATURE_COLUMN_METRICS_TRUNCATE_BINARY = "columnMetricsTruncateBinary";
  static final String FEATURE_NATIVE_ENCRYPTION = "nativeEncryption";
  static final String FEATURE_AES_STREAM_ENCRYPTION = "aesStreamEncryption";
  static final String FEATURE_VARIANT = "variant";
  static final String FEATURE_GEOSPATIAL = "geospatial";

  private static final Set<Type.TypeID> VARIANT_TYPE_IDS = Set.of(Type.TypeID.VARIANT);
  private static final Set<Type.TypeID> GEOSPATIAL_TYPE_IDS =
      Set.of(Type.TypeID.GEOMETRY, Type.TypeID.GEOGRAPHY);

  private static final Map<FileFormat, String[]> MISSING_FEATURES =
      Map.of(
          FileFormat.AVRO,
          new String[] {
            FEATURE_FILTER,
            FEATURE_CASE_SENSITIVE,
            FEATURE_SPLIT,
            FEATURE_COLUMN_LEVEL_METRICS,
            FEATURE_COLUMN_METRICS_TRUNCATE_BINARY,
            FEATURE_NATIVE_ENCRYPTION
          },
          FileFormat.ORC,
          new String[] {
            FEATURE_REUSE_CONTAINERS,
            FEATURE_COLUMN_METRICS_TRUNCATE_BINARY,
            FEATURE_READER_DEFAULT,
            FEATURE_AES_STREAM_ENCRYPTION,
            FEATURE_NATIVE_ENCRYPTION,
            FEATURE_VARIANT,
            FEATURE_GEOSPATIAL
          },
          FileFormat.PARQUET,
          new String[] {FEATURE_AES_STREAM_ENCRYPTION});

  private static final FileFormat[] FILE_FORMATS = FileFormatTestSupport.formats();

  private static final List<Arguments> FORMAT_AND_GENERATOR =
      Arrays.stream(FILE_FORMATS)
          .flatMap(
              format ->
                  Arrays.stream(DataGenerators.ALL)
                      .filter(generator -> supportsGenerator(format, generator))
                      .map(generator -> Arguments.of(format, generator)))
          .toList();

  protected InMemoryFileIO fileIO;
  protected EncryptedOutputFile encryptedFile;

  @BeforeEach
  void before() {
    this.fileIO = new InMemoryFileIO();
    this.encryptedFile =
        EncryptedFiles.encryptedOutput(
            fileIO.newOutputFile("test-file-" + UUID.randomUUID()), EncryptionKeyMetadata.EMPTY);
  }

  @AfterEach
  void after() {
    try {
      fileIO.deleteFile(encryptedFile.encryptingOutputFile());
    } catch (NotFoundException ignored) {
      // ignore if the file is not created
    }

    this.encryptedFile = null;
    if (fileIO != null) {
      fileIO.close();
    }

    TestTables.clearTables();
  }

  /** Write with Generic Record, read with engine type T */
  @ParameterizedTest
  @FieldSource("FORMAT_AND_GENERATOR")
  void testDataWriterGenericWriteEngineRead(FileFormat fileFormat, DataGenerator dataGenerator)
      throws IOException {
    Schema schema = supportedSchema(fileFormat, dataGenerator);

    List<Record> genericRecords = project(dataGenerator.generateRecords(), schema);
    writeGenericRecords(fileFormat, schema, genericRecords);

    // Read back and verify
    InputFile inputFile = encryptedFile.encryptingOutputFile().toInputFile();

    try (CloseableIterable<T> reader = readBuilder(fileFormat, inputFile).project(schema).build()) {
      assertRecordsEqual(schema, genericRecords, reader);
    }
  }

  /** Write with Generic Record, read with engine type T */
  @ParameterizedTest
  @FieldSource("FORMAT_AND_GENERATOR")
  void testEqualityDeleteWriterGenericWriteEngineRead(
      FileFormat fileFormat, DataGenerator dataGenerator) throws IOException {
    Schema schema = supportedSchema(fileFormat, dataGenerator);
    FileWriterBuilder<EqualityDeleteWriter<Record>, Object> writerBuilder =
        FormatModelRegistry.equalityDeleteWriteBuilder(fileFormat, Record.class, encryptedFile);

    EqualityDeleteWriter<Record> writer =
        writerBuilder
            .schema(schema)
            .spec(PartitionSpec.unpartitioned())
            .equalityFieldIds(1)
            .build();

    List<Record> genericRecords = project(dataGenerator.generateRecords(), schema);

    try (writer) {
      genericRecords.forEach(writer::write);
    }

    DeleteFile deleteFile = writer.toDeleteFile();

    assertThat(deleteFile).isNotNull();
    assertThat(deleteFile.recordCount()).isEqualTo(genericRecords.size());
    assertThat(deleteFile.format()).isEqualTo(fileFormat);
    assertThat(deleteFile.equalityFieldIds()).containsExactly(1);

    // Read back and verify
    InputFile inputFile = encryptedFile.encryptingOutputFile().toInputFile();

    try (CloseableIterable<T> reader = readBuilder(fileFormat, inputFile).project(schema).build()) {
      assertRecordsEqual(schema, genericRecords, reader);
    }
  }

  /** Write position deletes, read with Generic Record */
  @ParameterizedTest
  @FieldSource("FILE_FORMATS")
  void testPositionDeleteWriterEngineWriteGenericRead(FileFormat fileFormat) throws IOException {
    Schema positionDeleteSchema = DeleteSchemaUtil.pathPosSchema();

    FileWriterBuilder<PositionDeleteWriter<T>, ?> writerBuilder =
        FormatModelRegistry.positionDeleteWriteBuilder(fileFormat, encryptedFile);

    List<PositionDelete<T>> deletes =
        ImmutableList.of(
            PositionDelete.<T>create().set("data-file-1.parquet", 0L),
            PositionDelete.<T>create().set("data-file-1.parquet", 1L));

    List<Record> records =
        deletes.stream()
            .map(
                d ->
                    GenericRecord.create(positionDeleteSchema)
                        .copy(DELETE_FILE_PATH.name(), d.path(), DELETE_FILE_POS.name(), d.pos()))
            .toList();

    PositionDeleteWriter<T> writer = writerBuilder.spec(PartitionSpec.unpartitioned()).build();
    try (writer) {
      deletes.forEach(writer::write);
    }

    DeleteFile deleteFile = writer.toDeleteFile();

    assertThat(deleteFile).isNotNull();
    assertThat(deleteFile.recordCount()).isEqualTo(2);
    assertThat(deleteFile.format()).isEqualTo(fileFormat);

    readAndAssertGenericRecords(fileFormat, positionDeleteSchema, records);
  }

  /** Write with Generic Record, read with projected engine type T (narrow schema) */
  @ParameterizedTest
  @FieldSource("FILE_FORMATS")
  void testReaderBuilderProjection(FileFormat fileFormat) throws IOException {
    DataGenerator dataGenerator = new DataGenerators.DefaultSchema();
    Schema fullSchema = dataGenerator.schema();

    List<Types.NestedField> columns = fullSchema.columns();
    List<Types.NestedField> projectedColumns =
        IntStream.range(0, columns.size()).filter(i -> i % 2 == 1).mapToObj(columns::get).toList();
    if (projectedColumns.isEmpty()) {
      projectedColumns = ImmutableList.of(columns.get(columns.size() - 1));
    }

    Schema projectedSchema = new Schema(projectedColumns);

    List<Record> genericRecords = dataGenerator.generateRecords();
    writeGenericRecords(fileFormat, fullSchema, genericRecords);

    List<Record> projectedGenericRecords = project(genericRecords, projectedSchema);

    InputFile inputFile = encryptedFile.encryptingOutputFile().toInputFile();

    try (CloseableIterable<T> reader =
        readBuilder(fileFormat, inputFile).project(projectedSchema).build()) {
      assertRecordsEqual(projectedSchema, projectedGenericRecords, reader);
    }
  }

  @ParameterizedTest
  @FieldSource("FILE_FORMATS")
  void testReaderBuilderFilter(FileFormat fileFormat) throws IOException {

    assumeSupports(fileFormat, FEATURE_FILTER);

    Schema schema = SCHEMA;

    // Generate records with known id values [0, count)
    int count = 10000;
    List<Record> genericRecords =
        IntStream.range(0, count)
            .mapToObj(i -> GenericRecord.create(SCHEMA).copy("id", i, "data", "row-" + i))
            .toList();

    writeRecordsForSplit(fileFormat, schema, genericRecords);

    // Filter: id < 0, so no record matches, file-level filtering should eliminate all rows
    Expression lessThanFilter = Expressions.lessThan("id", 0);

    InputFile inputFile = encryptedFile.encryptingOutputFile().toInputFile();
    List<T> readRecords;
    try (CloseableIterable<T> reader =
        readBuilder(fileFormat, inputFile).project(schema).filter(lessThanFilter).build()) {
      readRecords = ImmutableList.copyOf(reader);
    }

    assertThat(countRows(readRecords)).isZero();

    // Filter: id >= count - 1, so only the last record matches across all row groups
    Expression greaterThanFilter = Expressions.greaterThanOrEqual("id", count - 1);

    try (CloseableIterable<T> reader =
        readBuilder(fileFormat, inputFile).project(schema).filter(greaterThanFilter).build()) {
      readRecords = ImmutableList.copyOf(reader);
    }

    assertThat(countRows(readRecords)).isGreaterThan(0).isLessThan(genericRecords.size());
  }

  /**
   * Write with Generic Record, then read using an upper-cased column name in the filter to verify
   * caseSensitive behavior.
   */
  @ParameterizedTest
  @FieldSource("FILE_FORMATS")
  void testReaderBuilderCaseSensitive(FileFormat fileFormat) throws IOException {

    assumeSupports(fileFormat, FEATURE_CASE_SENSITIVE);

    DataGenerator dataGenerator = new DataGenerators.DefaultSchema();
    Schema schema = dataGenerator.schema();

    List<Record> genericRecords = dataGenerator.generateRecords();
    writeGenericRecords(fileFormat, schema, genericRecords);

    // Build a filter using the upper-cased name of the first column.
    Types.NestedField firstField = schema.columns().get(0);
    Object filterValue = genericRecords.get(0).getField(firstField.name());
    Expression upperCaseFilter = Expressions.equal(firstField.name().toUpperCase(), filterValue);
    assertThat(firstField.name()).isNotEqualTo(firstField.name().toUpperCase());

    InputFile inputFile = encryptedFile.encryptingOutputFile().toInputFile();

    // caseSensitive=false: upper-cased column name must be resolved correctly.
    List<T> readRecords;
    try (CloseableIterable<T> reader =
        readBuilder(fileFormat, inputFile)
            .project(schema)
            .filter(upperCaseFilter)
            .caseSensitive(false)
            .build()) {
      readRecords = ImmutableList.copyOf(reader);
    }

    assertThat(countRows(readRecords)).isGreaterThan(0);

    // caseSensitive=true: upper-cased column name cannot be resolved, so must throw.
    assertThatThrownBy(
            () -> {
              try (CloseableIterable<T> reader =
                  readBuilder(fileFormat, inputFile)
                      .project(schema)
                      .filter(upperCaseFilter)
                      .caseSensitive(true)
                      .build()) {
                ImmutableList.copyOf(reader);
              }
            })
        .isInstanceOf(ValidationException.class)
        .hasMessageContaining("Cannot find field '%s'", firstField.name().toUpperCase());
  }

  /**
   * Write with Generic Record, then read using split to verify that the split range is respected.
   * The test writes enough records to produce multiple split so that {@link
   * DataFile#splitOffsets()} contains at least two offsets. It then reads only the first row-group
   * split {@code [splitOffsets[0], splitOffsets[1])} and asserts that the returned record count is
   * greater than zero but less than the total, confirming that the split boundary is honoured. A
   * second read over the full file range {@code [0, fileLength)} must return all records.
   */
  @ParameterizedTest
  @FieldSource("FILE_FORMATS")
  void testReaderBuilderSplit(FileFormat fileFormat) throws IOException {
    assumeSupports(fileFormat, FEATURE_SPLIT);

    DataGenerator dataGenerator = new DataGenerators.DefaultSchema();
    Schema schema = dataGenerator.schema();
    List<Record> records = dataGenerator.generateRecords(10000);

    DataFile dataFile = writeRecordsForSplit(fileFormat, schema, records);

    InputFile inputFile = encryptedFile.encryptingOutputFile().toInputFile();
    long fileLength = inputFile.getLength();

    List<Long> splitOffsets = dataFile.splitOffsets();

    long firstSplitStart = splitOffsets.get(0);
    long firstSplitLength = splitOffsets.get(1) - splitOffsets.get(0);

    List<T> readRecords;
    try (CloseableIterable<T> reader =
        readBuilder(fileFormat, inputFile)
            .project(schema)
            .split(firstSplitStart, firstSplitLength)
            .build()) {
      readRecords = ImmutableList.copyOf(reader);
    }

    assertThat(countRows(readRecords)).isGreaterThan(0).isLessThan(records.size());

    // split(fileLength, 0): empty range at the end of the file, so no records should be returned
    List<T> emptyReadRecords;
    try (CloseableIterable<T> reader =
        readBuilder(fileFormat, inputFile).project(schema).split(fileLength, 0).build()) {
      emptyReadRecords = ImmutableList.copyOf(reader);
    }

    assertThat(countRows(emptyReadRecords)).isZero();

    // split(0, fileLength): full file range, so all records should be returned
    try (CloseableIterable<T> reader =
        readBuilder(fileFormat, inputFile).project(schema).split(0, fileLength).build()) {
      readRecords = ImmutableList.copyOf(reader);
    }

    assertThat(countRows(readRecords)).isEqualTo(records.size());
  }

  /** Verifies the contract of reuseContainers */
  @ParameterizedTest
  @FieldSource("FILE_FORMATS")
  void testReaderBuilderReuseContainers(FileFormat fileFormat) throws IOException {
    assumeSupports(fileFormat, FEATURE_REUSE_CONTAINERS);

    DataGenerator dataGenerator = new DataGenerators.DefaultSchema();
    Schema schema = dataGenerator.schema();
    List<Record> genericRecords = dataGenerator.generateRecords();
    // Need at least 2 records to verify container reuse
    assumeThat(genericRecords).hasSizeGreaterThanOrEqualTo(2);
    writeGenericRecords(fileFormat, schema, genericRecords);

    InputFile inputFile = encryptedFile.encryptingOutputFile().toInputFile();

    // Without reuseContainers: every record must be a distinct object instance
    try (CloseableIterable<T> reader = readBuilder(fileFormat, inputFile).project(schema).build()) {
      List<T> noReuseRecords = ImmutableList.copyOf(reader);

      assertThat(noReuseRecords).hasSizeGreaterThan(1);
      for (int i = 0; i < noReuseRecords.size(); i++) {
        for (int j = i + 1; j < noReuseRecords.size(); j++) {
          assertContainersNotReused(noReuseRecords.get(i), noReuseRecords.get(j));
        }
      }
    }

    // With reuseContainers: verify that the underlying containers are reused
    try (CloseableIterable<T> reader =
        readBuilder(fileFormat, inputFile).project(schema).reuseContainers().build()) {
      List<T> reuseRecords = ImmutableList.copyOf(reader);

      assertThat(reuseRecords).hasSizeGreaterThan(1);
      reuseRecords.forEach(r -> assertContainersReused(reuseRecords.get(0), r));
    }
  }

  @ParameterizedTest
  @FieldSource("FILE_FORMATS")
  void testDefaultValues(FileFormat fileFormat) throws IOException {
    assumeSupports(fileFormat, FEATURE_READER_DEFAULT);

    Types.NestedField idField = Types.NestedField.required(1, "id", Types.LongType.get());

    Types.NestedField dataField =
        Types.NestedField.optional("data")
            .withId(2)
            .ofType(Types.StringType.get())
            .withInitialDefault(Literal.of("wrong!"))
            .withDoc("Should not produce default value")
            .build();

    Schema writeSchema = new Schema(idField, dataField);

    List<Record> genericRecords = RandomGenericData.generate(writeSchema, 10, 1L);
    writeGenericRecords(fileFormat, writeSchema, genericRecords);

    Schema expectedSchema =
        new Schema(
            idField,
            dataField,
            Types.NestedField.required("missing_str")
                .withId(6)
                .ofType(Types.StringType.get())
                .withInitialDefault(Literal.of("orange"))
                .build(),
            Types.NestedField.optional("missing_int")
                .withId(7)
                .ofType(Types.IntegerType.get())
                .withInitialDefault(Literal.of(34))
                .build());

    readAndAssertEngineRecords(
        fileFormat,
        expectedSchema,
        genericRecords,
        record -> {
          Record expected = GenericRecord.create(expectedSchema);
          expected.setField("id", record.getField("id"));
          expected.setField("data", record.getField("data"));
          expected.setField("missing_str", "orange");
          expected.setField("missing_int", 34);

          return expected;
        });
  }

  @ParameterizedTest
  @FieldSource("FILE_FORMATS")
  void testNullDefaultValue(FileFormat fileFormat) throws IOException {
    assumeSupports(fileFormat, FEATURE_READER_DEFAULT);

    Types.NestedField idField = Types.NestedField.required(1, "id", Types.LongType.get());
    Types.NestedField dataField =
        Types.NestedField.optional("data")
            .withId(2)
            .ofType(Types.StringType.get())
            .withInitialDefault(Literal.of("wrong!"))
            .withDoc("Should not produce default value")
            .build();

    Schema writeSchema = new Schema(idField, dataField);

    List<Record> genericRecords = RandomGenericData.generate(writeSchema, 10, 1L);
    writeGenericRecords(fileFormat, writeSchema, genericRecords);

    Schema expectedSchema =
        new Schema(
            idField,
            dataField,
            Types.NestedField.optional("missing_date")
                .withId(3)
                .ofType(Types.DateType.get())
                .build());

    readAndAssertEngineRecords(
        fileFormat,
        expectedSchema,
        genericRecords,
        record -> {
          Record expected = GenericRecord.create(expectedSchema);
          expected.setField("id", record.getField("id"));
          expected.setField("data", record.getField("data"));
          expected.setField("missing_date", null);

          return expected;
        });
  }

  @ParameterizedTest
  @FieldSource("FILE_FORMATS")
  void missingStructWithEmptyDefault(FileFormat fileFormat) throws IOException {
    assumeThat(supportsStructDefaults()).as("Engine supports struct defaults").isTrue();
    assumeSupports(fileFormat, FEATURE_READER_DEFAULT);
    Types.NestedField id = Types.NestedField.required(1, "id", Types.LongType.get());
    Schema written = new Schema(id);
    List<Record> rows = RandomGenericData.generate(written, 3, 1L);
    writeGenericRecords(fileFormat, written, rows);

    Types.StructType point =
        Types.StructType.of(
            Types.NestedField.required("x")
                .withId(3)
                .ofType(Types.IntegerType.get())
                .withInitialDefault(Literal.of(0))
                .build(),
            Types.NestedField.optional(4, "y", Types.IntegerType.get()));
    Schema evolved =
        new Schema(
            id,
            Types.NestedField.required("point")
                .withId(2)
                .ofType(point)
                .withInitialDefault(Literal.emptyStruct())
                .build());
    for (Schema projection : List.of(evolved, evolved.select("id", "point.x"))) {
      readAndAssertEngineRecords(
          fileFormat,
          projection,
          rows,
          row -> {
            Record expectedPoint =
                GenericRecord.create(projection.findType("point").asStructType());
            expectedPoint.setField("x", 0);
            return GenericRecord.create(projection)
                .copy("id", row.getField("id"), "point", expectedPoint);
          });
    }
  }

  @ParameterizedTest
  @FieldSource("FILE_FORMATS")
  void testNestedDefaultValue(FileFormat fileFormat) throws IOException {
    assumeSupports(fileFormat, FEATURE_READER_DEFAULT);

    Types.NestedField idField = Types.NestedField.required(1, "id", Types.LongType.get());
    Types.NestedField dataField =
        Types.NestedField.optional("data")
            .withId(2)
            .ofType(Types.StringType.get())
            .withInitialDefault(Literal.of("wrong!"))
            .withDoc("Should not produce default value")
            .build();

    Schema writeSchema =
        new Schema(
            idField,
            dataField,
            Types.NestedField.optional("nested")
                .withId(3)
                .ofType(
                    Types.StructType.of(
                        Types.NestedField.required(4, "inner", Types.StringType.get())))
                .withDoc("Used to test nested field defaults")
                .build());

    assumeSupportedTypes(fileFormat, writeSchema);
    List<Record> genericRecords = RandomGenericData.generate(writeSchema, 10, 1L);
    writeGenericRecords(fileFormat, writeSchema, genericRecords);

    Schema expectedSchema =
        new Schema(
            idField,
            dataField,
            Types.NestedField.optional("nested")
                .withId(3)
                .ofType(
                    Types.StructType.of(
                        Types.NestedField.required(4, "inner", Types.StringType.get()),
                        Types.NestedField.optional("missing_inner_float")
                            .withId(5)
                            .ofType(Types.FloatType.get())
                            .withInitialDefault(Literal.of(-0.0F))
                            .build()))
                .withDoc("Used to test nested field defaults")
                .build());

    readAndAssertEngineRecords(
        fileFormat,
        expectedSchema,
        genericRecords,
        record -> {
          Record expected = copy(record, writeSchema, expectedSchema);

          Record writtenNested = (Record) record.getField("nested");
          if (writtenNested != null) {
            Record expectedNested =
                GenericRecord.create(expectedSchema.findField("nested").type().asStructType());
            expectedNested.setField("inner", writtenNested.getField("inner"));
            expectedNested.setField("missing_inner_float", -0.0F);
            expected.setField("nested", expectedNested);
          }

          return expected;
        });
  }

  @ParameterizedTest
  @FieldSource("FILE_FORMATS")
  void testMapNestedDefaultValue(FileFormat fileFormat) throws IOException {
    assumeSupports(fileFormat, FEATURE_READER_DEFAULT);

    Types.NestedField idField = Types.NestedField.required(1, "id", Types.LongType.get());
    Types.NestedField dataField =
        Types.NestedField.optional("data")
            .withId(2)
            .ofType(Types.StringType.get())
            .withInitialDefault(Literal.of("wrong!"))
            .withDoc("Should not produce default value")
            .build();

    Schema writeSchema =
        new Schema(
            idField,
            dataField,
            Types.NestedField.optional("nested_map")
                .withId(3)
                .ofType(
                    Types.MapType.ofOptional(
                        4,
                        5,
                        Types.StringType.get(),
                        Types.StructType.of(
                            Types.NestedField.required(6, "value_str", Types.StringType.get()))))
                .withDoc("Used to test nested map value field defaults")
                .build());

    assumeSupportedTypes(fileFormat, writeSchema);
    List<Record> genericRecords = RandomGenericData.generate(writeSchema, 10, 1L);
    writeGenericRecords(fileFormat, writeSchema, genericRecords);

    Schema expectedSchema =
        new Schema(
            idField,
            dataField,
            Types.NestedField.optional("nested_map")
                .withId(3)
                .ofType(
                    Types.MapType.ofOptional(
                        4,
                        5,
                        Types.StringType.get(),
                        Types.StructType.of(
                            Types.NestedField.required(6, "value_str", Types.StringType.get()),
                            Types.NestedField.optional("value_int")
                                .withId(7)
                                .ofType(Types.IntegerType.get())
                                .withInitialDefault(Literal.of(34))
                                .build())))
                .withDoc("Used to test nested field defaults")
                .build());

    readAndAssertEngineRecords(
        fileFormat,
        expectedSchema,
        genericRecords,
        record -> {
          Record expected = copy(record, writeSchema, expectedSchema);

          @SuppressWarnings("unchecked")
          Map<Object, Record> writtenMap = (Map<Object, Record>) expected.getField("nested_map");
          if (writtenMap != null) {
            Types.StructType valueType =
                expectedSchema
                    .findField("nested_map")
                    .type()
                    .asMapType()
                    .valueType()
                    .asStructType();
            Map<Object, Record> rebuilt = Maps.newLinkedHashMap();
            writtenMap.forEach(
                (key, value) ->
                    rebuilt.put(
                        key,
                        value == null
                            ? null
                            : GenericRecord.create(valueType)
                                .copy("value_str", value.getField("value_str"), "value_int", 34)));
            expected.setField("nested_map", rebuilt);
          }

          return expected;
        });
  }

  @ParameterizedTest
  @FieldSource("FILE_FORMATS")
  void testListNestedDefaultValue(FileFormat fileFormat) throws IOException {
    assumeSupports(fileFormat, FEATURE_READER_DEFAULT);

    Types.NestedField idField = Types.NestedField.required(1, "id", Types.LongType.get());
    Types.NestedField dataField =
        Types.NestedField.optional("data")
            .withId(2)
            .ofType(Types.StringType.get())
            .withInitialDefault(Literal.of("wrong!"))
            .withDoc("Should not produce default value")
            .build();

    Schema writeSchema =
        new Schema(
            idField,
            dataField,
            Types.NestedField.optional("nested_list")
                .withId(3)
                .ofType(
                    Types.ListType.ofOptional(
                        4,
                        Types.StructType.of(
                            Types.NestedField.required(5, "element_str", Types.StringType.get()))))
                .withDoc("Used to test nested field defaults")
                .build());

    assumeSupportedTypes(fileFormat, writeSchema);
    List<Record> genericRecords = RandomGenericData.generate(writeSchema, 10, 1L);
    writeGenericRecords(fileFormat, writeSchema, genericRecords);

    Schema expectedSchema =
        new Schema(
            idField,
            dataField,
            Types.NestedField.optional("nested_list")
                .withId(3)
                .ofType(
                    Types.ListType.ofOptional(
                        4,
                        Types.StructType.of(
                            Types.NestedField.required(5, "element_str", Types.StringType.get()),
                            Types.NestedField.optional("element_int")
                                .withId(7)
                                .ofType(Types.IntegerType.get())
                                .withInitialDefault(Literal.of(34))
                                .build())))
                .withDoc("Used to test nested field defaults")
                .build());

    readAndAssertEngineRecords(
        fileFormat,
        expectedSchema,
        genericRecords,
        record -> {
          Record expected = copy(record, writeSchema, expectedSchema);

          @SuppressWarnings("unchecked")
          List<Record> writtenList = (List<Record>) expected.getField("nested_list");
          if (writtenList != null) {
            Types.StructType elementType =
                expectedSchema
                    .findField("nested_list")
                    .type()
                    .asListType()
                    .elementType()
                    .asStructType();
            List<Record> rebuilt =
                writtenList.stream()
                    .map(
                        element ->
                            element == null
                                ? null
                                : GenericRecord.create(elementType)
                                    .copy(
                                        "element_str",
                                        element.getField("element_str"),
                                        "element_int",
                                        34))
                    .collect(Collectors.toList());
            expected.setField("nested_list", rebuilt);
          }

          return expected;
        });
  }

  @ParameterizedTest
  @FieldSource("FILE_FORMATS")
  void testNestedDefaultValueWhenParentStructIsNull(FileFormat fileFormat) throws IOException {
    assumeSupports(fileFormat, FEATURE_READER_DEFAULT);

    // write two leaves under the struct so the presence column is one of several, not the only one
    Types.NestedField idField = Types.NestedField.required(1, "id", Types.LongType.get());
    Types.StructType writeNested =
        Types.StructType.of(
            Types.NestedField.required(3, "a", Types.StringType.get()),
            Types.NestedField.required(4, "b", Types.StringType.get()));
    Types.NestedField nestedField =
        Types.NestedField.optional("nested").withId(2).ofType(writeNested).build();
    Schema writeSchema = new Schema(idField, nestedField);

    assumeSupportedTypes(fileFormat, writeSchema);

    Record presentNested = GenericRecord.create(writeNested);
    presentNested.setField("a", "x");
    presentNested.setField("b", "y");
    Record present = GenericRecord.create(writeSchema);
    present.setField("id", 1L);
    present.setField("nested", presentNested);

    Record nullNested = GenericRecord.create(writeSchema);
    nullNested.setField("id", 2L);
    nullNested.setField("nested", null);

    List<Record> genericRecords = List.of(present, nullNested);
    writeGenericRecords(fileFormat, writeSchema, genericRecords);

    // read drops both a and b, projecting only the defaulted field
    Types.StructType readNested =
        Types.StructType.of(
            Types.NestedField.optional("added")
                .withId(5)
                .ofType(Types.StringType.get())
                .withInitialDefault(Literal.of("US"))
                .build());
    Schema expectedSchema =
        new Schema(
            idField, Types.NestedField.optional("nested").withId(2).ofType(readNested).build());

    readAndAssertEngineRecords(
        fileFormat,
        expectedSchema,
        genericRecords,
        record -> {
          Record expected = GenericRecord.create(expectedSchema);
          expected.setField("id", record.getField("id"));
          // present struct reads the default, null struct stays null
          if (record.getField("nested") != null) {
            Record expectedNested = GenericRecord.create(readNested);
            expectedNested.setField("added", "US");
            expected.setField("nested", expectedNested);
          } else {
            expected.setField("nested", null);
          }

          return expected;
        });
  }

  @ParameterizedTest
  @FieldSource("FILE_FORMATS")
  void testNestedDefaultValueWhenParentStructWithListIsNull(FileFormat fileFormat)
      throws IOException {
    assumeSupports(fileFormat, FEATURE_READER_DEFAULT);

    Types.NestedField idField = Types.NestedField.required(1, "id", Types.LongType.get());
    Types.NestedField nestedField =
        Types.NestedField.optional("nested")
            .withId(2)
            .ofType(
                Types.StructType.of(
                    Types.NestedField.optional(
                        3, "tags", Types.ListType.ofRequired(4, Types.StringType.get())),
                    Types.NestedField.required(5, "inner", Types.StringType.get())))
            .build();
    Schema writeSchema = new Schema(idField, nestedField);
    assumeSupportedTypes(fileFormat, writeSchema);
    Types.StructType nestedType = nestedField.type().asStructType();

    // alternate present and null structs, with a different number of list elements per row so
    // that a reader tracking the list column would fall behind by more than one value per row
    List<Record> genericRecords = Lists.newArrayList();
    for (int i = 0; i < 5; i += 1) {
      Record record = GenericRecord.create(writeSchema);
      record.setField("id", (long) i);
      if (i % 2 == 0) {
        Record nested = GenericRecord.create(nestedType);
        nested.setField("tags", IntStream.range(0, i).mapToObj(j -> "tag-" + j).toList());
        nested.setField("inner", "inner-" + i);
        record.setField("nested", nested);
      }

      genericRecords.add(record);
    }

    writeGenericRecords(fileFormat, writeSchema, genericRecords);

    Schema expectedSchema = schemaWithOnlyDefaultedNestedField();

    readAndAssertEngineRecords(
        fileFormat, expectedSchema, genericRecords, defaultedNestedRecord(expectedSchema));
  }

  /**
   * Projects "nested" with a single added field that is missing from the file but has a default.
   */
  private static Schema schemaWithOnlyDefaultedNestedField() {
    return new Schema(
        Types.NestedField.required(1, "id", Types.LongType.get()),
        Types.NestedField.optional("nested")
            .withId(2)
            .ofType(
                Types.StructType.of(
                    Types.NestedField.optional("added")
                        .withId(100)
                        .ofType(Types.StringType.get())
                        .withInitialDefault(Literal.of("US"))
                        .build()))
            .build());
  }

  private static Function<Record, Record> defaultedNestedRecord(Schema expectedSchema) {
    Types.StructType nestedType = expectedSchema.findField("nested").type().asStructType();
    return record -> {
      Record expected = GenericRecord.create(expectedSchema);
      expected.setField("id", record.getField("id"));
      if (record.getField("nested") != null) {
        Record expectedNested = GenericRecord.create(nestedType);
        expectedNested.setField("added", "US");
        expected.setField("nested", expectedNested);
      }

      return expected;
    };
  }

  @ParameterizedTest
  @FieldSource("FILE_FORMATS")
  void testNestedDefaultValueWhenParentStructWithOnlyListIsNull(FileFormat fileFormat)
      throws IOException {
    assumeSupports(fileFormat, FEATURE_READER_DEFAULT);

    Types.NestedField idField = Types.NestedField.required(1, "id", Types.LongType.get());
    Types.NestedField nestedField =
        Types.NestedField.optional("nested")
            .withId(2)
            .ofType(
                Types.StructType.of(
                    Types.NestedField.optional(
                        3, "tags", Types.ListType.ofRequired(4, Types.StringType.get()))))
            .build();
    Schema writeSchema = new Schema(idField, nestedField);
    assumeSupportedTypes(fileFormat, writeSchema);
    Types.StructType nestedType = nestedField.type().asStructType();

    List<Record> genericRecords = Lists.newArrayList();
    for (int i = 0; i < 5; i += 1) {
      Record record = GenericRecord.create(writeSchema);
      record.setField("id", (long) i);
      if (i % 2 == 0) {
        Record nested = GenericRecord.create(nestedType);
        nested.setField("tags", IntStream.range(0, i).mapToObj(j -> "tag-" + j).toList());
        record.setField("nested", nested);
      }

      genericRecords.add(record);
    }

    writeGenericRecords(fileFormat, writeSchema, genericRecords);

    Schema expectedSchema = schemaWithOnlyDefaultedNestedField();

    readAndAssertEngineRecords(
        fileFormat, expectedSchema, genericRecords, defaultedNestedRecord(expectedSchema));
  }

  @ParameterizedTest
  @FieldSource("FILE_FORMATS")
  void testNestedProjectionWithoutDefaultWhenParentStructIsNull(FileFormat fileFormat)
      throws IOException {
    assumeSupports(fileFormat, FEATURE_READER_DEFAULT);

    Types.NestedField idField = Types.NestedField.required(1, "id", Types.LongType.get());
    Types.NestedField nestedField =
        Types.NestedField.optional(
            2,
            "nested",
            Types.StructType.of(Types.NestedField.required(3, "inner", Types.StringType.get())));
    Schema writeSchema = new Schema(idField, nestedField);

    assumeSupportedTypes(fileFormat, writeSchema);

    Record present = GenericRecord.create(writeSchema);
    present.setField("id", 1L);
    Record presentNested = GenericRecord.create(nestedField.type().asStructType());
    presentNested.setField("inner", "a");
    present.setField("nested", presentNested);

    Record nullNested = GenericRecord.create(writeSchema);
    nullNested.setField("id", 2L);
    nullNested.setField("nested", null);

    List<Record> genericRecords = List.of(present, nullNested);
    writeGenericRecords(fileFormat, writeSchema, genericRecords);

    // the only projected field of "nested" is missing from the file and has no initial default, so
    // a present struct must still be read as a struct with a null field, not as a null struct
    Schema expectedSchema =
        new Schema(
            idField,
            Types.NestedField.optional(
                2,
                "nested",
                Types.StructType.of(
                    Types.NestedField.optional(4, "added", Types.StringType.get()))));

    Types.StructType expectedNestedType = expectedSchema.findField("nested").type().asStructType();

    readAndAssertEngineRecords(
        fileFormat,
        expectedSchema,
        genericRecords,
        record -> {
          Record expected = GenericRecord.create(expectedSchema);
          expected.setField("id", record.getField("id"));
          if (record.getField("nested") != null) {
            expected.setField("nested", GenericRecord.create(expectedNestedType));
          }

          return expected;
        });
  }

  @ParameterizedTest
  @FieldSource("FILE_FORMATS")
  void testStructWithoutProjectedFields(FileFormat fileFormat) throws IOException {
    assumeThat(fileFormat)
        .as("ORC cannot read a struct without projected fields, see #19137")
        .isNotEqualTo(FileFormat.ORC);

    Types.NestedField idField = Types.NestedField.required(1, "id", Types.LongType.get());
    Types.StructType writeStruct =
        Types.StructType.of(Types.NestedField.optional(3, "inner", Types.IntegerType.get()));
    Schema writeSchema = new Schema(idField, Types.NestedField.optional(2, "nested", writeStruct));

    assumeSupportedTypes(fileFormat, writeSchema);

    Record presentNested = GenericRecord.create(writeStruct);
    presentNested.setField("inner", 10);
    Record present = GenericRecord.create(writeSchema);
    present.setField("id", 1L);
    present.setField("nested", presentNested);

    Record nullNested = GenericRecord.create(writeSchema);
    nullNested.setField("id", 2L);
    nullNested.setField("nested", null);

    // a present struct whose only field is null must still read as present
    Record nullInner = GenericRecord.create(writeStruct);
    nullInner.setField("inner", null);
    Record presentWithNullInner = GenericRecord.create(writeSchema);
    presentWithNullInner.setField("id", 3L);
    presentWithNullInner.setField("nested", nullInner);

    List<Record> genericRecords = List.of(present, nullNested, presentWithNullInner);
    writeGenericRecords(fileFormat, writeSchema, genericRecords);

    // the only field of "nested" was dropped, so the struct projects no fields
    Types.StructType readStruct = Types.StructType.of();
    Schema expectedSchema =
        new Schema(idField, Types.NestedField.optional(2, "nested", readStruct));

    readAndAssertEngineRecords(
        fileFormat,
        expectedSchema,
        genericRecords,
        record -> {
          Record expected = GenericRecord.create(expectedSchema);
          expected.setField("id", record.getField("id"));
          if (record.getField("nested") != null) {
            expected.setField("nested", GenericRecord.create(readStruct));
          }

          return expected;
        });
  }

  @ParameterizedTest
  @FieldSource("FILE_FORMATS")
  void testArrayElementStructWithoutProjectedFields(FileFormat fileFormat) throws IOException {
    assumeThat(fileFormat)
        .as("ORC cannot read a struct without projected fields, see #19137")
        .isNotEqualTo(FileFormat.ORC);

    Types.NestedField idField = Types.NestedField.required(1, "id", Types.LongType.get());
    Types.StructType writeElement =
        Types.StructType.of(Types.NestedField.optional(4, "inner", Types.IntegerType.get()));
    Schema writeSchema =
        new Schema(
            idField,
            Types.NestedField.optional("arr")
                .withId(2)
                .ofType(Types.ListType.ofOptional(3, writeElement))
                .build());

    assumeSupportedTypes(fileFormat, writeSchema);

    Record element = GenericRecord.create(writeElement);
    element.setField("inner", 10);
    // a present element whose only field is null must still read as present
    Record elementWithNullInner = GenericRecord.create(writeElement);
    elementWithNullInner.setField("inner", null);
    Record withElements = GenericRecord.create(writeSchema);
    withElements.setField("id", 1L);
    withElements.setField("arr", Lists.newArrayList(element, null, elementWithNullInner));

    Record nullArr = GenericRecord.create(writeSchema);
    nullArr.setField("id", 2L);
    nullArr.setField("arr", null);

    Record emptyArr = GenericRecord.create(writeSchema);
    emptyArr.setField("id", 3L);
    emptyArr.setField("arr", Lists.newArrayList());

    List<Record> genericRecords = List.of(withElements, nullArr, emptyArr);
    writeGenericRecords(fileFormat, writeSchema, genericRecords);

    // the only field of the element struct was dropped, so the element projects no fields
    Types.StructType readElement = Types.StructType.of();
    Schema expectedSchema =
        new Schema(
            idField,
            Types.NestedField.optional("arr")
                .withId(2)
                .ofType(Types.ListType.ofOptional(3, readElement))
                .build());

    readAndAssertEngineRecords(
        fileFormat,
        expectedSchema,
        genericRecords,
        record -> {
          Record expected = GenericRecord.create(expectedSchema);
          expected.setField("id", record.getField("id"));
          List<?> arr = (List<?>) record.getField("arr");
          if (arr != null) {
            // a present element reads as an empty struct, a null element stays null
            expected.setField(
                "arr",
                arr.stream()
                    .map(item -> item == null ? null : GenericRecord.create(readElement))
                    .toList());
          }

          return expected;
        });
  }

  @ParameterizedTest
  @FieldSource("FILE_FORMATS")
  void testMapValueStructWithoutProjectedFields(FileFormat fileFormat) throws IOException {
    assumeThat(fileFormat)
        .as("ORC cannot read a struct without projected fields, see #19137")
        .isNotEqualTo(FileFormat.ORC);

    Types.NestedField idField = Types.NestedField.required(1, "id", Types.LongType.get());
    Types.StructType writeValue =
        Types.StructType.of(Types.NestedField.optional(5, "inner", Types.IntegerType.get()));
    Schema writeSchema =
        new Schema(
            idField,
            Types.NestedField.optional("map")
                .withId(2)
                .ofType(Types.MapType.ofOptional(3, 4, Types.StringType.get(), writeValue))
                .build());

    assumeSupportedTypes(fileFormat, writeSchema);

    Record present = GenericRecord.create(writeValue);
    present.setField("inner", 10);
    // a present value whose only field is null must still read as present
    Record presentWithNullInner = GenericRecord.create(writeValue);
    presentWithNullInner.setField("inner", null);
    Map<String, Record> writtenMap = Maps.newLinkedHashMap();
    writtenMap.put("k1", present);
    writtenMap.put("k2", null);
    writtenMap.put("k3", presentWithNullInner);
    Record row = GenericRecord.create(writeSchema);
    row.setField("id", 1L);
    row.setField("map", writtenMap);
    List<Record> genericRecords = List.of(row);
    writeGenericRecords(fileFormat, writeSchema, genericRecords);

    // the only field of the value struct was dropped, so the value projects no fields
    Types.StructType readValue = Types.StructType.of();
    Schema expectedSchema =
        new Schema(
            idField,
            Types.NestedField.optional("map")
                .withId(2)
                .ofType(Types.MapType.ofOptional(3, 4, Types.StringType.get(), readValue))
                .build());

    readAndAssertEngineRecords(
        fileFormat,
        expectedSchema,
        genericRecords,
        record -> {
          Map<String, Record> expectedMap = Maps.newLinkedHashMap();
          // a present value reads as an empty struct, a null value stays null
          expectedMap.put("k1", GenericRecord.create(readValue));
          expectedMap.put("k2", null);
          expectedMap.put("k3", GenericRecord.create(readValue));
          Record expected = GenericRecord.create(expectedSchema);
          expected.setField("id", record.getField("id"));
          expected.setField("map", expectedMap);
          return expected;
        });
  }

  @ParameterizedTest
  @FieldSource("FILE_FORMATS")
  void testNestedStructWithoutProjectedFields(FileFormat fileFormat) throws IOException {
    assumeThat(fileFormat)
        .as("ORC cannot read a struct without projected fields, see #19137")
        .isNotEqualTo(FileFormat.ORC);

    Types.NestedField idField = Types.NestedField.required(1, "id", Types.LongType.get());
    Types.StructType writeInner =
        Types.StructType.of(Types.NestedField.optional(5, "a", Types.IntegerType.get()));
    Types.StructType writeOuter =
        Types.StructType.of(
            Types.NestedField.optional(3, "b", Types.IntegerType.get()),
            Types.NestedField.optional(4, "inner", writeInner));
    Schema writeSchema = new Schema(idField, Types.NestedField.optional(2, "s", writeOuter));

    assumeSupportedTypes(fileFormat, writeSchema);

    Record innerWithValue = GenericRecord.create(writeInner);
    innerWithValue.setField("a", 100);
    Record innerWithNull = GenericRecord.create(writeInner);
    innerWithNull.setField("a", null);

    Record withInner = GenericRecord.create(writeOuter);
    withInner.setField("b", 10);
    withInner.setField("inner", innerWithValue);
    Record withNullFieldInner = GenericRecord.create(writeOuter);
    withNullFieldInner.setField("b", 20);
    withNullFieldInner.setField("inner", innerWithNull);
    Record withNullInner = GenericRecord.create(writeOuter);
    withNullInner.setField("b", 30);
    withNullInner.setField("inner", null);

    List<Record> genericRecords = Lists.newArrayList();
    for (Record struct : Lists.newArrayList(withInner, withNullFieldInner, withNullInner, null)) {
      Record row = GenericRecord.create(writeSchema);
      row.setField("id", genericRecords.size() + 1L);
      row.setField("s", struct);
      genericRecords.add(row);
    }

    writeGenericRecords(fileFormat, writeSchema, genericRecords);

    // the only field of "s.inner" was dropped, so the nested struct projects no fields
    Types.StructType readInner = Types.StructType.of();
    Types.StructType readOuter =
        Types.StructType.of(
            Types.NestedField.optional(3, "b", Types.IntegerType.get()),
            Types.NestedField.optional(4, "inner", readInner));
    Schema expectedSchema = new Schema(idField, Types.NestedField.optional(2, "s", readOuter));

    readAndAssertEngineRecords(
        fileFormat,
        expectedSchema,
        genericRecords,
        record -> {
          Record expected = GenericRecord.create(expectedSchema);
          expected.setField("id", record.getField("id"));
          Record struct = (Record) record.getField("s");
          if (struct != null) {
            Record expectedStruct = GenericRecord.create(readOuter);
            expectedStruct.setField("b", struct.getField("b"));
            if (struct.getField("inner") != null) {
              expectedStruct.setField("inner", GenericRecord.create(readInner));
            }

            expected.setField("s", expectedStruct);
          }

          return expected;
        });
  }

  @ParameterizedTest
  @FieldSource("FILE_FORMATS")
  void testStructWithOnlyRepeatedLeafWithoutProjectedFields(FileFormat fileFormat)
      throws IOException {
    assumeThat(fileFormat)
        .as("ORC cannot read a struct without projected fields, see #19137")
        .isNotEqualTo(FileFormat.ORC);

    Types.NestedField idField = Types.NestedField.required(1, "id", Types.LongType.get());
    Types.StructType writeStruct =
        Types.StructType.of(
            Types.NestedField.optional(
                3, "a", Types.ListType.ofOptional(4, Types.IntegerType.get())));
    Schema writeSchema = new Schema(idField, Types.NestedField.optional(2, "s", writeStruct));

    assumeSupportedTypes(fileFormat, writeSchema);

    // the struct's only leaf is repeated, so reading its presence must consume every element
    List<List<Integer>> lists = Lists.newArrayList();
    lists.add(Lists.newArrayList(1, 2, 3));
    lists.add(Lists.newArrayList());
    lists.add(null);
    lists.add(Lists.newArrayList(4, null));

    List<Record> genericRecords = Lists.newArrayList();
    for (List<Integer> values : lists) {
      Record struct = GenericRecord.create(writeStruct);
      struct.setField("a", values);
      Record row = GenericRecord.create(writeSchema);
      row.setField("id", genericRecords.size() + 1L);
      row.setField("s", struct);
      genericRecords.add(row);
    }

    Record nullStruct = GenericRecord.create(writeSchema);
    nullStruct.setField("id", genericRecords.size() + 1L);
    nullStruct.setField("s", null);
    genericRecords.add(nullStruct);

    writeGenericRecords(fileFormat, writeSchema, genericRecords);

    // the list was dropped, so the struct projects no fields
    Types.StructType readStruct = Types.StructType.of();
    Schema expectedSchema = new Schema(idField, Types.NestedField.optional(2, "s", readStruct));

    readAndAssertEngineRecords(
        fileFormat,
        expectedSchema,
        genericRecords,
        record -> {
          Record expected = GenericRecord.create(expectedSchema);
          expected.setField("id", record.getField("id"));
          if (record.getField("s") != null) {
            expected.setField("s", GenericRecord.create(readStruct));
          }

          return expected;
        });
  }

  @ParameterizedTest
  @FieldSource("FILE_FORMATS")
  void testArrayElementDefault(FileFormat fileFormat) throws IOException {
    assumeSupports(fileFormat, FEATURE_READER_DEFAULT);

    Types.NestedField idField = Types.NestedField.required(1, "id", Types.LongType.get());
    Types.StructType writeElement =
        Types.StructType.of(Types.NestedField.required(4, "inner", Types.StringType.get()));
    Schema writeSchema =
        new Schema(
            idField,
            Types.NestedField.optional("arr")
                .withId(2)
                .ofType(Types.ListType.ofOptional(3, writeElement))
                .build());

    assumeSupportedTypes(fileFormat, writeSchema);
    Record present = GenericRecord.create(writeElement);
    present.setField("inner", "a");
    Record row = GenericRecord.create(writeSchema);
    row.setField("id", 1L);
    row.setField("arr", Lists.newArrayList(present, null));
    List<Record> genericRecords = List.of(row);
    writeGenericRecords(fileFormat, writeSchema, genericRecords);

    // element struct drops "inner" and projects only the added defaulted field
    Types.StructType readElement =
        Types.StructType.of(
            Types.NestedField.optional("added")
                .withId(5)
                .ofType(Types.StringType.get())
                .withInitialDefault(Literal.of("US"))
                .build());
    Schema expectedSchema =
        new Schema(
            idField,
            Types.NestedField.optional("arr")
                .withId(2)
                .ofType(Types.ListType.ofOptional(3, readElement))
                .build());

    readAndAssertEngineRecords(
        fileFormat,
        expectedSchema,
        genericRecords,
        record -> {
          Record withDefault = GenericRecord.create(readElement);
          withDefault.setField("added", "US");
          Record expected = GenericRecord.create(expectedSchema);
          expected.setField("id", record.getField("id"));
          // present element reads the default, null element stays null
          expected.setField("arr", Lists.newArrayList(withDefault, null));
          return expected;
        });
  }

  @ParameterizedTest
  @FieldSource("FILE_FORMATS")
  void testArrayNullAndEmpty(FileFormat fileFormat) throws IOException {
    assumeSupports(fileFormat, FEATURE_READER_DEFAULT);

    Types.NestedField idField = Types.NestedField.required(1, "id", Types.LongType.get());
    Types.StructType writeElement =
        Types.StructType.of(Types.NestedField.required(4, "inner", Types.StringType.get()));
    Schema writeSchema =
        new Schema(
            idField,
            Types.NestedField.optional("arr")
                .withId(2)
                .ofType(Types.ListType.ofOptional(3, writeElement))
                .build());

    assumeSupportedTypes(fileFormat, writeSchema);
    Record nullList = GenericRecord.create(writeSchema);
    nullList.setField("id", 1L);
    nullList.setField("arr", null);
    Record emptyList = GenericRecord.create(writeSchema);
    emptyList.setField("id", 2L);
    emptyList.setField("arr", Lists.newArrayList());
    List<Record> genericRecords = List.of(nullList, emptyList);
    writeGenericRecords(fileFormat, writeSchema, genericRecords);

    // element struct projects only a default, so the list reads through the presence column
    Types.StructType readElement =
        Types.StructType.of(
            Types.NestedField.optional("added")
                .withId(5)
                .ofType(Types.StringType.get())
                .withInitialDefault(Literal.of("US"))
                .build());
    Schema expectedSchema =
        new Schema(
            idField,
            Types.NestedField.optional("arr")
                .withId(2)
                .ofType(Types.ListType.ofOptional(3, readElement))
                .build());

    readAndAssertEngineRecords(
        fileFormat,
        expectedSchema,
        genericRecords,
        record -> {
          Record expected = GenericRecord.create(expectedSchema);
          expected.setField("id", record.getField("id"));
          // a null list stays null and an empty list stays empty
          expected.setField("arr", record.getField("arr"));
          return expected;
        });
  }

  @ParameterizedTest
  @FieldSource("FILE_FORMATS")
  void testMapValueDefault(FileFormat fileFormat) throws IOException {
    assumeSupports(fileFormat, FEATURE_READER_DEFAULT);

    Types.NestedField idField = Types.NestedField.required(1, "id", Types.LongType.get());
    Types.StructType writeValue =
        Types.StructType.of(Types.NestedField.required(5, "inner", Types.StringType.get()));
    Schema writeSchema =
        new Schema(
            idField,
            Types.NestedField.optional("map")
                .withId(2)
                .ofType(Types.MapType.ofOptional(3, 4, Types.StringType.get(), writeValue))
                .build());

    assumeSupportedTypes(fileFormat, writeSchema);

    Record present = GenericRecord.create(writeValue);
    present.setField("inner", "a");
    Map<String, Record> writtenMap = Maps.newLinkedHashMap();
    writtenMap.put("k1", present);
    writtenMap.put("k2", null);
    Record row = GenericRecord.create(writeSchema);
    row.setField("id", 1L);
    row.setField("map", writtenMap);
    List<Record> genericRecords = List.of(row);
    writeGenericRecords(fileFormat, writeSchema, genericRecords);

    // value struct drops "inner" and projects only the added defaulted field
    Types.StructType readValue =
        Types.StructType.of(
            Types.NestedField.optional("added")
                .withId(6)
                .ofType(Types.StringType.get())
                .withInitialDefault(Literal.of("US"))
                .build());
    Schema expectedSchema =
        new Schema(
            idField,
            Types.NestedField.optional("map")
                .withId(2)
                .ofType(Types.MapType.ofOptional(3, 4, Types.StringType.get(), readValue))
                .build());

    readAndAssertEngineRecords(
        fileFormat,
        expectedSchema,
        genericRecords,
        record -> {
          Record withDefault = GenericRecord.create(readValue);
          withDefault.setField("added", "US");
          Map<String, Record> expectedMap = Maps.newLinkedHashMap();
          // present value reads the default, null value stays null
          expectedMap.put("k1", withDefault);
          expectedMap.put("k2", null);
          Record expected = GenericRecord.create(expectedSchema);
          expected.setField("id", record.getField("id"));
          expected.setField("map", expectedMap);
          return expected;
        });
  }

  @ParameterizedTest
  @FieldSource("FILE_FORMATS")
  void testMapNullAndEmpty(FileFormat fileFormat) throws IOException {
    assumeSupports(fileFormat, FEATURE_READER_DEFAULT);

    Types.NestedField idField = Types.NestedField.required(1, "id", Types.LongType.get());
    Types.StructType writeValue =
        Types.StructType.of(Types.NestedField.required(5, "inner", Types.StringType.get()));
    Schema writeSchema =
        new Schema(
            idField,
            Types.NestedField.optional("map")
                .withId(2)
                .ofType(Types.MapType.ofOptional(3, 4, Types.StringType.get(), writeValue))
                .build());

    assumeSupportedTypes(fileFormat, writeSchema);

    Record nullMap = GenericRecord.create(writeSchema);
    nullMap.setField("id", 1L);
    nullMap.setField("map", null);
    Record emptyMap = GenericRecord.create(writeSchema);
    emptyMap.setField("id", 2L);
    emptyMap.setField("map", Maps.newLinkedHashMap());
    List<Record> genericRecords = List.of(nullMap, emptyMap);
    writeGenericRecords(fileFormat, writeSchema, genericRecords);

    // value struct projects only a default, so the map reads through the presence column
    Types.StructType readValue =
        Types.StructType.of(
            Types.NestedField.optional("added")
                .withId(6)
                .ofType(Types.StringType.get())
                .withInitialDefault(Literal.of("US"))
                .build());
    Schema expectedSchema =
        new Schema(
            idField,
            Types.NestedField.optional("map")
                .withId(2)
                .ofType(Types.MapType.ofOptional(3, 4, Types.StringType.get(), readValue))
                .build());

    readAndAssertEngineRecords(
        fileFormat,
        expectedSchema,
        genericRecords,
        record -> {
          Record expected = GenericRecord.create(expectedSchema);
          expected.setField("id", record.getField("id"));
          // a null map stays null and an empty map stays empty
          expected.setField("map", record.getField("map"));
          return expected;
        });
  }

  @ParameterizedTest
  @FieldSource("FILE_FORMATS")
  void testMissingRequiredWithoutDefault(FileFormat fileFormat) throws IOException {
    assumeSupports(fileFormat, FEATURE_READER_DEFAULT);

    Schema writeSchema = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()));

    List<Record> genericRecords = RandomGenericData.generate(writeSchema, 10, 1L);
    writeGenericRecords(fileFormat, writeSchema, genericRecords);

    Schema expectedSchema =
        new Schema(
            Types.NestedField.required(1, "id", Types.LongType.get()),
            Types.NestedField.required("missing_str")
                .withId(6)
                .ofType(Types.StringType.get())
                .withDoc("Missing required field with no default")
                .build());

    assertThatThrownBy(
            () ->
                readAndAssertEngineRecords(
                    fileFormat, expectedSchema, genericRecords, record -> record))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Missing required field: missing_str");
  }

  @ParameterizedTest
  @FieldSource("FILE_FORMATS")
  void testPrimitiveDefaultValues(FileFormat fileFormat) throws IOException {
    assumeSupports(fileFormat, FEATURE_READER_DEFAULT);

    Schema writeSchema = DataGenerators.PrimitiveDefaults.WRITE_SCHEMA;
    Schema readSchema = filterUnsupported(fileFormat, DataGenerators.PrimitiveDefaults.READ_SCHEMA);

    List<Record> sourceRecords = RandomGenericData.generate(writeSchema, 10, 1L);
    writeGenericRecords(fileFormat, writeSchema, sourceRecords);

    readAndAssertEngineRecords(
        fileFormat,
        readSchema,
        sourceRecords,
        record -> {
          Record expected = GenericRecord.create(readSchema);
          expected.setField("id", record.getField("id"));
          for (Types.NestedField field : readSchema.columns()) {
            if (!field.name().equals("id")) {
              expected.setField(
                  field.name(),
                  GenericDataUtil.internalToGeneric(field.type(), field.initialDefault()));
            }
          }

          return expected;
        });
  }

  @ParameterizedTest
  @FieldSource("FILE_FORMATS")
  void testPrimitiveDefaultValuesNotApplied(FileFormat fileFormat) throws IOException {
    assumeSupports(fileFormat, FEATURE_READER_DEFAULT);

    Schema readSchema = filterUnsupported(fileFormat, DataGenerators.PrimitiveDefaults.READ_SCHEMA);

    List<Record> sourceRecords = RandomGenericData.generate(readSchema, 10, 1L);
    writeGenericRecords(fileFormat, readSchema, sourceRecords);

    readAndAssertEngineRecords(fileFormat, readSchema, sourceRecords, record -> record);
  }

  @ParameterizedTest
  @FieldSource("FILE_FORMATS")
  void testReaderBuilderRecordsPerBatchNotSupported(FileFormat fileFormat) throws IOException {
    assumeThat(supportsBatchReads())
        .as(engineType().getSimpleName() + " supports batch reads")
        .isFalse();

    DataGenerator dataGenerator = new DataGenerators.DefaultSchema();
    Schema schema = dataGenerator.schema();
    List<Record> genericRecords = dataGenerator.generateRecords();
    writeGenericRecords(fileFormat, schema, genericRecords);

    InputFile inputFile = encryptedFile.encryptingOutputFile().toInputFile();
    assertThatThrownBy(
            () ->
                FormatModelRegistry.readBuilder(fileFormat, engineType(), inputFile)
                    .recordsPerBatch(100))
        .hasMessageContaining("Batch reading is not supported")
        .isInstanceOf(UnsupportedOperationException.class);
  }

  @ParameterizedTest
  @FieldSource("FILE_FORMATS")
  void testReaderBuilderRecordsPerBatch(FileFormat fileFormat) throws IOException {
    assumeThat(supportsBatchReads())
        .as(engineType().getSimpleName() + " does not support batch reads")
        .isTrue();

    DataGenerator dataGenerator = new DataGenerators.DefaultSchema();
    Schema schema = dataGenerator.schema();
    List<Record> genericRecords = dataGenerator.generateRecords(1000);
    writeGenericRecords(fileFormat, schema, genericRecords);

    InputFile inputFile = encryptedFile.encryptingOutputFile().toInputFile();
    List<T> readRecords;
    try (CloseableIterable<T> reader =
        FormatModelRegistry.readBuilder(fileFormat, engineType(), inputFile)
            .project(schema)
            .recordsPerBatch(100)
            .build()) {
      readRecords = ImmutableList.copyOf(reader);
    }

    for (T batch : readRecords) {
      assertThat(countRows(List.of(batch))).isLessThanOrEqualTo(100);
    }

    assertThat(countRows(readRecords)).isEqualTo(genericRecords.size());
  }

  @ParameterizedTest
  @FieldSource("FILE_FORMATS")
  void testDataWriterMetricsCollection(FileFormat fileFormat) throws IOException {
    DataGenerator dataGenerator = new DataGenerators.DefaultSchema();
    Schema schema = dataGenerator.schema();

    List<Record> genericRecords = dataGenerator.generateRecords();
    DataFile dataFile = writeGenericRecords(fileFormat, schema, genericRecords);

    assertCounts(fileFormat, schema, genericRecords, dataFile);
    assertBounds(fileFormat, schema, genericRecords, dataFile);
    assertColumnSize(fileFormat, dataFile);
  }

  @ParameterizedTest
  @FieldSource("FILE_FORMATS")
  void testDataWriterGeospatialBounds(FileFormat fileFormat) throws IOException {
    assumeSupports(fileFormat, FEATURE_GEOSPATIAL);
    assumeSupports(fileFormat, FEATURE_COLUMN_LEVEL_METRICS);

    Schema schema = new DataGenerators.Geometry().schema();

    // The spatial lower/upper bounds are the corners of the bounding box over all values, so no
    // single value needs to sit at a corner. Points are chosen so the expected corners differ from
    // every input point, and the optional column exercises a skipped null.
    List<Record> records =
        List.of(
            GenericRecord.create(schema)
                .copy("geometry_col", wkbPoint(1.0, 4.0), "geometry_opt_col", wkbPoint(-3.0, 7.0)),
            GenericRecord.create(schema)
                .copy("geometry_col", wkbPoint(5.0, 2.0), "geometry_opt_col", null),
            GenericRecord.create(schema)
                .copy("geometry_col", wkbPoint(3.0, 6.0), "geometry_opt_col", wkbPoint(2.0, -1.0)));

    DataFile dataFile = writeGenericRecords(fileFormat, schema, records);

    Type geometryType = schema.findType("geometry_col");

    // Required column box: min corner (1, 2), max corner (5, 6).
    assertGeospatialBound(
        geometryType, dataFile.lowerBounds().get(1), GeospatialBound.createXY(1.0, 2.0));
    assertGeospatialBound(
        geometryType, dataFile.upperBounds().get(1), GeospatialBound.createXY(5.0, 6.0));

    // Optional column box over the two non-null values: min corner (-3, -1), max corner (2, 7).
    assertGeospatialBound(
        geometryType, dataFile.lowerBounds().get(2), GeospatialBound.createXY(-3.0, -1.0));
    assertGeospatialBound(
        geometryType, dataFile.upperBounds().get(2), GeospatialBound.createXY(2.0, 7.0));
  }

  @ParameterizedTest
  @FieldSource("FILE_FORMATS")
  void testDataWriterMetricsWithNoneMode(FileFormat fileFormat) throws IOException {
    DataGenerator dataGenerator = new DataGenerators.DefaultSchema();
    Schema schema = dataGenerator.schema();

    MetricsConfig noneConfig = config(schema, MetricsModes.None.get());
    List<Record> genericRecords = dataGenerator.generateRecords();
    DataFile dataFile = writeGenericRecords(fileFormat, schema, genericRecords, noneConfig);

    assertCountsNull(schema, dataFile);
    assertBoundsNull(schema, dataFile);
    assertColumnSizeEmpty(fileFormat, dataFile);
  }

  @ParameterizedTest
  @FieldSource("FILE_FORMATS")
  void testDataWriterMetricsWithCountsMode(FileFormat fileFormat) throws IOException {
    DataGenerator dataGenerator = new DataGenerators.DefaultSchema();
    Schema schema = dataGenerator.schema();
    MetricsConfig countsConfig = config(schema, MetricsModes.Counts.get());
    List<Record> genericRecords = dataGenerator.generateRecords();
    DataFile dataFile = writeGenericRecords(fileFormat, schema, genericRecords, countsConfig);

    // In the counts mode, valueCounts and nullValueCounts should be present, while lowerBounds and
    // upperBounds should be null.
    assertCounts(fileFormat, schema, genericRecords, dataFile);
    assertBoundsNull(schema, dataFile);
    assertColumnSize(fileFormat, dataFile);
  }

  @ParameterizedTest
  @FieldSource("FILE_FORMATS")
  void testDataWriterMetricsWithTruncateMode(FileFormat fileFormat) throws IOException {
    int truncateLength = 5;
    Schema schema =
        new Schema(
            Types.NestedField.required(1, "col_str", Types.StringType.get()),
            Types.NestedField.required(2, "col_int", Types.IntegerType.get()));

    List<Record> records = Lists.newArrayList();
    records.add(GenericRecord.create(schema).copy("col_str", "abcdefghij", "col_int", 10));
    records.add(GenericRecord.create(schema).copy("col_str", "abcdezyxwv", "col_int", 20));
    records.add(GenericRecord.create(schema).copy("col_str", "abcdeAAAAA", "col_int", 5));

    assertTruncateBoundsForFirstColumn(
        fileFormat,
        schema,
        records,
        truncateLength,
        FEATURE_COLUMN_LEVEL_METRICS,
        (lower, upper) -> {
          // Lower bound: "abcdeAAAAA" truncated to "abcde"
          CharSequence actualLower = Conversions.fromByteBuffer(Types.StringType.get(), lower);
          assertThat(actualLower.toString()).hasSize(truncateLength);
          assertThat(actualLower.toString()).isEqualTo("abcde");

          // Upper bound: "abcdezyxwv" truncated and incremented to "abcdf"
          CharSequence actualUpper = Conversions.fromByteBuffer(Types.StringType.get(), upper);
          assertThat(actualUpper.toString()).hasSize(truncateLength);
          assertThat(actualUpper.toString()).isEqualTo("abcdf");
        });
  }

  @ParameterizedTest
  @FieldSource("FILE_FORMATS")
  void testDataWriterMetricsWithTruncateModeForBinary(FileFormat fileFormat) throws IOException {
    int truncateLength = 5;
    Schema schema =
        new Schema(
            Types.NestedField.required(1, "col_bin", Types.BinaryType.get()),
            Types.NestedField.required(2, "col_int", Types.IntegerType.get()));

    List<Record> records = Lists.newArrayList();
    records.add(
        GenericRecord.create(schema)
            .copy(
                "col_bin",
                ByteBuffer.wrap(
                    new byte[] {0x1, 0x2, 0x3, 0x4, 0x5, 0x6, 0x7, 0x8, 0x9, 0x10, 0xA, 0xB}),
                "col_int",
                10));

    assertTruncateBoundsForFirstColumn(
        fileFormat,
        schema,
        records,
        truncateLength,
        FEATURE_COLUMN_METRICS_TRUNCATE_BINARY,
        (lower, upper) -> {
          ByteBuffer actualLower = Conversions.fromByteBuffer(Types.BinaryType.get(), lower);
          ByteBuffer actualUpper = Conversions.fromByteBuffer(Types.BinaryType.get(), upper);

          ByteBuffer expectedLower = ByteBuffer.wrap(new byte[] {0x1, 0x2, 0x3, 0x4, 0x5});
          ByteBuffer expectedUpper = ByteBuffer.wrap(new byte[] {0x1, 0x2, 0x3, 0x4, 0x6});

          assertThat(actualLower).isEqualTo(expectedLower);
          assertThat(actualUpper).isEqualTo(expectedUpper);
        });
  }

  @ParameterizedTest
  @FieldSource("FILE_FORMATS")
  void testEqualityDeleteWriterMetricsCollection(FileFormat fileFormat) throws IOException {
    DataGenerator dataGenerator = new DataGenerators.DefaultSchema();
    Schema schema = dataGenerator.schema();
    FileWriterBuilder<EqualityDeleteWriter<Record>, Object> writerBuilder =
        FormatModelRegistry.equalityDeleteWriteBuilder(fileFormat, Record.class, encryptedFile);

    EqualityDeleteWriter<Record> writer =
        writerBuilder
            .schema(schema)
            .spec(PartitionSpec.unpartitioned())
            .equalityFieldIds(1)
            .build();

    List<Record> genericRecords = dataGenerator.generateRecords();

    try (writer) {
      genericRecords.forEach(writer::write);
    }

    DeleteFile deleteFile = writer.toDeleteFile();

    assertCounts(fileFormat, schema, genericRecords, deleteFile);
    assertBounds(fileFormat, schema, genericRecords, deleteFile);
    assertColumnSize(fileFormat, deleteFile);
  }

  @ParameterizedTest
  @FieldSource("FILE_FORMATS")
  void testPositionDeleteWriterMetricsSingleFile(FileFormat fileFormat) throws IOException {
    // Single file reference: counts are removed but bounds are preserved.
    List<PositionDelete<T>> deletes =
        ImmutableList.of(
            PositionDelete.<T>create().set("d-file-1.file", 0L),
            PositionDelete.<T>create().set("d-file-1.file", 5L),
            PositionDelete.<T>create().set("d-file-1.file", 3L));

    DeleteFile deleteFile = writePositionDeletes(fileFormat, deletes);
    assertPositionDeleteMetrics(fileFormat, deletes, deleteFile, true /* checkBounds */);
  }

  @ParameterizedTest
  @FieldSource("FILE_FORMATS")
  void testPositionDeleteWriterMetricsMultipleFiles(FileFormat fileFormat) throws IOException {
    // Multiple file references: both counts and bounds are removed.
    List<PositionDelete<T>> deletes =
        ImmutableList.of(
            PositionDelete.<T>create().set("d-file-1.file", 0L),
            PositionDelete.<T>create().set("d-file-1.file", 5L),
            PositionDelete.<T>create().set("d-file-2.file", 3L));

    DeleteFile deleteFile = writePositionDeletes(fileFormat, deletes);
    assertPositionDeleteMetrics(fileFormat, deletes, deleteFile, false /* checkBounds */);
  }

  @ParameterizedTest
  @FieldSource("FILE_FORMATS")
  void testDataWriterMetricsWithPerColumnMode(FileFormat fileFormat) throws IOException {
    DataGenerator dataGenerator = new DataGenerators.DefaultSchema();
    Schema schema = dataGenerator.schema();

    // Default mode is "counts", col_b is overridden to "full", col_a is overridden to "none"
    MetricsConfig perColumnConfig =
        config(
            schema,
            MetricsModes.Counts.get(),
            ImmutableMap.of("col_b", MetricsModes.Full.get(), "col_a", MetricsModes.None.get()));

    List<Record> genericRecords = dataGenerator.generateRecords();
    DataFile dataFile = writeGenericRecords(fileFormat, schema, genericRecords, perColumnConfig);

    // col_a: mode=none -> no valueCounts, nullValueCounts, bounds
    Schema noneSchema = new Schema(schema.findField("col_a"));
    assertCountsNull(noneSchema, dataFile);
    assertBoundsNull(noneSchema, dataFile);

    // col_b: mode=full -> valueCounts, nullValueCounts, and bounds all present
    Schema fullSchema = new Schema(schema.findField("col_b"));
    assertCounts(fileFormat, fullSchema, genericRecords, dataFile);
    assertBounds(fileFormat, fullSchema, project(genericRecords, fullSchema), dataFile);

    // col_c, col_d, col_e: mode=counts (default) -> valueCounts and nullValueCounts present,
    // but no bounds
    Schema countsSchema =
        new Schema(schema.findField("col_c"), schema.findField("col_d"), schema.findField("col_e"));
    assertCounts(fileFormat, countsSchema, genericRecords, dataFile);
    assertBoundsNull(countsSchema, dataFile);
  }

  @ParameterizedTest
  @FieldSource("FILE_FORMATS")
  void testDataWriterNanMetrics(FileFormat fileFormat) throws IOException {
    Schema schema = new DataGenerators.FloatDoubleSchema().schema();

    List<Record> records = Lists.newArrayList();
    records.add(
        GenericRecord.create(schema).copy("col_float", Float.NaN, "col_double", Double.NaN));
    records.add(
        GenericRecord.create(schema).copy("col_float", Float.NaN, "col_double", Double.NaN));
    records.add(GenericRecord.create(schema).copy("col_float", 1.0F, "col_double", 10.0D));
    records.add(GenericRecord.create(schema).copy("col_float", 5.0F, "col_double", 50.0D));
    records.add(GenericRecord.create(schema).copy("col_float", 3.0F, "col_double", 30.0D));

    DataFile dataFile = writeGenericRecords(fileFormat, schema, records);

    assertCounts(fileFormat, schema, records, dataFile);
    assertBounds(fileFormat, schema, records, dataFile);
    assertNanCounts(fileFormat, schema, records, dataFile);
  }

  @ParameterizedTest
  @FieldSource("FILE_FORMATS")
  void testDataWriterNanSortingOrder(FileFormat fileFormat) throws IOException {
    Schema schema = new DataGenerators.FloatDoubleSchema().schema();

    List<Record> records = Lists.newArrayList();
    records.add(
        GenericRecord.create(schema).copy("col_float", Float.NaN, "col_double", Double.NaN));
    records.add(
        GenericRecord.create(schema)
            .copy("col_float", Float.NEGATIVE_INFINITY, "col_double", Double.NEGATIVE_INFINITY));
    records.add(GenericRecord.create(schema).copy("col_float", -1.0F, "col_double", -1.0D));
    records.add(GenericRecord.create(schema).copy("col_float", -0.0F, "col_double", -0.0D));
    records.add(GenericRecord.create(schema).copy("col_float", 0.0F, "col_double", 0.0D));
    records.add(GenericRecord.create(schema).copy("col_float", 1.0F, "col_double", 1.0D));
    records.add(
        GenericRecord.create(schema)
            .copy("col_float", Float.POSITIVE_INFINITY, "col_double", Double.POSITIVE_INFINITY));
    records.add(
        GenericRecord.create(schema).copy("col_float", Float.NaN, "col_double", Double.NaN));

    DataFile dataFile = writeGenericRecords(fileFormat, schema, records);

    // Bounds should exclude NaN: float/double lower = -Infinity, upper = +Infinity
    assertBounds(fileFormat, schema, records, dataFile);
    assertNanCounts(fileFormat, schema, records, dataFile);
  }

  @ParameterizedTest
  @FieldSource("FILE_FORMATS")
  void testDataWriterNegativeZeroBounds(FileFormat fileFormat) throws IOException {
    Schema schema = new DataGenerators.FloatDoubleSchema().schema();

    List<Record> records = Lists.newArrayList();
    records.add(GenericRecord.create(schema).copy("col_float", -0.0F, "col_double", -0.0D));
    records.add(GenericRecord.create(schema).copy("col_float", 0.0F, "col_double", 0.0D));

    DataFile dataFile = writeGenericRecords(fileFormat, schema, records);
    assertBounds(fileFormat, schema, records, dataFile);
  }

  @ParameterizedTest
  @FieldSource("FILE_FORMATS")
  void testReadMetadataColumnFilePath(FileFormat fileFormat) throws IOException {

    DataGenerator dataGenerator = new DataGenerators.DefaultSchema();
    Schema schema = dataGenerator.schema();
    List<Record> genericRecords = dataGenerator.generateRecords();
    writeGenericRecords(fileFormat, schema, genericRecords);

    String filePath = "test-data-file.parquet";
    Schema projectionSchema = new Schema(MetadataColumns.FILE_PATH);

    Map<Integer, Object> idToConstant =
        ImmutableMap.of(MetadataColumns.FILE_PATH.fieldId(), filePath);

    readAndAssertMetadataColumn(
        fileFormat,
        projectionSchema,
        idToConstant,
        genericRecords,
        ignored ->
            GenericRecord.create(projectionSchema)
                .copy(MetadataColumns.FILE_PATH.name(), filePath));
  }

  @ParameterizedTest
  @FieldSource("FILE_FORMATS")
  void testReadMetadataColumnSpecId(FileFormat fileFormat) throws IOException {

    DataGenerator dataGenerator = new DataGenerators.DefaultSchema();
    Schema schema = dataGenerator.schema();
    List<Record> genericRecords = dataGenerator.generateRecords();
    writeGenericRecords(fileFormat, schema, genericRecords);

    int specId = 0;
    Schema projectionSchema = new Schema(MetadataColumns.SPEC_ID);

    Map<Integer, Object> idToConstant = ImmutableMap.of(MetadataColumns.SPEC_ID.fieldId(), specId);

    readAndAssertMetadataColumn(
        fileFormat,
        projectionSchema,
        idToConstant,
        genericRecords,
        ignored ->
            GenericRecord.create(projectionSchema).copy(MetadataColumns.SPEC_ID.name(), specId));
  }

  @ParameterizedTest
  @FieldSource("FILE_FORMATS")
  void testReadMetadataColumnRowPosition(FileFormat fileFormat) throws IOException {

    DataGenerator dataGenerator = new DataGenerators.DefaultSchema();
    Schema schema = dataGenerator.schema();
    List<Record> genericRecords = dataGenerator.generateRecords();
    writeGenericRecords(fileFormat, schema, genericRecords);

    Schema projectionSchema = new Schema(MetadataColumns.ROW_POSITION);

    readAndAssertMetadataColumn(
        fileFormat,
        projectionSchema,
        null,
        genericRecords,
        (position, ignored) ->
            GenericRecord.create(projectionSchema)
                .copy(MetadataColumns.ROW_POSITION.name(), (long) position));
  }

  @ParameterizedTest
  @FieldSource("FILE_FORMATS")
  protected void testReadMetadataColumnIsDeleted(FileFormat fileFormat) throws IOException {
    DataGenerator dataGenerator = new DataGenerators.DefaultSchema();
    Schema schema = dataGenerator.schema();
    List<Record> genericRecords = dataGenerator.generateRecords();
    writeGenericRecords(fileFormat, schema, genericRecords);

    Schema projectionSchema = new Schema(MetadataColumns.IS_DELETED);

    readAndAssertMetadataColumn(
        fileFormat,
        projectionSchema,
        null,
        genericRecords,
        ignored ->
            GenericRecord.create(projectionSchema).copy(MetadataColumns.IS_DELETED.name(), false));
  }

  @ParameterizedTest
  @FieldSource("FILE_FORMATS")
  protected void testReadMetadataColumnRowLineage(FileFormat fileFormat) throws IOException {
    DataGenerator dataGenerator = new DataGenerators.DefaultSchema();
    Schema schema = dataGenerator.schema();
    List<Record> genericRecords = dataGenerator.generateRecords();
    writeGenericRecords(fileFormat, schema, genericRecords);

    long baseRowId = 100L;
    long fileSeqNumber = 5L;
    Schema projectionSchema =
        new Schema(MetadataColumns.ROW_ID, MetadataColumns.LAST_UPDATED_SEQUENCE_NUMBER);

    Map<Integer, Object> idToConstant =
        ImmutableMap.of(
            MetadataColumns.ROW_ID.fieldId(), baseRowId,
            MetadataColumns.LAST_UPDATED_SEQUENCE_NUMBER.fieldId(), fileSeqNumber);

    readAndAssertMetadataColumn(
        fileFormat,
        projectionSchema,
        idToConstant,
        genericRecords,
        (position, ignored) ->
            GenericRecord.create(projectionSchema)
                .copy(
                    MetadataColumns.ROW_ID.name(),
                    baseRowId + position,
                    MetadataColumns.LAST_UPDATED_SEQUENCE_NUMBER.name(),
                    fileSeqNumber));
  }

  @ParameterizedTest
  @FieldSource("FILE_FORMATS")
  protected void testReadMetadataColumnRowLineageExistingValues(FileFormat fileFormat)
      throws IOException {
    DataGenerator dataGenerator = new DataGenerators.DefaultSchema();
    Schema dataSchema = dataGenerator.schema();

    Schema writeSchema = MetadataColumns.schemaWithRowLineage(dataSchema);

    List<Record> baseRecords = dataGenerator.generateRecords();
    List<Record> writeRecords = Lists.newArrayListWithExpectedSize(baseRecords.size());
    for (int i = 0; i < baseRecords.size(); i++) {
      Record base = baseRecords.get(i);
      Record rec = copy(base, dataSchema, writeSchema);

      if (i % 2 == 0) {
        rec.setField(MetadataColumns.ROW_ID.name(), 555L + i);
        rec.setField(MetadataColumns.LAST_UPDATED_SEQUENCE_NUMBER.name(), 7L);
      } else {
        rec.setField(MetadataColumns.ROW_ID.name(), null);
        rec.setField(MetadataColumns.LAST_UPDATED_SEQUENCE_NUMBER.name(), null);
      }

      writeRecords.add(rec);
    }

    DataWriter<Record> writer =
        FormatModelRegistry.dataWriteBuilder(fileFormat, Record.class, encryptedFile)
            .schema(writeSchema)
            .spec(PartitionSpec.unpartitioned())
            .build();

    try (writer) {
      writeRecords.forEach(writer::write);
    }

    long baseRowId = 100L;
    long fileSeqNumber = 5L;
    Schema projectionSchema =
        new Schema(MetadataColumns.ROW_ID, MetadataColumns.LAST_UPDATED_SEQUENCE_NUMBER);

    Map<Integer, Object> idToConstant =
        ImmutableMap.of(
            MetadataColumns.ROW_ID.fieldId(), baseRowId,
            MetadataColumns.LAST_UPDATED_SEQUENCE_NUMBER.fieldId(), fileSeqNumber);

    // Expected results:
    // - Even rows (explicit values): _row_id = 555+i, _last_updated_sequence_number = 7
    // - Odd rows (null values): _row_id = baseRowId+pos, _last_updated_sequence_number =
    // fileSeqNumber
    readAndAssertMetadataColumn(
        fileFormat,
        projectionSchema,
        idToConstant,
        baseRecords,
        (position, ignored) -> {
          if (position % 2 == 0) {
            return GenericRecord.create(projectionSchema)
                .copy(
                    MetadataColumns.ROW_ID.name(),
                    555L + position,
                    MetadataColumns.LAST_UPDATED_SEQUENCE_NUMBER.name(),
                    7L);
          } else {
            return GenericRecord.create(projectionSchema)
                .copy(
                    MetadataColumns.ROW_ID.name(),
                    baseRowId + position,
                    MetadataColumns.LAST_UPDATED_SEQUENCE_NUMBER.name(),
                    fileSeqNumber);
          }
        });
  }

  @ParameterizedTest
  @FieldSource("FILE_FORMATS")
  void readMetadataColumnLastUpdatedTimestamp(FileFormat fileFormat) throws IOException {
    DataGenerator dataGenerator = new DataGenerators.DefaultSchema();
    List<Record> genericRecords = dataGenerator.generateRecords();
    writeGenericRecords(fileFormat, dataGenerator.schema(), genericRecords);

    long fileTimestampMicros = 1_700_000_000_123_456L;
    Schema projectionSchema = new Schema(MetadataColumns.LAST_UPDATED_TIMESTAMP);

    readAndAssertMetadataColumn(
        fileFormat,
        projectionSchema,
        ImmutableMap.of(MetadataColumns.LAST_UPDATED_TIMESTAMP.fieldId(), fileTimestampMicros),
        genericRecords,
        ignored ->
            GenericRecord.create(projectionSchema)
                .copy(
                    MetadataColumns.LAST_UPDATED_TIMESTAMP.name(),
                    DateTimeUtil.timestamptzFromMicros(fileTimestampMicros)));
  }

  @ParameterizedTest
  @FieldSource("FILE_FORMATS")
  void readMetadataColumnLastUpdatedTimestampExistingValues(FileFormat fileFormat)
      throws IOException {
    assumeThat(fileFormat)
        .as("ORC files do not store _last_updated_timestamp")
        .isNotEqualTo(FileFormat.ORC);
    DataGenerator dataGenerator = new DataGenerators.DefaultSchema();
    Schema dataSchema = dataGenerator.schema();
    Schema writeSchema =
        TypeUtil.join(dataSchema, new Schema(MetadataColumns.LAST_UPDATED_TIMESTAMP));

    long fileTimestampMicros = 1_700_000_000_123_456L;
    OffsetDateTime storedTimestamp = DateTimeUtil.timestamptzFromMicros(fileTimestampMicros - 1);

    List<Record> baseRecords = dataGenerator.generateRecords();
    List<Record> writeRecords = Lists.newArrayListWithExpectedSize(baseRecords.size());
    for (int i = 0; i < baseRecords.size(); i++) {
      Record rec = copy(baseRecords.get(i), dataSchema, writeSchema);
      rec.setField(
          MetadataColumns.LAST_UPDATED_TIMESTAMP.name(), i % 2 == 0 ? storedTimestamp : null);
      writeRecords.add(rec);
    }

    writeGenericRecords(fileFormat, writeSchema, writeRecords);

    Schema projectionSchema = new Schema(MetadataColumns.LAST_UPDATED_TIMESTAMP);

    readAndAssertMetadataColumn(
        fileFormat,
        projectionSchema,
        ImmutableMap.of(MetadataColumns.LAST_UPDATED_TIMESTAMP.fieldId(), fileTimestampMicros),
        baseRecords,
        (position, ignored) ->
            GenericRecord.create(projectionSchema)
                .copy(
                    MetadataColumns.LAST_UPDATED_TIMESTAMP.name(),
                    position % 2 == 0
                        ? storedTimestamp
                        : DateTimeUtil.timestamptzFromMicros(fileTimestampMicros)));
  }

  @ParameterizedTest
  @FieldSource("FILE_FORMATS")
  void readMetadataColumnLastUpdatedTimestampWithoutFileTimestamp(FileFormat fileFormat)
      throws IOException {
    assumeThat(fileFormat == FileFormat.ORC && supportsBatchReads())
        .as("Vectorized ORC cannot read a metadata column absent from the file without a constant")
        .isFalse();
    DataGenerator dataGenerator = new DataGenerators.DefaultSchema();
    List<Record> genericRecords = dataGenerator.generateRecords();
    writeGenericRecords(fileFormat, dataGenerator.schema(), genericRecords);

    Schema projectionSchema = new Schema(MetadataColumns.LAST_UPDATED_TIMESTAMP);

    readAndAssertMetadataColumn(
        fileFormat,
        projectionSchema,
        ImmutableMap.of(), // no file timestamp, as in pre-v4 snapshots
        genericRecords,
        ignored -> GenericRecord.create(projectionSchema));
  }

  @ParameterizedTest
  @FieldSource("FILE_FORMATS")
  void readMetadataColumnLastUpdatedTimestampExistingValuesWithoutFileTimestamp(
      FileFormat fileFormat) throws IOException {
    assumeThat(fileFormat)
        .as("ORC files do not store _last_updated_timestamp")
        .isNotEqualTo(FileFormat.ORC);
    DataGenerator dataGenerator = new DataGenerators.DefaultSchema();
    Schema dataSchema = dataGenerator.schema();
    Schema writeSchema =
        TypeUtil.join(dataSchema, new Schema(MetadataColumns.LAST_UPDATED_TIMESTAMP));

    OffsetDateTime storedTimestamp = DateTimeUtil.timestamptzFromMicros(1_700_000_000_123_456L);

    List<Record> baseRecords = dataGenerator.generateRecords();
    List<Record> writeRecords = Lists.newArrayListWithExpectedSize(baseRecords.size());
    for (Record baseRecord : baseRecords) {
      Record rec = copy(baseRecord, dataSchema, writeSchema);
      rec.setField(MetadataColumns.LAST_UPDATED_TIMESTAMP.name(), storedTimestamp);
      writeRecords.add(rec);
    }

    writeGenericRecords(fileFormat, writeSchema, writeRecords);

    Schema projectionSchema = new Schema(MetadataColumns.LAST_UPDATED_TIMESTAMP);

    assertThatThrownBy(
            () -> {
              try (CloseableIterable<T> reader =
                  readBuilder(fileFormat, encryptedFile.encryptingOutputFile().toInputFile())
                      .project(projectionSchema)
                      .build()) {
                ImmutableList.copyOf(reader);
              }
            })
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage(
            "Cannot read %s: the file stores the column but has no snapshot timestamp to inherit",
            MetadataColumns.LAST_UPDATED_TIMESTAMP.name());
  }

  @ParameterizedTest
  @FieldSource("FILE_FORMATS")
  void readMetadataColumnRowIdExistingValuesWithoutFileFirstRowId(FileFormat fileFormat)
      throws IOException {
    assumeThat(fileFormat)
        .as("ORC readers do not validate the inherited _row_id inputs")
        .isNotEqualTo(FileFormat.ORC);
    DataGenerator dataGenerator = new DataGenerators.DefaultSchema();
    Schema dataSchema = dataGenerator.schema();
    Schema writeSchema = TypeUtil.join(dataSchema, new Schema(MetadataColumns.ROW_ID));

    List<Record> baseRecords = dataGenerator.generateRecords();
    List<Record> writeRecords = Lists.newArrayListWithExpectedSize(baseRecords.size());
    for (Record baseRecord : baseRecords) {
      Record rec = copy(baseRecord, dataSchema, writeSchema);
      rec.setField(MetadataColumns.ROW_ID.name(), 555L);
      writeRecords.add(rec);
    }

    writeGenericRecords(fileFormat, writeSchema, writeRecords);

    Schema projectionSchema = new Schema(MetadataColumns.ROW_ID);

    assertThatThrownBy(
            () -> {
              try (CloseableIterable<T> reader =
                  readBuilder(fileFormat, encryptedFile.encryptingOutputFile().toInputFile())
                      .project(projectionSchema)
                      .build()) {
                ImmutableList.copyOf(reader);
              }
            })
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage(
            "Cannot read %s: the file stores the column but has no first row ID to inherit",
            MetadataColumns.ROW_ID.name());
  }

  @ParameterizedTest
  @FieldSource("FILE_FORMATS")
  void readMetadataColumnLastUpdatedSequenceNumberExistingValuesWithoutFileDataSequenceNumber(
      FileFormat fileFormat) throws IOException {
    assumeThat(fileFormat)
        .as("ORC readers do not validate the inherited _last_updated_sequence_number inputs")
        .isNotEqualTo(FileFormat.ORC);
    DataGenerator dataGenerator = new DataGenerators.DefaultSchema();
    Schema dataSchema = dataGenerator.schema();
    Schema writeSchema =
        TypeUtil.join(dataSchema, new Schema(MetadataColumns.LAST_UPDATED_SEQUENCE_NUMBER));

    List<Record> baseRecords = dataGenerator.generateRecords();
    List<Record> writeRecords = Lists.newArrayListWithExpectedSize(baseRecords.size());
    for (Record baseRecord : baseRecords) {
      Record rec = copy(baseRecord, dataSchema, writeSchema);
      rec.setField(MetadataColumns.LAST_UPDATED_SEQUENCE_NUMBER.name(), 7L);
      writeRecords.add(rec);
    }

    writeGenericRecords(fileFormat, writeSchema, writeRecords);

    Schema projectionSchema =
        new Schema(MetadataColumns.ROW_ID, MetadataColumns.LAST_UPDATED_SEQUENCE_NUMBER);

    assertThatThrownBy(
            () -> {
              try (CloseableIterable<T> reader =
                  readBuilder(fileFormat, encryptedFile.encryptingOutputFile().toInputFile())
                      .project(projectionSchema)
                      .idToConstant(
                          convertConstantsToEngine(
                              projectionSchema,
                              ImmutableMap.of(MetadataColumns.ROW_ID.fieldId(), 100L)))
                      .build()) {
                ImmutableList.copyOf(reader);
              }
            })
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage(
            "Cannot read %s: the file stores the column but has no data sequence number to inherit",
            MetadataColumns.LAST_UPDATED_SEQUENCE_NUMBER.name());
  }

  @ParameterizedTest
  @FieldSource("FILE_FORMATS")
  void testReadMetadataColumnPartitionIdentity(FileFormat fileFormat) throws IOException {

    DataGenerator dataGenerator = new DataGenerators.DefaultSchema();
    PartitionSpec spec = PartitionSpec.builderFor(dataGenerator.schema()).identity("col_a").build();

    Types.StructType partitionType = spec.partitionType();
    PartitionData partitionData = new PartitionData(partitionType);
    partitionData.set(0, "test_col_a");

    DataWriter<Record> writer =
        FormatModelRegistry.dataWriteBuilder(fileFormat, Record.class, encryptedFile)
            .schema(dataGenerator.schema())
            .spec(PartitionSpec.unpartitioned())
            .build();

    List<Record> records = dataGenerator.generateRecords();
    try (writer) {
      records.forEach(writer::write);
    }

    Types.NestedField partitionField =
        Types.NestedField.optional(
            MetadataColumns.PARTITION_COLUMN_ID,
            MetadataColumns.PARTITION_COLUMN_NAME,
            partitionType,
            MetadataColumns.PARTITION_COLUMN_DOC);
    Schema projectionSchema = new Schema(partitionField);

    Map<Integer, Object> idToConstant =
        ImmutableMap.of(MetadataColumns.PARTITION_COLUMN_ID, partitionData);

    Record partitionRecord = structLikeToRecord(partitionData, partitionType);
    readAndAssertMetadataColumn(
        fileFormat,
        projectionSchema,
        idToConstant,
        records,
        ignored ->
            GenericRecord.create(projectionSchema)
                .copy(MetadataColumns.PARTITION_COLUMN_NAME, partitionRecord));
  }

  @ParameterizedTest
  @FieldSource("FILE_FORMATS")
  void testReadMetadataColumnPartitionEvolutionAddColumn(FileFormat fileFormat) throws IOException {
    DataGenerator dataGenerator = new DataGenerators.DefaultSchema();
    Schema dataSchema = dataGenerator.schema();

    // Old spec: partition by col_a only (spec id = 0)
    PartitionSpec oldSpec = PartitionSpec.builderFor(dataSchema).identity("col_a").build();

    // New spec: partition by col_a + col_b (spec id = 1, simulates partition evolution)
    PartitionSpec newSpec =
        PartitionSpec.builderFor(dataSchema)
            .withSpecId(1)
            .identity("col_a")
            .identity("col_b")
            .build();

    // Partition data for the old file (only col_a is set, col_b is absent)
    PartitionData oldPartitionData = new PartitionData(oldSpec.partitionType());
    oldPartitionData.set(0, "test_data");

    // Write data using the old spec
    DataWriter<Record> writer =
        FormatModelRegistry.dataWriteBuilder(fileFormat, Record.class, encryptedFile)
            .schema(dataSchema)
            .spec(PartitionSpec.unpartitioned())
            .build();

    List<Record> records = dataGenerator.generateRecords();

    try (writer) {
      records.forEach(writer::write);
    }

    Types.StructType unifiedPartitionType = newSpec.partitionType();

    // Build projection schema with PARTITION_COLUMN using the unified partition type
    Types.NestedField partitionField =
        Types.NestedField.optional(
            MetadataColumns.PARTITION_COLUMN_ID,
            MetadataColumns.PARTITION_COLUMN_NAME,
            unifiedPartitionType,
            MetadataColumns.PARTITION_COLUMN_DOC);
    Schema projectionSchema = new Schema(partitionField);

    Map<Integer, Object> idToConstant =
        ImmutableMap.of(MetadataColumns.PARTITION_COLUMN_ID, oldPartitionData);

    Record partitionRecord = structLikeToRecord(oldPartitionData, unifiedPartitionType);
    readAndAssertMetadataColumn(
        fileFormat,
        projectionSchema,
        idToConstant,
        records,
        ignored ->
            GenericRecord.create(projectionSchema)
                .copy(MetadataColumns.PARTITION_COLUMN_NAME, partitionRecord));
  }

  @ParameterizedTest
  @FieldSource("FILE_FORMATS")
  void testReadMetadataColumnPartitionEvolutionRemoveColumn(FileFormat fileFormat)
      throws IOException {
    DataGenerator dataGenerator = new DataGenerators.DefaultSchema();
    Schema dataSchema = dataGenerator.schema();

    PartitionSpec oldSpec =
        PartitionSpec.builderFor(dataSchema).identity("col_a").identity("col_b").build();

    PartitionSpec newSpec =
        PartitionSpec.builderFor(dataSchema).withSpecId(1).identity("col_a").build();

    // Partition data for the old file (both col_a and col_b are set)
    PartitionData oldPartitionData = new PartitionData(oldSpec.partitionType());
    oldPartitionData.set(0, "test_col_a");
    oldPartitionData.set(1, 1);

    DataWriter<Record> writer =
        FormatModelRegistry.dataWriteBuilder(fileFormat, Record.class, encryptedFile)
            .schema(dataSchema)
            .spec(PartitionSpec.unpartitioned())
            .build();

    List<Record> records = dataGenerator.generateRecords();

    try (writer) {
      records.forEach(writer::write);
    }

    // Use the new spec's partition type for projection (only col_a remains after evolution)
    // This simulates reading an old file from the perspective of the new spec
    Types.StructType newPartitionType = newSpec.partitionType();
    Types.NestedField partitionField =
        Types.NestedField.optional(
            MetadataColumns.PARTITION_COLUMN_ID,
            MetadataColumns.PARTITION_COLUMN_NAME,
            newPartitionType,
            MetadataColumns.PARTITION_COLUMN_DOC);
    Schema projectionSchema = new Schema(partitionField);

    Map<Integer, Object> idToConstant =
        ImmutableMap.of(MetadataColumns.PARTITION_COLUMN_ID, oldPartitionData);

    Record partitionRecord = structLikeToRecord(oldPartitionData, newPartitionType);
    readAndAssertMetadataColumn(
        fileFormat,
        projectionSchema,
        idToConstant,
        records,
        ignored ->
            GenericRecord.create(projectionSchema)
                .copy(MetadataColumns.PARTITION_COLUMN_NAME, partitionRecord));
  }

  protected void readAndAssertGenericRecords(
      FileFormat fileFormat,
      Schema schema,
      List<Record> sourceRecords,
      Function<Record, Record> transform)
      throws IOException {
    readAndAssertGenericRecords(fileFormat, schema, sourceRecords.stream().map(transform).toList());
  }

  /**
   * Schema evolution: Adding column (reading with wider schema). Write with DefaultSchema, read
   * with additional optional columns. The new columns should be filled with null values.
   */
  @ParameterizedTest
  @FieldSource("FILE_FORMATS")
  void testSchemaEvolutionAddColumn(FileFormat fileFormat) throws IOException {
    DataGenerator dataGenerator = new DataGenerators.DefaultSchema();
    Schema writeSchema = dataGenerator.schema();

    List<Record> genericRecords = dataGenerator.generateRecords();
    writeGenericRecords(fileFormat, writeSchema, genericRecords);

    List<Types.NestedField> evolvedColumns = Lists.newArrayList(writeSchema.columns());

    int maxFieldId =
        writeSchema.columns().stream().mapToInt(Types.NestedField::fieldId).max().orElse(0);
    evolvedColumns.add(
        Types.NestedField.optional("new_string_col")
            .withId(maxFieldId + 1)
            .ofType(Types.StringType.get())
            .build());
    evolvedColumns.add(
        Types.NestedField.optional("new_int_col")
            .withId(maxFieldId + 2)
            .ofType(Types.IntegerType.get())
            .build());
    Schema readSchema = new Schema(evolvedColumns);
    readAndAssertEngineRecords(
        fileFormat,
        readSchema,
        genericRecords,
        record -> {
          Record expected = copy(record, writeSchema, readSchema);

          expected.setField("new_string_col", null);
          expected.setField("new_int_col", null);
          return expected;
        });
  }

  /**
   * Schema evolution: Projection / Removing column (reading with narrower schema). Write with
   * DefaultSchema, read with only a subset of columns (skipping middle columns).
   */
  @ParameterizedTest
  @FieldSource("FILE_FORMATS")
  void testSchemaEvolutionProjection(FileFormat fileFormat) throws IOException {
    DataGenerator dataGenerator = new DataGenerators.DefaultSchema();
    Schema writeSchema = dataGenerator.schema();

    List<Record> genericRecords = dataGenerator.generateRecords();
    writeGenericRecords(fileFormat, writeSchema, genericRecords);

    List<Types.NestedField> writeColumns = writeSchema.columns();
    assumeThat(writeColumns).hasSizeGreaterThanOrEqualTo(2);
    Schema projectedSchema =
        new Schema(writeColumns.get(0), writeColumns.get(writeColumns.size() - 1));

    readAndAssertEngineRecords(
        fileFormat, projectedSchema, project(genericRecords, projectedSchema), Function.identity());
  }

  @ParameterizedTest
  @FieldSource("FILE_FORMATS")
  void testSchemaEvolutionDropAndReAddSameNameColumn(FileFormat fileFormat) throws IOException {

    DataGenerator dataGenerator = new DataGenerators.DefaultSchema();
    Schema writeSchema = dataGenerator.schema();

    List<Record> genericRecords = dataGenerator.generateRecords();
    writeGenericRecords(fileFormat, writeSchema, genericRecords);

    // Remove col_b and add a new col_b with a different field ID
    Schema readSchema =
        new Schema(
            Types.NestedField.required(1, "col_a", Types.StringType.get()),
            Types.NestedField.optional(6, "col_b", Types.IntegerType.get()),
            Types.NestedField.required(3, "col_c", Types.LongType.get()),
            Types.NestedField.required(4, "col_d", Types.FloatType.get()),
            Types.NestedField.required(5, "col_e", Types.DoubleType.get()));

    readAndAssertEngineRecords(
        fileFormat,
        readSchema,
        genericRecords,
        record -> {
          Record expected = GenericRecord.create(readSchema);
          expected.setField("col_a", record.getField("col_a"));
          expected.setField("col_b", null);
          expected.setField("col_c", record.getField("col_c"));
          expected.setField("col_d", record.getField("col_d"));
          expected.setField("col_e", record.getField("col_e"));
          return expected;
        });
  }

  @ParameterizedTest
  @FieldSource("FILE_FORMATS")
  void testSchemaEvolutionTypePromotionIntToLong(FileFormat fileFormat) throws IOException {
    runTypePromotionCheck(
        fileFormat,
        Types.IntegerType.get(),
        Types.LongType.get(),
        value -> value == null ? null : ((Integer) value).longValue());
  }

  @ParameterizedTest
  @FieldSource("FILE_FORMATS")
  void testSchemaEvolutionTypePromotionFloatToDouble(FileFormat fileFormat) throws IOException {
    runTypePromotionCheck(
        fileFormat,
        Types.FloatType.get(),
        Types.DoubleType.get(),
        value -> value == null ? null : ((Float) value).doubleValue());
  }

  @ParameterizedTest
  @FieldSource("FILE_FORMATS")
  void testSchemaEvolutionTypePromotionDecimalPrecision(FileFormat fileFormat) throws IOException {
    runTypePromotionCheck(
        fileFormat, Types.DecimalType.of(9, 2), Types.DecimalType.of(18, 2), Function.identity());
  }

  /**
   * Schema evolution: Reorder columns. Write with DefaultSchema {col_a, col_b, col_c, col_d,
   * col_e}, read with reordered schema {col_e, col_c, col_a, col_d, col_b}.
   */
  @ParameterizedTest
  @FieldSource("FILE_FORMATS")
  void testSchemaEvolutionReorderColumns(FileFormat fileFormat) throws IOException {
    DataGenerator dataGenerator = new DataGenerators.DefaultSchema();
    Schema writeSchema = dataGenerator.schema();

    List<Record> genericRecords = dataGenerator.generateRecords();
    writeGenericRecords(fileFormat, writeSchema, genericRecords);

    Schema reorderedSchema =
        new Schema(
            Types.NestedField.required(5, "col_e", Types.DoubleType.get()),
            Types.NestedField.required(3, "col_c", Types.LongType.get()),
            Types.NestedField.required(1, "col_a", Types.StringType.get()),
            Types.NestedField.required(4, "col_d", Types.FloatType.get()),
            Types.NestedField.required(2, "col_b", Types.IntegerType.get()));

    readAndAssertEngineRecords(
        fileFormat, reorderedSchema, project(genericRecords, reorderedSchema), Function.identity());
  }

  /**
   * Schema evolution: Rename column. Write with DefaultSchema where col_b has field ID 2. Read with
   * a schema where the same field ID 2 is renamed to "column_b". Since Iceberg binds by field ID,
   * the renamed column should still read the original data correctly.
   */
  @ParameterizedTest
  @FieldSource("FILE_FORMATS")
  void testSchemaEvolutionRenameColumn(FileFormat fileFormat) throws IOException {
    DataGenerator dataGenerator = new DataGenerators.DefaultSchema();
    Schema writeSchema = dataGenerator.schema();

    List<Record> genericRecords = dataGenerator.generateRecords();
    writeGenericRecords(fileFormat, writeSchema, genericRecords);

    // rename col_b(id=2) -> column_b, col_d(id=4) -> column_d
    Schema renamedSchema =
        new Schema(
            Types.NestedField.required(1, "col_a", Types.StringType.get()),
            Types.NestedField.required(2, "column_b", Types.IntegerType.get()),
            Types.NestedField.required(3, "col_c", Types.LongType.get()),
            Types.NestedField.required(4, "column_d", Types.FloatType.get()),
            Types.NestedField.required(5, "col_e", Types.DoubleType.get()));

    readAndAssertEngineRecords(
        fileFormat,
        renamedSchema,
        genericRecords,
        record -> {
          Record expected = GenericRecord.create(renamedSchema);
          expected.setField("col_a", record.getField("col_a"));
          expected.setField("column_b", record.getField("col_b"));
          expected.setField("col_c", record.getField("col_c"));
          expected.setField("column_d", record.getField("col_d"));
          expected.setField("col_e", record.getField("col_e"));
          return expected;
        });
  }

  /**
   * Schema evolution: Required → Optional. Write with DefaultSchema where all columns are required.
   * Read with a schema where some columns are changed to optional. Iceberg allows widening required
   * to optional. The data should still be read correctly.
   */
  @ParameterizedTest
  @FieldSource("FILE_FORMATS")
  void testSchemaEvolutionRequiredToOptional(FileFormat fileFormat) throws IOException {
    DataGenerator dataGenerator = new DataGenerators.DefaultSchema();
    Schema writeSchema = dataGenerator.schema();

    List<Record> genericRecords = dataGenerator.generateRecords();
    writeGenericRecords(fileFormat, writeSchema, genericRecords);

    // change col_b and col_d to optional
    Schema readSchema =
        new Schema(
            Types.NestedField.required(1, "col_a", Types.StringType.get()),
            Types.NestedField.optional(2, "col_b", Types.IntegerType.get()),
            Types.NestedField.required(3, "col_c", Types.LongType.get()),
            Types.NestedField.optional(4, "col_d", Types.FloatType.get()),
            Types.NestedField.required(5, "col_e", Types.DoubleType.get()));

    readAndAssertEngineRecords(
        fileFormat, readSchema, project(genericRecords, readSchema), Function.identity());
  }

  /**
   * Schema evolution: Read with empty projection. Write with DefaultSchema, read with an empty
   * schema (no columns). The reader should return the correct number of rows but with no data
   * columns.
   */
  @ParameterizedTest
  @FieldSource("FILE_FORMATS")
  void testSchemaEvolutionEmptyProjection(FileFormat fileFormat) throws IOException {
    DataGenerator dataGenerator = new DataGenerators.DefaultSchema();
    Schema writeSchema = dataGenerator.schema();

    List<Record> genericRecords = dataGenerator.generateRecords();
    writeGenericRecords(fileFormat, writeSchema, genericRecords);

    Schema emptySchema = new Schema();

    InputFile inputFile = encryptedFile.encryptingOutputFile().toInputFile();
    List<T> readRecords;
    try (CloseableIterable<T> reader =
        readBuilder(fileFormat, inputFile).project(emptySchema).build()) {
      readRecords = ImmutableList.copyOf(reader);
    }

    assertThat(countRows(readRecords)).isEqualTo(genericRecords.size());
  }

  @ParameterizedTest
  @FieldSource("FILE_FORMATS")
  void testReadFileWithoutFieldIdsUsingNameMapping(FileFormat fileFormat) throws IOException {
    DataGenerator dataGenerator = new DataGenerators.DefaultSchema();
    Schema icebergSchema = dataGenerator.schema();

    List<Record> genericRecords = dataGenerator.generateRecords();

    // Write the file WITHOUT Iceberg field IDs (as an external writer would).
    FileFormatTestSupport.forFormat(fileFormat)
        .writeRecordsWithoutFieldIds(
            encryptedFile.encryptingOutputFile(), icebergSchema, genericRecords);

    NameMapping nameMapping = MappingUtil.create(icebergSchema);

    InputFile inputFile = encryptedFile.encryptingOutputFile().toInputFile();

    try (CloseableIterable<T> reader =
        readBuilder(fileFormat, inputFile)
            .project(icebergSchema)
            .withNameMapping(nameMapping)
            .build()) {
      assertRecordsEqual(icebergSchema, genericRecords, reader);
    }
  }

  protected void readAndAssertGenericRecords(
      FileFormat fileFormat, Schema schema, List<Record> expected) throws IOException {
    InputFile inputFile = encryptedFile.encryptingOutputFile().toInputFile();
    List<Record> readRecords;
    try (CloseableIterable<Record> reader =
        FormatModelRegistry.readBuilder(fileFormat, Record.class, inputFile)
            .project(schema)
            .build()) {
      readRecords = ImmutableList.copyOf(reader);
    }

    DataTestHelpers.assertEquals(schema.asStruct(), expected, readRecords);
  }

  private DataFile writeGenericRecords(FileFormat fileFormat, Schema schema, List<Record> records)
      throws IOException {
    return writeGenericRecords(fileFormat, schema, records, null);
  }

  private DataFile writeGenericRecords(
      FileFormat fileFormat, Schema schema, List<Record> records, MetricsConfig metricsConfig)
      throws IOException {
    FileWriterBuilder<DataWriter<Record>, Object> writerBuilder =
        FormatModelRegistry.dataWriteBuilder(fileFormat, Record.class, encryptedFile);

    if (metricsConfig != null) {
      writerBuilder.metricsConfig(metricsConfig);
    }

    DataWriter<Record> writer =
        writerBuilder.schema(schema).spec(PartitionSpec.unpartitioned()).build();

    try (writer) {
      records.forEach(writer::write);
    }

    DataFile dataFile = writer.toDataFile();
    assertThat(dataFile).isNotNull();
    assertThat(dataFile.recordCount()).isEqualTo(records.size());
    assertThat(dataFile.format()).isEqualTo(fileFormat);

    return dataFile;
  }

  protected List<T> convertToEngineRecords(List<Record> records, Schema schema) {
    return records.stream().map(r -> convertToEngine(r, schema)).toList();
  }

  protected static void assumeSupports(FileFormat fileFormat, String feature) {
    assumeThat(MISSING_FEATURES.getOrDefault(fileFormat, new String[] {})).doesNotContain(feature);
  }

  protected static boolean supportsGenerator(FileFormat fileFormat, DataGenerator generator) {
    Schema schema = generator.schema();
    return supportsTypes(fileFormat, schema, VARIANT_TYPE_IDS, FEATURE_VARIANT)
        && supportsTypes(fileFormat, schema, GEOSPATIAL_TYPE_IDS, FEATURE_GEOSPATIAL);
  }

  /**
   * Returns whether the format can handle the gated types the schema uses: either the schema uses
   * none of them, or the format supports the feature that gates them.
   */
  private static boolean supportsTypes(
      FileFormat fileFormat, Schema schema, Set<Type.TypeID> typeIds, String feature) {
    return !usesAnyType(schema.asStruct(), typeIds) || supportsFeature(fileFormat, feature);
  }

  private static boolean usesAnyType(Type type, Set<Type.TypeID> typeIds) {
    return TypeUtil.find(type, nested -> typeIds.contains(nested.typeId())) != null;
  }

  /**
   * Returns whether the given file format supports the specified feature.
   *
   * <p>The check is based on {@link #MISSING_FEATURES}. Features not listed as missing for a format
   * are treated as supported.
   *
   * <p>Prefer this method over {@link #assumeSupports(FileFormat, String)} when only part of a test
   * should be skipped conditionally. Unlike {@code assumeSupports}, this method does not abort the
   * entire test via an assumption failure; it returns {@code false} so callers can skip only
   * feature-specific assertions while still validating shared behavior.
   *
   * @param fileFormat the file format under test
   * @param feature the feature name
   * @return {@code true} if the feature is supported by the format; {@code false} otherwise
   */
  private static boolean supportsFeature(FileFormat fileFormat, String feature) {
    String[] missing = MISSING_FEATURES.getOrDefault(fileFormat, new String[] {});
    return !Arrays.asList(missing).contains(feature);
  }

  private DataFile writeRecordsForSplit(FileFormat fileFormat, Schema schema, List<Record> records)
      throws IOException {

    String splitSizeProperty = FileFormatTestSupport.forFormat(fileFormat).splitSizeProperty();
    DataWriter<Record> writer =
        FormatModelRegistry.dataWriteBuilder(fileFormat, Record.class, encryptedFile)
            .schema(schema)
            .spec(PartitionSpec.unpartitioned())
            .set(splitSizeProperty, "1")
            .build();

    try (writer) {
      records.forEach(writer::write);
    }

    DataFile dataFile = writer.toDataFile();
    List<Long> splitOffsets = dataFile.splitOffsets();
    assertThat(splitOffsets)
        .as(
            "Expected multiple split offsets. "
                + "If this fails, the file did not produce multiple splits. "
                + "Try reducing the split size property (see writeRecordsForSplit) "
                + "or increasing the number of records written.")
        .hasSizeGreaterThan(1);

    assertThat(dataFile.format()).isEqualTo(fileFormat);
    return dataFile;
  }

  private static void assertCounts(
      FileFormat fileFormat, Schema schema, List<Record> genericRecords, ContentFile<?> file) {
    if (!supportsFeature(fileFormat, FEATURE_COLUMN_LEVEL_METRICS)) {
      return;
    }

    Map<Integer, Long> valueCounts = file.valueCounts();
    Map<Integer, Long> nullValueCounts = file.nullValueCounts();
    for (Types.NestedField field : schema.columns()) {
      if (field.type().isPrimitiveType()) {
        assertThat(valueCounts).containsKey(field.fieldId());
        assertThat(nullValueCounts).containsKey(field.fieldId());

        long nullCount =
            genericRecords.stream().filter(r -> r.getField(field.name()) == null).count();

        assertThat(valueCounts.get(field.fieldId())).isEqualTo(genericRecords.size());
        assertThat(nullValueCounts.get(field.fieldId())).isEqualTo(nullCount);
      }
    }
  }

  private static void assertBounds(
      FileFormat fileFormat, Schema schema, List<Record> genericRecords, ContentFile<?> file) {
    if (!supportsFeature(fileFormat, FEATURE_COLUMN_LEVEL_METRICS)) {
      return;
    }

    Preconditions.checkArgument(
        !genericRecords.isEmpty(), "assertBounds requires non-empty records");

    Map<Integer, ByteBuffer> lowerBounds = file.lowerBounds();
    Map<Integer, ByteBuffer> upperBounds = file.upperBounds();

    InternalRecordWrapper wrapper = new InternalRecordWrapper(genericRecords.get(0).struct());
    List<StructLike> wrappedRecords =
        genericRecords.stream().map(r -> (StructLike) wrapper.copyFor(r)).toList();

    List<Types.NestedField> columns = schema.columns();
    for (int i = 0; i < columns.size(); i++) {
      Types.NestedField field = columns.get(i);
      if (!field.type().isPrimitiveType()) {
        continue;
      }

      assertThat(lowerBounds).containsKey(field.fieldId());
      assertThat(upperBounds).containsKey(field.fieldId());

      ByteBuffer lowerBuffer = lowerBounds.get(field.fieldId());
      ByteBuffer upperBuffer = upperBounds.get(field.fieldId());
      Comparator<Object> cmp = Comparators.forType(field.type().asPrimitiveType());

      Object[] minMax = computeMinMax(wrappedRecords, i, cmp);
      Object expectedMin = minMax[0];
      Object expectedMax = minMax[1];

      // String bounds may be truncated by the writer, so assert containment rather than equality.
      boolean truncatable = field.type().typeId() == Type.TypeID.STRING;

      if (expectedMin != null) {
        assertThat(lowerBuffer).isNotNull();
        Object actualLower = Conversions.fromByteBuffer(field.type(), lowerBuffer);
        if (truncatable) {
          assertThat(cmp.compare(actualLower, expectedMin)).isLessThanOrEqualTo(0);
        } else {
          assertThat(cmp.compare(actualLower, expectedMin)).isEqualTo(0);
        }
      }

      if (expectedMax != null) {
        assertThat(upperBuffer).isNotNull();
        Object actualUpper = Conversions.fromByteBuffer(field.type(), upperBuffer);
        if (truncatable) {
          assertThat(cmp.compare(actualUpper, expectedMax)).isGreaterThanOrEqualTo(0);
        } else {
          assertThat(cmp.compare(actualUpper, expectedMax)).isEqualTo(0);
        }
      }
    }
  }

  private static Object[] computeMinMax(List<StructLike> records, int pos, Comparator<Object> cmp) {
    Object min = null;
    Object max = null;
    for (StructLike record : records) {
      Object value = record.get(pos, Object.class);
      if (value == null) {
        continue;
      }

      if (value instanceof Float && ((Float) value).isNaN()) {
        continue;
      }

      if (value instanceof Double && ((Double) value).isNaN()) {
        continue;
      }

      if (min == null || cmp.compare(value, min) < 0) {
        min = value;
      }

      if (max == null || cmp.compare(value, max) > 0) {
        max = value;
      }
    }

    return new Object[] {min, max};
  }

  private static ByteBuffer wkbPoint(double xCoord, double yCoord) {
    return ByteBuffer.wrap(RandomUtil.wkbPoint(xCoord, yCoord));
  }

  private static void assertGeospatialBound(Type type, ByteBuffer bound, GeospatialBound expected) {
    assertThat((Object) Conversions.fromByteBuffer(type, bound)).isEqualTo(expected);
  }

  private static void assertBoundsNull(Schema schema, ContentFile<?> file) {
    Map<Integer, ByteBuffer> lowerBounds = file.lowerBounds();
    Map<Integer, ByteBuffer> upperBounds = file.upperBounds();
    for (Types.NestedField field : schema.columns()) {
      if (field.type().isPrimitiveType()) {
        assertMetricMissing(lowerBounds, field, "lower bounds");
        assertMetricMissing(upperBounds, field, "upper bounds");
      }
    }
  }

  private static void assertColumnSize(FileFormat fileFormat, ContentFile<?> file) {
    if (!supportsFeature(fileFormat, FEATURE_COLUMN_LEVEL_METRICS)) {
      return;
    }

    assertThat(file.columnSizes()).isNotNull().isNotEmpty();
  }

  private static void assertColumnSizeEmpty(FileFormat fileFormat, ContentFile<?> file) {
    if (!supportsFeature(fileFormat, FEATURE_COLUMN_LEVEL_METRICS)) {
      return;
    }

    assertThat(file.columnSizes()).isEmpty();
  }

  private static void assertCountsNull(Schema schema, ContentFile<?> file) {
    Map<Integer, Long> valueCounts = file.valueCounts();
    Map<Integer, Long> nullValueCounts = file.nullValueCounts();
    for (Types.NestedField field : schema.columns()) {
      if (field.type().isPrimitiveType()) {
        assertMetricMissing(valueCounts, field, "value counts");
        assertMetricMissing(nullValueCounts, field, "null value counts");
      }
    }
  }

  private static <T> void assertMetricMissing(
      Map<Integer, T> metrics, Types.NestedField field, String metricName) {
    if (metrics != null) {
      assertThat(metrics)
          .as("%s should not contain field '%s' (id=%s)", metricName, field.name(), field.fieldId())
          .doesNotContainKey(field.fieldId());
    }
  }

  private static void assertNanCounts(
      FileFormat fileFormat, Schema schema, List<Record> records, ContentFile<?> file) {
    if (!supportsFeature(fileFormat, FEATURE_COLUMN_LEVEL_METRICS)) {
      return;
    }

    Map<Integer, Long> nanValueCounts = file.nanValueCounts();
    assertThat(nanValueCounts).isNotNull();

    for (Types.NestedField field : schema.columns()) {
      if (field.type().typeId() == Type.TypeID.FLOAT
          || field.type().typeId() == Type.TypeID.DOUBLE) {
        long expectedNanCount =
            records.stream()
                .map(r -> r.getField(field.name()))
                .filter(
                    v ->
                        (v instanceof Float && ((Float) v).isNaN())
                            || (v instanceof Double && ((Double) v).isNaN()))
                .count();
        assertThat(nanValueCounts.get(field.fieldId())).isEqualTo(expectedNanCount);
      }
    }
  }

  private DeleteFile writePositionDeletes(FileFormat fileFormat, List<PositionDelete<T>> deletes)
      throws IOException {
    FileWriterBuilder<PositionDeleteWriter<T>, ?> writerBuilder =
        FormatModelRegistry.positionDeleteWriteBuilder(fileFormat, encryptedFile);

    PositionDeleteWriter<T> writer = writerBuilder.spec(PartitionSpec.unpartitioned()).build();
    try (writer) {
      deletes.forEach(writer::write);
    }

    return writer.toDeleteFile();
  }

  private void assertPositionDeleteMetrics(
      FileFormat fileFormat,
      List<PositionDelete<T>> deletes,
      DeleteFile deleteFile,
      boolean checkBounds) {
    Schema positionDeleteSchema = DeleteSchemaUtil.pathPosSchema();

    assertThat(deleteFile).isNotNull();
    assertThat(deleteFile.recordCount()).isEqualTo(deletes.size());
    assertCountsNull(positionDeleteSchema, deleteFile);

    assumeSupports(fileFormat, FEATURE_COLUMN_LEVEL_METRICS);

    if (checkBounds) {
      // Single file reference: bounds are preserved
      List<Record> genericRecords =
          deletes.stream()
              .map(
                  d ->
                      GenericRecord.create(positionDeleteSchema)
                          .copy(
                              DELETE_FILE_PATH.name(), d.path(),
                              DELETE_FILE_POS.name(), d.pos()))
              .toList();
      assertBounds(fileFormat, positionDeleteSchema, genericRecords, deleteFile);
    } else {
      // Multiple file references: bounds are also removed
      assertBoundsNull(positionDeleteSchema, deleteFile);
    }
  }

  private MetricsConfig config(Schema schema, MetricsMode defaultMode) {
    return config(schema, defaultMode, ImmutableMap.of());
  }

  private MetricsConfig config(
      Schema schema, MetricsMode defaultMode, Map<String, MetricsMode> columnModes) {
    ImmutableMap.Builder<String, String> properties = ImmutableMap.builder();
    properties.put(TableProperties.DEFAULT_WRITE_METRICS_MODE, defaultMode.toString());
    columnModes.forEach(
        (column, mode) ->
            properties.put(
                TableProperties.METRICS_MODE_COLUMN_CONF_PREFIX + column, mode.toString()));

    TestTables.TestTable table =
        TestTables.create(
            tableDir, "test", schema, PartitionSpec.unpartitioned(), 3, properties.build());

    return MetricsConfig.forTable(table);
  }

  private void assertTruncateBoundsForFirstColumn(
      FileFormat fileFormat,
      Schema schema,
      List<Record> records,
      int truncateLength,
      String requiredFeature,
      BiConsumer<ByteBuffer, ByteBuffer> boundsAssertion)
      throws IOException {
    MetricsConfig truncateConfig = config(schema, MetricsModes.Truncate.withLength(truncateLength));

    DataFile dataFile = writeGenericRecords(fileFormat, schema, records, truncateConfig);
    assertCounts(fileFormat, schema, records, dataFile);

    if (!supportsFeature(fileFormat, requiredFeature)) {
      return;
    }

    Map<Integer, ByteBuffer> lowerBounds = dataFile.lowerBounds();
    Map<Integer, ByteBuffer> upperBounds = dataFile.upperBounds();

    assertThat(lowerBounds).containsKey(1);
    assertThat(upperBounds).containsKey(1);

    boundsAssertion.accept(lowerBounds.get(1), upperBounds.get(1));

    Schema intSchema = new Schema(schema.findField("col_int"));
    assertBounds(fileFormat, intSchema, project(records, intSchema), dataFile);

    assertThat(dataFile.columnSizes()).isNotNull().isNotEmpty();
  }

  private Map<Integer, Object> convertConstantsToEngine(
      Schema projectionSchema, Map<Integer, Object> idToConstant) {
    return idToConstant.entrySet().stream()
        .collect(
            ImmutableMap.toImmutableMap(
                Map.Entry::getKey,
                entry ->
                    convertConstantToEngine(
                        projectionSchema.findType(entry.getKey()), entry.getValue())));
  }

  static Record structLikeToRecord(StructLike structLike, Types.StructType structType) {
    Record record = GenericRecord.create(structType);
    int sourceSize = structLike.size();
    for (int i = 0; i < structType.fields().size(); i++) {
      if (i < sourceSize) {
        record.set(i, structLike.get(i, Object.class));
      } else {
        Types.NestedField field = structType.fields().get(i);
        record.set(i, field.initialDefault());
      }
    }

    return record;
  }

  private void readAndAssertMetadataColumn(
      FileFormat fileFormat,
      Schema projectionSchema,
      Map<Integer, Object> idToConstant,
      List<Record> sourceRecords,
      Function<Record, Record> transform)
      throws IOException {
    readAndAssertMetadataColumn(
        fileFormat, projectionSchema, idToConstant, sourceRecords.stream().map(transform).toList());
  }

  private void readAndAssertMetadataColumn(
      FileFormat fileFormat,
      Schema projectionSchema,
      Map<Integer, Object> idToConstant,
      List<Record> sourceRecords,
      BiFunction<Integer, Record, Record> transform)
      throws IOException {
    readAndAssertMetadataColumn(
        fileFormat,
        projectionSchema,
        idToConstant,
        IntStream.range(0, sourceRecords.size())
            .mapToObj(index -> transform.apply(index, sourceRecords.get(index)))
            .toList());
  }

  private void readAndAssertMetadataColumn(
      FileFormat fileFormat,
      Schema projectionSchema,
      Map<Integer, Object> idToConstant,
      List<Record> expectedRecords)
      throws IOException {

    InputFile inputFile = encryptedFile.encryptingOutputFile().toInputFile();
    ReadBuilder<T, ?> readerBuilder = readBuilder(fileFormat, inputFile).project(projectionSchema);

    if (idToConstant != null) {
      readerBuilder.idToConstant(convertConstantsToEngine(projectionSchema, idToConstant));
    }

    try (CloseableIterable<T> reader = readerBuilder.build()) {
      assertRecordsEqual(projectionSchema, expectedRecords, reader);
    }
  }

  private static Record copy(Record source, Schema sourceSchema, Schema targetSchema) {
    Record result = GenericRecord.create(targetSchema);
    for (Types.NestedField col : sourceSchema.columns()) {
      result.setField(col.name(), source.getField(col.name()));
    }

    return result;
  }

  private void runTypePromotionCheck(
      FileFormat fileFormat, Type fromType, Type toType, Function<Object, Object> promoteValue)
      throws IOException {
    String columnName = "col";
    Schema writeSchema = new Schema(Types.NestedField.required(1, columnName, fromType));
    Schema readSchema = new Schema(Types.NestedField.required(1, columnName, toType));

    List<Record> genericRecords = RandomGenericData.generate(writeSchema, 10, 1L);
    writeGenericRecords(fileFormat, writeSchema, genericRecords);

    readAndAssertEngineRecords(
        fileFormat,
        readSchema,
        genericRecords,
        record -> {
          Record expected = GenericRecord.create(readSchema);
          expected.setField(columnName, promoteValue.apply(record.getField(columnName)));
          return expected;
        });
  }

  protected void readAndAssertEngineRecords(
      FileFormat fileFormat,
      Schema readSchema,
      List<Record> sourceRecords,
      Function<Record, Record> converter)
      throws IOException {
    List<Record> expectedGenericRecords = sourceRecords.stream().map(converter).toList();
    InputFile inputFile = encryptedFile.encryptingOutputFile().toInputFile();

    try (CloseableIterable<T> reader =
        readBuilder(fileFormat, inputFile).project(readSchema).build()) {
      assertRecordsEqual(readSchema, expectedGenericRecords, reader);
    }
  }
}
