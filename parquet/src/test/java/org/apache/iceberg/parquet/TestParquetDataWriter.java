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
package org.apache.iceberg.parquet;

import static org.apache.iceberg.parquet.ParquetWritingTestUtils.createTempFile;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.security.SecureRandom;
import java.util.List;
import java.util.Optional;
import java.util.Random;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import java.util.function.UnaryOperator;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.FileContent;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.Files;
import org.apache.iceberg.InternalTestHelpers;
import org.apache.iceberg.MetricsConfig;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.TestTables;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetReaders;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.encryption.EncryptedFiles;
import org.apache.iceberg.io.BufferedFileAppender;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.DataWriter;
import org.apache.iceberg.io.FileAppender;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.io.PositionOutputStream;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableList;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.RandomUtil;
import org.apache.iceberg.variants.Variant;
import org.apache.iceberg.variants.VariantTestUtil;
import org.apache.iceberg.variants.VariantValue;
import org.apache.iceberg.variants.Variants;
import org.apache.parquet.ParquetReadOptions;
import org.apache.parquet.crypto.FileDecryptionProperties;
import org.apache.parquet.crypto.ParquetCryptoRuntimeException;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.ParquetReader;
import org.apache.parquet.hadoop.example.GroupReadSupport;
import org.apache.parquet.schema.GroupType;
import org.apache.parquet.schema.MessageType;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

public class TestParquetDataWriter {
  private static final Schema SCHEMA =
      new Schema(
          Types.NestedField.required(1, "id", Types.LongType.get()),
          Types.NestedField.optional(2, "data", Types.StringType.get()),
          Types.NestedField.optional(3, "binary", Types.BinaryType.get()));

  private static final Schema VARIANT_SHREDDING_SCHEMA =
      new Schema(
          Types.NestedField.required(1, "id", Types.LongType.get()),
          Types.NestedField.optional(2, "v", Types.VariantType.get()));

  private List<Record> records;

  @TempDir private Path temp;

  @BeforeEach
  public void createRecords() {
    GenericRecord record = GenericRecord.create(SCHEMA);

    ImmutableList.Builder<Record> builder = ImmutableList.builder();
    builder.add(record.copy(ImmutableMap.of("id", 1L, "data", "a")));
    builder.add(record.copy(ImmutableMap.of("id", 2L, "data", "b")));
    builder.add(record.copy(ImmutableMap.of("id", 3L, "data", "c")));
    builder.add(record.copy(ImmutableMap.of("id", 4L, "data", "d")));
    builder.add(record.copy(ImmutableMap.of("id", 5L, "data", "e")));

    this.records = builder.build();
  }

  @Test
  public void testDataWriter() throws IOException {
    testDataWriter(SCHEMA, (id, name) -> null);
  }

  @Test
  public void testGeospatialRoundTrip() throws IOException {
    Schema schema =
        new Schema(
            Types.NestedField.required(1, "id", Types.LongType.get()),
            Types.NestedField.optional(2, "geom", Types.GeometryType.crs84()),
            Types.NestedField.optional(3, "geog", Types.GeographyType.crs84()));

    GenericRecord record = GenericRecord.create(schema);
    ByteBuffer geom = wkbPoint(30, 10);
    ByteBuffer geog = wkbPoint(-5, 40);
    List<Record> geoRecords =
        ImmutableList.of(
            record.copy(ImmutableMap.of("id", 1L, "geom", geom, "geog", geog)),
            // geog is left null
            record.copy(ImmutableMap.of("id", 2L, "geom", wkbPoint(0, 0))),
            // both geo columns are left null
            record.copy(ImmutableMap.of("id", 3L)));

    OutputFile file = Files.localOutput(createTempFile(temp));
    DataWriter<Record> dataWriter =
        Parquet.writeData(file)
            .schema(schema)
            .createWriterFunc(GenericParquetWriter::create)
            .overwrite()
            .withSpec(PartitionSpec.unpartitioned())
            .build();
    try (dataWriter) {
      for (Record geoRecord : geoRecords) {
        dataWriter.write(geoRecord);
      }
    }

    DataFile dataFile = dataWriter.toDataFile();
    assertThat(dataFile.recordCount()).isEqualTo(geoRecords.size());

    List<Record> writtenRecords;
    try (CloseableIterable<Record> reader =
        Parquet.read(file.toInputFile())
            .project(schema)
            .createReaderFunc(fileSchema -> GenericParquetReaders.buildReader(schema, fileSchema))
            .build()) {
      writtenRecords = Lists.newArrayList(reader);
    }

    assertThat(writtenRecords).hasSameSizeAs(geoRecords);
    for (int i = 0; i < geoRecords.size(); i++) {
      assertThat(writtenRecords.get(i).getField("id")).isEqualTo(geoRecords.get(i).getField("id"));
      assertThat(writtenRecords.get(i).getField("geom"))
          .as("geometry WKB should round-trip unchanged")
          .isEqualTo(geoRecords.get(i).getField("geom"));
      assertThat(writtenRecords.get(i).getField("geog"))
          .as("geography WKB should round-trip unchanged")
          .isEqualTo(geoRecords.get(i).getField("geog"));
    }
  }

  private static ByteBuffer wkbPoint(double xCoord, double yCoord) {
    return ByteBuffer.wrap(RandomUtil.wkbPoint(xCoord, yCoord));
  }

  private void testDataWriter(Schema schema, VariantShreddingFunction variantShreddingFunc)
      throws IOException {
    OutputFile file = Files.localOutput(createTempFile(temp));

    SortOrder sortOrder = SortOrder.builderFor(schema).withOrderId(10).asc("id").build();

    DataWriter<Record> dataWriter =
        Parquet.writeData(file)
            .schema(schema)
            .createWriterFunc(GenericParquetWriter::create)
            .variantShreddingFunc(variantShreddingFunc)
            .overwrite()
            .withSpec(PartitionSpec.unpartitioned())
            .withSortOrder(sortOrder)
            .build();

    try (dataWriter) {
      for (Record record : records) {
        dataWriter.write(record);
      }
    }

    DataFile dataFile = dataWriter.toDataFile();

    assertThat(dataFile.format()).as("Format should be Parquet").isEqualTo(FileFormat.PARQUET);
    assertThat(dataFile.content()).as("Should be data file").isEqualTo(FileContent.DATA);
    assertThat(dataFile.recordCount()).as("Record count should match").isEqualTo(records.size());
    assertThat(dataFile.partition().size()).as("Partition should be empty").isEqualTo(0);
    assertThat((int) dataFile.sortOrderId())
        .as("Sort order should match")
        .isEqualTo(sortOrder.orderId());
    assertThat(dataFile.keyMetadata()).as("Key metadata should be null").isNull();

    List<Record> writtenRecords;
    try (CloseableIterable<Record> reader =
        Parquet.read(file.toInputFile())
            .project(schema)
            .createReaderFunc(fileSchema -> GenericParquetReaders.buildReader(schema, fileSchema))
            .build()) {
      writtenRecords = Lists.newArrayList(reader);
    }

    assertThat(writtenRecords).hasSameSizeAs(records);

    for (int i = 0; i < records.size(); i++) {
      InternalTestHelpers.assertEquals(schema.asStruct(), records.get(i), writtenRecords.get(i));
    }

    // Check physical Parquet schema if variant shredding function is provided
    Optional<Types.NestedField> variantField =
        schema.columns().stream()
            .filter(field -> field.type().equals(Types.VariantType.get()))
            .findFirst();

    if (variantField.isPresent() && variantShreddingFunc != null) {
      try (ParquetFileReader reader = ParquetFileReader.open(ParquetIO.file(file.toInputFile()))) {
        MessageType parquetSchema = reader.getFooter().getFileMetaData().getSchema();
        GroupType variantType = parquetSchema.getType(variantField.get().name()).asGroupType();

        assertThat(variantType.containsField("typed_value")).isTrue();
      }
    }
  }

  @SuppressWarnings("checkstyle:AvoidEscapedUnicodeCharacters")
  @Test
  public void testInvalidUpperBoundString() throws Exception {
    OutputFile file = Files.localOutput(createTempFile(temp));

    Table testTable =
        TestTables.create(
            createTempFile(temp),
            "test_invalid_string_bound",
            SCHEMA,
            PartitionSpec.unpartitioned(),
            SortOrder.unsorted(),
            2);
    testTable
        .updateProperties()
        .set(TableProperties.DEFAULT_WRITE_METRICS_MODE, "truncate(16)")
        .commit();

    DataWriter<Record> dataWriter =
        Parquet.writeData(file)
            .metricsConfig(MetricsConfig.forTable(testTable))
            .schema(SCHEMA)
            .createWriterFunc(GenericParquetWriter::create)
            .overwrite()
            .withSpec(PartitionSpec.unpartitioned())
            .build();

    // These high code points cause an overflow
    GenericRecord genericRecord = GenericRecord.create(SCHEMA);
    ImmutableList.Builder<Record> builder = ImmutableList.builder();
    char[] charArray = new char[61];
    for (int i = 0; i < 60; i = i + 2) {
      charArray[i] = '\uDBFF';
      charArray[i + 1] = '\uDFFF';
    }
    builder.add(genericRecord.copy(ImmutableMap.of("id", 1L, "data", String.valueOf(charArray))));
    List<Record> overflowRecords = builder.build();

    try {
      for (Record record : overflowRecords) {
        dataWriter.write(record);
      }
    } finally {
      dataWriter.close();
    }

    DataFile dataFile = dataWriter.toDataFile();

    assertThat(dataFile.format()).as("Format should be Parquet").isEqualTo(FileFormat.PARQUET);
    assertThat(dataFile.content()).as("Should be data file").isEqualTo(FileContent.DATA);
    assertThat(dataFile.recordCount())
        .as("Record count should match")
        .isEqualTo(overflowRecords.size());
    assertThat(dataFile.partition().size()).as("Partition should be empty").isEqualTo(0);
    assertThat(dataFile.keyMetadata()).as("Key metadata should be null").isNull();

    List<Record> writtenRecords;
    try (CloseableIterable<Record> reader =
        Parquet.read(file.toInputFile())
            .project(SCHEMA)
            .createReaderFunc(fileSchema -> GenericParquetReaders.buildReader(SCHEMA, fileSchema))
            .build()) {
      writtenRecords = Lists.newArrayList(reader);
    }

    assertThat(writtenRecords).as("Written records should match").isEqualTo(overflowRecords);

    assertThat(dataFile.lowerBounds()).as("Should have a valid lower bound").containsKey(1);
    assertThat(dataFile.upperBounds()).as("Should have a valid upper bound").containsKey(1);
    assertThat(dataFile.lowerBounds()).as("Should have a valid lower bound").containsKey(2);
    assertThat(dataFile.upperBounds()).as("Should have a null upper bound").doesNotContainKey(2);
  }

  @SuppressWarnings("checkstyle:AvoidEscapedUnicodeCharacters")
  @Test
  public void testInvalidUpperBoundBinary() throws Exception {
    OutputFile file = Files.localOutput(createTempFile(temp));

    Table testTable =
        TestTables.create(
            createTempFile(temp),
            "test_invalid_binary_bound",
            SCHEMA,
            PartitionSpec.unpartitioned(),
            SortOrder.unsorted(),
            2);
    testTable
        .updateProperties()
        .set(TableProperties.DEFAULT_WRITE_METRICS_MODE, "truncate(16)")
        .commit();

    DataWriter<Record> dataWriter =
        Parquet.writeData(file)
            .metricsConfig(MetricsConfig.forTable(testTable))
            .schema(SCHEMA)
            .createWriterFunc(GenericParquetWriter::create)
            .overwrite()
            .withSpec(PartitionSpec.unpartitioned())
            .build();

    // This max binary value causes an overflow
    GenericRecord genericRecord = GenericRecord.create(SCHEMA);
    ImmutableList.Builder<Record> builder = ImmutableList.builder();
    ByteBuffer bytes = ByteBuffer.allocate(17);
    for (int i = 0; i < 17; i++) {
      bytes.put(i, (byte) 0xff);
    }
    builder.add(genericRecord.copy(ImmutableMap.of("id", 1L, "binary", bytes)));
    List<Record> overflowRecords = builder.build();

    try {
      for (Record record : overflowRecords) {
        dataWriter.write(record);
      }
    } finally {
      dataWriter.close();
    }

    DataFile dataFile = dataWriter.toDataFile();

    assertThat(dataFile.format()).as("Format should be Parquet").isEqualTo(FileFormat.PARQUET);
    assertThat(dataFile.content()).as("Should be data file").isEqualTo(FileContent.DATA);
    assertThat(dataFile.recordCount())
        .as("Record count should match")
        .isEqualTo(overflowRecords.size());
    assertThat(dataFile.partition().size()).as("Partition should be empty").isEqualTo(0);
    assertThat(dataFile.keyMetadata()).as("Key metadata should be null").isNull();

    List<Record> writtenRecords;
    try (CloseableIterable<Record> reader =
        Parquet.read(file.toInputFile())
            .project(SCHEMA)
            .createReaderFunc(fileSchema -> GenericParquetReaders.buildReader(SCHEMA, fileSchema))
            .build()) {
      writtenRecords = Lists.newArrayList(reader);
    }

    assertThat(writtenRecords).as("Written records should match").isEqualTo(overflowRecords);

    assertThat(dataFile.lowerBounds()).as("Should have a valid lower bound").containsKey(1);
    assertThat(dataFile.upperBounds()).as("Should have a valid upper bound").containsKey(1);
    assertThat(dataFile.lowerBounds()).as("Should have a valid lower bound").containsKey(3);
    assertThat(dataFile.upperBounds()).as("Should have a null upper bound").doesNotContainKey(3);
  }

  @Test
  public void testDataWriterWithVariantShredding() throws IOException {
    Schema variantSchema =
        new Schema(
            ImmutableList.<Types.NestedField>builder()
                .addAll(SCHEMA.columns())
                .add(Types.NestedField.optional(4, "variant", Types.VariantType.get()))
                .build());

    Variant variant =
        VariantTestUtil.variant(
            ImmutableMap.of("a", Variants.of(123456789), "b", Variants.of("string")));

    // Create records with variant data
    GenericRecord record = GenericRecord.create(variantSchema);

    records =
        ImmutableList.of(
            record.copy(ImmutableMap.of("id", 1L, "variant", variant)),
            record.copy(ImmutableMap.of("id", 2L, "variant", variant)));

    testDataWriter(
        variantSchema, (id, name) -> ParquetVariantUtil.toParquetSchema(variant.value()));
  }

  @Test
  public void testShreddingWriteReturnsBufferedAppender() throws IOException {
    VariantShreddingAnalyzer<Record, Void> testAnalyzer =
        new VariantShreddingAnalyzer<Record, Void>() {
          @Override
          protected List<VariantValue> extractVariantValues(List<Record> rows, int idx) {
            return java.util.Collections.emptyList();
          }

          @Override
          protected int resolveColumnIndex(Void engineSchema, String columnName) {
            return -1;
          }
        };

    OutputFile outputFile = Files.localOutput(createTempFile(temp));

    ParquetFormatModel<Record, Void, ParquetValueReader<?>> model =
        variantModel(testAnalyzer, unused -> record -> record);

    try (FileAppender<Record> appender =
        model
            .writeBuilder(EncryptedFiles.plainAsEncryptedOutput(outputFile))
            .schema(VARIANT_SHREDDING_SCHEMA)
            .setAll(ImmutableMap.of(TableProperties.PARQUET_SHRED_VARIANTS, "true"))
            .content(FileContent.DATA)
            .build()) {
      assertThat(appender).isInstanceOf(BufferedFileAppender.class);
    }
  }

  @Test
  public void testWriteBuilderReturnsDirectAppenderWithNullAnalyzer() throws IOException {
    OutputFile outputFile = Files.localOutput(createTempFile(temp));

    ParquetFormatModel<Record, Void, ParquetValueReader<?>> model = variantModel(null, null);

    try (FileAppender<Record> appender =
        model
            .writeBuilder(EncryptedFiles.plainAsEncryptedOutput(outputFile))
            .schema(VARIANT_SHREDDING_SCHEMA)
            .setAll(ImmutableMap.of(TableProperties.PARQUET_SHRED_VARIANTS, "true"))
            .content(FileContent.DATA)
            .build()) {
      // Even with shredding property set, null variantAnalyzer means no BufferedFileAppender
      assertThat(appender).isNotInstanceOf(BufferedFileAppender.class);
    }
  }

  @Test
  public void testFormatModelVariantShreddingRoundTrip() throws IOException {
    List<Record> variantRecords = variantShreddingRecords(42, "hello");
    OutputFile outputFile = Files.localOutput(createTempFile(temp));
    ParquetFormatModel<Record, Void, ParquetValueReader<?>> model = variantShreddingModel();

    try (FileAppender<Record> appender =
        model
            .writeBuilder(EncryptedFiles.plainAsEncryptedOutput(outputFile))
            .schema(VARIANT_SHREDDING_SCHEMA)
            .setAll(
                ImmutableMap.of(
                    TableProperties.PARQUET_SHRED_VARIANTS, "true",
                    TableProperties.PARQUET_VARIANT_BUFFER_SIZE, "2"))
            .content(FileContent.DATA)
            .build()) {
      assertThat(appender).isInstanceOf(BufferedFileAppender.class);
      for (Record rec : variantRecords) {
        appender.add(rec);
      }
    }

    assertShreddedVariant(outputFile, null, 42, "hello");

    assertRoundTrip(outputFile, null, null, variantRecords);
  }

  @Test
  public void testFormatModelVariantShreddingWithEncryption() throws IOException {
    List<Record> variantRecords = variantShreddingRecords(123456789, "string");
    ParquetFormatModel<Record, Void, ParquetValueReader<?>> model = variantShreddingModel();

    OutputFile encryptedFile = Files.localOutput(createTempFile(temp));
    ByteBuffer fileDek = ByteBuffer.allocate(16);
    ByteBuffer aadPrefix = ByteBuffer.allocate(16);
    SecureRandom random = new SecureRandom();
    random.nextBytes(fileDek.array());
    random.nextBytes(aadPrefix.array());

    try (FileAppender<Record> appender =
        model
            .writeBuilder(EncryptedFiles.plainAsEncryptedOutput(encryptedFile))
            .schema(VARIANT_SHREDDING_SCHEMA)
            .withFileEncryptionKey(fileDek)
            .withAADPrefix(aadPrefix)
            .setAll(
                ImmutableMap.of(
                    TableProperties.PARQUET_SHRED_VARIANTS, "true",
                    TableProperties.PARQUET_VARIANT_BUFFER_SIZE, "2"))
            .content(FileContent.DATA)
            .build()) {
      assertThat(appender).isInstanceOf(BufferedFileAppender.class);
      appender.addAll(variantRecords);
    }

    assertThatThrownBy(
            () ->
                Parquet.read(encryptedFile.toInputFile())
                    .project(VARIANT_SHREDDING_SCHEMA)
                    .createReaderFunc(
                        fileSchema ->
                            GenericParquetReaders.buildReader(VARIANT_SHREDDING_SCHEMA, fileSchema))
                    .build()
                    .iterator())
        .isInstanceOf(ParquetCryptoRuntimeException.class)
        .hasMessage("Trying to read file with encrypted footer. No keys available");

    assertShreddedVariant(
        encryptedFile,
        FileDecryptionProperties.builder()
            .withFooterKey(fileDek.array())
            .withAADPrefix(aadPrefix.array())
            .build(),
        123456789,
        "string");

    assertRoundTrip(encryptedFile, fileDek, aadPrefix, variantRecords);
  }

  @ParameterizedTest
  @ValueSource(strings = {"gzip", "snappy", "zstd", "uncompressed"})
  public void testRowGroupSizeEnforcedWhenCompressionEnabled(String codec) throws IOException {
    // With uncompressed tracking, row groups split at the configured target
    DataFile dataFile = writeCompressibleRecords(codec, true);

    assertThat(dataFile.recordCount()).as("Record count should match").isEqualTo(30);
    assertThat(dataFile.splitOffsets().size())
        .as("Row group count should reflect enforcement of the target")
        .isGreaterThanOrEqualTo(3);
  }

  @Test
  public void testDefaultPathUsesCompressedSize() throws IOException {
    // Without uncompressed tracking, compressed bytes never hit the target
    DataFile dataFile = writeCompressibleRecords("snappy", false);
    DataFile trackedFile = writeCompressibleRecords("snappy", true);

    assertThat(dataFile.splitOffsets().size())
        .as("Default path should produce fewer row groups than the tracking path")
        .isLessThan(trackedFile.splitOffsets().size());
  }

  private static ParquetFormatModel<Record, Void, ParquetValueReader<?>> variantModel(
      VariantShreddingAnalyzer<Record, Void> analyzer,
      Function<Void, UnaryOperator<Record>> transform) {
    return ParquetFormatModel.create(
        Record.class,
        Void.class,
        (icebergSchema, messageType, engineSchema) ->
            GenericParquetWriter.create(icebergSchema, messageType),
        (icebergSchema, fileSchema, engineSchema, idToConstant) ->
            GenericParquetReaders.buildReader(icebergSchema, fileSchema),
        analyzer,
        transform);
  }

  private static ParquetFormatModel<Record, Void, ParquetValueReader<?>> variantShreddingModel() {
    VariantShreddingAnalyzer<Record, Void> analyzer =
        new VariantShreddingAnalyzer<Record, Void>() {
          @Override
          protected List<VariantValue> extractVariantValues(List<Record> rows, int idx) {
            List<VariantValue> values = Lists.newArrayList();
            for (Record row : rows) {
              Object obj = row.get(idx);
              if (obj instanceof Variant) {
                values.add(((Variant) obj).value());
              }
            }
            return values;
          }

          @Override
          protected int resolveColumnIndex(Void engineSchema, String columnName) {
            return VARIANT_SHREDDING_SCHEMA
                .columns()
                .indexOf(VARIANT_SHREDDING_SCHEMA.findField(columnName));
          }
        };

    return variantModel(analyzer, unused -> input -> input);
  }

  private static List<Record> variantShreddingRecords(int aValue, String bValue) {
    Variant variant =
        VariantTestUtil.variant(
            ImmutableMap.of("a", Variants.of(aValue), "b", Variants.of(bValue)));
    GenericRecord record = GenericRecord.create(VARIANT_SHREDDING_SCHEMA);
    return ImmutableList.of(
        record.copy(ImmutableMap.of("id", 1L, "v", variant)),
        record.copy(ImmutableMap.of("id", 2L, "v", variant)),
        record.copy(ImmutableMap.of("id", 3L, "v", variant)));
  }

  private static void assertShreddedVariant(
      OutputFile file, FileDecryptionProperties decryption, int aValue, String bValue)
      throws IOException {
    ParquetReadOptions.Builder options = ParquetReadOptions.builder();
    if (decryption != null) {
      options = options.withDecryption(decryption);
    }
    try (ParquetFileReader reader =
        ParquetFileReader.open(ParquetIO.file(file.toInputFile()), options.build())) {
      GroupType variantGroup =
          reader.getFooter().getFileMetaData().getSchema().getType("v").asGroupType();
      assertThat(variantGroup.containsField("metadata")).isTrue();
      assertThat(variantGroup.containsField("value")).isTrue();
      assertThat(variantGroup.containsField("typed_value")).isTrue();

      GroupType typedValueType = variantGroup.getType("typed_value").asGroupType();
      assertThat(typedValueType.containsField("a")).isTrue();
      assertThat(typedValueType.containsField("b")).isTrue();
    }

    ParquetReader.Builder<Group> builder =
        ParquetReader.builder(
            new GroupReadSupport(), new org.apache.hadoop.fs.Path(file.location()));
    if (decryption != null) {
      builder = builder.withDecryption(decryption);
    }
    try (ParquetReader<Group> rawReader = builder.build()) {
      Group row;
      while ((row = rawReader.read()) != null) {
        Group variantData = row.getGroup("v", 0);

        assertThat(variantData.getFieldRepetitionCount("value"))
            .as("value should be absent when fully shredded")
            .isEqualTo(0);

        Group typedValue = variantData.getGroup("typed_value", 0);
        assertThat(typedValue.getGroup("a", 0).getInteger("typed_value", 0))
            .as("typed_value.a should contain " + aValue)
            .isEqualTo(aValue);
        assertThat(typedValue.getGroup("b", 0).getString("typed_value", 0))
            .as("typed_value.b should contain " + bValue)
            .isEqualTo(bValue);
      }
    }
  }

  private static void assertRoundTrip(
      OutputFile file, ByteBuffer fileDek, ByteBuffer aadPrefix, List<Record> expected)
      throws IOException {
    Parquet.ReadBuilder builder =
        Parquet.read(file.toInputFile())
            .project(VARIANT_SHREDDING_SCHEMA)
            .createReaderFunc(
                fileSchema ->
                    GenericParquetReaders.buildReader(VARIANT_SHREDDING_SCHEMA, fileSchema));
    if (fileDek != null) {
      builder = builder.withFileEncryptionKey(fileDek).withAADPrefix(aadPrefix);
    }

    List<Record> writtenRecords;
    try (CloseableIterable<Record> reader = builder.build()) {
      writtenRecords = Lists.newArrayList(reader);
    }

    assertThat(writtenRecords).hasSameSizeAs(expected);
    for (int i = 0; i < expected.size(); i++) {
      InternalTestHelpers.assertEquals(
          VARIANT_SHREDDING_SCHEMA.asStruct(), expected.get(i), writtenRecords.get(i));
    }
  }

  // Writes 30 records of 256 KB compressible JSON (~8 MB uncompressed) with a 2 MB target.
  private DataFile writeCompressibleRecords(String codec, boolean trackUncompressed)
      throws IOException {
    OutputFile file = Files.localOutput(createTempFile(temp));

    long targetRowGroupSize = 2 * 1024 * 1024;

    Parquet.DataWriteBuilder builder =
        Parquet.writeData(file)
            .schema(SCHEMA)
            .createWriterFunc(GenericParquetWriter::create)
            .overwrite()
            .withSpec(PartitionSpec.unpartitioned())
            .set("write.parquet.row-group-size-bytes", String.valueOf(targetRowGroupSize))
            .set("write.parquet.page-size-bytes", "1048576")
            .set("write.parquet.compression-codec", codec);

    if (trackUncompressed) {
      builder.set("write.parquet.row-group-size-track-uncompressed", "true");
    }

    DataWriter<Record> dataWriter = builder.build();

    try (dataWriter) {
      Random rng = new Random(42);
      for (int i = 0; i < 30; i++) {
        GenericRecord record = GenericRecord.create(SCHEMA);
        record.setField("id", (long) i);
        StringBuilder sb = new StringBuilder(256 * 1024);
        sb.append("{\"id\":").append(i).append(",\"values\":[");
        while (sb.length() < 256 * 1024) {
          sb.append(rng.nextInt(100000)).append(',');
        }
        sb.setCharAt(sb.length() - 1, ']');
        sb.append('}');
        record.setField("data", sb.toString());
        dataWriter.write(record);
      }
    }

    return dataWriter.toDataFile();
  }

  /**
   * Purpose: Verify that ParquetWriter.close() still closes the underlying PositionOutputStream
   * when an earlier row-group flush failed mid-column (leaving ParquetFileWriter in COLUMN state).
   * Expected: close() rethrows the flush failure and invokes close() on the underlying output
   * stream exactly once.
   */
  @Test
  public void testCloseClosesOutputStreamAfterRowGroupFlushFailure() throws IOException {
    OutputFile delegate = Files.localOutput(createTempFile(temp));
    AtomicInteger closeCount = new AtomicInteger(0);
    OutputFile failingFile = failingOutputFile(delegate, 16, closeCount);

    FileAppender<Record> appender =
        Parquet.write(failingFile)
            .schema(SCHEMA)
            .createWriterFunc(GenericParquetWriter::create)
            .overwrite()
            .set(TableProperties.PARQUET_ROW_GROUP_SIZE_BYTES, "64")
            .build();

    GenericRecord record = GenericRecord.create(SCHEMA);
    assertThatThrownBy(
            () -> {
              for (int i = 0; i < 100; i++) {
                appender.add(record.copy(ImmutableMap.of("id", (long) i, "data", "payload-" + i)));
              }
            })
        .isInstanceOf(UncheckedIOException.class)
        .hasMessageContaining("Failed to flush row group")
        .hasRootCauseMessage("No space left on device");

    assertThat(closeCount.get()).isEqualTo(0);

    assertThatThrownBy(appender::close)
        .isInstanceOf(UncheckedIOException.class)
        .hasMessageContaining("Failed to flush row group")
        .rootCause()
        .hasMessageContaining("Current state: COLUMN");

    assertThat(closeCount.get()).isEqualTo(1);
  }

  /**
   * Purpose: Verify that ParquetWriter.close() closes the underlying PositionOutputStream when the
   * final flushRowGroup(true) fails during close(). Expected: close() propagates the flush failure
   * and still closes the underlying output stream exactly once.
   */
  @Test
  public void testCloseClosesOutputStreamWhenCloseFlushFails() throws IOException {
    OutputFile delegate = Files.localOutput(createTempFile(temp));
    AtomicInteger closeCount = new AtomicInteger(0);
    OutputFile failingFile = failingOutputFile(delegate, 16, closeCount);

    FileAppender<Record> appender =
        Parquet.write(failingFile)
            .schema(SCHEMA)
            .createWriterFunc(GenericParquetWriter::create)
            .overwrite()
            .build();

    for (Record record : records) {
      appender.add(record);
    }

    assertThatThrownBy(appender::close)
        .isInstanceOf(UncheckedIOException.class)
        .hasMessageContaining("Failed to flush row group")
        .hasRootCauseMessage("No space left on device");

    assertThat(closeCount.get()).isEqualTo(1);
  }

  private static OutputFile failingOutputFile(
      OutputFile delegate, long failAfterBytes, AtomicInteger closeCount) {
    return new OutputFile() {
      @Override
      public PositionOutputStream create() {
        return wrap(delegate.create());
      }

      @Override
      public PositionOutputStream createOrOverwrite() {
        return wrap(delegate.createOrOverwrite());
      }

      @Override
      public String location() {
        return delegate.location();
      }

      @Override
      public InputFile toInputFile() {
        return delegate.toInputFile();
      }

      private PositionOutputStream wrap(PositionOutputStream out) {
        return new PositionOutputStream() {
          private long written = 0;

          @Override
          public long getPos() throws IOException {
            return out.getPos();
          }

          @Override
          public void write(int b) throws IOException {
            if (written >= failAfterBytes) {
              throw new IOException("No space left on device");
            }
            out.write(b);
            written += 1;
          }

          @Override
          public void write(byte[] b, int off, int len) throws IOException {
            if (written + len > failAfterBytes) {
              throw new IOException("No space left on device");
            }
            out.write(b, off, len);
            written += len;
          }

          @Override
          public void flush() throws IOException {
            out.flush();
          }

          @Override
          public void close() throws IOException {
            closeCount.incrementAndGet();
            out.close();
          }
        };
      }
    };
  }
}
