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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;

import java.io.File;
import java.io.IOException;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.function.Consumer;
import java.util.stream.Stream;
import org.apache.arrow.vector.VarBinaryVector;
import org.apache.iceberg.Files;
import org.apache.iceberg.Schema;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.arrow.ArrowAllocation;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.FileAppender;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.parquet.TypeWithSchemaVisitor;
import org.apache.iceberg.parquet.VectorizedReader;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.types.Types.NestedField;
import org.apache.iceberg.types.Types.StructType;
import org.apache.iceberg.types.Types.VariantType;
import org.apache.iceberg.variants.ShreddedObject;
import org.apache.iceberg.variants.Variant;
import org.apache.iceberg.variants.VariantMetadata;
import org.apache.iceberg.variants.VariantTestUtil;
import org.apache.iceberg.variants.VariantValue;
import org.apache.iceberg.variants.Variants;
import org.apache.parquet.column.ParquetProperties.WriterVersion;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.hadoop.ParquetOutputFormat;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.io.LocalOutputFile;
import org.apache.parquet.io.api.Binary;
import org.apache.parquet.schema.GroupType;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.LogicalTypeAnnotation.TimeUnit;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName;
import org.apache.parquet.schema.Type;
import org.apache.parquet.schema.Types;
import org.junit.jupiter.api.Named;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

class TestVectorizedShreddedVariantReader {
  private static final int NUM_ROWS = 100;
  private static final int BATCH_SIZE = 7;
  private static final Schema SCHEMA = new Schema(NestedField.optional(1, "v", VariantType.get()));
  private static final VariantMetadata EMPTY = Variants.emptyMetadata();
  private static final VariantMetadata FIELDS = Variants.metadata("a", "b", "c", "d", "n");
  private static final VariantMetadata REORDERED = Variants.metadata("n", "d", "c", "b", "a");
  private static final HexFormat HEX = HexFormat.of();
  private static final int SORTED_STRINGS = 0b10000;
  private static final Map<String, String> SMALL_ROW_GROUPS =
      ImmutableMap.of(
          TableProperties.PARQUET_ROW_GROUP_SIZE_BYTES, "1",
          TableProperties.PARQUET_ROW_GROUP_CHECK_MIN_RECORD_COUNT, "30",
          TableProperties.PARQUET_ROW_GROUP_CHECK_MAX_RECORD_COUNT, "30");
  private static final GroupType MIXED_OBJECT =
      objectFields(
          field("a", shredded(PrimitiveTypeName.INT64)),
          stringField("b"),
          field("c", shredded(PrimitiveTypeName.DOUBLE)),
          field("d", shredded(PrimitiveTypeName.BOOLEAN)),
          field(
              "n",
              objectFields(field("a", shredded(PrimitiveTypeName.BOOLEAN)), stringField("b"))));

  @TempDir private File tempDir;

  private static Stream<Arguments> primitives() {
    return Stream.of(
            primitive(
                "boolean",
                shredded(PrimitiveTypeName.BOOLEAN),
                Variants.of(true),
                Variants.of(false)),
            primitive(
                "int8",
                shredded(PrimitiveTypeName.INT32, LogicalTypeAnnotation.intType(8)),
                Variants.of((byte) 34),
                Variants.of((byte) -34)),
            primitive(
                "int16",
                shredded(PrimitiveTypeName.INT32, LogicalTypeAnnotation.intType(16)),
                Variants.of((short) 1234),
                Variants.of((short) -1234)),
            primitive(
                "int32", shredded(PrimitiveTypeName.INT32), Variants.of(12345), Variants.of(-1)),
            primitive(
                "int32 annotated",
                shredded(PrimitiveTypeName.INT32, LogicalTypeAnnotation.intType(32, true)),
                Variants.of(12345),
                Variants.of(-1)),
            primitive(
                "int64",
                shredded(PrimitiveTypeName.INT64),
                Variants.of(9876543210L),
                Variants.of(-2L)),
            primitive(
                "int64 annotated",
                shredded(PrimitiveTypeName.INT64, LogicalTypeAnnotation.intType(64, true)),
                Variants.of(9876543210L),
                Variants.of(-2L)),
            primitive(
                "float",
                shredded(PrimitiveTypeName.FLOAT),
                Variants.of(10.11F),
                Variants.of(Float.NaN),
                Variants.of(Float.intBitsToFloat(0x7fc00001))),
            primitive(
                "double",
                shredded(PrimitiveTypeName.DOUBLE),
                Variants.of(14.3D),
                Variants.of(Double.NEGATIVE_INFINITY),
                Variants.of(Double.longBitsToDouble(0x7ff8000000000001L))),
            primitive(
                "decimal4",
                shredded(PrimitiveTypeName.INT32, LogicalTypeAnnotation.decimalType(4, 9)),
                Variants.of(new BigDecimal("12345.6789")),
                Variants.of(new BigDecimal("-1.5"))),
            primitive(
                "decimal8",
                shredded(PrimitiveTypeName.INT64, LogicalTypeAnnotation.decimalType(9, 18)),
                Variants.of(new BigDecimal("123456789.987654321")),
                Variants.of(new BigDecimal("-0.000000001"))),
            primitive(
                "binary decimal16",
                shredded(PrimitiveTypeName.BINARY, LogicalTypeAnnotation.decimalType(9, 38)),
                Variants.of(new BigDecimal("9876543210.123456789")),
                Variants.of(new BigDecimal("-98765432109876543210.123456789"))),
            primitive(
                "fixed decimal16",
                Types.optional(PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY)
                    .length(16)
                    .as(LogicalTypeAnnotation.decimalType(9, 38))
                    .named("typed_value"),
                Variants.of(new BigDecimal("9876543210.123456789")),
                Variants.of(new BigDecimal("-1.000000001"))),
            primitive(
                "date",
                shredded(PrimitiveTypeName.INT32, LogicalTypeAnnotation.dateType()),
                Variants.ofIsoDate("2024-11-07"),
                Variants.ofIsoDate("1957-11-07")),
            primitive(
                "time",
                shredded(
                    PrimitiveTypeName.INT64,
                    LogicalTypeAnnotation.timeType(false, TimeUnit.MICROS)),
                Variants.ofIsoTime("12:33:54.123456"),
                Variants.ofIsoTime("00:00:00")),
            primitive(
                "timestamptz",
                shredded(
                    PrimitiveTypeName.INT64,
                    LogicalTypeAnnotation.timestampType(true, TimeUnit.MICROS)),
                Variants.ofIsoTimestamptz("2024-11-07T12:33:54.123456+00:00"),
                Variants.ofIsoTimestamptz("1957-11-07T12:33:54.123456+00:00")),
            primitive(
                "timestampntz",
                shredded(
                    PrimitiveTypeName.INT64,
                    LogicalTypeAnnotation.timestampType(false, TimeUnit.MICROS)),
                Variants.ofIsoTimestampntz("2024-11-07T12:33:54.123456"),
                Variants.ofIsoTimestampntz("1957-11-07T12:33:54.123456")),
            primitive(
                "timestamptz nanos",
                shredded(
                    PrimitiveTypeName.INT64,
                    LogicalTypeAnnotation.timestampType(true, TimeUnit.NANOS)),
                Variants.ofIsoTimestamptzNanos("2024-11-07T12:33:54.123456789+00:00"),
                Variants.ofIsoTimestamptzNanos("1957-11-07T12:33:54.123456789+00:00")),
            primitive(
                "timestampntz nanos",
                shredded(
                    PrimitiveTypeName.INT64,
                    LogicalTypeAnnotation.timestampType(false, TimeUnit.NANOS)),
                Variants.ofIsoTimestampntzNanos("2024-11-07T12:33:54.123456789"),
                Variants.ofIsoTimestampntzNanos("1957-11-07T12:33:54.123456789")),
            primitive(
                "string",
                shredded(PrimitiveTypeName.BINARY, LogicalTypeAnnotation.stringType()),
                Variants.of("iceberg"),
                Variants.of("x".repeat(63)),
                Variants.of("x".repeat(64))),
            primitive(
                "binary",
                shredded(PrimitiveTypeName.BINARY),
                Variants.of(ByteBuffer.wrap(new byte[] {0x0a, 0x0b, 0x0c, 0x0d})),
                Variants.of(ByteBuffer.wrap(new byte[0]))),
            primitive(
                "uuid",
                Types.optional(PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY)
                    .length(16)
                    .as(LogicalTypeAnnotation.uuidType())
                    .named("typed_value"),
                Variants.ofUUID("f24f9b64-81fa-49d1-b74e-8c09a6e31c56"),
                Variants.ofUUID("00000000-0000-0000-0000-000000000000")),
            primitive(
                "fixed decimal8",
                Types.optional(PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY)
                    .length(8)
                    .as(LogicalTypeAnnotation.decimalType(9, 18))
                    .named("typed_value"),
                Variants.of(new BigDecimal("123456789.987654321")),
                Variants.of(new BigDecimal("-1.000000001"))))
        .flatMap(TestVectorizedShreddedVariantReader::plainAndDictionary);
  }

  private static Stream<Arguments> objects() {
    GroupType flat = objectFields(field("a", shredded(PrimitiveTypeName.INT32)), stringField("b"));
    GroupType nested =
        objectFields(
            field("a", shredded(PrimitiveTypeName.INT32)),
            field(
                "n",
                objectFields(stringField("b"), field("c", shredded(PrimitiveTypeName.INT64)))));
    List<Variant> flatValues =
        Lists.newArrayList(
            object(Map.of("a", Variants.of(1), "b", Variants.of("x"))),
            object(Map.of("a", Variants.of(2))),
            object(Map.of("a", Variants.of(3), "b", Variants.of("y"), "c", Variants.of(true))),
            object(Map.of("a", Variants.of("not an int"), "b", Variants.of("z"))),
            object(Map.of("c", Variants.of(1), "d", Variants.of(2L))),
            object(Map.of()),
            object(Map.of("a", Variants.ofNull())),
            Variant.of(EMPTY, Variants.of(42)),
            Variant.of(EMPTY, Variants.ofNull()),
            null);
    GroupType outOfOrder =
        objectFields(stringField("b"), field("a", shredded(PrimitiveTypeName.INT32)));
    return Stream.of(
            Arguments.of(Named.of("flat object", flat), flatValues),
            Arguments.of(Named.of("fields declared out of name order", outOfOrder), flatValues),
            Arguments.of(
                Named.of("metadata changes between rows", flat),
                Lists.newArrayList(
                    object(Map.of("a", Variants.of(1), "b", Variants.of("x"), "c", Variants.of(3))),
                    object(
                        REORDERED,
                        Map.of("a", Variants.of(2), "b", Variants.of("y"), "d", Variants.of(4))),
                    object(REORDERED, Map.of("b", Variants.of("z"))),
                    object(Map.of("a", Variants.of(5))))),
            Arguments.of(
                Named.of("nested object", nested),
                Lists.newArrayList(
                    object(
                        Map.of(
                            "a",
                            Variants.of(1),
                            "n",
                            nestedObject(Map.of("b", Variants.of("x"), "c", Variants.of(5L))))),
                    object(Map.of("a", Variants.of(2))),
                    object(
                        Map.of(
                            "n",
                            nestedObject(Map.of("b", Variants.of("y"), "d", Variants.of(false))),
                            "d",
                            Variants.of(7))),
                    object(Map.of("a", Variants.of(3), "n", Variants.of("not an object"))),
                    object(Map.of("n", nestedObject(Map.of()))),
                    Variant.of(EMPTY, Variants.of("not an object")),
                    null)))
        .flatMap(TestVectorizedShreddedVariantReader::plainAndDictionary);
  }

  @ParameterizedTest
  @MethodSource({"primitives", "objects"})
  void shreddedValueMatchesRowReader(Type typedValue, List<Variant> values, boolean dictionary)
      throws IOException {
    // Parquet v1 writers never dictionary-encode fixed-length columns
    WriterVersion version = dictionary ? WriterVersion.PARQUET_2_0 : WriterVersion.PARQUET_1_0;
    File file = write(typedValue, cycle(values), version, dictionary, ImmutableMap.of());

    assertMatchesRowReader(file, BATCH_SIZE);
  }

  @Test
  void largeObjectMatchesRowReader() throws IOException {
    List<String> names = Lists.newArrayList();
    for (int index = 0; index < 300; index += 1) {
      names.add(String.format(Locale.ROOT, "f%03d", index));
    }

    VariantMetadata metadata = Variants.metadata(names);
    ShreddedObject wide = Variants.object(metadata);
    names.forEach(name -> wide.put(name, Variants.of(name.repeat(64))));
    ShreddedObject narrow = Variants.object(metadata);
    narrow.put("f150", Variants.of(150));
    GroupType typedValue = objectFields(stringField("f000"), stringField("f150"));
    File file =
        write(
            typedValue,
            cycle(
                Lists.newArrayList(Variant.of(metadata, wide), Variant.of(metadata, narrow), null)),
            WriterVersion.PARQUET_1_0,
            false,
            ImmutableMap.of());

    assertMatchesRowReader(file, BATCH_SIZE);
  }

  private static Stream<Arguments> layouts() {
    Map<String, String> dictionaryFallback =
        ImmutableMap.of(
            TableProperties.PARQUET_DICT_SIZE_BYTES, "64",
            TableProperties.PARQUET_PAGE_ROW_LIMIT, "10");
    return Stream.of(
        Arguments.of(Named.of("v1 plain", WriterVersion.PARQUET_1_0), false, ImmutableMap.of()),
        Arguments.of(Named.of("v1 dictionary", WriterVersion.PARQUET_1_0), true, ImmutableMap.of()),
        Arguments.of(Named.of("v2 plain", WriterVersion.PARQUET_2_0), false, ImmutableMap.of()),
        Arguments.of(Named.of("v2 dictionary", WriterVersion.PARQUET_2_0), true, ImmutableMap.of()),
        Arguments.of(
            Named.of("dictionary fallback", WriterVersion.PARQUET_1_0), true, dictionaryFallback),
        Arguments.of(Named.of("row groups", WriterVersion.PARQUET_2_0), true, SMALL_ROW_GROUPS));
  }

  @ParameterizedTest
  @MethodSource("layouts")
  void fileLayoutMatchesRowReader(
      WriterVersion version, boolean dictionary, Map<String, String> properties)
      throws IOException {
    File file = write(MIXED_OBJECT, mixedObjects(), version, dictionary, properties);

    assertMatchesRowReader(file, BATCH_SIZE);
  }

  @Test
  void rowGroupsWithDifferentMetadataMatchRowReader() throws IOException {
    List<Variant> values = Lists.newArrayList();
    for (int row = 0; row < 60; row += 1) {
      values.add(
          object(
              row < 30 ? FIELDS : REORDERED,
              Map.of("a", Variants.of((long) row), "b", Variants.of("x"))));
    }

    File file = write(MIXED_OBJECT, values, WriterVersion.PARQUET_2_0, true, SMALL_ROW_GROUPS);

    assertMatchesRowReader(file, BATCH_SIZE);
  }

  @Test
  void largeValuesMatchRowReader() throws IOException {
    String large = "x".repeat(100_000);
    List<Variant> values = Lists.newArrayList();
    for (int row = 0; row < 20; row += 1) {
      values.add(
          object(
              FIELDS,
              row % 5 == 0
                  ? Map.of(
                      "a",
                      Variants.of((long) row),
                      "b",
                      Variants.of(large),
                      "c",
                      Variants.of(large))
                  : Map.of("a", Variants.of((long) row), "b", Variants.of("x"))));
    }

    File file = write(MIXED_OBJECT, values, WriterVersion.PARQUET_2_0, false, ImmutableMap.of());

    assertMatchesRowReader(file, BATCH_SIZE);
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void manyDistinctMetadataMatchRowReader(boolean dictionary) throws IOException {
    // more distinct metadata than the reader caches, each seen twice, with the shredded IDs moving
    List<Variant> values = Lists.newArrayList();
    for (int row = 0; row < 600; row += 1) {
      int key = row % 300;
      String extra = String.format(Locale.ROOT, "k%03d", key);
      VariantMetadata metadata =
          key % 2 == 0 ? Variants.metadata(extra, "a", "b") : Variants.metadata("a", "b", extra);
      values.add(
          object(
              metadata,
              Map.of(
                  "a", Variants.of((long) row), "b", Variants.of("x"), extra, Variants.of(key))));
    }

    File file =
        write(MIXED_OBJECT, values, WriterVersion.PARQUET_2_0, dictionary, ImmutableMap.of());

    assertMatchesRowReader(file, BATCH_SIZE);
  }

  @ParameterizedTest
  @ValueSource(ints = {1, NUM_ROWS, NUM_ROWS + 1})
  void batchSizeMatchesRowReader(int batchSize) throws IOException {
    File file =
        write(MIXED_OBJECT, mixedObjects(), WriterVersion.PARQUET_1_0, true, ImmutableMap.of());

    assertMatchesRowReader(file, batchSize);
  }

  private static List<Variant> mixedObjects() {
    List<Variant> values = Lists.newArrayList();
    for (int row = 0; row < NUM_ROWS; row += 1) {
      if (row % 11 == 0) {
        values.add(null);
      } else if (row % 13 == 0) {
        values.add(Variant.of(EMPTY, Variants.of("row " + row)));
      } else {
        values.add(
            object(
                Map.of(
                    "a", Variants.of((long) row % 5),
                    "b", Variants.of("value " + (row % 3)),
                    "c", row % 7 == 0 ? Variants.of(row) : Variants.of(row / 2.0),
                    "n",
                        nestedObject(
                            row % 3 == 0
                                ? Map.of("b", Variants.of("n" + (row % 4)))
                                : Map.of("a", Variants.of(row % 4 == 0), "b", Variants.of("n"))),
                    "d", Variants.of(row % 2 == 0))));
      }
    }

    return values;
  }

  private static Stream<Arguments> rowBasedShapes() {
    GroupType array =
        Types.optionalList()
            .element(
                Types.requiredGroup()
                    .addField(Types.optional(PrimitiveTypeName.BINARY).named("value"))
                    .addField(shredded(PrimitiveTypeName.INT32))
                    .named("element"))
            .named("typed_value");
    return Stream.of(
        Arguments.of(Named.of("array", array)),
        Arguments.of(Named.of("array field", objectFields(field("a", array)))));
  }

  @ParameterizedTest
  @MethodSource("rowBasedShapes")
  void unsupportedShapeFallsBackToRowReader(Type typedValue) {
    assertThat(buildReader(fileSchema(typedValue), true))
        .isInstanceOf(VectorizedArrowReader.RowBasedVariantReader.class);
  }

  private static Stream<Arguments> rejectedTypes() {
    return Stream.of(
        Arguments.of(
            Named.of(
                "unsigned int field",
                objectFields(
                    field(
                        "a",
                        shredded(
                            PrimitiveTypeName.INT32, LogicalTypeAnnotation.intType(8, false)))))),
        Arguments.of(
            Named.of(
                "timestamp millis",
                shredded(
                    PrimitiveTypeName.INT64,
                    LogicalTypeAnnotation.timestampType(true, TimeUnit.MILLIS)))),
        Arguments.of(
            Named.of(
                "time adjusted to UTC",
                shredded(
                    PrimitiveTypeName.INT64,
                    LogicalTypeAnnotation.timeType(true, TimeUnit.MICROS)))));
  }

  @ParameterizedTest
  @MethodSource("rejectedTypes")
  void rejectedTypeFailsLikeRowReader(Type typedValue) {
    MessageType fileSchema = fileSchema(typedValue);
    Throwable rowFailure = catchThrowable(() -> buildReader(fileSchema, false));
    assertThat(rowFailure).isNotNull();
    assertThatThrownBy(() -> buildReader(fileSchema, true))
        .isInstanceOf(rowFailure.getClass())
        .hasMessage(rowFailure.getMessage());
  }

  @Test
  void listColumnOutsideVariantKeepsVectorizedReader() {
    MessageType fileSchema =
        Types.buildMessage()
            .addFields(
                fileSchema(shredded(PrimitiveTypeName.INT32)).getFields().toArray(new Type[0]))
            .addField(
                Types.optionalList().optionalElement(PrimitiveTypeName.INT64).id(2).named("v_list"))
            .named("table");

    assertThat(buildReader(fileSchema, true))
        .isInstanceOf(VectorizedArrowReader.VectorizedShreddedVariantReader.class);
  }

  @Test
  void missingValueAndTypedValueReadsAsVariantNull() throws IOException {
    File file = writeGroups(fileSchema(shredded(PrimitiveTypeName.INT32)), variant -> {});

    List<String> rows = readShredded(file, true, BATCH_SIZE);
    assertThat(rows).containsExactlyElementsOf(readShredded(file, false, BATCH_SIZE));
    assertThat(rows)
        .singleElement()
        .isEqualTo(
            HEX.formatHex(serialize(FIELDS)) + ":" + HEX.formatHex(serialize(Variants.ofNull())));
  }

  @Test
  void shortBinaryDecimalMatchesRowReader() throws IOException {
    MessageType fileSchema =
        fileSchema(shredded(PrimitiveTypeName.BINARY, LogicalTypeAnnotation.decimalType(2, 9)));
    File file =
        writeGroups(
            fileSchema,
            variant -> variant.add("typed_value", decimalBytes(-12345)),
            variant -> variant.add("typed_value", decimalBytes(12345)),
            variant -> variant.add("typed_value", decimalBytes(-1)));

    assertMatchesRowReader(file, BATCH_SIZE);
  }

  @Test
  void paddedFixedDecimalMatchesRowReader() throws IOException {
    MessageType fileSchema =
        fileSchema(
            Types.optional(PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY)
                .length(17)
                .as(LogicalTypeAnnotation.decimalType(0, 40))
                .named("typed_value"));
    File file =
        writeGroups(
            fileSchema,
            variant -> variant.add("typed_value", paddedDecimal(-12345, 17)),
            variant -> variant.add("typed_value", paddedDecimal(12345, 17)),
            variant -> variant.add("typed_value", paddedDecimal(0, 17)));

    assertMatchesRowReader(file, BATCH_SIZE);
  }

  @ParameterizedTest
  @MethodSource("writerVersions")
  void typedOnlyBooleanFieldTracksObjectPresence(WriterVersion version) throws IOException {
    GroupType booleanOnly =
        Types.requiredGroup().addField(shredded(PrimitiveTypeName.BOOLEAN)).named("a");
    MessageType fileSchema = fileSchema(objectFields(booleanOnly));
    File file =
        writeGroups(
            fileSchema,
            version,
            variant -> variant.addGroup("typed_value").addGroup("a").add("typed_value", true),
            variant ->
                variant.add("value", Binary.fromConstantByteArray(serialize(Variants.of(3)))),
            variant -> variant.addGroup("typed_value").addGroup("a"),
            variant -> {},
            variant -> variant.addGroup("typed_value").addGroup("a").add("typed_value", false));

    assertMatchesRowReader(file, 2);
  }

  @Test
  void valueOnlyFieldOfObjectWithoutValueMatchesRowReader() throws IOException {
    GroupType valueOnly =
        Types.requiredGroup()
            .addField(Types.optional(PrimitiveTypeName.BINARY).named("value"))
            .named("a");
    MessageType fileSchema =
        variantSchema(objectFields(valueOnly, field("b", shredded(PrimitiveTypeName.INT32))));
    File file =
        writeGroups(
            fileSchema,
            variant -> {
              Group typed = variant.addGroup("typed_value");
              typed
                  .addGroup("a")
                  .add("value", Binary.fromConstantByteArray(serialize(Variants.of(3))));
              typed.addGroup("b").add("typed_value", 1);
            },
            variant -> {
              Group typed = variant.addGroup("typed_value");
              typed.addGroup("a");
              typed.addGroup("b");
            },
            variant -> {});

    assertMatchesRowReader(file, BATCH_SIZE);
  }

  private static Stream<Arguments> writerVersions() {
    return Stream.of(
        Arguments.of(Named.of("v1 pages", WriterVersion.PARQUET_1_0)),
        Arguments.of(Named.of("v2 pages", WriterVersion.PARQUET_2_0)));
  }

  @Test
  void invalidUtf8StringMatchesRowReader() throws IOException {
    MessageType fileSchema =
        fileSchema(shredded(PrimitiveTypeName.BINARY, LogicalTypeAnnotation.stringType()));
    byte[] invalid = {'a', (byte) 0xC3, 'b', (byte) 0xED, (byte) 0xA0, (byte) 0x80, (byte) 0xFF};
    byte[] invalidFirst = {(byte) 0xFF, 'b', 'c', 'd', 'e', 'f', 'g', 'h'};
    byte[] invalidLast = {'a', 'b', 'c', 'd', 'e', 'f', 'g', (byte) 0xFF};
    byte[] invalidAfterEight = {'a', 'b', 'c', 'd', 'e', 'f', 'g', 'h', (byte) 0xFF};
    File file =
        writeGroups(
            fileSchema,
            variant -> variant.add("typed_value", Binary.fromConstantByteArray(invalid)),
            variant -> variant.add("typed_value", Binary.fromConstantByteArray(invalidFirst)),
            variant -> variant.add("typed_value", Binary.fromConstantByteArray(invalidLast)),
            variant -> variant.add("typed_value", Binary.fromConstantByteArray(invalidAfterEight)),
            variant -> variant.add("typed_value", Binary.fromString("valid é")),
            variant -> variant.add("typed_value", Binary.fromString("naïve café, déjà vu")));

    assertMatchesRowReader(file, BATCH_SIZE);
  }

  private static Stream<Arguments> malformedRows() {
    Consumer<Group> conflict =
        variant -> {
          variant.add("value", Binary.fromConstantByteArray(serialize(Variants.of(5))));
          variant.add("typed_value", 7);
        };
    Consumer<Group> nonObject =
        variant -> {
          variant.add("value", Binary.fromConstantByteArray(serialize(Variants.of(5))));
          variant.addGroup("typed_value").addGroup("a");
        };
    Consumer<Group> missingName =
        variant -> variant.addGroup("typed_value").addGroup("z").add("typed_value", 1);
    Consumer<Group> emptyDecimal =
        variant -> variant.add("typed_value", Binary.fromConstantByteArray(new byte[0]));
    Consumer<Group> wideDecimal =
        variant ->
            variant.add(
                "typed_value",
                Binary.fromConstantByteArray(
                    BigInteger.TWO.pow(128).add(BigInteger.valueOf(5)).toByteArray()));
    Consumer<Group> residualNameMissing =
        variant -> {
          variant.add(
              "metadata", Binary.fromConstantByteBuffer(falselySortedMetadata("b", "c", "a")));
          variant.add("value", Binary.fromConstantByteBuffer(singleFieldObject(2, Variants.of(1))));
          variant.addGroup("typed_value").addGroup("b").add("typed_value", 7);
        };
    return Stream.of(
        Arguments.of(
            Named.of("value and typed_value", fileSchema(shredded(PrimitiveTypeName.INT32))),
            conflict),
        Arguments.of(
            Named.of(
                "non-object value with shredded fields",
                fileSchema(objectFields(field("a", shredded(PrimitiveTypeName.INT32))))),
            nonObject),
        Arguments.of(
            Named.of(
                "shredded field missing from metadata",
                fileSchema(objectFields(field("z", shredded(PrimitiveTypeName.INT32))))),
            missingName),
        Arguments.of(
            Named.of(
                "empty binary decimal",
                fileSchema(
                    shredded(PrimitiveTypeName.BINARY, LogicalTypeAnnotation.decimalType(2, 9)))),
            emptyDecimal),
        Arguments.of(
            Named.of(
                "decimal that needs more than 16 bytes",
                fileSchema(
                    shredded(PrimitiveTypeName.BINARY, LogicalTypeAnnotation.decimalType(0, 40)))),
            wideDecimal),
        Arguments.of(
            Named.of(
                "residual field missing from metadata",
                fileSchema(objectFields(field("b", shredded(PrimitiveTypeName.INT32))))),
            residualNameMissing));
  }

  @ParameterizedTest
  @MethodSource("malformedRows")
  void malformedRowFailsLikeRowReader(MessageType fileSchema, Consumer<Group> row)
      throws IOException {
    File file = writeGroups(fileSchema, row);

    Throwable rowFailure = catchThrowable(() -> readShredded(file, false, BATCH_SIZE));
    assertThat(rowFailure).isNotNull();
    assertThatThrownBy(() -> readShredded(file, true, BATCH_SIZE))
        .isInstanceOf(rowFailure.getClass())
        .hasMessage(rowFailure.getMessage());
  }

  private static Stream<Arguments> residuals() {
    ByteBuffer sorted =
        VariantTestUtil.createObject(
            FIELDS, Map.of("a", Variants.of(1), "b", Variants.of("residual"), "c", Variants.of(3)));
    ByteBuffer fields = ByteBuffer.wrap(serialize(FIELDS));
    List<String> wideNames = Lists.newArrayList("a");
    for (int index = 0; index < 300; index += 1) {
      wideNames.add(String.format(Locale.ROOT, "f%03d", index));
    }

    VariantMetadata wide = Variants.metadata(wideNames);
    return Stream.of(
        Arguments.of(Named.of("residual repeats a shredded field", sorted), fields),
        Arguments.of(Named.of("residual fields out of order", twoFieldObject("c", "a")), fields),
        Arguments.of(Named.of("residual repeats a field name", twoFieldObject("b", "b")), fields),
        Arguments.of(
            Named.of("residual values stored out of field order", valuesOutOfFieldOrder()), fields),
        Arguments.of(
            Named.of(
                "residual with two-byte offsets",
                VariantTestUtil.createObject(FIELDS, Map.of("b", Variants.of("x".repeat(300))))),
            fields),
        Arguments.of(
            Named.of(
                "residual uses a duplicate name's second id",
                singleFieldObject(2, Variants.of("x"))),
            VariantTestUtil.createMetadata(Lists.newArrayList("a", "b", "b"), false)),
        Arguments.of(
            Named.of(
                "residual with two-byte field ids",
                VariantTestUtil.createObject(wide, Map.of("f001", Variants.of(1)))),
            ByteBuffer.wrap(serialize(wide))));
  }

  @ParameterizedTest
  @MethodSource("residuals")
  void residualObjectMatchesRowReader(ByteBuffer residual, ByteBuffer metadata) throws IOException {
    MessageType fileSchema =
        fileSchema(objectFields(field("a", shredded(PrimitiveTypeName.INT32))));
    File file =
        writeGroups(
            fileSchema,
            variant -> {
              variant.add("metadata", Binary.fromConstantByteBuffer(metadata));
              variant.add("value", Binary.fromConstantByteBuffer(residual));
              Group typed = variant.addGroup("typed_value");
              typed.addGroup("a").add("typed_value", 9);
            },
            variant -> {
              variant.add("metadata", Binary.fromConstantByteBuffer(metadata));
              variant.add("value", Binary.fromConstantByteBuffer(residual));
              variant.addGroup("typed_value").addGroup("a");
            });

    assertMatchesRowReader(file, BATCH_SIZE);
  }

  @Test
  void nullStructHoldingShreddedVariantReadsAsNull() throws IOException {
    Schema schema =
        new Schema(
            NestedField.optional(
                2, "s", StructType.of(NestedField.optional(1, "v", VariantType.get()))));
    MessageType fileSchema =
        Types.buildMessage()
            .addField(
                Types.buildGroup(Type.Repetition.OPTIONAL)
                    .addFields(
                        fileSchema(shredded(PrimitiveTypeName.INT32))
                            .getFields()
                            .toArray(new Type[0]))
                    .id(2)
                    .named("s"))
            .named("table");
    File file = new File(tempDir, "struct.parquet");
    SimpleGroupFactory factory = new SimpleGroupFactory(fileSchema);
    try (ParquetWriter<Group> writer =
        ExampleParquetWriter.builder(new LocalOutputFile(file.toPath()))
            .withType(fileSchema)
            .build()) {
      writer.write(factory.newGroup());
      Group record = factory.newGroup();
      Group variant = record.addGroup("s").addGroup("v");
      variant.add("metadata", Binary.fromConstantByteArray(serialize(EMPTY)));
      variant.add("typed_value", 5);
      writer.write(record);
    }

    List<Boolean> structNulls = Lists.newArrayList();
    try (CloseableIterable<VectorHolder> batches =
        Parquet.read(Files.localInput(file))
            .project(schema)
            .recordsPerBatch(BATCH_SIZE)
            .createBatchedReaderFunc(
                type ->
                    TypeWithSchemaVisitor.visit(
                        schema.asStruct(), type, new ShreddedReaderBuilder(schema, type, true)))
            .build()) {
      for (VectorHolder batch : batches) {
        for (int row = 0; row < batch.numValues(); row += 1) {
          structNulls.add(batch.nullabilityHolder().isNullAt(row) == 1);
        }
      }
    }

    assertThat(structNulls).containsExactly(true, false);
  }

  @Test
  void shreddedReaderReleasesMemoryOnClose() throws IOException {
    File file =
        write(MIXED_OBJECT, mixedObjects(), WriterVersion.PARQUET_1_0, true, ImmutableMap.of());
    long allocatedBefore = ArrowAllocation.rootAllocator().getAllocatedMemory();

    readShredded(file, true, BATCH_SIZE);

    assertThat(ArrowAllocation.rootAllocator().getAllocatedMemory()).isEqualTo(allocatedBefore);
  }

  private static void assertMatchesRowReader(File file, int batchSize) throws IOException {
    assertThat(readShredded(file, true, batchSize))
        .containsExactlyElementsOf(readShredded(file, false, batchSize));
  }

  private File write(
      Type typedValue,
      List<Variant> values,
      WriterVersion version,
      boolean dictionary,
      Map<String, String> properties)
      throws IOException {
    File file = new File(tempDir, "shredded.parquet");
    try (FileAppender<GenericRecord> writer =
        Parquet.write(Files.localOutput(file))
            .schema(SCHEMA)
            .variantShreddingFunc((id, name) -> typedValue)
            .createWriterFunc(GenericParquetWriter::create)
            .writerVersion(version)
            .set(ParquetOutputFormat.ENABLE_DICTIONARY, Boolean.toString(dictionary))
            .setAll(properties)
            .build()) {
      for (Variant value : values) {
        GenericRecord record = GenericRecord.create(SCHEMA);
        record.setField("v", value);
        writer.add(record);
      }
    }

    return file;
  }

  @SafeVarargs
  private File writeGroups(MessageType fileSchema, Consumer<Group>... rows) throws IOException {
    return writeGroups(fileSchema, WriterVersion.PARQUET_1_0, rows);
  }

  @SafeVarargs
  private File writeGroups(MessageType fileSchema, WriterVersion version, Consumer<Group>... rows)
      throws IOException {
    File file = new File(tempDir, "groups.parquet");
    SimpleGroupFactory factory = new SimpleGroupFactory(fileSchema);
    try (ParquetWriter<Group> writer =
        ExampleParquetWriter.builder(new LocalOutputFile(file.toPath()))
            .withType(fileSchema)
            .withWriterVersion(version)
            .build()) {
      for (Consumer<Group> row : rows) {
        Group record = factory.newGroup();
        Group variant = record.addGroup("v");
        row.accept(variant);
        if (variant.getFieldRepetitionCount("metadata") == 0) {
          variant.add("metadata", Binary.fromConstantByteArray(serialize(FIELDS)));
        }
        writer.write(record);
      }
    }

    return file;
  }

  private static List<String> readShredded(File file, boolean vectorizeShredded, int batchSize)
      throws IOException {
    List<String> rows = Lists.newArrayList();
    try (CloseableIterable<VectorHolder> batches =
        Parquet.read(Files.localInput(file))
            .project(SCHEMA)
            .recordsPerBatch(batchSize)
            .createBatchedReaderFunc(
                fileSchema -> {
                  VectorizedReader<?> reader = buildReader(fileSchema, vectorizeShredded);
                  if (vectorizeShredded) {
                    assertThat(reader)
                        .isInstanceOf(VectorizedArrowReader.VectorizedShreddedVariantReader.class);
                  }

                  return reader;
                })
            .build()) {
      for (VectorHolder batch : batches) {
        VectorHolder.VariantVectorHolder variants = (VectorHolder.VariantVectorHolder) batch;
        VectorHolder values = variants.valueHolder();
        for (int row = 0; row < batch.numValues(); row += 1) {
          if (values.nullabilityHolder().isNullAt(row) == 1) {
            rows.add(null);
          } else {
            rows.add(
                HEX.formatHex(binary(variants.metadataHolder(), row))
                    + ":"
                    + HEX.formatHex(((VarBinaryVector) values.vector()).get(row)));
          }
        }
      }
    }

    return rows;
  }

  private static byte[] binary(VectorHolder holder, int row) {
    if (holder.isDictionaryEncoded()) {
      int id = holder.vector().getDataBuffer().getInt((long) row * Integer.BYTES);
      return holder.dictionary().decodeToBinary(id).getBytes();
    }

    VarBinaryVector vector = (VarBinaryVector) holder.vector();
    int start = vector.getStartOffset(row);
    byte[] bytes = new byte[vector.getStartOffset(row + 1) - start];
    vector.getDataBuffer().getBytes(start, bytes);
    return bytes;
  }

  private static VectorizedReader<?> buildReader(
      MessageType fileSchema, boolean vectorizeShredded) {
    return TypeWithSchemaVisitor.visit(
        SCHEMA.asStruct(),
        fileSchema,
        new ShreddedReaderBuilder(SCHEMA, fileSchema, vectorizeShredded));
  }

  private static MessageType fileSchema(Type typedValue) {
    return variantSchema(Types.optional(PrimitiveTypeName.BINARY).named("value"), typedValue);
  }

  private static MessageType variantSchema(Type... valueFields) {
    return Types.buildMessage()
        .addField(
            Types.buildGroup(Type.Repetition.OPTIONAL)
                .as(LogicalTypeAnnotation.variantType(Variant.VARIANT_SPEC_VERSION))
                .addField(Types.required(PrimitiveTypeName.BINARY).named("metadata"))
                .addFields(valueFields)
                .id(1)
                .named("v"))
        .named("table");
  }

  private static Arguments primitive(String name, Type typedValue, VariantValue... values) {
    List<Variant> variants = Lists.newArrayList();
    for (VariantValue value : values) {
      variants.add(Variant.of(EMPTY, value));
    }

    variants.add(Variant.of(EMPTY, Variants.of("a value of another type")));
    variants.add(Variant.of(EMPTY, Variants.ofNull()));
    variants.add(object(Map.of("a", Variants.of(1))));
    variants.add(null);
    return Arguments.of(Named.of(name, typedValue), variants);
  }

  private static List<Variant> cycle(List<Variant> values) {
    List<Variant> rows = Lists.newArrayList();
    for (int row = 0; row < NUM_ROWS; row += 1) {
      rows.add(values.get(row % values.size()));
    }

    return rows;
  }

  private static Stream<Arguments> plainAndDictionary(Arguments arguments) {
    Named<?> typedValue = (Named<?>) arguments.get()[0];
    Object values = arguments.get()[1];
    return Stream.of(
        Arguments.of(
            Named.of(typedValue.getName() + ", v1 plain", typedValue.getPayload()), values, false),
        Arguments.of(
            Named.of(typedValue.getName() + ", v2 dictionary", typedValue.getPayload()),
            values,
            true));
  }

  private static Variant object(Map<String, VariantValue> fields) {
    return object(FIELDS, fields);
  }

  private static Variant object(VariantMetadata metadata, Map<String, VariantValue> fields) {
    ShreddedObject object = Variants.object(metadata);
    fields.forEach(object::put);
    return Variant.of(metadata, object);
  }

  private static ShreddedObject nestedObject(Map<String, VariantValue> fields) {
    ShreddedObject object = Variants.object(FIELDS);
    fields.forEach(object::put);
    return object;
  }

  // a two-field object whose field IDs are not sorted by name, which the spec does not allow
  private static ByteBuffer twoFieldObject(String firstName, String secondName) {
    byte[] first = serialize(Variants.of("first"));
    byte[] second = serialize(Variants.of(2));
    ByteBuffer object = ByteBuffer.allocate(7 + first.length + second.length);
    object.put((byte) 0b10).put((byte) 2);
    object.put((byte) FIELDS.id(firstName)).put((byte) FIELDS.id(secondName));
    object.put((byte) 0).put((byte) first.length).put((byte) (first.length + second.length));
    object.put(first).put(second).flip();
    return object;
  }

  private static ByteBuffer valuesOutOfFieldOrder() {
    byte[] second = serialize(Variants.of("second"));
    byte[] third = serialize(Variants.of(3));
    ByteBuffer object = ByteBuffer.allocate(7 + second.length + third.length);
    object.put((byte) 0b10).put((byte) 2);
    object.put((byte) FIELDS.id("b")).put((byte) FIELDS.id("c"));
    object.put((byte) third.length).put((byte) 0).put((byte) (second.length + third.length));
    object.put(third).put(second).flip();
    return object;
  }

  private static ByteBuffer singleFieldObject(int fieldId, VariantValue value) {
    byte[] serialized = serialize(value);
    ByteBuffer object = ByteBuffer.allocate(5 + serialized.length);
    object.put((byte) 0b10).put((byte) 1).put((byte) fieldId);
    object.put((byte) 0).put((byte) serialized.length).put(serialized).flip();
    return object;
  }

  // the names are not sorted, so a sorted lookup can miss a name the dictionary contains
  private static ByteBuffer falselySortedMetadata(String... names) {
    ByteBuffer metadata = VariantTestUtil.createMetadata(Lists.newArrayList(names), false);
    return metadata.put(0, (byte) (metadata.get(0) | SORTED_STRINGS));
  }

  private static Binary decimalBytes(long unscaled) {
    return Binary.fromConstantByteArray(BigInteger.valueOf(unscaled).toByteArray());
  }

  private static Binary paddedDecimal(long unscaled, int width) {
    byte[] bytes = new byte[width];
    if (unscaled < 0) {
      Arrays.fill(bytes, (byte) 0xFF);
    }

    byte[] value = BigInteger.valueOf(unscaled).toByteArray();
    System.arraycopy(value, 0, bytes, width - value.length, value.length);
    return Binary.fromConstantByteArray(bytes);
  }

  private static Type shredded(PrimitiveTypeName type) {
    return Types.optional(type).named("typed_value");
  }

  private static Type shredded(PrimitiveTypeName type, LogicalTypeAnnotation logical) {
    return Types.optional(type).as(logical).named("typed_value");
  }

  private static GroupType stringField(String name) {
    return field(name, shredded(PrimitiveTypeName.BINARY, LogicalTypeAnnotation.stringType()));
  }

  private static GroupType field(String name, Type typedValue) {
    return Types.requiredGroup()
        .addField(Types.optional(PrimitiveTypeName.BINARY).named("value"))
        .addField(typedValue)
        .named(name);
  }

  private static GroupType objectFields(GroupType... fields) {
    return Types.optionalGroup().addFields(fields).named("typed_value");
  }

  private static byte[] serialize(VariantValue value) {
    ByteBuffer buffer = ByteBuffer.allocate(value.sizeInBytes()).order(ByteOrder.LITTLE_ENDIAN);
    value.writeTo(buffer, 0);
    return buffer.array();
  }

  private static byte[] serialize(VariantMetadata metadata) {
    ByteBuffer buffer = ByteBuffer.allocate(metadata.sizeInBytes()).order(ByteOrder.LITTLE_ENDIAN);
    metadata.writeTo(buffer, 0);
    return buffer.array();
  }

  private static class ShreddedReaderBuilder extends VectorizedReaderBuilder {
    private final boolean vectorizeShredded;

    ShreddedReaderBuilder(Schema schema, MessageType fileSchema, boolean vectorizeShredded) {
      super(schema, fileSchema, false, ImmutableMap.of(), readers -> readers.get(0));
      this.vectorizeShredded = vectorizeShredded;
    }

    @Override
    protected boolean supportsStructs() {
      return true;
    }

    @Override
    protected boolean supportsShreddedVariants() {
      return vectorizeShredded;
    }
  }
}
