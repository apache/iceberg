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

import java.io.File;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.List;
import java.util.Map;
import java.util.function.IntFunction;
import java.util.function.ObjIntConsumer;
import org.apache.iceberg.Files;
import org.apache.iceberg.Schema;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetReaders;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.expressions.Literal;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.FileAppender;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.parquet.ParquetSchemaUtil;
import org.apache.iceberg.parquet.TypeWithSchemaVisitor;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types.BooleanType;
import org.apache.iceberg.types.Types.GeometryType;
import org.apache.iceberg.types.Types.IntegerType;
import org.apache.iceberg.types.Types.ListType;
import org.apache.iceberg.types.Types.LongType;
import org.apache.iceberg.types.Types.NestedField;
import org.apache.iceberg.types.Types.StructType;
import org.apache.iceberg.types.Types.VariantType;
import org.apache.iceberg.util.RandomUtil;
import org.apache.iceberg.variants.Variant;
import org.apache.iceberg.variants.Variants;
import org.apache.parquet.column.ParquetProperties.WriterVersion;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.hadoop.ParquetOutputFormat;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.io.LocalOutputFile;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName;
import org.apache.parquet.schema.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class TestVectorizedStructReader {

  private static final int NUM_ROWS = 250;
  private static final int BATCH_SIZE = 100;

  @TempDir private File tempDir;

  private static final Schema STRUCT_SCHEMA =
      structSchema(StructType.of(NestedField.optional(2, "id", LongType.get())));

  @Test
  void structRequiresBuilderOptIn() {
    MessageType fileSchema = ParquetSchemaUtil.convert(STRUCT_SCHEMA, "table");
    VectorizedReaderBuilder defaultBuilder =
        new VectorizedReaderBuilder(
            STRUCT_SCHEMA, fileSchema, false, ImmutableMap.of(), readers -> readers.get(0));

    assertThatThrownBy(
            () -> TypeWithSchemaVisitor.visit(STRUCT_SCHEMA.asStruct(), fileSchema, defaultBuilder))
        .isInstanceOf(UnsupportedOperationException.class)
        .hasMessage("Vectorized reads are not supported yet for struct fields");
  }

  @Test
  void booleanPresenceLeafOnV2Pages() throws IOException {
    assertStructNullsFromUnprojectedLeaf(
        BooleanType.get(), row -> row % 2 == 0, WriterVersion.PARQUET_2_0);
  }

  @Test
  void geometryPresenceLeaf() throws IOException {
    assertStructNullsFromUnprojectedLeaf(
        GeometryType.crs84(),
        row -> ByteBuffer.wrap(RandomUtil.wkbPoint(row, row * 2.0)),
        WriterVersion.PARQUET_1_0);
  }

  @Test
  void variantMetadataPresenceLeaf() throws IOException {
    assertStructNullsFromUnprojectedLeaf(
        VariantType.get(),
        row -> Variant.of(Variants.metadata(), Variants.of(row)),
        WriterVersion.PARQUET_1_0);
  }

  @Test
  void structWithOnlyVariantLeavesAppliesInitialDefault() throws IOException {
    StructType writeStruct = StructType.of(NestedField.optional(2, "v", VariantType.get()));
    File dataFile =
        write(
            writeStruct,
            (struct, row) ->
                struct.setField("v", Variant.of(Variants.metadata(), Variants.of(row))),
            WriterVersion.PARQUET_1_0);

    Schema readSchema =
        structSchema(
            StructType.of(
                NestedField.optional("added")
                    .withId(3)
                    .ofType(IntegerType.get())
                    .withInitialDefault(Literal.of(7))
                    .build()));
    assertStructNullsMatchRowReader(dataFile, readSchema, ImmutableMap.of());

    List<Record> rows = readRows(dataFile, readSchema, ImmutableMap.of());
    for (int row = 0; row < NUM_ROWS; row++) {
      Record struct = (Record) rows.get(row).get(0);
      if (row % 3 == 0) {
        assertThat(struct).isNull();
      } else {
        assertThat(struct.getField("added")).isEqualTo(7);
      }
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void partitionConstantChildReadsStructPresenceLikeRowReader(boolean constantFirst)
      throws IOException {
    NestedField constantField = NestedField.optional(2, "a", IntegerType.get());
    NestedField otherField = NestedField.optional(3, "b", IntegerType.get());
    StructType writeStruct =
        constantFirst
            ? StructType.of(constantField, otherField)
            : StructType.of(otherField, constantField);
    File dataFile =
        write(
            writeStruct,
            (struct, row) -> {
              struct.setField("a", row);
              struct.setField("b", -row);
            },
            WriterVersion.PARQUET_1_0);

    Schema readSchema = structSchema(StructType.of(constantField));
    assertStructNullsMatchRowReader(dataFile, readSchema, ImmutableMap.of(2, 5));
  }

  @Test
  void fileWithoutFieldIdsReadsStructLikeRowReader() throws IOException {
    assertStructNullsMatchRowReader(writeWithoutFieldIds(), STRUCT_SCHEMA, ImmutableMap.of());
  }

  @Test
  void structInFileWithoutFieldIdsRejectsInitialDefault() throws IOException {
    File dataFile = writeWithoutFieldIds();
    Schema readSchema =
        structSchema(
            StructType.of(
                NestedField.optional("added")
                    .withId(3)
                    .ofType(IntegerType.get())
                    .withInitialDefault(Literal.of(7))
                    .build()));
    String message =
        "Cannot apply initial default, no leaf column tracks whether struct at [s] is present";

    assertThatThrownBy(() -> readRows(dataFile, readSchema, ImmutableMap.of()))
        .isInstanceOf(IllegalStateException.class)
        .hasMessage(message);
    assertThatThrownBy(() -> readStructNulls(dataFile, readSchema, ImmutableMap.of()))
        .isInstanceOf(IllegalStateException.class)
        .hasMessage(message);
  }

  @Test
  void structInsideListIsNotReadVectorized() {
    Schema schema =
        new Schema(
            NestedField.optional(
                1,
                "list",
                ListType.ofOptional(
                    2, StructType.of(NestedField.required(3, "id", LongType.get())))));
    MessageType fileSchema = ParquetSchemaUtil.convert(schema, "table");

    Object reader =
        TypeWithSchemaVisitor.visit(
            schema.asStruct(),
            fileSchema,
            new StructReaderBuilder(schema, fileSchema, ImmutableMap.of()));

    assertThat(reader).isSameAs(VectorizedArrowReader.nulls());
  }

  @Test
  void structWithProjectedListIsNotSupported() {
    StructType struct =
        StructType.of(
            NestedField.optional(2, "items", ListType.ofOptional(3, LongType.get())),
            NestedField.optional(4, "id", LongType.get()));
    MessageType fileSchema = ParquetSchemaUtil.convert(structSchema(struct), "table");
    Schema readSchema = structSchema(StructType.of(struct.field("items")));

    assertThatThrownBy(
            () ->
                TypeWithSchemaVisitor.visit(
                    readSchema.asStruct(),
                    fileSchema,
                    new StructReaderBuilder(readSchema, fileSchema, ImmutableMap.of())))
        .isInstanceOf(UnsupportedOperationException.class)
        .hasMessage(
            "Vectorized reads are not supported yet for list or map field items in struct [s]");
  }

  private void assertStructNullsMatchRowReader(
      File dataFile, Schema readSchema, Map<Integer, ?> constants) throws IOException {
    List<Record> rows = readRows(dataFile, readSchema, constants);
    List<Boolean> structNulls = readStructNulls(dataFile, readSchema, constants);

    assertThat(structNulls).hasSize(NUM_ROWS);
    for (int row = 0; row < NUM_ROWS; row++) {
      assertThat(structNulls.get(row))
          .as("struct null flag at row %s", row)
          .isEqualTo(rows.get(row).get(0) == null);
    }
  }

  private void assertStructNullsFromUnprojectedLeaf(
      Type leafType, IntFunction<Object> leafValue, WriterVersion writerVersion)
      throws IOException {
    StructType writeStruct = StructType.of(NestedField.optional(2, "leaf", leafType));
    File dataFile =
        write(
            writeStruct,
            (struct, row) -> struct.setField("leaf", leafValue.apply(row)),
            writerVersion);

    // project only a field the file does not have, so presence comes from the unprojected leaf
    Schema readSchema =
        structSchema(StructType.of(NestedField.optional(3, "added", IntegerType.get())));
    List<Boolean> structNulls = readStructNulls(dataFile, readSchema, ImmutableMap.of());

    assertThat(structNulls).hasSize(NUM_ROWS);
    for (int row = 0; row < NUM_ROWS; row++) {
      assertThat(structNulls.get(row))
          .as("struct null flag at row %s", row)
          .isEqualTo(row % 3 == 0);
    }
  }

  private File writeWithoutFieldIds() throws IOException {
    MessageType fileSchema =
        Types.buildMessage()
            .optionalGroup()
            .optional(PrimitiveTypeName.INT64)
            .named("id")
            .named("s")
            .named("table");
    File dataFile = new File(tempDir, "no-ids.parquet");
    try (ParquetWriter<Group> writer =
        ExampleParquetWriter.builder(new LocalOutputFile(dataFile.toPath()))
            .withType(fileSchema)
            .build()) {
      SimpleGroupFactory factory = new SimpleGroupFactory(fileSchema);
      for (int row = 0; row < NUM_ROWS; row++) {
        Group record = factory.newGroup();
        if (row % 3 != 0) {
          record.addGroup("s").append("id", (long) row);
        }

        writer.write(record);
      }
    }

    return dataFile;
  }

  // writes NUM_ROWS rows where s is null on every third row
  private File write(
      StructType writeStruct, ObjIntConsumer<GenericRecord> filler, WriterVersion writerVersion)
      throws IOException {
    Schema writeSchema = structSchema(writeStruct);
    List<GenericRecord> records = Lists.newArrayList();
    for (int row = 0; row < NUM_ROWS; row++) {
      GenericRecord record = GenericRecord.create(writeSchema);
      if (row % 3 != 0) {
        GenericRecord struct = GenericRecord.create(writeStruct);
        filler.accept(struct, row);
        record.setField("s", struct);
      }

      records.add(record);
    }

    File dataFile = new File(tempDir, "struct.parquet");
    try (FileAppender<GenericRecord> writer =
        Parquet.write(Files.localOutput(dataFile))
            .schema(writeSchema)
            .createWriterFunc(GenericParquetWriter::create)
            .writerVersion(writerVersion)
            .set(ParquetOutputFormat.ENABLE_DICTIONARY, "false")
            .build()) {
      writer.addAll(records);
    }

    return dataFile;
  }

  private static Schema structSchema(StructType struct) {
    return new Schema(NestedField.optional(1, "s", struct));
  }

  private static List<Record> readRows(File dataFile, Schema readSchema, Map<Integer, ?> constants)
      throws IOException {
    try (CloseableIterable<Record> rows =
        Parquet.read(Files.localInput(dataFile))
            .project(readSchema)
            .createReaderFunc(
                fileSchema -> GenericParquetReaders.buildReader(readSchema, fileSchema, constants))
            .build()) {
      return Lists.newArrayList(rows);
    }
  }

  private static List<Boolean> readStructNulls(
      File dataFile, Schema readSchema, Map<Integer, ?> constants) throws IOException {
    List<Boolean> structNulls = Lists.newArrayList();
    try (CloseableIterable<VectorHolder> batches =
        Parquet.read(Files.localInput(dataFile))
            .project(readSchema)
            .recordsPerBatch(BATCH_SIZE)
            .createBatchedReaderFunc(
                fileSchema ->
                    TypeWithSchemaVisitor.visit(
                        readSchema.asStruct(),
                        fileSchema,
                        new StructReaderBuilder(readSchema, fileSchema, constants)))
            .build()) {
      for (VectorHolder batch : batches) {
        boolean allNull =
            batch instanceof VectorHolder.ConstantVectorHolder
                && ((VectorHolder.ConstantVectorHolder<?>) batch).getConstant() == null;
        NullabilityHolder nulls = batch.nullabilityHolder();
        for (int idx = 0; idx < batch.numValues(); idx++) {
          structNulls.add(allNull || nulls.isNullAt(idx) == 1);
        }
      }
    }

    return structNulls;
  }

  private static class StructReaderBuilder extends VectorizedReaderBuilder {
    StructReaderBuilder(Schema schema, MessageType fileSchema, Map<Integer, ?> constants) {
      super(schema, fileSchema, false, constants, readers -> readers.get(0));
    }

    @Override
    protected boolean supportsStructs() {
      return true;
    }
  }
}
