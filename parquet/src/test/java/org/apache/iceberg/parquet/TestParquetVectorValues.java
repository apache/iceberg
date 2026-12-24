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

import static org.apache.iceberg.types.Types.NestedField.optional;
import static org.apache.iceberg.types.Types.NestedField.required;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.File;
import java.io.IOException;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import org.apache.iceberg.Files;
import org.apache.iceberg.Metrics;
import org.apache.iceberg.Schema;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetReaders;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.FileAppender;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.types.Types.VectorType.ElementType;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

public class TestParquetVectorValues {
  private static final int DIMENSION = 3;

  @TempDir private Path temp;

  private static Schema schemaOf(ElementType elementType) {
    return new Schema(
        required(1, "id", Types.LongType.get()),
        optional(2, "embedding", Types.VectorType.of(elementType, DIMENSION)),
        required(3, "required_embedding", Types.VectorType.of(elementType, DIMENSION)));
  }

  /** Values that are exactly representable in every element type, including float16. */
  private static List<Object> values(ElementType elementType, int seed) {
    switch (elementType) {
      case INT8:
      case INT16:
      case INT32:
        return Arrays.asList(seed, -seed, 100);
      case INT64:
        return Arrays.asList((long) seed, -(long) seed, Long.MAX_VALUE);
      case FLOAT16:
      case FLOAT32:
        return Arrays.asList((float) seed, -1.5f * seed, 0.0f);
      case FLOAT64:
        return Arrays.asList((double) seed, -1.5d * seed, Double.MAX_VALUE);
      default:
        throw new IllegalStateException("Unexpected element type: " + elementType);
    }
  }

  private static Record record(Schema schema, long id, Object embedding, Object required) {
    Record record = GenericRecord.create(schema);
    record.setField("id", id);
    record.setField("embedding", embedding);
    record.setField("required_embedding", required);
    return record;
  }

  private File write(Schema schema, List<Record> records) throws IOException {
    File file = temp.resolve("vectors-" + System.nanoTime() + ".parquet").toFile();
    try (FileAppender<Record> appender =
        Parquet.write(Files.localOutput(file))
            .schema(schema)
            .createWriterFunc(GenericParquetWriter::create)
            .build()) {
      appender.addAll(records);
    }

    return file;
  }

  private static List<Record> read(Schema projection, File file) throws IOException {
    return read(projection, file, Expressions.alwaysTrue());
  }

  private static List<Record> read(Schema projection, File file, Expression filter)
      throws IOException {
    try (CloseableIterable<Record> reader =
        Parquet.read(Files.localInput(file))
            .project(projection)
            .filter(filter)
            .createReaderFunc(
                fileSchema -> GenericParquetReaders.buildReader(projection, fileSchema))
            .build()) {
      return Lists.newArrayList(reader);
    }
  }

  @ParameterizedTest
  @EnumSource(ElementType.class)
  public void testRoundTrip(ElementType elementType) throws IOException {
    Schema schema = schemaOf(elementType);
    List<Record> records =
        Lists.newArrayList(
            record(schema, 1L, values(elementType, 1), values(elementType, 2)),
            record(schema, 2L, null, values(elementType, 3)),
            record(schema, 3L, values(elementType, 4), values(elementType, 5)));

    List<Record> actual = read(schema, write(schema, records));

    assertThat(actual).hasSize(3);
    for (int i = 0; i < records.size(); i += 1) {
      assertThat(actual.get(i).getField("id")).isEqualTo(records.get(i).getField("id"));
      assertThat(actual.get(i).getField("embedding"))
          .isEqualTo(records.get(i).getField("embedding"));
      assertThat(actual.get(i).getField("required_embedding"))
          .isEqualTo(records.get(i).getField("required_embedding"));
    }
  }

  @Test
  public void testFloat16RoundsToHalfPrecision() throws IOException {
    Schema schema = schemaOf(ElementType.FLOAT16);
    List<Object> input = Arrays.asList(0.1f, 65504.0f, -1.0e-7f);
    Record written = record(schema, 1L, input, input);

    Record actual = read(schema, write(schema, Lists.newArrayList(written))).get(0);

    assertThat((List<Float>) actual.getField("embedding"))
        .containsExactly(
            HalfFloat.toFloat(HalfFloat.fromFloat(0.1f)),
            65504.0f,
            HalfFloat.toFloat(HalfFloat.fromFloat(-1.0e-7f)));
    assertThat((Float) ((List<?>) actual.getField("embedding")).get(0)).isNotEqualTo(0.1f);
  }

  @Test
  public void testProjectionWithoutVector() throws IOException {
    Schema schema = schemaOf(ElementType.FLOAT32);
    File file =
        write(
            schema,
            Lists.newArrayList(
                record(
                    schema, 7L, values(ElementType.FLOAT32, 1), values(ElementType.FLOAT32, 2))));

    Schema idOnly = schema.select("id");
    assertThat(read(idOnly, file)).hasSize(1);
    assertThat(read(idOnly, file).get(0).getField("id")).isEqualTo(7L);

    // projecting only a vector must keep the whole vector group
    Schema vectorOnly = schema.select("required_embedding");
    assertThat(read(vectorOnly, file).get(0).getField("required_embedding"))
        .isEqualTo(values(ElementType.FLOAT32, 2));
  }

  @Test
  public void testNoBoundsForVectorColumns() throws IOException {
    Schema schema = schemaOf(ElementType.FLOAT32);
    File file = temp.resolve("metrics.parquet").toFile();
    FileAppender<Record> appender =
        Parquet.write(Files.localOutput(file))
            .schema(schema)
            .createWriterFunc(GenericParquetWriter::create)
            .build();
    appender.add(
        record(schema, 1L, values(ElementType.FLOAT32, 1), values(ElementType.FLOAT32, 2)));
    appender.close();

    Metrics metrics = appender.metrics();
    assertThat(metrics.recordCount()).isEqualTo(1L);
    assertThat(metrics.lowerBounds()).containsKey(1).doesNotContainKeys(2, 3);
    assertThat(metrics.upperBounds()).containsKey(1).doesNotContainKeys(2, 3);
  }

  @Test
  public void testNullFiltersDoNotSkipRowGroups() throws IOException {
    // the vector's only leaf column has no field id, so there are no row group stats for it and
    // null filters must not treat the column as missing
    Schema schema = schemaOf(ElementType.FLOAT32);
    File file =
        write(
            schema,
            Lists.newArrayList(
                record(schema, 1L, values(ElementType.FLOAT32, 1), values(ElementType.FLOAT32, 2)),
                record(schema, 2L, null, values(ElementType.FLOAT32, 3))));

    // row group filters only skip whole row groups, so both rows come back from the one row group
    assertThat(read(schema, file, Expressions.notNull("embedding"))).hasSize(2);
    assertThat(read(schema, file, Expressions.isNull("embedding"))).hasSize(2);
    assertThat(read(schema, file, Expressions.notNull("required_embedding"))).hasSize(2);
  }

  @Test
  public void testReadVectorFileWithListSchema() throws IOException {
    // other writers can write FINITE_VECTOR, a LIST subtype, for a list column; it reads as a list
    Schema schema = schemaOf(ElementType.FLOAT32);
    File file =
        write(
            schema,
            Lists.newArrayList(
                record(schema, 1L, values(ElementType.FLOAT32, 1), values(ElementType.FLOAT32, 2)),
                record(schema, 2L, null, values(ElementType.FLOAT32, 3))));

    Schema listSchema =
        new Schema(
            required(1, "id", Types.LongType.get()),
            optional(2, "embedding", Types.ListType.ofRequired(4, Types.FloatType.get())));
    List<Record> actual = read(listSchema, file);

    assertThat(actual).hasSize(2);
    assertThat(actual.get(0).getField("embedding")).isEqualTo(values(ElementType.FLOAT32, 1));
    assertThat(actual.get(1).getField("embedding")).isNull();
  }

  @Test
  public void testWriteRejectsWrongDimension() {
    Schema schema = schemaOf(ElementType.INT32);

    assertThatThrownBy(
            () ->
                write(
                    schema,
                    Lists.newArrayList(
                        record(schema, 1L, Arrays.asList(1, 2), values(ElementType.INT32, 1)))))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("expected 3 elements but got 2");
  }

  @Test
  public void testWriteRejectsNullElement() {
    Schema schema = schemaOf(ElementType.INT32);

    assertThatThrownBy(
            () ->
                write(
                    schema,
                    Lists.newArrayList(
                        record(
                            schema, 1L, Arrays.asList(1, null, 3), values(ElementType.INT32, 1)))))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("elements cannot be null");
  }

  @ParameterizedTest
  @EnumSource(
      value = ElementType.class,
      names = {"FLOAT16", "FLOAT32"})
  public void testWriteRejectsNonFiniteFloats(ElementType elementType) {
    Schema schema = schemaOf(elementType);

    for (float bad : new float[] {Float.NaN, Float.POSITIVE_INFINITY, Float.NEGATIVE_INFINITY}) {
      assertThatThrownBy(
              () ->
                  write(
                      schema,
                      Lists.newArrayList(
                          record(
                              schema, 1L, Arrays.asList(1.0f, bad, 3.0f), values(elementType, 1)))))
          .isInstanceOf(IllegalArgumentException.class)
          .hasMessageContaining("Invalid " + elementType + " vector element");
    }
  }

  @Test
  public void testWriteRejectsNonFiniteDoubles() {
    Schema schema = schemaOf(ElementType.FLOAT64);

    assertThatThrownBy(
            () ->
                write(
                    schema,
                    Lists.newArrayList(
                        record(
                            schema,
                            1L,
                            Arrays.asList(1.0d, Double.NaN, 3.0d),
                            values(ElementType.FLOAT64, 1)))))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("Invalid float64 vector element");
  }

  @Test
  public void testWriteRejectsFloat16Overflow() {
    Schema schema = schemaOf(ElementType.FLOAT16);

    // 70000 fits in float32 but is beyond the half-precision range (max 65504)
    assertThatThrownBy(
            () ->
                write(
                    schema,
                    Lists.newArrayList(
                        record(
                            schema,
                            1L,
                            Arrays.asList(1.0f, 70000.0f, 3.0f),
                            values(ElementType.FLOAT16, 1)))))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("Invalid float16 vector element");
  }

  @ParameterizedTest
  @EnumSource(
      value = ElementType.class,
      names = {"INT8", "INT16"})
  public void testWriteRejectsOutOfRangeSmallInts(ElementType elementType) {
    Schema schema = schemaOf(elementType);
    int outOfRange = elementType == ElementType.INT8 ? 128 : 32768;

    assertThatThrownBy(
            () ->
                write(
                    schema,
                    Lists.newArrayList(
                        record(
                            schema, 1L, Arrays.asList(1, outOfRange, 3), values(elementType, 1)))))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("Invalid " + elementType + " vector element");
  }

  @Test
  public void testReadRejectsDifferentElementTypeOrDimension() throws IOException {
    Schema written = schemaOf(ElementType.FLOAT32);
    File file =
        write(
            written,
            Lists.newArrayList(
                record(
                    written, 1L, values(ElementType.FLOAT32, 1), values(ElementType.FLOAT32, 2))));

    Schema otherElementType = schemaOf(ElementType.FLOAT64);
    assertThatThrownBy(() -> read(otherElementType, file))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("Cannot read Parquet vector(float32, 3)");

    Schema otherDimension =
        new Schema(
            required(1, "id", Types.LongType.get()),
            optional(2, "embedding", Types.VectorType.of(ElementType.FLOAT32, 4)));
    assertThatThrownBy(() -> read(otherDimension, file))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("Cannot read Parquet vector(float32, 3)");
  }
}
