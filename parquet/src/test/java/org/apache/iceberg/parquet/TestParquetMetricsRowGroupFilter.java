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

import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static org.apache.iceberg.expressions.Expressions.and;
import static org.apache.iceberg.expressions.Expressions.equal;
import static org.apache.iceberg.expressions.Expressions.greaterThan;
import static org.apache.iceberg.expressions.Expressions.lessThan;
import static org.apache.iceberg.parquet.ParquetWritingTestUtils.MIN_MILLIS;
import static org.apache.iceberg.parquet.ParquetWritingTestUtils.readTimestampMillis;
import static org.apache.iceberg.parquet.ParquetWritingTestUtils.writeTimeMillis;
import static org.apache.iceberg.parquet.ParquetWritingTestUtils.writeTimestampMillis;
import static org.assertj.core.api.Assertions.assertThat;

import java.io.File;
import java.io.IOException;
import java.util.List;
import java.util.stream.Stream;
import org.apache.iceberg.Files;
import org.apache.iceberg.Schema;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.types.Types.StringType;
import org.apache.iceberg.util.DateTimeUtil;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.hadoop.metadata.BlockMetaData;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName;
import org.apache.parquet.schema.Types;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

class TestParquetMetricsRowGroupFilter {
  @TempDir private File temp;

  private static Stream<LogicalTypeAnnotation> stringAnnotations() {
    return Stream.of(LogicalTypeAnnotation.enumType(), LogicalTypeAnnotation.jsonType());
  }

  @ParameterizedTest
  @MethodSource("stringAnnotations")
  void annotatedStringsWithoutFieldIds(LogicalTypeAnnotation annotation) throws IOException {
    MessageType writeSchema =
        new MessageType("test", Types.optional(PrimitiveTypeName.BINARY).as(annotation).named("s"));
    File file = new File(temp, "strings.parquet");
    String value = "\"café\"";
    try (ParquetWriter<Group> writer =
        ExampleParquetWriter.builder(ParquetIO.file(Files.localOutput(file)))
            .withType(writeSchema)
            .build()) {
      SimpleGroupFactory groups = new SimpleGroupFactory(writeSchema);
      writer.write(groups.newGroup().append("s", value));
    }

    try (ParquetFileReader reader =
        ParquetFileReader.open(ParquetIO.file(Files.localInput(file)))) {
      MessageType fileSchema = reader.getFileMetaData().getSchema();
      assertThat(ParquetSchemaUtil.hasIds(fileSchema)).isFalse();
      Schema schema = ParquetSchemaUtil.convert(fileSchema);
      assertThat(schema.findType("s")).isEqualTo(StringType.get());
      assertThat(reader.getRowGroups()).hasSize(1);
      BlockMetaData rowGroup = reader.getRowGroups().get(0);
      assertThat(rowGroup.getColumns().get(0).getStatistics().hasNonNullValue()).isTrue();

      MessageType schemaWithIds = ParquetSchemaUtil.addFallbackIds(fileSchema);
      assertThat(
              new ParquetMetricsRowGroupFilter(schema, equal("s", value))
                  .shouldRead(schemaWithIds, rowGroup))
          .isTrue();
      assertThat(
              new ParquetMetricsRowGroupFilter(schema, equal("s", "\"aaa\""))
                  .shouldRead(schemaWithIds, rowGroup))
          .isFalse();
      assertThat(
              new ParquetMetricsRowGroupFilter(schema, equal("s", "\"zzz\""))
                  .shouldRead(schemaWithIds, rowGroup))
          .isFalse();
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void timeMillisBoundsInMicros(boolean adjustedToUTC) throws IOException {
    try (ParquetFileReader reader =
        ParquetFileReader.open(ParquetIO.file(writeTimeMillis(temp, adjustedToUTC)))) {
      MessageType fileSchema = reader.getFileMetaData().getSchema();
      Schema schema = ParquetSchemaUtil.convert(fileSchema);
      BlockMetaData rowGroup = reader.getRowGroups().get(0);
      long minMicros = MILLISECONDS.toMicros(MIN_MILLIS);

      assertThat(
              new ParquetMetricsRowGroupFilter(schema, equal("t", minMicros))
                  .shouldRead(fileSchema, rowGroup))
          .as("Should read: time equals lower bound")
          .isTrue();
      assertThat(
              new ParquetMetricsRowGroupFilter(schema, equal("t", minMicros - 1))
                  .shouldRead(fileSchema, rowGroup))
          .as("Should skip: time below lower bound")
          .isFalse();
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void timestampMillisBoundsInMicros(boolean adjustedToUTC) throws IOException {
    long millis = -1L;
    long micros = MILLISECONDS.toMicros(millis);
    InputFile input =
        writeTimestampMillis(new File(temp, "timestamps.parquet"), adjustedToUTC, List.of(millis));
    Object expected =
        adjustedToUTC
            ? DateTimeUtil.timestamptzFromMillis(millis)
            : DateTimeUtil.timestampFromMillis(millis);

    assertThat(readTimestampMillis(input, adjustedToUTC, lessThan("ts", micros + 1)))
        .containsExactly(expected);
    assertThat(readTimestampMillis(input, adjustedToUTC, greaterThan("ts", micros))).isEmpty();
  }

  @ParameterizedTest
  @ValueSource(longs = {Long.MAX_VALUE, -Long.MAX_VALUE})
  void timestampMillisOverflowDisablesBothBounds(long millis) throws IOException {
    InputFile input =
        writeTimestampMillis(new File(temp, "timestamps.parquet"), false, List.of(0L, millis));

    assertThat(readTimestampMillis(input, false, greaterThan("ts", 0L))).hasSize(2);
    assertThat(readTimestampMillis(input, false, lessThan("ts", 0L))).hasSize(2);
    assertThat(readTimestampMillis(input, false, and(greaterThan("ts", 0L), equal("id", 5L))))
        .isEmpty();
  }
}
