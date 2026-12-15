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
import static org.apache.iceberg.expressions.Expressions.equal;
import static org.assertj.core.api.Assertions.assertThat;

import java.io.File;
import java.io.IOException;
import org.apache.iceberg.Files;
import org.apache.iceberg.Metrics;
import org.apache.iceberg.MetricsConfig;
import org.apache.iceberg.Schema;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.types.Conversions;
import org.apache.iceberg.types.Types.TimeType;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.hadoop.metadata.BlockMetaData;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.LogicalTypeAnnotation.TimeUnit;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName;
import org.apache.parquet.schema.Types;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class TestParquetTimeMillis {
  private static final int MIN_MILLIS = 43_200_123;
  private static final int MAX_MILLIS = 86_399_999;

  @TempDir private File temp;

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void fileBoundsInMicros(boolean adjustedToUTC) throws IOException {
    Metrics metrics =
        ParquetUtil.fileMetrics(writeTimes(adjustedToUTC), MetricsConfig.getDefault());

    assertThat(metrics.lowerBounds())
        .containsEntry(
            1, Conversions.toByteBuffer(TimeType.get(), MILLISECONDS.toMicros(MIN_MILLIS)));
    assertThat(metrics.upperBounds())
        .containsEntry(
            1, Conversions.toByteBuffer(TimeType.get(), MILLISECONDS.toMicros(MAX_MILLIS)));
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void rowGroupBoundsInMicros(boolean adjustedToUTC) throws IOException {
    try (ParquetFileReader reader =
        ParquetFileReader.open(ParquetIO.file(writeTimes(adjustedToUTC)))) {
      MessageType fileSchema = reader.getFileMetaData().getSchema();
      Schema schema = ParquetSchemaUtil.convert(fileSchema);
      BlockMetaData rowGroup = reader.getRowGroups().get(0);
      long minMicros = MILLISECONDS.toMicros(MIN_MILLIS);

      assertThat(
              new ParquetMetricsRowGroupFilter(schema, equal("t", minMicros))
                  .shouldRead(fileSchema, rowGroup))
          .isTrue();
      assertThat(
              new ParquetMetricsRowGroupFilter(schema, equal("t", minMicros - 1))
                  .shouldRead(fileSchema, rowGroup))
          .isFalse();
    }
  }

  private InputFile writeTimes(boolean adjustedToUTC) throws IOException {
    MessageType schema =
        new MessageType(
            "test",
            Types.required(PrimitiveTypeName.INT32)
                .as(LogicalTypeAnnotation.timeType(adjustedToUTC, TimeUnit.MILLIS))
                .id(1)
                .named("t"));
    File file = new File(temp, "times.parquet");
    try (ParquetWriter<Group> writer =
        ExampleParquetWriter.builder(ParquetIO.file(Files.localOutput(file)))
            .withType(schema)
            .build()) {
      SimpleGroupFactory groups = new SimpleGroupFactory(schema);
      writer.write(groups.newGroup().append("t", MIN_MILLIS));
      writer.write(groups.newGroup().append("t", MAX_MILLIS));
    }

    return Files.localInput(file);
  }
}
