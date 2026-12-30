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

import static org.apache.iceberg.Files.localInput;
import static org.apache.iceberg.Files.localOutput;
import static org.apache.iceberg.types.Types.NestedField.optional;
import static org.apache.iceberg.types.Types.NestedField.required;

import java.io.Closeable;
import java.io.File;
import java.io.IOException;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.function.Consumer;
import java.util.function.Function;
import org.apache.avro.generic.GenericData;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.Schema;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetReaders;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.FileAppender;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.types.Types.LongType;
import org.apache.iceberg.types.Types.TimestampType;
import org.apache.parquet.column.ParquetProperties;
import org.apache.parquet.column.ParquetProperties.WriterVersion;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.LogicalTypeAnnotation.TimeUnit;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.MessageTypeParser;
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName;
import org.apache.parquet.schema.Types;

/** Utilities for tests that need to write Parquet files. */
public class ParquetWritingTestUtils {

  static final int MIN_MILLIS = 43_200_123;
  static final int MAX_MILLIS = 86_399_999;

  private ParquetWritingTestUtils() {}

  static long write(
      File file,
      Schema schema,
      Map<String, String> properties,
      Function<MessageType, ParquetValueWriter<?>> createWriterFunc,
      GenericData.Record... records)
      throws IOException {

    long len;

    FileAppender<GenericData.Record> writer =
        Parquet.write(localOutput(file))
            .schema(schema)
            .setAll(properties)
            .createWriterFunc(createWriterFunc)
            .build();

    try (Closeable toClose = writer) {
      writer.addAll(Lists.newArrayList(records));
      len =
          writer
              .length(); // in deprecated adapter we need to get the length first and then close the
      // writer
    }

    if (writer instanceof ParquetWriter) {
      len = writer.length();
    }
    return len;
  }

  static File createTempFile(Path temp) throws IOException {
    File tmpFolder = temp.resolve("parquet").toFile();
    String filename = UUID.randomUUID().toString();
    return new File(tmpFolder, FileFormat.PARQUET.addExtension(filename));
  }

  static InputFile writeTimeMillis(File temp, boolean adjustedToUTC) throws IOException {
    return writeTimeMillis(temp, adjustedToUTC, ParquetProperties.DEFAULT_WRITER_VERSION);
  }

  static InputFile writeTimeMillis(File temp, boolean adjustedToUTC, WriterVersion writerVersion)
      throws IOException {
    MessageType schema =
        new MessageType(
            "test",
            Types.required(PrimitiveTypeName.INT32)
                .as(LogicalTypeAnnotation.timeType(adjustedToUTC, TimeUnit.MILLIS))
                .id(1)
                .named("t"));
    File file = new File(temp, "times.parquet");
    try (var writer =
        ExampleParquetWriter.builder(ParquetIO.file(localOutput(file)))
            .withType(schema)
            .withWriterVersion(writerVersion)
            .build()) {
      SimpleGroupFactory groups = new SimpleGroupFactory(schema);
      // Repeat both values so Parquet keeps dictionary encoding.
      for (int i = 0; i < 10; i += 1) {
        writer.write(groups.newGroup().append("t", MIN_MILLIS));
        writer.write(groups.newGroup().append("t", MAX_MILLIS));
      }
    }

    return localInput(file);
  }

  static InputFile writeTimestampMillis(File file, boolean adjustedToUTC, List<Long> timestamps)
      throws IOException {
    return writeTimestampMillis(
        file, adjustedToUTC, timestamps, 1, builder -> builder.withDictionaryEncoding(false));
  }

  static InputFile writeTimestampMillis(
      File file,
      boolean adjustedToUTC,
      List<Long> timestamps,
      int copies,
      Consumer<ExampleParquetWriter.Builder> configure)
      throws IOException {
    MessageType schema =
        MessageTypeParser.parseMessageType(
            "message test { required int64 id = 1; optional int64 ts (TIMESTAMP(MILLIS,%s)) = 2; }"
                .formatted(adjustedToUTC));
    ExampleParquetWriter.Builder builder =
        ExampleParquetWriter.builder(ParquetIO.file(localOutput(file))).withType(schema);
    configure.accept(builder);
    try (var writer = builder.build()) {
      SimpleGroupFactory groups = new SimpleGroupFactory(schema);
      long id = 1L;
      for (Long timestamp : timestamps) {
        var row = groups.newGroup().append("id", id++);
        if (timestamp != null) {
          row.append("ts", timestamp);
        }

        for (int i = 0; i < copies; i += 1) {
          writer.write(row);
        }
      }
    }

    return localInput(file);
  }

  static List<Object> readTimestampMillis(InputFile input, boolean adjustedToUTC, Expression filter)
      throws IOException {
    TimestampType type = adjustedToUTC ? TimestampType.withZone() : TimestampType.withoutZone();
    Schema schema = new Schema(required(1, "id", LongType.get()), optional(2, "ts", type));
    try (CloseableIterable<Record> rows =
        Parquet.read(input)
            .project(schema)
            .createReaderFunc(GenericParquetReaders::buildReader)
            .filter(filter)
            .build()) {
      List<Object> timestamps = Lists.newArrayList();
      for (Record row : rows) {
        timestamps.add(row.getField("ts"));
      }

      return timestamps;
    }
  }
}
