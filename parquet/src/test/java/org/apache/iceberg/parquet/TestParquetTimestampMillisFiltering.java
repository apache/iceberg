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

import static org.apache.iceberg.expressions.Expressions.and;
import static org.apache.iceberg.expressions.Expressions.equal;
import static org.apache.iceberg.expressions.Expressions.lessThan;
import static org.apache.iceberg.types.Types.NestedField.required;
import static org.assertj.core.api.Assertions.assertThat;

import java.io.File;
import java.io.IOException;
import org.apache.avro.LogicalTypes;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecordBuilder;
import org.apache.iceberg.Files;
import org.apache.iceberg.Schema;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.mapping.MappingUtil;
import org.apache.iceberg.types.Types.IntegerType;
import org.apache.iceberg.types.Types.TimestampType;
import org.apache.parquet.avro.AvroParquetWriter;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.metadata.BlockMetaData;
import org.apache.parquet.io.LocalOutputFile;
import org.apache.parquet.schema.MessageType;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class TestParquetTimestampMillisFiltering {

  private static final Schema SCHEMA =
      new Schema(required(1, "id", IntegerType.get()), required(2, "ts", TimestampType.withZone()));

  @TempDir private File temp;

  @Test
  void equalOnTimestampMillisColumn() throws IOException {
    File file = writeParquet(1577836800123000L, "parquet.bloom.filter.enabled", "true");

    try (CloseableIterable<Record> records =
        Parquet.read(Files.localInput(file))
            .project(SCHEMA)
            .filter(equal("ts", 1577836800123000L))
            .build()) {
      assertThat(records).hasSize(1);
    }
  }

  @Test
  void equalOnNegativeTimestampMillisColumn() throws IOException {
    File file = writeParquet(-1000L);

    try (CloseableIterable<Record> records =
        Parquet.read(Files.localInput(file)).project(SCHEMA).filter(equal("ts", -1000L)).build()) {
      assertThat(records).hasSize(1);
    }
  }

  @Test
  void lessThanOnNegativeTimestampMillisColumn() throws IOException {
    File file = writeParquet(-1000L);

    try (CloseableIterable<Record> records =
        Parquet.read(Files.localInput(file))
            .project(SCHEMA)
            .filter(lessThan("ts", -999L))
            .build()) {
      assertThat(records).hasSize(1);
    }
  }

  @Test
  void lessThanBoundaryOnTimestampMillisColumn() throws IOException {
    File file = writeParquet(1000L);

    try (CloseableIterable<Record> records =
        Parquet.read(Files.localInput(file))
            .project(SCHEMA)
            .filter(lessThan("ts", 1500L))
            .build()) {
      assertThat(records).hasSize(1);
    }
  }

  @Test
  void bloomFilterMatchesTimestampMillisColumn() throws IOException {
    File file = writeParquet(1577836800123000L, "parquet.bloom.filter.enabled", "true");

    try (ParquetFileReader reader =
        ParquetFileReader.open(ParquetIO.file(Files.localInput(file)))) {
      BlockMetaData rowGroup = reader.getRowGroups().get(0);
      MessageType fileSchema =
          ParquetSchemaUtil.applyNameMapping(
              reader.getFileMetaData().getSchema(), MappingUtil.create(SCHEMA));

      ParquetBloomRowGroupFilter filter =
          new ParquetBloomRowGroupFilter(SCHEMA, equal("ts", 1577836800123000L));

      assertThat(filter.shouldRead(fileSchema, rowGroup, reader.getBloomFilterDataReader(rowGroup)))
          .as("Bloom filter should match the value stored in milliseconds")
          .isTrue();
    }
  }

  @Test
  void subMillisecondEqualityMatchesNoRows() throws IOException {
    File file = writeParquet(1577836800123456L);

    try (CloseableIterable<Record> records =
        Parquet.read(Files.localInput(file))
            .project(SCHEMA)
            .filter(equal("ts", 1577836800123456L))
            .build()) {
      assertThat(records).isEmpty();
    }
  }

  @Test
  void subMillisecondEqualityInConjunctionMatchesNoRows() throws IOException {
    File file = writeParquet(1577836800123456L);

    try (CloseableIterable<Record> records =
        Parquet.read(Files.localInput(file))
            .project(SCHEMA)
            .filter(and(equal("id", 1), equal("ts", 1577836800123456L)))
            .build()) {
      assertThat(records).isEmpty();
    }
  }

  private File writeParquet(long timestampMicros, String... extraConfigs) throws IOException {
    File file = new File(temp, "timestamp-millis-" + System.nanoTime() + ".parquet");

    org.apache.avro.Schema avroSchema =
        org.apache.avro.SchemaBuilder.record("record")
            .fields()
            .name("id")
            .type()
            .intType()
            .noDefault()
            .name("ts")
            .type(
                LogicalTypes.timestampMillis()
                    .addToSchema(org.apache.avro.Schema.create(org.apache.avro.Schema.Type.LONG)))
            .noDefault()
            .endRecord();

    ParquetWriter.Builder<org.apache.avro.generic.GenericRecord, ?> builder =
        AvroParquetWriter.<org.apache.avro.generic.GenericRecord>builder(
                new LocalOutputFile(file.toPath()))
            .withDataModel(GenericData.get())
            .withSchema(avroSchema)
            .config("parquet.column.statistics.enabled", "false")
            .config("parquet.enable.dictionary", "false");

    for (int i = 0; i < extraConfigs.length; i += 2) {
      builder.config(extraConfigs[i], extraConfigs[i + 1]);
    }

    try (ParquetWriter<org.apache.avro.generic.GenericRecord> writer = builder.build()) {
      writer.write(
          new GenericRecordBuilder(avroSchema)
              .set("id", 1)
              .set("ts", Math.floorDiv(timestampMicros, 1000L))
              .build());
    }

    return file;
  }
}
