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
package org.apache.iceberg.avro;

import static org.apache.iceberg.TableProperties.AVRO_COMPRESSION;
import static org.apache.iceberg.TableProperties.AVRO_SYNC_INTERVAL_BYTES;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Random;
import org.apache.avro.file.DataFileStream;
import org.apache.avro.generic.GenericDatumReader;
import org.apache.iceberg.Files;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.avro.DataWriter;
import org.apache.iceberg.data.avro.PlannedDataReader;
import org.apache.iceberg.deletes.EqualityDeleteWriter;
import org.apache.iceberg.deletes.PositionDelete;
import org.apache.iceberg.deletes.PositionDeleteWriter;
import org.apache.iceberg.io.FileAppender;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.types.Types.NestedField;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class TestAvroSyncInterval {
  private static final Schema SCHEMA =
      new Schema(
          NestedField.required(1, "id", Types.LongType.get()),
          NestedField.required(2, "data", Types.BinaryType.get()));

  private static final int RECORD_BYTES = 40_000;
  private static final int LARGE_SYNC_INTERVAL = 256 * 1024;
  private static final int MIN_SYNC_INTERVAL = 32;
  private static final int MAX_SYNC_INTERVAL = 16 * 1024 * 1024;

  // a block ends with the record that fills it up to the sync interval
  private static final long DEFAULT_BLOCK_RECORDS = 64_000 / RECORD_BYTES + 1;
  private static final long LARGE_BLOCK_RECORDS = LARGE_SYNC_INTERVAL / RECORD_BYTES + 1;
  private static final long MAX_BLOCK_RECORDS = MAX_SYNC_INTERVAL / RECORD_BYTES + 1;

  // a multiple of both, so that every block is full
  private static final int NUM_RECORDS = (int) (2 * DEFAULT_BLOCK_RECORDS * LARGE_BLOCK_RECORDS);

  private static final Map<String, String> LARGE_SYNC_INTERVAL_CONFIG =
      ImmutableMap.of(AVRO_SYNC_INTERVAL_BYTES, String.valueOf(LARGE_SYNC_INTERVAL));

  @TempDir private Path temp;

  private List<Record> records;

  @BeforeEach
  void createRecords() {
    Random random = new Random(42);
    GenericRecord record = GenericRecord.create(SCHEMA);

    this.records = Lists.newArrayListWithCapacity(NUM_RECORDS);
    for (long id = 0; id < NUM_RECORDS; id += 1) {
      byte[] data = new byte[RECORD_BYTES];
      random.nextBytes(data);
      records.add(record.copy("id", id, "data", ByteBuffer.wrap(data)));
    }
  }

  @Test
  void defaultSyncInterval() throws IOException {
    assertThat(Avro.WriteBuilder.Context.dataContext(ImmutableMap.of()).syncInterval())
        .isEqualTo(64_000);
    assertBlockRecords(ImmutableMap.of(), DEFAULT_BLOCK_RECORDS, DEFAULT_BLOCK_RECORDS);
  }

  @Test
  void syncInterval() throws IOException {
    assertBlockRecords(LARGE_SYNC_INTERVAL_CONFIG, LARGE_BLOCK_RECORDS, LARGE_BLOCK_RECORDS);
  }

  @Test
  void minSyncInterval() throws IOException {
    assertThat(
            readBlockRecordCounts(
                writeData(
                    ImmutableMap.of(AVRO_SYNC_INTERVAL_BYTES, String.valueOf(MIN_SYNC_INTERVAL)))))
        .as("Records per block of a data file")
        .hasSize(NUM_RECORDS)
        .containsOnly(1L);
  }

  @Test
  void maxSyncInterval() throws IOException {
    // one record more than a block holds, so that the sync interval ends the first block
    List<Record> written = Collections.nCopies((int) MAX_BLOCK_RECORDS + 1, records.get(0));
    Map<String, String> config =
        ImmutableMap.of(
            AVRO_SYNC_INTERVAL_BYTES, String.valueOf(MAX_SYNC_INTERVAL), AVRO_COMPRESSION, "zstd");

    OutputFile file = newOutputFile("max.avro");
    try (FileAppender<Record> writer = newDataWriter(file, config)) {
      writer.addAll(written);
    }

    InputFile input = file.toInputFile();
    assertThat(input.getLength()).as("Should be compressed").isLessThan(MAX_SYNC_INTERVAL);
    assertThat(readBlockRecordCounts(input))
        .as("Records per block of a data file")
        .containsExactly(MAX_BLOCK_RECORDS, 1L);
    try (AvroIterable<Record> reader =
        Avro.read(input).project(SCHEMA).createResolvingReader(PlannedDataReader::create).build()) {
      assertThat(reader).containsExactlyElementsOf(written);
    }
  }

  @ParameterizedTest
  @ValueSource(ints = {MIN_SYNC_INTERVAL - 1, MAX_SYNC_INTERVAL + 1})
  void invalidSyncInterval(int syncInterval) {
    OutputFile file = newOutputFile("invalid.avro");
    Map<String, String> config =
        ImmutableMap.of(AVRO_SYNC_INTERVAL_BYTES, String.valueOf(syncInterval));

    String message =
        syncInterval < MIN_SYNC_INTERVAL
            ? "Invalid sync interval: %s (must be at least %s bytes)"
            : "Invalid sync interval: %s (must be at most %s bytes)";
    int bound = syncInterval < MIN_SYNC_INTERVAL ? MIN_SYNC_INTERVAL : MAX_SYNC_INTERVAL;

    assertThatThrownBy(() -> newDataWriter(file, config))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage(message, syncInterval, bound);

    assertThat(temp).as("Should fail before the file is created").isEmptyDirectory();
  }

  private void assertBlockRecords(
      Map<String, String> config, long dataBlockRecords, long deleteBlockRecords)
      throws IOException {
    assertThat(readBlockRecordCounts(writeData(config)))
        .as("Records per block of a data file")
        .hasSize((int) (NUM_RECORDS / dataBlockRecords))
        .containsOnly(dataBlockRecords);
    assertThat(readBlockRecordCounts(writeEqualityDeletes(config)))
        .as("Records per block of an equality delete file")
        .hasSize((int) (NUM_RECORDS / deleteBlockRecords))
        .containsOnly(deleteBlockRecords);
    assertThat(readBlockRecordCounts(writePositionDeletes(config)))
        .as("Records per block of a position delete file")
        .hasSize((int) (NUM_RECORDS / deleteBlockRecords))
        .containsOnly(deleteBlockRecords);
  }

  private InputFile writeData(Map<String, String> config) throws IOException {
    OutputFile file = newOutputFile("data.avro");
    try (FileAppender<Record> writer = newDataWriter(file, config)) {
      writer.addAll(records);
    }

    return file.toInputFile();
  }

  private InputFile writeEqualityDeletes(Map<String, String> config) throws IOException {
    OutputFile file = newOutputFile("equality-deletes.avro");
    try (EqualityDeleteWriter<Record> writer =
        newDeleteWriteBuilder(file, config)
            .createWriterFunc(DataWriter::create)
            .rowSchema(SCHEMA)
            .equalityFieldIds(1)
            .buildEqualityWriter()) {
      writer.write(records);
    }

    return file.toInputFile();
  }

  private InputFile writePositionDeletes(Map<String, String> config) throws IOException {
    OutputFile file = newOutputFile("position-deletes.avro");
    // a path as long as the data of a record, so that blocks hold as many deletes as records
    String path = "x".repeat(RECORD_BYTES);
    PositionDelete<Void> positionDelete = PositionDelete.create();
    try (PositionDeleteWriter<Void> writer =
        newDeleteWriteBuilder(file, config).buildPositionWriter()) {
      for (int pos = 0; pos < NUM_RECORDS; pos += 1) {
        writer.write(positionDelete.set(path, pos));
      }
    }

    return file.toInputFile();
  }

  private static List<Long> readBlockRecordCounts(InputFile file) throws IOException {
    List<Long> counts = Lists.newArrayList();
    try (DataFileStream<?> reader =
        new DataFileStream<>(file.newStream(), new GenericDatumReader<>())) {
      while (reader.hasNext()) {
        counts.add(reader.getBlockCount());
        reader.nextBlock();
      }
    }

    return counts;
  }

  private OutputFile newOutputFile(String name) {
    return Files.localOutput(temp.resolve(name).toFile());
  }

  private static FileAppender<Record> newDataWriter(OutputFile file, Map<String, String> config)
      throws IOException {
    return Avro.write(file)
        .schema(SCHEMA)
        .createWriterFunc(DataWriter::create)
        .set(AVRO_COMPRESSION, "uncompressed")
        .setAll(config)
        .overwrite()
        .build();
  }

  private static Avro.DeleteWriteBuilder newDeleteWriteBuilder(
      OutputFile file, Map<String, String> config) {
    return Avro.writeDeletes(file)
        .withSpec(PartitionSpec.unpartitioned())
        .set(AVRO_COMPRESSION, "uncompressed")
        .setAll(config)
        .overwrite();
  }
}
