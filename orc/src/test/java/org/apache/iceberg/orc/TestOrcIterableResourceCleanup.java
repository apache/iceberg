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
package org.apache.iceberg.orc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.File;
import java.io.IOException;
import java.time.OffsetDateTime;
import java.util.List;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.iceberg.Files;
import org.apache.iceberg.MetadataColumns;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.orc.GenericOrcReader;
import org.apache.iceberg.data.orc.GenericOrcWriter;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.CloseableIterator;
import org.apache.iceberg.io.DataWriter;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.io.SeekableInputStream;
import org.apache.iceberg.mapping.MappingUtil;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.types.Types;
import org.apache.orc.OrcFile;
import org.apache.orc.TypeDescription;
import org.apache.orc.Writer;
import org.apache.orc.storage.ql.exec.vector.VectorizedRowBatch;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mockito;

public class TestOrcIterableResourceCleanup {

  private static final Schema SCHEMA =
      new Schema(
          Types.NestedField.required(1, "id", Types.LongType.get()),
          Types.NestedField.optional(2, "data", Types.StringType.get()));
  private static final Schema TIMESTAMP_SCHEMA = new Schema(MetadataColumns.LAST_UPDATED_TIMESTAMP);
  private static final OffsetDateTime STORED_TIMESTAMP =
      OffsetDateTime.parse("2023-11-14T22:13:20.123456Z");

  @TempDir private File temp;

  @Test
  public void testClosingIterableClosesAllStreams() throws IOException {
    List<SeekableInputStream> inputStreams = Lists.newArrayList();
    InputFile inputFile = spyOnStreams(writeTestOrcFile(), inputStreams);

    try (CloseableIterable<Record> iterable = newOrcIterable(inputFile)) {
      try (CloseableIterator<Record> iterator = iterable.iterator()) {
        drain(iterator);
      }
    }

    verifyAllStreamsClosed(inputStreams);
  }

  @Test
  public void testClosingIterableClosesIteratorResources() throws IOException {
    List<SeekableInputStream> inputStreams = Lists.newArrayList();
    InputFile inputFile = spyOnStreams(writeTestOrcFile(), inputStreams);

    // Without addCloseable(rowBatchIterator) in OrcIterable, the VectorizedRowBatchIterator
    // and its RecordReader are never closed, leaking ORC input streams / file handles.
    for (int round = 0; round < 5; round++) {
      try (CloseableIterable<Record> iterable = newOrcIterable(inputFile)) {
        drain(iterable.iterator());
      }
    }

    verifyAllStreamsClosed(inputStreams);
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  public void testStoredTimestampWithoutIdsRejectsMissingConstant(boolean explicitNameMapping)
      throws IOException {
    Schema storedSchema =
        explicitNameMapping
            ? new Schema(
                Types.NestedField.optional(
                    MetadataColumns.LAST_UPDATED_TIMESTAMP.fieldId(),
                    "stored_timestamp",
                    MetadataColumns.LAST_UPDATED_TIMESTAMP.type()))
            : TIMESTAMP_SCHEMA;
    InputFile inputFile = writeTimestampOrcFile(storedSchema, false);
    ORC.ReadBuilder builder = timestampReadBuilder(inputFile, false);
    if (explicitNameMapping) {
      builder.withNameMapping(MappingUtil.create(storedSchema));
    }

    try (CloseableIterable<Record> iterable = builder.build()) {
      assertThatThrownBy(iterable::iterator)
          .isInstanceOf(IllegalArgumentException.class)
          .hasMessage(
              "Cannot read ORC file with a stored _last_updated_timestamp and no inheritance "
                  + "constant");
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  public void testTimestampNameWithOrdinaryFieldIdIsNotRejected(boolean projectMetadata)
      throws IOException {
    Schema ordinarySchema =
        new Schema(
            Types.NestedField.optional(
                3,
                MetadataColumns.LAST_UPDATED_TIMESTAMP.name(),
                MetadataColumns.LAST_UPDATED_TIMESTAMP.type()));
    InputFile inputFile = writeTimestampOrcFile(ordinarySchema, true);
    Schema projection = projectMetadata ? TIMESTAMP_SCHEMA : ordinarySchema;

    try (CloseableIterable<Record> iterable =
            ORC.read(inputFile)
                .project(projection)
                .createReaderFunc(
                    fileSchema -> GenericOrcReader.buildReader(projection, fileSchema))
                .build();
        CloseableIterator<Record> iterator = iterable.iterator()) {
      assertThat(iterator).hasNext();
      assertThat(iterator.next().getField(MetadataColumns.LAST_UPDATED_TIMESTAMP.name()))
          .isEqualTo(projectMetadata ? null : STORED_TIMESTAMP);
      assertThat(iterator).isExhausted();
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  public void testStoredTimestampRejectionClosesStreamsWithoutClosingIterable(boolean batchReader)
      throws IOException {
    List<SeekableInputStream> inputStreams = Lists.newArrayList();
    InputFile inputFile = spyOnStreams(writeTimestampOrcFile(TIMESTAMP_SCHEMA, true), inputStreams);

    assertThatThrownBy(() -> timestampReadBuilder(inputFile, batchReader).build().iterator())
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage(
            "Cannot read ORC file with a stored _last_updated_timestamp and no inheritance "
                + "constant");

    assertThat(inputStreams).isNotEmpty();
    verifyAllStreamsClosed(inputStreams);
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  public void testStoredTimestampRejectionSuppressesStreamCloseFailure(boolean batchReader)
      throws IOException {
    List<SeekableInputStream> inputStreams = Lists.newArrayList();
    IOException closeFailure = new IOException("Cannot close timestamp input stream");
    InputFile inputFile =
        spyOnStreams(writeTimestampOrcFile(TIMESTAMP_SCHEMA, true), inputStreams, closeFailure);

    assertThatThrownBy(() -> timestampReadBuilder(inputFile, batchReader).build().iterator())
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage(
            "Cannot read ORC file with a stored _last_updated_timestamp and no inheritance "
                + "constant")
        .satisfies(failure -> assertThat(failure.getSuppressed()).containsExactly(closeFailure));

    assertThat(inputStreams).isNotEmpty();
    verifyAllStreamsClosed(inputStreams);
  }

  private static <T> void drain(CloseableIterator<T> iterator) {
    while (iterator.hasNext()) {
      iterator.next();
    }
  }

  private InputFile writeTestOrcFile() throws IOException {
    OutputFile outputFile = Files.localOutput(File.createTempFile("test", ".orc", temp));
    try (DataWriter<Record> writer =
        ORC.writeData(outputFile)
            .schema(SCHEMA)
            .createWriterFunc(GenericOrcWriter::buildWriter)
            .overwrite()
            .withSpec(PartitionSpec.unpartitioned())
            .build()) {
      GenericRecord record = GenericRecord.create(SCHEMA);
      for (int i = 0; i < 10; i++) {
        writer.write(record.copy(ImmutableMap.of("id", (long) i, "data", "val" + i)));
      }
    }

    return outputFile.toInputFile();
  }

  private InputFile writeTimestampOrcFile(Schema schema, boolean withIds) throws IOException {
    OutputFile outputFile = Files.localOutput(File.createTempFile("timestamp", ".orc", temp));
    TypeDescription schemaWithIds = ORCSchemaUtil.convert(schema);
    TypeDescription writerSchema = withIds ? schemaWithIds : ORCSchemaUtil.removeIds(schemaWithIds);
    OrcRowWriter<Record> rowWriter = GenericOrcWriter.buildWriter(schema, schemaWithIds);
    OrcFile.WriterOptions options =
        OrcFile.writerOptions(new Configuration())
            .useUTCTimestamp(true)
            .overwrite(true)
            .setSchema(writerSchema)
            .fileSystem(OrcWritingTestUtils.outputFileSystem(outputFile));
    GenericRecord record = GenericRecord.create(schema);
    record.setField(schema.columns().get(0).name(), STORED_TIMESTAMP);

    try (Writer writer = OrcFile.createWriter(new Path(outputFile.location()), options)) {
      VectorizedRowBatch batch = writerSchema.createRowBatch();
      rowWriter.write(record, batch);
      writer.addRowBatch(batch);
    }

    return outputFile.toInputFile();
  }

  private static ORC.ReadBuilder timestampReadBuilder(InputFile input, boolean batchReader) {
    ORC.ReadBuilder builder = ORC.read(input).project(TIMESTAMP_SCHEMA);
    if (batchReader) {
      builder.createBatchedReaderFunc(
          fileSchema -> {
            throw new AssertionError("Stored timestamp must be rejected before reader creation");
          });
    } else {
      builder.createReaderFunc(
          fileSchema -> {
            throw new AssertionError("Stored timestamp must be rejected before reader creation");
          });
    }

    return builder;
  }

  private static CloseableIterable<Record> newOrcIterable(InputFile input) {
    return ORC.read(input)
        .project(SCHEMA)
        .createReaderFunc(fileSchema -> GenericOrcReader.buildReader(SCHEMA, fileSchema))
        .build();
  }

  private static void verifyAllStreamsClosed(List<SeekableInputStream> streams) throws IOException {
    for (SeekableInputStream stream : streams) {
      Mockito.verify(stream, Mockito.times(1)).close();
    }
  }

  private static InputFile spyOnStreams(InputFile delegate, List<SeekableInputStream> streams)
      throws IOException {
    return spyOnStreams(delegate, streams, null);
  }

  private static InputFile spyOnStreams(
      InputFile delegate, List<SeekableInputStream> streams, IOException closeFailure)
      throws IOException {
    InputFile inputFile = Mockito.spy(delegate);
    Mockito.doAnswer(
            invocation -> {
              SeekableInputStream real = (SeekableInputStream) invocation.callRealMethod();
              SeekableInputStream inputStream = Mockito.spy(real);
              if (closeFailure != null) {
                Mockito.doAnswer(
                        closeInvocation -> {
                          closeInvocation.callRealMethod();
                          throw closeFailure;
                        })
                    .when(inputStream)
                    .close();
              }

              streams.add(inputStream);
              return inputStream;
            })
        .when(inputFile)
        .newStream();
    return inputFile;
  }
}
