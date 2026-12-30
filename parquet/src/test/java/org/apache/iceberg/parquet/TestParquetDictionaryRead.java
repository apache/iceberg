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

import static org.apache.iceberg.types.Types.NestedField.required;
import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.List;
import java.util.Random;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.InternalReader;
import org.apache.iceberg.data.parquet.InternalWriter;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.inmemory.InMemoryInputFile;
import org.apache.iceberg.inmemory.InMemoryOutputFile;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.DataWriter;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.RangeReadable;
import org.apache.iceberg.io.SeekableInputStream;
import org.apache.iceberg.parquet.ParquetIO.ParquetRangeReadableInputStreamAdapter;
import org.apache.iceberg.relocated.com.google.common.collect.Iterables;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.Pair;
import org.apache.parquet.column.ColumnDescriptor;
import org.apache.parquet.column.page.DictionaryPageReadStore;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.metadata.BlockMetaData;
import org.apache.parquet.hadoop.metadata.ColumnChunkMetaData;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class TestParquetDictionaryRead {

  private static final Schema SCHEMA =
      new Schema(
          required(1, "category", Types.StringType.get()),
          required(2, "payload", Types.BinaryType.get()));

  @Test
  void dictionaryFilterReadsOnlyDictionaryRange() throws IOException {
    InputFile file = writeFile();
    BlockMetaData rowGroup = onlyRowGroup(file);
    ColumnChunkMetaData category = rowGroup.getColumns().get(0);
    long dictionaryStart = category.getDictionaryPageOffset();
    int dictionaryLength = (int) (category.getFirstDataPageOffset() - dictionaryStart);
    long rowGroupEnd = rowGroup.getStartingPos() + rowGroup.getCompressedSize();

    RecordingInputFile recordingFile = new RecordingInputFile(file);
    try (CloseableIterable<Record> reader =
        Parquet.read(recordingFile)
            .project(SCHEMA)
            // within the column bounds, so only the dictionary can eliminate the row group
            .filter(Expressions.equal("category", "b"))
            .createReaderFunc(fileSchema -> InternalReader.create(SCHEMA, fileSchema))
            .build()) {
      assertThat(reader).as("Dictionary filter should skip the row group").isEmpty();
    }

    assertThat(recordingFile.sequentialReads)
        .as("Should not read the row group from an unbounded stream")
        .noneMatch(position -> position < rowGroupEnd);
    assertThat(recordingFile.rangeReads)
        .filteredOn(range -> range.first() < rowGroupEnd)
        .containsExactly(Pair.of(dictionaryStart, dictionaryLength));
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void unusableDictionaryOffsetReadsFromStream(boolean missing) throws IOException {
    InputFile file = writeFile();
    RecordingInputFile recordingFile = new RecordingInputFile(file);
    BlockMetaData rowGroup = onlyRowGroup(file);
    ColumnChunkMetaData category =
        withUnusableDictionaryOffset(rowGroup.getColumns().get(0), missing);
    BlockMetaData rowGroupWithUnusableOffset = new BlockMetaData();
    rowGroupWithUnusableOffset.addColumn(category);

    try (ParquetRangeReadableInputStreamAdapter<?> stream =
        (ParquetRangeReadableInputStreamAdapter<?>) ParquetIO.stream(recordingFile.newStream())) {
      DictionaryPageReadStore store =
          new RangeReadDictionaryStore(
              descriptor -> {
                readByte(stream, category.getStartingPos());
                return null;
              },
              rowGroupWithUnusableOffset,
              stream);
      store.readDictionaryPage(
          new ColumnDescriptor(category.getPath().toArray(), category.getPrimitiveType(), 0, 0));
    }

    assertThat(recordingFile.rangeReads).isEmpty();
    assertThat(recordingFile.sequentialReads).containsExactly(category.getStartingPos());
  }

  @ParameterizedTest
  @ValueSource(ints = {5, 15})
  void readOutsideBufferedRange(int position) throws IOException {
    byte[] contents = new byte[100];
    new Random(42).nextBytes(contents);

    byte[] actual = new byte[50];
    try (ParquetRangeReadableInputStreamAdapter<?> stream =
        (ParquetRangeReadableInputStreamAdapter<?>)
            ParquetIO.stream(new RecordingInputFile(new InMemoryInputFile(contents)).newStream())) {
      stream.buffer(10, 20);
      stream.seek(position);
      stream.readFully(actual);
      assertThat(stream.getPos()).isEqualTo(position + actual.length);
    }

    assertThat(actual).isEqualTo(Arrays.copyOfRange(contents, position, position + actual.length));
  }

  @Test
  void readByteFromBufferedRange() throws IOException {
    byte[] contents = new byte[] {0, (byte) 0xFF};
    try (ParquetRangeReadableInputStreamAdapter<?> stream =
        (ParquetRangeReadableInputStreamAdapter<?>)
            ParquetIO.stream(new RecordingInputFile(new InMemoryInputFile(contents)).newStream())) {
      stream.buffer(1, 1);
      assertThat(stream.getPos()).isEqualTo(1);
      assertThat(stream.read()).isEqualTo(0xFF);
      assertThat(stream.read()).as("Should reach the end of the file").isEqualTo(-1);
      assertThat(stream.getPos()).isEqualTo(contents.length);
    }
  }

  @Test
  void dictionaryBufferIsReleased() throws IOException {
    InputFile file = writeFile();
    RecordingInputFile recordingFile = new RecordingInputFile(file);
    BlockMetaData rowGroup = onlyRowGroup(file);
    ColumnChunkMetaData category = rowGroup.getColumns().get(0);

    try (ParquetRangeReadableInputStreamAdapter<?> stream =
        (ParquetRangeReadableInputStreamAdapter<?>) ParquetIO.stream(recordingFile.newStream())) {
      new RangeReadDictionaryStore(descriptor -> null, rowGroup, stream)
          .readDictionaryPage(
              new ColumnDescriptor(
                  category.getPath().toArray(), category.getPrimitiveType(), 0, 0));
      readByte(stream, category.getStartingPos());
    }

    assertThat(recordingFile.sequentialReads).containsExactly(category.getStartingPos());
  }

  private static void readByte(ParquetRangeReadableInputStreamAdapter<?> stream, long position) {
    try {
      stream.seek(position);
      stream.read();
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  private static ColumnChunkMetaData withUnusableDictionaryOffset(
      ColumnChunkMetaData column, boolean missing) {
    return ColumnChunkMetaData.get(
        column.getPath(),
        column.getPrimitiveType(),
        column.getCodec(),
        column.getEncodingStats(),
        column.getEncodings(),
        column.getStatistics(),
        column.getStartingPos(),
        missing ? 0L : column.getStartingPos(),
        column.getValueCount(),
        column.getTotalSize(),
        column.getTotalUncompressedSize());
  }

  private static InputFile writeFile() throws IOException {
    Random random = new Random(42);
    InMemoryOutputFile outputFile = new InMemoryOutputFile();
    try (DataWriter<StructLike> writer =
        Parquet.writeData(outputFile)
            .schema(SCHEMA)
            .createWriterFunc(InternalWriter::createWriter)
            .overwrite()
            .withSpec(PartitionSpec.unpartitioned())
            .build()) {
      // random payloads keep the file above the eager fetch threshold
      for (int i = 0; i < 2000; i += 1) {
        byte[] payload = new byte[1024];
        random.nextBytes(payload);
        GenericRecord record = GenericRecord.create(SCHEMA);
        record.setField("category", i % 2 == 0 ? "a" : "c");
        record.setField("payload", ByteBuffer.wrap(payload));
        writer.write(record);
      }
    }

    return outputFile.toInputFile();
  }

  private static BlockMetaData onlyRowGroup(InputFile file) throws IOException {
    try (ParquetFileReader reader = ParquetFileReader.open(ParquetIO.file(file))) {
      return Iterables.getOnlyElement(reader.getRowGroups());
    }
  }

  private static class RecordingInputFile implements InputFile {
    private final InputFile delegate;
    private final List<Long> sequentialReads = Lists.newArrayList();
    private final List<Pair<Long, Integer>> rangeReads = Lists.newArrayList();

    private RecordingInputFile(InputFile delegate) {
      this.delegate = delegate;
    }

    @Override
    public long getLength() {
      return delegate.getLength();
    }

    @Override
    public SeekableInputStream newStream() {
      return new RecordingStream(delegate.newStream());
    }

    @Override
    public String location() {
      return delegate.location();
    }

    @Override
    public boolean exists() {
      return delegate.exists();
    }

    private class RecordingStream extends SeekableInputStream implements RangeReadable {
      private final SeekableInputStream stream;

      private RecordingStream(SeekableInputStream stream) {
        this.stream = stream;
      }

      @Override
      public long getPos() throws IOException {
        return stream.getPos();
      }

      @Override
      public void seek(long newPos) throws IOException {
        stream.seek(newPos);
      }

      @Override
      public int read() throws IOException {
        sequentialReads.add(getPos());
        return stream.read();
      }

      @Override
      public int read(byte[] buffer, int offset, int length) throws IOException {
        sequentialReads.add(getPos());
        return stream.read(buffer, offset, length);
      }

      @Override
      public void readFully(long position, byte[] buffer, int offset, int length)
          throws IOException {
        rangeReads.add(Pair.of(position, length));
        try (SeekableInputStream rangeStream = delegate.newStream()) {
          rangeStream.seek(position);
          assertThat(rangeStream.readNBytes(buffer, offset, length)).isEqualTo(length);
        }
      }

      @Override
      public int readTail(byte[] buffer, int offset, int length) throws IOException {
        int bytesToRead = (int) Math.min(length, getLength());
        readFully(getLength() - bytesToRead, buffer, offset, bytesToRead);
        return bytesToRead;
      }

      @Override
      public void close() throws IOException {
        stream.close();
      }
    }
  }
}
