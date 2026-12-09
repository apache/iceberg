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

import java.io.Closeable;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.List;
import java.util.Map;
import java.util.function.BiFunction;
import org.apache.iceberg.Metrics;
import org.apache.iceberg.MetricsConfig;
import org.apache.iceberg.Schema;
import org.apache.iceberg.io.FileAppender;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.parquet.column.ColumnDescriptor;
import org.apache.parquet.column.ColumnWriteStore;
import org.apache.parquet.column.ParquetProperties;
import org.apache.parquet.compression.CompressionCodecFactory;
import org.apache.parquet.conf.ParquetConfiguration;
import org.apache.parquet.crypto.FileEncryptionProperties;
import org.apache.parquet.crypto.InternalFileEncryptor;
import org.apache.parquet.hadoop.ColumnChunkPageWriteStore;
import org.apache.parquet.hadoop.ParquetFileWriter;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.apache.parquet.io.DelegatingPositionOutputStream;
import org.apache.parquet.io.PositionOutputStream;
import org.apache.parquet.schema.MessageType;

class ParquetWriter<T> implements FileAppender<T>, Closeable {

  private static final Metrics EMPTY_METRICS = new Metrics(0L, null, null, null, null);

  private final Schema schema;
  private final long targetRowGroupSize;
  private final Map<String, String> metadata;
  private final ParquetProperties props;
  private final CompressionCodecFactory codecFactory;
  private final CompressionCodecName codec;
  private final MessageType parquetSchema;
  private final ParquetValueWriter<T> model;
  private final MetricsConfig metricsConfig;
  private final int columnIndexTruncateLength;
  private final ParquetFileWriter.Mode writeMode;
  private final OutputFile output;
  private final ParquetConfiguration conf;
  private final InternalFileEncryptor fileEncryptor;
  private final boolean trackUncompressedSize;

  private ColumnChunkPageWriteStore pageStore = null;
  private ColumnWriteStore writeStore;
  private long recordCount = 0;
  private long nextCheckRecordCount = 10;
  private long rowGroupUncompressedSize = 0;
  private boolean closed;
  private ParquetFileWriter writer;
  private PositionOutputStream outputStream;
  private boolean outputStreamClosed;
  private int rowGroupOrdinal;

  private static final String COLUMN_INDEX_TRUNCATE_LENGTH = "parquet.columnindex.truncate.length";
  private static final int DEFAULT_COLUMN_INDEX_TRUNCATE_LENGTH = 64;

  @SuppressWarnings("unchecked")
  ParquetWriter(
      ParquetConfiguration conf,
      OutputFile output,
      Schema schema,
      MessageType parquetSchema,
      long rowGroupSize,
      Map<String, String> metadata,
      BiFunction<Schema, MessageType, ParquetValueWriter<?>> createWriterFunc,
      CompressionCodecName codec,
      ParquetProperties properties,
      MetricsConfig metricsConfig,
      ParquetFileWriter.Mode writeMode,
      FileEncryptionProperties encryptionProperties,
      boolean trackUncompressedSize) {
    this.schema = schema;
    this.targetRowGroupSize = rowGroupSize;
    this.props = properties;
    this.trackUncompressedSize = trackUncompressedSize;
    this.metadata = ImmutableMap.copyOf(metadata);
    this.codecFactory = new ParquetCodecFactory(conf, props.getPageSizeThreshold());
    this.codec = codec;
    this.parquetSchema = parquetSchema;
    this.model = (ParquetValueWriter<T>) createWriterFunc.apply(schema, parquetSchema);
    this.metricsConfig = metricsConfig;
    this.columnIndexTruncateLength =
        conf.getInt(COLUMN_INDEX_TRUNCATE_LENGTH, DEFAULT_COLUMN_INDEX_TRUNCATE_LENGTH);
    this.writeMode = writeMode;
    this.output = output;
    this.conf = conf;
    this.rowGroupOrdinal = 0;
    this.fileEncryptor =
        (encryptionProperties == null ? null : new InternalFileEncryptor(encryptionProperties));

    startRowGroup();
  }

  private void ensureWriterInitialized() {
    if (writer == null) {
      try {
        this.writer =
            new ParquetFileWriter(
                trackingOutputFile(ParquetIO.file(output, conf)),
                parquetSchema,
                writeMode,
                targetRowGroupSize,
                0,
                columnIndexTruncateLength,
                ParquetProperties.DEFAULT_STATISTICS_TRUNCATE_LENGTH,
                ParquetProperties.DEFAULT_PAGE_WRITE_CHECKSUM_ENABLED,
                fileEncryptor);
      } catch (IOException e) {
        throw new UncheckedIOException("Failed to create Parquet file", e);
      }

      try {
        writer.start();
      } catch (IOException e) {
        throw new UncheckedIOException("Failed to start Parquet file writer", e);
      }
    }
  }

  private org.apache.parquet.io.OutputFile trackingOutputFile(
      org.apache.parquet.io.OutputFile delegate) {
    return new org.apache.parquet.io.OutputFile() {
      @Override
      public PositionOutputStream create(long blockSizeHint) throws IOException {
        return trackOutputStream(delegate.create(blockSizeHint));
      }

      @Override
      public PositionOutputStream createOrOverwrite(long blockSizeHint) throws IOException {
        return trackOutputStream(delegate.createOrOverwrite(blockSizeHint));
      }

      @Override
      public boolean supportsBlockSize() {
        return delegate.supportsBlockSize();
      }

      @Override
      public long defaultBlockSize() {
        return delegate.defaultBlockSize();
      }

      @Override
      public String getPath() {
        return delegate.getPath();
      }
    };
  }

  private PositionOutputStream trackOutputStream(PositionOutputStream delegate) {
    PositionOutputStream tracked =
        new DelegatingPositionOutputStream(delegate) {
          @Override
          public long getPos() throws IOException {
            return delegate.getPos();
          }

          @Override
          public void close() throws IOException {
            if (!outputStreamClosed) {
              try {
                super.close();
              } finally {
                outputStreamClosed = true;
              }
            }
          }
        };
    this.outputStream = tracked;
    this.outputStreamClosed = false;
    return tracked;
  }

  @Override
  public void add(T value) {
    recordCount += 1;
    if (trackUncompressedSize) {
      writeTracked(value);
    } else {
      model.write(0, value);
    }
    writeStore.endRecord();
    checkSize();
  }

  private void writeTracked(T value) {
    long sizeBefore = writeStore.getBufferedSize();
    model.write(0, value);
    rowGroupUncompressedSize += writeStore.getBufferedSize() - sizeBefore;
  }

  @Override
  public Metrics metrics() {
    Preconditions.checkState(closed, "Cannot return metrics for unclosed writer");
    if (writer != null) {
      return ParquetMetrics.metrics(
          schema, parquetSchema, metricsConfig, writer.getFooter(), model.metrics());
    }
    return EMPTY_METRICS;
  }

  /**
   * Returns the approximate length of the output file produced by this writer.
   *
   * <p>Prior to calling {@link ParquetWriter#close}, the result is approximate. After calling
   * close, the length is exact.
   *
   * @return the approximate length of the output file produced by this writer or the exact length
   *     if this writer is closed.
   */
  @Override
  public long length() {
    try {
      long length = 0L;

      if (writer != null) {
        length += writer.getPos();
      }

      if (!closed && recordCount > 0) {
        // recordCount > 0 when there are records in the write store that have not been flushed to
        // the Parquet file
        length += writeStore.getBufferedSize();
      }

      return length;

    } catch (IOException e) {
      throw new UncheckedIOException("Failed to get file length", e);
    }
  }

  @Override
  public List<Long> splitOffsets() {
    if (writer != null) {
      return ParquetUtil.getSplitOffsets(writer.getFooter());
    }
    return null;
  }

  private void checkSize() {
    if (trackUncompressedSize) {
      if (rowGroupUncompressedSize >= targetRowGroupSize) {
        flushRowGroup(false);
      } else if (recordCount >= nextCheckRecordCount) {
        evaluateRowGroupSize(rowGroupUncompressedSize, false);
      }
    } else if (recordCount >= nextCheckRecordCount) {
      evaluateRowGroupSize(writeStore.getBufferedSize(), true);
    }
  }

  private void evaluateRowGroupSize(long currentSize, boolean useMinRecordCountFloor) {
    double avgRecordSize = ((double) currentSize) / recordCount;
    if (currentSize > (targetRowGroupSize - 2 * avgRecordSize)) {
      flushRowGroup(false);
    } else {
      long remainingSpace = targetRowGroupSize - currentSize;
      long remainingRecords = (long) (remainingSpace / avgRecordSize);
      long interval = remainingRecords / 2;
      if (useMinRecordCountFloor) {
        interval = Math.max(interval, props.getMinRowCountForPageSizeCheck());
      }
      this.nextCheckRecordCount =
          recordCount + Math.min(interval, props.getMaxRowCountForPageSizeCheck());
    }
  }

  private void flushRowGroup(boolean finished) {
    try {
      if (recordCount > 0) {
        ensureWriterInitialized();
        writer.startBlock(recordCount);
        writeStore.flush();
        pageStore.flushToFileWriter(writer);
        writer.endBlock();
        if (!finished) {
          writeStore.close();
          startRowGroup();
        }
      }
    } catch (IOException e) {
      throw new UncheckedIOException("Failed to flush row group", e);
    }
  }

  private void startRowGroup() {
    Preconditions.checkState(!closed, "Writer is closed");

    this.nextCheckRecordCount =
        Math.min(
            Math.max(recordCount / 2, props.getMinRowCountForPageSizeCheck()),
            props.getMaxRowCountForPageSizeCheck());
    this.recordCount = 0;
    this.rowGroupUncompressedSize = 0;

    this.pageStore = newColumnChunkPageWriteStore();
    this.rowGroupOrdinal++;

    this.writeStore = props.newColumnWriteStore(parquetSchema, pageStore, pageStore);

    model.setColumnStore(writeStore);
  }

  private ColumnChunkPageWriteStore newColumnChunkPageWriteStore() {
    return ColumnChunkPageWriteStore.builder()
        .withCompressorProvider(this::newCompressor)
        .withSchema(parquetSchema)
        .withAllocator(props.getAllocator())
        .withColumnIndexTruncateLength(columnIndexTruncateLength)
        .withPageWriteChecksumEnabled(ParquetProperties.DEFAULT_PAGE_WRITE_CHECKSUM_ENABLED)
        .withFileEncryptor(fileEncryptor)
        .withRowGroupOrdinal(rowGroupOrdinal)
        .build();
  }

  private CompressionCodecFactory.BytesInputCompressor newCompressor(ColumnDescriptor column) {
    CompressionCodecName columnCodec = props.getColumnCodec(column);
    CompressionCodecName effectiveCodec = columnCodec != null ? columnCodec : codec;
    Integer level = props.getColumnCompressionLevel(column);
    return level != null
        ? codecFactory.getCompressor(effectiveCodec, level)
        : codecFactory.getCompressor(effectiveCodec);
  }

  @Override
  public void close() throws IOException {
    if (!closed) {
      this.closed = true;
      Throwable failure = runCloseAction(null, () -> flushRowGroup(true));
      failure = runCloseAction(failure, writeStore::close);
      failure = closeFileWriter(failure);
      if (outputStream != null && !outputStreamClosed) {
        failure = runCloseAction(failure, outputStream::close);
      }
      failure = runCloseAction(failure, codecFactory::release);
      rethrowCloseFailure(failure);
    }
  }

  private Throwable closeFileWriter(Throwable existingFailure) {
    if (writer == null) {
      return existingFailure;
    }

    Throwable failure = existingFailure;
    if (failure == null) {
      failure = runCloseAction(null, () -> writer.end(metadata));
    }
    if (failure != null) {
      failure = runCloseAction(failure, writer::close);
    }
    return failure;
  }

  @FunctionalInterface
  private interface CloseAction {
    void run() throws IOException;
  }

  private static Throwable runCloseAction(Throwable existingFailure, CloseAction action) {
    try {
      action.run();
      return existingFailure;
    } catch (Throwable t) {
      if (existingFailure == null) {
        return t;
      }
      if (existingFailure != t) {
        existingFailure.addSuppressed(t);
      }
      return existingFailure;
    }
  }

  private static void rethrowCloseFailure(Throwable failure) throws IOException {
    if (failure == null) {
      return;
    }
    if (failure instanceof IOException ioException) {
      throw ioException;
    } else if (failure instanceof RuntimeException runtimeException) {
      throw runtimeException;
    } else if (failure instanceof Error error) {
      throw error;
    } else {
      throw new IOException("Failed to close Parquet writer", failure);
    }
  }
}
