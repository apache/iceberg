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
package org.apache.iceberg.aws.s3;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.File;
import java.io.FilterOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import org.apache.iceberg.Schema;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.io.FileAppender;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.io.PositionOutputStream;
import org.apache.iceberg.metrics.MetricsContext;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.CompleteMultipartUploadRequest;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;

/** Exercises the Parquet writer with real S3 staging to catch uploads of incomplete files. */
class TestParquetS3Output {
  @TempDir private Path tmpDir;
  private final S3Client s3 = mock(S3Client.class);
  private final String location = "s3://test-bucket/path/to/file.parquet";
  private final Schema schema =
      new Schema(Types.NestedField.required(1, "payload", Types.StringType.get()));

  private GenericRecord row() {
    GenericRecord row = GenericRecord.create(schema);
    row.setField("payload", "x".repeat(64 * 1024));
    return row;
  }

  private S3FileIOProperties properties() {
    return new S3FileIOProperties(
        ImmutableMap.of(S3FileIOProperties.STAGING_DIRECTORY, tmpDir.toString()));
  }

  private FileAppender<Record> writer(PositionOutputStream stream, int groupSize)
      throws IOException {
    return writer(stream, groupSize, true);
  }

  private FileAppender<Record> writer(PositionOutputStream stream, int groupSize, boolean overwrite)
      throws IOException {
    OutputFile file = mock(OutputFile.class);
    when(file.create()).thenReturn(stream);
    when(file.location()).thenReturn(location);
    when(file.createOrOverwrite()).thenReturn(stream);
    return Parquet.write(file)
        .schema(schema)
        .createWriterFunc(GenericParquetWriter::create)
        .overwrite(overwrite)
        .set(TableProperties.PARQUET_COMPRESSION, "uncompressed")
        .set(TableProperties.PARQUET_ROW_GROUP_SIZE_BYTES, String.valueOf(groupSize))
        .set(TableProperties.PARQUET_ROW_GROUP_CHECK_MIN_RECORD_COUNT, "1")
        .build();
  }

  private void assertDiscarded() {
    verify(s3, never()).putObject(any(PutObjectRequest.class), any(RequestBody.class));
    verify(s3, never()).completeMultipartUpload(any(CompleteMultipartUploadRequest.class));
    assertThat(tmpDir.toFile()).isEmptyDirectory();
  }

  /** A position failure outside S3 writes must discard the staged header and preserve the error. */
  @Test
  void positionFailureAbortsUpload() throws IOException {
    S3OutputStream stream =
        new S3OutputStream(s3, new S3URI(location), properties(), MetricsContext.nullMetrics()) {
          @Override
          public long getPos() {
            if (super.getPos() > 0) {
              throw new IllegalStateException("Position unavailable");
            }
            return 0L;
          }
        };
    FileAppender<Record> writer = writer(stream, 1024 * 1024);
    writer.add(row());
    assertThatThrownBy(writer::close).hasMessage("Position unavailable");
    writer.close();
    assertDiscarded();
  }

  /** A failed add must prevent further appends and discard the file without retrying the row. */
  @Test
  void failedAddPreventsPublication() throws IOException {
    S3OutputStream stream =
        new S3OutputStream(s3, new S3URI(location), properties(), MetricsContext.nullMetrics()) {
          @Override
          public long getPos() {
            throw new IllegalStateException("Position unavailable");
          }
        };
    FileAppender<Record> writer = writer(stream, 1024, false);
    GenericRecord row = row();
    assertThatThrownBy(() -> writer.add(row)).hasMessage("Position unavailable");
    assertThatThrownBy(() -> writer.add(row))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("FAILED");
    assertThatThrownBy(writer::close)
        .isInstanceOf(IOException.class)
        .hasMessageContaining("failed write");
    writer.close();
    assertDiscarded();
  }

  /** A wrapper hiding abort must not receive a new close that would publish an incomplete file. */
  @Test
  void opaqueWrapperDoesNotPublishOnPositionFailure() throws IOException {
    S3OutputStream stream =
        new S3OutputStream(s3, new S3URI(location), properties(), MetricsContext.nullMetrics());
    try {
      PositionOutputStream wrapper = mock(PositionOutputStream.class, delegatesTo(stream));
      doAnswer(
              ignored -> {
                if (stream.getPos() > 0) {
                  throw new IOException("Position unavailable");
                }
                return 0L;
              })
          .when(wrapper)
          .getPos();
      FileAppender<Record> writer = writer(wrapper, 1024 * 1024);
      writer.add(row());
      assertThatThrownBy(writer::close)
          .isInstanceOf(UncheckedIOException.class)
          .hasMessage("Failed to flush row group")
          .hasRootCauseMessage("Position unavailable");
      assertThat(stream.getPos()).isPositive();
      verify(s3, never()).putObject(any(PutObjectRequest.class), any(RequestBody.class));
    } finally {
      stream.abort();
    }
  }

  /** A final flush failure must prevent upload and remain primary even if abort also fails. */
  @Test
  void endFailureAbortsUpload() throws IOException {
    S3OutputStream stream =
        new S3OutputStream(s3, new S3URI(location), properties(), MetricsContext.nullMetrics()) {
          @Override
          public void flush() throws IOException {
            throw new IOException("Final flush failed");
          }

          @Override
          public void abort() throws IOException {
            super.abort();
            throw new IOException("Cleanup failed");
          }
        };
    FileAppender<Record> writer = writer(stream, 1024 * 1024);
    writer.add(row());
    assertThatThrownBy(writer::close)
        .hasMessage("Final flush failed")
        .hasSuppressedException(new IOException("Cleanup failed"));
    assertDiscarded();
  }

  /** Successful finalization should publish exactly once and remove the staging file. */
  @Test
  void successfulCloseUploadsOnce() throws IOException {
    S3OutputStream stream =
        new S3OutputStream(s3, new S3URI(location), properties(), MetricsContext.nullMetrics());
    FileAppender<Record> writer = writer(stream, 1024 * 1024);
    writer.add(row());
    writer.close();
    writer.close();
    verify(s3).putObject(any(PutObjectRequest.class), any(RequestBody.class));
    assertThat(tmpDir.toFile()).isEmptyDirectory();
  }

  /**
   * Verify that a Parquet row-group write failure releases the S3 staging file without publishing
   * the partial object. The close should fail and leave the staging directory empty.
   */
  @Test
  void parquetWriteFailureCleansUpS3Staging() throws IOException {
    GenericRecord row = row();
    int partialWriteLength = 16;
    S3OutputStream stream =
        new S3OutputStream(s3, new S3URI(location), properties(), MetricsContext.nullMetrics()) {
          @Override
          OutputStream createStagingOutputStream(File stagingFile) throws IOException {
            return new FilterOutputStream(Files.newOutputStream(stagingFile.toPath())) {
              private boolean failed;

              @Override
              public void write(byte[] bytes, int offset, int length) throws IOException {
                if (length >= partialWriteLength && !failed) {
                  failed = true;
                  out.write(bytes, offset, partialWriteLength);
                  throw new IOException("No space left on device");
                }

                out.write(bytes, offset, length);
              }
            };
          }
        };
    FileAppender<Record> writer = writer(stream, 1024);
    assertThatThrownBy(() -> writer.add(row))
        .isInstanceOf(UncheckedIOException.class)
        .hasMessage("Failed to flush row group")
        .hasRootCauseMessage("No space left on device");

    assertThat(tmpDir.toFile().listFiles())
        .singleElement()
        .satisfies(
            stagingFile ->
                assertThat(stagingFile.length()).isGreaterThanOrEqualTo(partialWriteLength));

    assertThatThrownBy(writer::close)
        .isInstanceOf(IOException.class)
        .hasMessageContaining("failed write");
    assertDiscarded();
  }
}
