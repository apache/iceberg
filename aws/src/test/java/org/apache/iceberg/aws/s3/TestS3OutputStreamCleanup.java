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
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.File;
import java.io.FilterOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Stream;
import org.apache.iceberg.Schema;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.io.FileAppender;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.metrics.MetricsContext;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.AbortMultipartUploadRequest;
import software.amazon.awssdk.services.s3.model.CompleteMultipartUploadRequest;
import software.amazon.awssdk.services.s3.model.CreateMultipartUploadRequest;
import software.amazon.awssdk.services.s3.model.CreateMultipartUploadResponse;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;
import software.amazon.awssdk.services.s3.model.UploadPartRequest;
import software.amazon.awssdk.services.s3.model.UploadPartResponse;

class TestS3OutputStreamCleanup {
  @TempDir private Path tmpDir;

  /**
   * Verify that a Parquet row-group write failure releases the S3 staging file without publishing
   * the partial object. The close should fail and leave the staging directory empty.
   */
  @Test
  void parquetWriteFailureCleansUpS3Staging() throws IOException {
    S3Client s3 = mock(S3Client.class);
    Schema schema = new Schema(Types.NestedField.required(1, "payload", Types.StringType.get()));
    GenericRecord row = GenericRecord.create(schema);
    row.setField("payload", "x".repeat(64 * 1024));
    int partialWriteLength = 16;
    String location = "s3://test-bucket/path/to/file.parquet";
    S3FileIOProperties properties =
        new S3FileIOProperties(
            ImmutableMap.of(S3FileIOProperties.STAGING_DIRECTORY, tmpDir.toString()));
    S3OutputStream stream =
        new S3OutputStream(s3, new S3URI(location), properties, MetricsContext.nullMetrics()) {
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
    OutputFile file = mock(OutputFile.class);
    when(file.location()).thenReturn(location);
    when(file.createOrOverwrite()).thenReturn(stream);

    FileAppender<Record> writer =
        Parquet.write(file)
            .schema(schema)
            .createWriterFunc(GenericParquetWriter::create)
            .overwrite()
            .set(TableProperties.PARQUET_COMPRESSION, "uncompressed")
            .set(TableProperties.PARQUET_ROW_GROUP_SIZE_BYTES, "1024")
            .set(TableProperties.PARQUET_ROW_GROUP_CHECK_MIN_RECORD_COUNT, "1")
            .build();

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
        .isInstanceOf(UncheckedIOException.class)
        .hasMessage("Failed to flush row group");

    try (Stream<Path> files = Files.list(tmpDir)) {
      assertThat(files.count()).as("remaining S3 staging files").isZero();
    }

    verify(s3, never()).putObject(any(PutObjectRequest.class), any(RequestBody.class));
    verify(s3, never()).completeMultipartUpload(any(CompleteMultipartUploadRequest.class));
  }

  /**
   * Purpose: Verify that S3OutputStream skips PutObject upload and deletes its local staging file
   * when closed after a write failure (e.g., ENOSPC). Expected: putObject is never called and no
   * staging files remain in the staging directory.
   */
  @Test
  void testCloseSkipsUploadAndDeletesStagingFileAfterWriteFailure() throws IOException {
    S3Client s3 = mock(S3Client.class);
    S3URI uri = new S3URI("s3://test-bucket/path/to/file.parquet");
    S3FileIOProperties props =
        new S3FileIOProperties(
            ImmutableMap.of(S3FileIOProperties.STAGING_DIRECTORY, tmpDir.toString()));

    AtomicBoolean shouldFail = new AtomicBoolean(false);
    S3OutputStream out =
        new S3OutputStream(s3, uri, props, MetricsContext.nullMetrics()) {
          @Override
          OutputStream createStagingOutputStream(File stagingFile) throws IOException {
            return new FilterOutputStream(Files.newOutputStream(stagingFile.toPath())) {
              @Override
              public void write(byte[] b, int off, int len) throws IOException {
                if (shouldFail.get()) {
                  throw new IOException("No space left on device");
                }
                out.write(b, off, len);
              }
            };
          }
        };

    byte[] payload = new byte[16 * 1024];
    out.write(payload);
    out.flush();
    shouldFail.set(true);

    assertThatThrownBy(() -> out.write(payload))
        .isInstanceOf(IOException.class)
        .hasMessage("No space left on device");

    out.close();

    verify(s3, never()).putObject(any(PutObjectRequest.class), any(RequestBody.class));
    try (Stream<Path> files = Files.list(tmpDir)) {
      assertThat(files.count()).isEqualTo(0);
    }
  }

  /**
   * Purpose: Verify that S3OutputStream aborts an active multipart upload and cleans up local
   * staging files when closed after a write failure during multipart upload. Expected:
   * completeMultipartUpload is never called, abortMultipartUpload is called once, and no staging
   * files remain.
   */
  @Test
  void testCloseAbortsMultipartUploadAndDeletesStagingFilesAfterWriteFailure() throws IOException {
    S3Client s3 = mock(S3Client.class);
    when(s3.createMultipartUpload(any(CreateMultipartUploadRequest.class)))
        .thenReturn(CreateMultipartUploadResponse.builder().uploadId("upload-1").build());
    when(s3.uploadPart(any(UploadPartRequest.class), any(RequestBody.class)))
        .thenReturn(UploadPartResponse.builder().eTag("etag-1").build());

    S3URI uri = new S3URI("s3://test-bucket/path/to/large.parquet");
    int partSize = S3FileIOProperties.MULTIPART_SIZE_MIN;
    S3FileIOProperties props =
        new S3FileIOProperties(
            ImmutableMap.of(
                S3FileIOProperties.STAGING_DIRECTORY,
                tmpDir.toString(),
                S3FileIOProperties.MULTIPART_SIZE,
                String.valueOf(partSize),
                S3FileIOProperties.MULTIPART_THRESHOLD_FACTOR,
                "1.0"));

    AtomicBoolean shouldFail = new AtomicBoolean(false);
    S3OutputStream out =
        new S3OutputStream(s3, uri, props, MetricsContext.nullMetrics()) {
          @Override
          OutputStream createStagingOutputStream(File stagingFile) throws IOException {
            return new FilterOutputStream(Files.newOutputStream(stagingFile.toPath())) {
              @Override
              public void write(byte[] b, int off, int len) throws IOException {
                if (shouldFail.get()) {
                  throw new IOException("No space left on device");
                }
                out.write(b, off, len);
              }
            };
          }
        };

    byte[] firstPart = new byte[partSize];
    out.write(firstPart);
    shouldFail.set(true);

    byte[] nextChunk = new byte[16 * 1024];
    assertThatThrownBy(() -> out.write(nextChunk))
        .isInstanceOf(IOException.class)
        .hasMessage("No space left on device");

    out.close();

    verify(s3, never()).completeMultipartUpload(any(CompleteMultipartUploadRequest.class));
    verify(s3, times(1)).abortMultipartUpload(any(AbortMultipartUploadRequest.class));
    try (Stream<Path> files = Files.list(tmpDir)) {
      assertThat(files.count()).isEqualTo(0);
    }
  }
}
