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
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Stream;
import org.apache.iceberg.metrics.MetricsContext;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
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

/** Exercises failed S3 staging operations to verify cleanup without publishing partial objects. */
class TestS3OutputStreamCleanup {
  @TempDir private Path tmpDir;

  /** A failed flush must prevent upload even if a later close flushes successfully. */
  @Test
  void flushFailureDiscardsStagedData() throws IOException {
    S3Client s3 = mock(S3Client.class);
    S3FileIOProperties props =
        new S3FileIOProperties(
            ImmutableMap.of(S3FileIOProperties.STAGING_DIRECTORY, tmpDir.toString()));
    S3OutputStream stream =
        new S3OutputStream(s3, new S3URI("s3://bucket/file"), props, MetricsContext.nullMetrics()) {
          @Override
          OutputStream createStagingOutputStream(File file) throws IOException {
            return new FilterOutputStream(Files.newOutputStream(file.toPath())) {
              private boolean failed;

              @Override
              public void flush() throws IOException {
                super.flush();
                if (!failed) {
                  failed = true;
                  throw new IOException("Failed to flush staging file");
                }
              }
            };
          }
        };
    stream.write(1);
    assertThatThrownBy(stream::flush)
        .isInstanceOf(IOException.class)
        .hasMessage("Failed to flush staging file");
    stream.close();
    stream.close();

    verify(s3, never()).putObject(any(PutObjectRequest.class), any(RequestBody.class));
    assertThat(tmpDir.toFile()).isEmptyDirectory();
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

  private S3FileIOProperties multipartProperties(int partSize) {
    return new S3FileIOProperties(
        ImmutableMap.of(
            S3FileIOProperties.STAGING_DIRECTORY,
            tmpDir.toString(),
            S3FileIOProperties.MULTIPART_SIZE,
            String.valueOf(partSize),
            S3FileIOProperties.MULTIPART_THRESHOLD_FACTOR,
            "1.0"));
  }

  /** A failed abort must preserve the part failure and still remove all staging files. */
  @Test
  void abortFailurePreservesUploadFailure() throws IOException {
    S3Client s3 = mock(S3Client.class);
    when(s3.createMultipartUpload(any(CreateMultipartUploadRequest.class)))
        .thenReturn(CreateMultipartUploadResponse.builder().uploadId("upload-1").build());
    when(s3.uploadPart(any(UploadPartRequest.class), any(RequestBody.class)))
        .thenThrow(new IllegalStateException("Part upload failed"));
    when(s3.abortMultipartUpload(any(AbortMultipartUploadRequest.class)))
        .thenThrow(new IllegalStateException("Abort failed"));

    int partSize = S3FileIOProperties.MULTIPART_SIZE_MIN;
    S3FileIOProperties props = multipartProperties(partSize);
    S3OutputStream out =
        new S3OutputStream(
            s3, new S3URI("s3://test-bucket/file"), props, MetricsContext.nullMetrics());
    out.write(new byte[partSize]);
    assertThatThrownBy(out::close)
        .hasMessageContaining("Part upload failed")
        .hasRootCauseMessage("Part upload failed");

    verify(s3).abortMultipartUpload(any(AbortMultipartUploadRequest.class));
    verify(s3, never()).completeMultipartUpload(any(CompleteMultipartUploadRequest.class));
    assertThat(tmpDir.toFile()).isEmptyDirectory();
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
    S3FileIOProperties props = multipartProperties(partSize);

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
