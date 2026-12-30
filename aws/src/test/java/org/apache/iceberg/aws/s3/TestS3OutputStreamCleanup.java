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
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.File;
import java.io.FilterOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.file.Path;
import org.apache.iceberg.metrics.MetricsContext;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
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
  private static final int PART_SIZE = S3FileIOProperties.MULTIPART_SIZE_MIN;
  @TempDir private Path tmpDir;
  private final S3Client s3 = mock(S3Client.class);
  private final S3URI uri = new S3URI("s3://test-bucket/file");
  private boolean failWrites;

  private S3FileIOProperties properties() {
    return new S3FileIOProperties(
        ImmutableMap.of(
            S3FileIOProperties.STAGING_DIRECTORY, tmpDir.toString(),
            S3FileIOProperties.MULTIPART_SIZE, String.valueOf(PART_SIZE),
            S3FileIOProperties.MULTIPART_THRESHOLD_FACTOR, "1.0"));
  }

  private void stubMultipartUpload() {
    when(s3.createMultipartUpload(any(CreateMultipartUploadRequest.class)))
        .thenReturn(CreateMultipartUploadResponse.builder().uploadId("upload-1").build());
  }

  private void assertDiscarded() {
    verify(s3, never()).putObject(any(PutObjectRequest.class), any(RequestBody.class));
    verify(s3, never()).completeMultipartUpload(any(CompleteMultipartUploadRequest.class));
    assertThat(tmpDir.toFile()).isEmptyDirectory();
  }

  /** A failed flush must prevent upload even if a later close flushes successfully. */
  @Test
  void flushFailureDiscardsStagedData() throws IOException {
    S3OutputStream stream =
        new S3OutputStream(s3, uri, properties(), MetricsContext.nullMetrics()) {
          @Override
          OutputStream createStagingOutputStream(File file) throws IOException {
            OutputStream staging =
                mock(OutputStream.class, delegatesTo(super.createStagingOutputStream(file)));
            doThrow(new IOException("Flush failed")).doNothing().when(staging).flush();
            return staging;
          }
        };
    stream.write(1);
    assertThatThrownBy(stream::flush).isInstanceOf(IOException.class).hasMessage("Flush failed");
    stream.close();
    stream.close();
    assertDiscarded();
  }

  /** Failed writes must discard staged data and abort exactly once if multipart upload started. */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void writeFailureDiscardsStagedData(boolean multipart) throws IOException {
    if (multipart) {
      stubMultipartUpload();
      when(s3.uploadPart(any(UploadPartRequest.class), any(RequestBody.class)))
          .thenReturn(UploadPartResponse.builder().eTag("etag-1").build());
    }

    S3OutputStream stream =
        new S3OutputStream(s3, uri, properties(), MetricsContext.nullMetrics()) {
          @Override
          OutputStream createStagingOutputStream(File file) throws IOException {
            return new FilterOutputStream(super.createStagingOutputStream(file)) {
              @Override
              public void write(byte[] b, int off, int len) throws IOException {
                if (failWrites) {
                  throw new IOException("No space left on device");
                }
                out.write(b, off, len);
              }
            };
          }
        };
    byte[] chunk = new byte[16 * 1024];
    stream.write(multipart ? new byte[PART_SIZE] : chunk);
    stream.flush();
    failWrites = true;
    assertThatThrownBy(() -> stream.write(chunk))
        .isInstanceOf(IOException.class)
        .hasMessage("No space left on device");
    stream.close();

    verify(s3, times(multipart ? 1 : 0))
        .abortMultipartUpload(any(AbortMultipartUploadRequest.class));
    assertDiscarded();
  }

  /** A failed abort must preserve the part failure and still remove all staging files. */
  @Test
  void abortFailurePreservesUploadFailure() throws IOException {
    stubMultipartUpload();
    when(s3.uploadPart(any(UploadPartRequest.class), any(RequestBody.class)))
        .thenThrow(new IllegalStateException("Part upload failed"));
    when(s3.abortMultipartUpload(any(AbortMultipartUploadRequest.class)))
        .thenThrow(new IllegalStateException("Abort failed"));

    S3OutputStream stream = new S3OutputStream(s3, uri, properties(), MetricsContext.nullMetrics());
    stream.write(new byte[PART_SIZE]);
    assertThatThrownBy(stream::close)
        .hasMessageContaining("Part upload failed")
        .hasRootCauseMessage("Part upload failed");

    verify(s3).abortMultipartUpload(any(AbortMultipartUploadRequest.class));
    assertDiscarded();
  }
}
