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
import static org.mockito.Mockito.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.SocketException;
import java.net.SocketTimeoutException;
import java.util.stream.Stream;
import javax.net.ssl.SSLException;
import org.apache.iceberg.io.FileIOMetricsContext;
import org.apache.iceberg.metrics.CachingMetricsContext;
import org.apache.iceberg.metrics.Counter;
import org.apache.iceberg.metrics.MetricsContext;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import software.amazon.awssdk.core.sync.ResponseTransformer;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;

@ExtendWith(MockitoExtension.class)
public final class TestS3InputStream {

  private static final int MAX_RETRIES = 3;

  @Mock private S3Client s3Client;
  @Mock private InputStream inputStream;

  private S3InputStream s3InputStream;

  @BeforeEach
  void before() {
    s3InputStream = new S3InputStream(s3Client, mock());
  }

  @Test
  void testReadFullyClosesTheStream() throws IOException {
    when(s3Client.getObject(any(GetObjectRequest.class), any(ResponseTransformer.class)))
        .thenReturn(inputStream);

    s3InputStream.readFully(0, new byte[0]);

    verify(inputStream).close();
  }

  @Test
  void testReadTailClosesTheStream() throws IOException {
    byte[] buffer = new byte[1];
    when(s3Client.getObject(any(GetObjectRequest.class), any(ResponseTransformer.class)))
        .thenReturn(inputStream);
    when(inputStream.read(buffer, 0, buffer.length)).thenReturn(buffer.length);

    s3InputStream.readTail(buffer, 0, buffer.length);

    verify(inputStream).close();
  }

  @Test
  void testReadFullyTracksMetrics() throws IOException {
    byte[] data = new byte[] {1, 2, 3, 4, 5, 6, 7, 8};
    when(s3Client.getObject(any(GetObjectRequest.class), any(ResponseTransformer.class)))
        .thenReturn(new ByteArrayInputStream(data));

    CachingMetricsContext metrics = new CachingMetricsContext();
    Counter readBytes = metrics.counter(FileIOMetricsContext.READ_BYTES, MetricsContext.Unit.BYTES);
    Counter readOperations = metrics.counter(FileIOMetricsContext.READ_OPERATIONS);

    try (S3InputStream in =
        new S3InputStream(s3Client, mock(), new S3FileIOProperties(), metrics)) {
      in.readFully(0, new byte[data.length], 0, data.length);

      assertThat(readBytes.value()).isEqualTo(data.length);
      assertThat(readOperations.value()).isEqualTo(1);
    }
  }

  @Test
  void testZeroLengthReadFullyDoesNotCountMetrics() throws IOException {
    when(s3Client.getObject(any(GetObjectRequest.class), any(ResponseTransformer.class)))
        .thenReturn(new ByteArrayInputStream(new byte[0]));

    CachingMetricsContext metrics = new CachingMetricsContext();
    Counter readBytes = metrics.counter(FileIOMetricsContext.READ_BYTES, MetricsContext.Unit.BYTES);
    Counter readOperations = metrics.counter(FileIOMetricsContext.READ_OPERATIONS);

    try (S3InputStream in =
        new S3InputStream(s3Client, mock(), new S3FileIOProperties(), metrics)) {
      in.readFully(0, new byte[0], 0, 0);

      // a zero-length readFully performs no real read; it must count neither bytes nor an operation
      assertThat(readBytes.value()).isEqualTo(0);
      assertThat(readOperations.value()).isEqualTo(0);
    }
  }

  @Test
  void zeroLengthReadTailReturnsZeroWithoutChangingBuffer() throws IOException {
    byte[] buffer = new byte[] {2};

    assertThat(s3InputStream.readTail(buffer, 0, 0)).isZero();
    assertThat(buffer).containsExactly((byte) 2);
  }

  @Test
  void zeroLengthReadTailDoesNotCallS3() throws IOException {
    s3InputStream.readTail(new byte[0], 0, 0);

    verifyNoInteractions(s3Client);
  }

  @Test
  void testReadTailTracksMetrics() throws IOException {
    byte[] data = new byte[] {1, 2, 3, 4};
    when(s3Client.getObject(any(GetObjectRequest.class), any(ResponseTransformer.class)))
        .thenReturn(new ByteArrayInputStream(data));

    CachingMetricsContext metrics = new CachingMetricsContext();
    Counter readBytes = metrics.counter(FileIOMetricsContext.READ_BYTES, MetricsContext.Unit.BYTES);
    Counter readOperations = metrics.counter(FileIOMetricsContext.READ_OPERATIONS);

    try (S3InputStream in =
        new S3InputStream(s3Client, mock(), new S3FileIOProperties(), metrics)) {
      int bytesRead = in.readTail(new byte[data.length], 0, data.length);

      assertThat(bytesRead).isEqualTo(data.length);
      assertThat(readBytes.value()).isEqualTo(data.length);
      assertThat(readOperations.value()).isEqualTo(1);
    }
  }

  @Test
  void testReadTailEmptyObjectDoesNotCountMetrics() throws IOException {
    when(s3Client.getObject(any(GetObjectRequest.class), any(ResponseTransformer.class)))
        .thenReturn(new ByteArrayInputStream(new byte[0]));

    CachingMetricsContext metrics = new CachingMetricsContext();
    Counter readBytes = metrics.counter(FileIOMetricsContext.READ_BYTES, MetricsContext.Unit.BYTES);
    Counter readOperations = metrics.counter(FileIOMetricsContext.READ_OPERATIONS);

    try (S3InputStream in =
        new S3InputStream(s3Client, mock(), new S3FileIOProperties(), metrics)) {
      int bytesRead = in.readTail(new byte[8], 0, 8);

      // an empty object yields no bytes; a no-data read counts neither bytes nor an operation
      assertThat(bytesRead).isEqualTo(0);
      assertThat(readBytes.value()).isEqualTo(0);
      assertThat(readOperations.value()).isEqualTo(0);
    }
  }

  @ParameterizedTest
  @MethodSource("retryableExceptions")
  void readFullyRetriesAfterRetryableException(IOException failure) throws IOException {
    byte[] data = new byte[] {1, 2, 3, 4, 5, 6, 7, 8};
    FailingStream failingStream = new FailingStream(failure);
    when(s3Client.getObject(any(GetObjectRequest.class), any(ResponseTransformer.class)))
        .thenReturn(failingStream, new ByteArrayInputStream(data));

    CachingMetricsContext metrics = new CachingMetricsContext();
    Counter readBytes = metrics.counter(FileIOMetricsContext.READ_BYTES, MetricsContext.Unit.BYTES);
    Counter readOperations = metrics.counter(FileIOMetricsContext.READ_OPERATIONS);

    try (S3InputStream in =
        new S3InputStream(s3Client, mock(), new S3FileIOProperties(), metrics)) {
      byte[] buffer = new byte[data.length];
      in.readFully(0, buffer, 0, data.length);

      // the retry overwrites the byte that the failed attempt read, and the read counts once
      assertThat(buffer).isEqualTo(data);
      assertThat(readBytes.value()).isEqualTo(data.length);
      assertThat(readOperations.value()).isEqualTo(1);
    }

    assertThat(failingStream.closed).isTrue();
  }

  @ParameterizedTest
  @MethodSource("retryableExceptions")
  void readTailRetriesAfterRetryableException(IOException failure) throws IOException {
    byte[] data = new byte[] {1, 2, 3, 4};
    FailingStream failingStream = new FailingStream(failure);
    when(s3Client.getObject(any(GetObjectRequest.class), any(ResponseTransformer.class)))
        .thenReturn(failingStream, new ByteArrayInputStream(data));

    CachingMetricsContext metrics = new CachingMetricsContext();
    Counter readBytes = metrics.counter(FileIOMetricsContext.READ_BYTES, MetricsContext.Unit.BYTES);
    Counter readOperations = metrics.counter(FileIOMetricsContext.READ_OPERATIONS);

    try (S3InputStream in =
        new S3InputStream(s3Client, mock(), new S3FileIOProperties(), metrics)) {
      byte[] buffer = new byte[data.length];
      int bytesRead = in.readTail(buffer, 0, data.length);

      // the retry overwrites the byte that the failed attempt read, and the read counts once
      assertThat(bytesRead).isEqualTo(data.length);
      assertThat(buffer).isEqualTo(data);
      assertThat(readBytes.value()).isEqualTo(data.length);
      assertThat(readOperations.value()).isEqualTo(1);
    }

    assertThat(failingStream.closed).isTrue();
  }

  @ParameterizedTest
  @MethodSource("failuresAndExpectedRequests")
  void readFullyFailsWhenEveryAttemptFails(IOException failure, int expectedRequests) {
    when(s3Client.getObject(any(GetObjectRequest.class), any(ResponseTransformer.class)))
        .thenAnswer(invocation -> new FailingStream(failure));

    assertThatThrownBy(() -> s3InputStream.readFully(0, new byte[8], 0, 8)).isSameAs(failure);

    verify(s3Client, times(expectedRequests))
        .getObject(any(GetObjectRequest.class), any(ResponseTransformer.class));
  }

  @ParameterizedTest
  @MethodSource("failuresAndExpectedRequests")
  void readTailFailsWhenEveryAttemptFails(IOException failure, int expectedRequests) {
    when(s3Client.getObject(any(GetObjectRequest.class), any(ResponseTransformer.class)))
        .thenAnswer(invocation -> new FailingStream(failure));

    assertThatThrownBy(() -> s3InputStream.readTail(new byte[8], 0, 8)).isSameAs(failure);

    verify(s3Client, times(expectedRequests))
        .getObject(any(GetObjectRequest.class), any(ResponseTransformer.class));
  }

  private static Stream<IOException> retryableExceptions() {
    return Stream.of(
        new SocketException("connection reset"),
        new SocketTimeoutException("read timed out"),
        new SSLException("connection reset"));
  }

  private static Stream<Arguments> failuresAndExpectedRequests() {
    return Stream.concat(
        retryableExceptions().map(failure -> Arguments.of(failure, 1 + MAX_RETRIES)),
        Stream.of(Arguments.of(new IOException("not retryable"), 1)));
  }

  /** A stream of a range request that returns one byte and then fails. */
  private static class FailingStream extends InputStream {
    private final IOException failure;
    private boolean returnedByte = false;
    private boolean closed = false;

    FailingStream(IOException failure) {
      this.failure = failure;
    }

    @Override
    public int read() throws IOException {
      if (returnedByte) {
        throw failure;
      }

      returnedByte = true;
      return 0xFF;
    }

    @Override
    public void close() {
      closed = true;
    }
  }
}
