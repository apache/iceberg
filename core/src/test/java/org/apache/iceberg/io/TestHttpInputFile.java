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
package org.apache.iceberg.io;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.EOFException;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.util.Arrays;
import java.util.Locale;
import java.util.Random;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.hc.client5.http.impl.classic.CloseableHttpClient;
import org.apache.hc.core5.http.ConnectionClosedException;
import org.apache.iceberg.exceptions.ForbiddenException;
import org.apache.iceberg.exceptions.NotFoundException;
import org.apache.iceberg.exceptions.RuntimeIOException;
import org.apache.iceberg.metrics.CachingMetricsContext;
import org.apache.iceberg.metrics.Counter;
import org.apache.iceberg.metrics.MetricsContext;
import org.apache.iceberg.metrics.MetricsContext.Unit;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class TestHttpInputFile {

  private static final String PATH = "/object";
  private static final int CHUNK_SIZE = 64 * 1024;
  private static final byte[] DATA = randomBytes(CHUNK_SIZE + 1_000, 42L);

  private static HttpServer server;
  private static CloseableHttpClient client;
  private static String base;
  private static String url;
  private static final AtomicInteger REQUEST_COUNT = new AtomicInteger();
  private static final AtomicLong BIG_BYTES_SENT = new AtomicLong();
  private static final int BIG_SIZE = 64 * 1024 * 1024;
  private static final String SIGNATURE = "?X-Amz-Signature=secret";

  @BeforeAll
  static void startServer() throws IOException {
    server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
    server.createContext(PATH, TestHttpInputFile::handle);
    server.createContext("/missing", exchange -> respondStatus(exchange, 404));
    server.createContext("/forbidden", exchange -> respondStatus(exchange, 403));
    server.createContext("/server-error", exchange -> respondStatus(exchange, 500));
    server.createContext("/flaky", TestHttpInputFile::respondFailingOnce);
    server.createContext("/throttled", exchange -> respondStatus(exchange, 429));
    server.createContext("/not-implemented", exchange -> respondStatus(exchange, 501));
    server.createContext("/redirect", TestHttpInputFile::respondRedirect);
    server.createContext("/unknown-length-200", TestHttpInputFile::respondUnknownLength200);
    server.createContext("/unknown-length-206", TestHttpInputFile::respondUnknownLength206);
    server.createContext("/ignores-range", TestHttpInputFile::respondIgnoringRange);
    server.createContext("/empty", TestHttpInputFile::respondEmpty);
    server.createContext("/truncated", TestHttpInputFile::respondTruncated);
    server.createContext("/big-ignores-range", TestHttpInputFile::respondBigIgnoringRange);
    server.start();
    client = BaseHttpFileIO.newHttpClient();
    int port = server.getAddress().getPort();
    base = String.format(Locale.ROOT, "http://127.0.0.1:%d", port);
    url = base + PATH;
  }

  @AfterAll
  static void stopServer() throws IOException {
    client.close();
    server.stop(0);
  }

  @BeforeEach
  void resetRequestCount() {
    REQUEST_COUNT.set(0);
  }

  @Test
  void getLengthFetchesTotalFromContentRange() {
    HttpInputFile inputFile = httpInputFile(url);

    assertThat(inputFile.getLength()).isEqualTo(DATA.length);
    assertThat(REQUEST_COUNT.get()).isEqualTo(1);
  }

  @Test
  void getLengthUsesKnownLengthWithoutRequest() {
    HttpInputFile inputFile =
        new HttpInputFile(client, url, url, 123L, CHUNK_SIZE, MetricsContext.nullMetrics());

    assertThat(inputFile.getLength()).isEqualTo(123L);
    assertThat(REQUEST_COUNT.get()).isZero();
  }

  @Test
  void getLengthFetchesTotalWhenGivenLengthIsZero() {
    HttpInputFile inputFile =
        new HttpInputFile(client, url, url, 0L, CHUNK_SIZE, MetricsContext.nullMetrics());

    assertThat(inputFile.getLength()).isEqualTo(DATA.length);
  }

  @Test
  void readFullyReadsExactRange() throws IOException {
    HttpInputFile inputFile = httpInputFile(url);

    byte[] buffer = new byte[2_048];
    IOUtil.readFully(inputFile, 1_000, buffer, 0, buffer.length);

    assertThat(buffer).isEqualTo(Arrays.copyOfRange(DATA, 1_000, 1_000 + buffer.length));
  }

  @Test
  void readTailReadsSuffix() throws IOException {
    HttpInputFile inputFile = httpInputFile(url);

    byte[] buffer = new byte[512];
    int read;
    try (SeekableInputStream stream = inputFile.newStream()) {
      read = ((RangeReadable) stream).readTail(buffer, 0, buffer.length);
    }

    assertThat(read).isEqualTo(buffer.length);
    assertThat(buffer)
        .isEqualTo(Arrays.copyOfRange(DATA, DATA.length - buffer.length, DATA.length));
  }

  @Test
  void readFullyPastEndThrowsEOFException() {
    HttpInputFile inputFile = httpInputFile(url);

    assertThatThrownBy(() -> IOUtil.readFully(inputFile, DATA.length - 10, new byte[20], 0, 20))
        .isInstanceOf(EOFException.class)
        .hasMessage("Reached end of %s with 10 bytes left to read", url);
  }

  @Test
  void readTailLongerThanObjectReadsWholeObject() throws IOException {
    HttpInputFile inputFile = httpInputFile(url);

    byte[] buffer = new byte[DATA.length + 100];
    int read;
    try (SeekableInputStream stream = inputFile.newStream()) {
      read = ((RangeReadable) stream).readTail(buffer, 0, buffer.length);
    }

    assertThat(read).isEqualTo(DATA.length);
    assertThat(Arrays.copyOf(buffer, read)).isEqualTo(DATA);
  }

  @Test
  void sequentialReadCrossesChunkBoundary() throws IOException {
    HttpInputFile inputFile = httpInputFile(url);

    byte[] actual = new byte[DATA.length];
    try (SeekableInputStream stream = inputFile.newStream()) {
      IOUtil.readFully(stream, actual, 0, actual.length);
    }

    assertThat(actual).isEqualTo(DATA);
    assertThat(REQUEST_COUNT.get()).isEqualTo(2);
  }

  @Test
  void sequentialReadWithinSingleChunkFetchesOnce() throws IOException {
    HttpInputFile inputFile =
        new HttpInputFile(
            client,
            url,
            url,
            HttpInputFile.UNKNOWN_LENGTH,
            DATA.length + 1_000,
            MetricsContext.nullMetrics());

    byte[] actual = new byte[DATA.length];
    try (SeekableInputStream stream = inputFile.newStream()) {
      IOUtil.readFully(stream, actual, 0, actual.length);
    }

    assertThat(actual).isEqualTo(DATA);
    assertThat(REQUEST_COUNT.get()).isEqualTo(1);
  }

  @Test
  void readAtEndOfFileSendsNoRequest() throws IOException {
    HttpInputFile inputFile = httpInputFile(url);

    try (SeekableInputStream stream = inputFile.newStream()) {
      IOUtil.readFully(stream, new byte[DATA.length], 0, DATA.length);
      REQUEST_COUNT.set(0);

      assertThat(stream.read()).isEqualTo(-1);
      assertThat(stream.read(new byte[10], 0, 10)).isEqualTo(-1);
    }

    assertThat(REQUEST_COUNT.get()).isZero();
  }

  @Test
  void sequentialReadTracksReadMetrics() throws IOException {
    CachingMetricsContext metrics = new CachingMetricsContext();
    HttpInputFile inputFile = httpInputFile(url, metrics);

    byte[] actual = new byte[DATA.length];
    try (SeekableInputStream stream = inputFile.newStream()) {
      IOUtil.readFully(stream, actual, 0, actual.length);
    }

    Counter readBytes = metrics.counter(FileIOMetricsContext.READ_BYTES, Unit.BYTES);
    Counter readOperations = metrics.counter(FileIOMetricsContext.READ_OPERATIONS);
    assertThat(readBytes.value()).isEqualTo(DATA.length);
    assertThat(readOperations.value()).isEqualTo(2);
  }

  @Test
  void readFullyTracksReadMetrics() throws IOException {
    CachingMetricsContext metrics = new CachingMetricsContext();
    HttpInputFile inputFile = httpInputFile(url, metrics);

    IOUtil.readFully(inputFile, 0, new byte[100], 0, 100);

    Counter readBytes = metrics.counter(FileIOMetricsContext.READ_BYTES, Unit.BYTES);
    Counter readOperations = metrics.counter(FileIOMetricsContext.READ_OPERATIONS);
    assertThat(readBytes.value()).isEqualTo(100);
    assertThat(readOperations.value()).isEqualTo(1);
  }

  @Test
  void readTailTracksReadMetrics() throws IOException {
    CachingMetricsContext metrics = new CachingMetricsContext();
    HttpInputFile inputFile = httpInputFile(url, metrics);

    try (SeekableInputStream stream = inputFile.newStream()) {
      ((RangeReadable) stream).readTail(new byte[50], 0, 50);
    }

    Counter readBytes = metrics.counter(FileIOMetricsContext.READ_BYTES, Unit.BYTES);
    Counter readOperations = metrics.counter(FileIOMetricsContext.READ_OPERATIONS);
    assertThat(readBytes.value()).isEqualTo(50);
    assertThat(readOperations.value()).isEqualTo(1);
  }

  @Test
  void getLengthThrowsNotFoundWhenMissing() {
    HttpInputFile inputFile = httpInputFile(signed("/missing"));

    assertThatThrownBy(inputFile::getLength)
        .isInstanceOf(NotFoundException.class)
        .hasMessage("Location does not exist: %s", base + "/missing");
  }

  @Test
  void getLengthThrowsForbiddenWhenForbidden() {
    HttpInputFile inputFile = httpInputFile(signed("/forbidden"));

    assertThatThrownBy(inputFile::getLength)
        .isInstanceOf(ForbiddenException.class)
        .hasMessage("Access forbidden for %s", base + "/forbidden");
  }

  @Test
  void getLengthThrowsWhen200HasNoContentLength() {
    HttpInputFile inputFile = httpInputFile(signed("/unknown-length-200"));

    assertThatThrownBy(inputFile::getLength)
        .isInstanceOf(RuntimeIOException.class)
        .hasMessage(
            "java.io.IOException: Cannot determine content length for %s",
            base + "/unknown-length-200");
  }

  @Test
  void getLengthThrowsWhen206HasUnknownTotal() {
    HttpInputFile inputFile = httpInputFile(signed("/unknown-length-206"));

    assertThatThrownBy(inputFile::getLength)
        .isInstanceOf(RuntimeIOException.class)
        .hasMessage(
            "java.io.IOException: Cannot determine content length for %s",
            base + "/unknown-length-206");
  }

  @Test
  void readThrowsForbiddenWithoutRetry() {
    HttpInputFile inputFile = httpInputFile(signed("/forbidden"));

    assertThatThrownBy(() -> IOUtil.readFully(inputFile, 0, new byte[16], 0, 16))
        .isInstanceOf(ForbiddenException.class)
        .hasMessage("Access forbidden for %s", base + "/forbidden");
    assertThat(REQUEST_COUNT.get()).isEqualTo(1);
  }

  @Test
  void readRetriesOnServerErrorThenFails() {
    HttpInputFile inputFile = httpInputFile(signed("/server-error"));

    assertThatThrownBy(() -> IOUtil.readFully(inputFile, 0, new byte[16], 0, 16))
        .isInstanceOf(IOException.class)
        .hasMessage("Transient HTTP 500 for %s", base + "/server-error");
    assertThat(REQUEST_COUNT.get()).isEqualTo(BaseHttpFile.MAX_RETRIES + 1);
  }

  @Test
  void readRetriesAfterTransientFailure() throws IOException {
    HttpInputFile inputFile = httpInputFile(signed("/flaky"));

    byte[] buffer = new byte[16];
    IOUtil.readFully(inputFile, 0, buffer, 0, buffer.length);

    assertThat(buffer).isEqualTo(Arrays.copyOf(DATA, buffer.length));
    assertThat(REQUEST_COUNT.get()).isEqualTo(2);
  }

  @Test
  void readRetriesOnThrottlingThenFails() {
    HttpInputFile inputFile = httpInputFile(signed("/throttled"));

    assertThatThrownBy(() -> IOUtil.readFully(inputFile, 0, new byte[16], 0, 16))
        .isInstanceOf(IOException.class)
        .hasMessage("Transient HTTP 429 for %s", base + "/throttled");
    assertThat(REQUEST_COUNT.get()).isEqualTo(BaseHttpFile.MAX_RETRIES + 1);
  }

  @Test
  void readDoesNotRetryOnNonRetryableServerError() {
    HttpInputFile inputFile = httpInputFile(signed("/not-implemented"));

    assertThatThrownBy(() -> IOUtil.readFully(inputFile, 0, new byte[16], 0, 16))
        .isInstanceOf(IOException.class)
        .hasMessage("Unexpected HTTP 501 for %s", base + "/not-implemented");
    assertThat(REQUEST_COUNT.get()).isEqualTo(1);
  }

  @Test
  void readDoesNotFollowRedirect() {
    HttpInputFile inputFile = httpInputFile(signed("/redirect"));

    assertThatThrownBy(
            () -> {
              try (SeekableInputStream stream = inputFile.newStream()) {
                stream.read();
              }
            })
        .isInstanceOf(IOException.class)
        .hasMessage("Unexpected HTTP 302 for %s", base + "/redirect");
    assertThat(REQUEST_COUNT.get()).isEqualTo(1);
  }

  @Test
  void readFailsWhenServerIgnoresRange() {
    HttpInputFile inputFile = httpInputFile(signed("/ignores-range"));

    assertThatThrownBy(() -> IOUtil.readFully(inputFile, 10, new byte[16], 0, 16))
        .isInstanceOf(IOException.class)
        .hasMessage("Server ignored range bytes=10-25 for %s", base + "/ignores-range");
  }

  @Test
  void readFullyWithZeroLengthSendsNoRequest() throws IOException {
    HttpInputFile inputFile = httpInputFile(url);

    IOUtil.readFully(inputFile, 0, new byte[0], 0, 0);

    assertThat(REQUEST_COUNT.get()).isZero();
  }

  @Test
  void readRetriesWhenConnectionClosesEarly() {
    HttpInputFile inputFile = httpInputFile(signed("/truncated"));

    assertThatThrownBy(() -> IOUtil.readFully(inputFile, 0, new byte[16], 0, 16))
        .isInstanceOf(ConnectionClosedException.class)
        .hasMessage(
            "Premature end of Content-Length delimited message body (expected: 16; received: 8)");
    assertThat(REQUEST_COUNT.get()).isEqualTo(BaseHttpFile.MAX_RETRIES + 1);
  }

  @Test
  void invalidUrlIsRedacted() {
    HttpInputFile inputFile = httpInputFile(base + "/a b" + SIGNATURE);

    assertThatThrownBy(
            () -> {
              try (SeekableInputStream stream = inputFile.newStream()) {
                stream.read();
              }
            })
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Invalid URL: %s", base + "/a b")
        .hasNoCause();
  }

  @Test
  void getLengthUsesContentLengthWhenServerIgnoresRange() {
    HttpInputFile inputFile = httpInputFile(signed("/ignores-range"));

    assertThat(inputFile.getLength()).isEqualTo(DATA.length);
  }

  @Test
  void getLengthDoesNotDownloadBodyWhenServerIgnoresRange() {
    BIG_BYTES_SENT.set(0);
    HttpInputFile inputFile = httpInputFile(signed("/big-ignores-range"));

    assertThat(inputFile.getLength()).isEqualTo(BIG_SIZE);
    assertThat(BIG_BYTES_SENT.get()).isLessThan(BIG_SIZE);
  }

  @Test
  void readDoesNotDownloadBodyWhenServerIgnoresRange() {
    BIG_BYTES_SENT.set(0);
    HttpInputFile inputFile = httpInputFile(signed("/big-ignores-range"));

    assertThatThrownBy(() -> IOUtil.readFully(inputFile, 0, new byte[16], 0, 16))
        .isInstanceOf(IOException.class)
        .hasMessage("Server ignored range bytes=0-15 for %s", base + "/big-ignores-range");
    assertThat(BIG_BYTES_SENT.get()).isLessThan(BIG_SIZE);
  }

  @Test
  void getLengthIsZeroForEmptyObject() {
    HttpInputFile inputFile = httpInputFile(signed("/empty"));

    assertThat(inputFile.getLength()).isZero();
  }

  @Test
  void existsReturnsTrueForEmptyObject() {
    HttpInputFile inputFile = httpInputFile(signed("/empty"));

    assertThat(inputFile.exists()).isTrue();
  }

  @Test
  void existsReturnsTrueWhenPresent() {
    HttpInputFile inputFile = httpInputFile(url);

    assertThat(inputFile.exists()).isTrue();
  }

  @Test
  void existsReturnsTrueWhenServerIgnoresRange() {
    HttpInputFile inputFile = httpInputFile(signed("/ignores-range"));

    assertThat(inputFile.exists()).isTrue();
  }

  @Test
  void existsReturnsFalseWhenMissing() {
    HttpInputFile inputFile = httpInputFile(signed("/missing"));

    assertThat(inputFile.exists()).isFalse();
  }

  @Test
  void existsThrowsWhenForbidden() {
    HttpInputFile inputFile = httpInputFile(signed("/forbidden"));

    assertThatThrownBy(inputFile::exists)
        .isInstanceOf(ForbiddenException.class)
        .hasMessage("Access forbidden for %s", base + "/forbidden");
  }

  @Test
  void existsRetriesOnServerErrorThenThrows() {
    HttpInputFile inputFile = httpInputFile(signed("/server-error"));

    assertThatThrownBy(inputFile::exists)
        .isInstanceOf(RuntimeIOException.class)
        .hasMessage("Failed to fetch content length for %s", base + "/server-error")
        .hasRootCauseMessage("Transient HTTP 500 for %s", base + "/server-error");
    assertThat(REQUEST_COUNT.get()).isEqualTo(BaseHttpFile.MAX_RETRIES + 1);
  }

  private static void handle(HttpExchange exchange) throws IOException {
    REQUEST_COUNT.incrementAndGet();
    serveRange(exchange, DATA);
  }

  static void serveRange(HttpExchange exchange, byte[] data) throws IOException {
    String range = exchange.getRequestHeaders().getFirst("Range").substring("bytes=".length());
    int dash = range.indexOf('-');
    int upper = Integer.parseInt(range.substring(dash + 1));
    // bytes=-N asks for the last N bytes
    boolean isSuffix = dash == 0;
    int start =
        isSuffix ? Math.max(0, data.length - upper) : Integer.parseInt(range.substring(0, dash));
    int end = isSuffix ? data.length - 1 : Math.min(upper, data.length - 1);
    if (start >= data.length) {
      exchange.getResponseHeaders().set("Content-Range", "bytes */" + data.length);
      exchange.sendResponseHeaders(416, -1);
      exchange.close();
      return;
    }

    exchange
        .getResponseHeaders()
        .set(
            "Content-Range", String.format(Locale.ROOT, "bytes %d-%d/%d", start, end, data.length));
    exchange.sendResponseHeaders(206, end - start + 1);
    try (OutputStream out = exchange.getResponseBody()) {
      out.write(data, start, end - start + 1);
    }
  }

  private static void respondStatus(HttpExchange exchange, int status) throws IOException {
    REQUEST_COUNT.incrementAndGet();
    exchange.sendResponseHeaders(status, -1);
    exchange.close();
  }

  private static void respondFailingOnce(HttpExchange exchange) throws IOException {
    if (REQUEST_COUNT.get() == 0) {
      respondStatus(exchange, 503);
    } else {
      handle(exchange);
    }
  }

  private static void respondRedirect(HttpExchange exchange) throws IOException {
    exchange.getResponseHeaders().set("Location", PATH);
    respondStatus(exchange, 302);
  }

  private static void respondUnknownLength200(HttpExchange exchange) throws IOException {
    REQUEST_COUNT.incrementAndGet();
    exchange.sendResponseHeaders(200, 0);
    try (OutputStream out = exchange.getResponseBody()) {
      out.write(DATA, 0, 1);
    }
  }

  private static void respondIgnoringRange(HttpExchange exchange) throws IOException {
    REQUEST_COUNT.incrementAndGet();
    exchange.sendResponseHeaders(200, DATA.length);
    try (OutputStream out = exchange.getResponseBody()) {
      out.write(DATA);
    }
  }

  private static void respondEmpty(HttpExchange exchange) throws IOException {
    REQUEST_COUNT.incrementAndGet();
    serveRange(exchange, new byte[0]);
  }

  private static void respondTruncated(HttpExchange exchange) throws IOException {
    REQUEST_COUNT.incrementAndGet();
    exchange.getResponseHeaders().set("Content-Range", "bytes 0-15/" + DATA.length);
    exchange.sendResponseHeaders(206, 16);
    OutputStream out = exchange.getResponseBody();
    out.write(DATA, 0, 8);
    out.flush();
    exchange.close();
  }

  private static void respondBigIgnoringRange(HttpExchange exchange) {
    REQUEST_COUNT.incrementAndGet();
    byte[] chunk = new byte[1024 * 1024];
    try (OutputStream out = exchange.getResponseBody()) {
      exchange.sendResponseHeaders(200, BIG_SIZE);
      for (int written = 0; written < BIG_SIZE; written += chunk.length) {
        out.write(chunk);
        BIG_BYTES_SENT.addAndGet(chunk.length);
      }
    } catch (IOException e) {
      // the client aborted the response
    }
  }

  private static void respondUnknownLength206(HttpExchange exchange) throws IOException {
    REQUEST_COUNT.incrementAndGet();
    exchange.getResponseHeaders().set("Content-Range", "bytes 0-0/*");
    exchange.sendResponseHeaders(206, 1);
    try (OutputStream out = exchange.getResponseBody()) {
      out.write(DATA, 0, 1);
    }
  }

  private static String signed(String path) {
    return base + path + SIGNATURE;
  }

  private static HttpInputFile httpInputFile(String requestUrl) {
    return httpInputFile(requestUrl, MetricsContext.nullMetrics());
  }

  private static HttpInputFile httpInputFile(String requestUrl, MetricsContext metrics) {
    return new HttpInputFile(
        client, requestUrl, requestUrl, HttpInputFile.UNKNOWN_LENGTH, CHUNK_SIZE, metrics);
  }

  private static byte[] randomBytes(int size, long seed) {
    byte[] bytes = new byte[size];
    new Random(seed).nextBytes(bytes);
    return bytes;
  }
}
