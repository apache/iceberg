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
import java.io.BufferedReader;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Locale;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.hc.client5.http.impl.classic.CloseableHttpClient;
import org.apache.hc.core5.http.ConnectionClosedException;
import org.apache.iceberg.exceptions.ForbiddenException;
import org.apache.iceberg.exceptions.NotFoundException;
import org.apache.iceberg.exceptions.RuntimeIOException;
import org.apache.iceberg.metrics.Counter;
import org.apache.iceberg.metrics.DefaultMetricsContext;
import org.apache.iceberg.metrics.MetricsContext;
import org.apache.iceberg.metrics.MetricsContext.Unit;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Exercises {@link HttpInputFile}/{@link HttpInputStream} against a real {@link HttpServer} that
 * serves ranges from the request {@code Range} header, giving cloud-free coverage of the HTTP read
 * path, including multi-chunk reads that cross the configured chunk-size boundary.
 */
class TestHttpInputFile {

  private static final String PATH = "/object";
  private static final int CHUNK_SIZE = 64 * 1024;
  private static final byte[] DATA = randomBytes(CHUNK_SIZE + 1_000, 42L);

  private static HttpServer server;
  private static ServerSocket truncatingServer;
  private static CloseableHttpClient client;
  private static String base;
  private static String url;
  private static String missingUrl;
  private static String forbiddenUrl;
  private static String serverErrorUrl;
  private static String throttledUrl;
  private static String notImplementedUrl;
  private static String redirectUrl;
  private static String unknownLength200Url;
  private static String unknownLength206Url;
  private static String ignoresRangeUrl;
  private static String emptyUrl;
  private static String truncatedUrl;
  private static String bigIgnoresRangeUrl;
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
    server.createContext("/big-ignores-range", TestHttpInputFile::respondBigIgnoringRange);
    server.start();
    client = BaseHttpFileIO.newHttpClient();
    int port = server.getAddress().getPort();
    base = String.format(Locale.ROOT, "http://127.0.0.1:%d", port);
    url = base + PATH;
    missingUrl = signed("/missing");
    forbiddenUrl = signed("/forbidden");
    serverErrorUrl = signed("/server-error");
    throttledUrl = signed("/throttled");
    notImplementedUrl = signed("/not-implemented");
    redirectUrl = signed("/redirect");
    unknownLength200Url = signed("/unknown-length-200");
    unknownLength206Url = signed("/unknown-length-206");
    ignoresRangeUrl = signed("/ignores-range");
    emptyUrl = signed("/empty");
    truncatingServer = new ServerSocket(0, 0, InetAddress.getLoopbackAddress());
    Thread truncating = new Thread(TestHttpInputFile::serveTruncatedResponses);
    truncating.setDaemon(true);
    truncating.start();
    truncatedUrl =
        String.format(
            Locale.ROOT,
            "http://127.0.0.1:%d/truncated%s",
            truncatingServer.getLocalPort(),
            SIGNATURE);
    bigIgnoresRangeUrl = signed("/big-ignores-range");
  }

  @AfterAll
  static void stopServer() throws IOException {
    client.close();
    server.stop(0);
    truncatingServer.close();
  }

  @BeforeEach
  void resetRequestCount() {
    REQUEST_COUNT.set(0);
  }

  @Test
  void getLengthFetchesTotalFromContentRange() {
    HttpInputFile inputFile = httpInputFile(url, MetricsContext.nullMetrics());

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
  void readFullyReadsExactRange() throws IOException {
    HttpInputFile inputFile = httpInputFile(url, MetricsContext.nullMetrics());

    byte[] buffer = new byte[2_048];
    try (SeekableInputStream stream = inputFile.newStream()) {
      ((RangeReadable) stream).readFully(1_000, buffer, 0, buffer.length);
    }

    assertThat(buffer).isEqualTo(Arrays.copyOfRange(DATA, 1_000, 1_000 + buffer.length));
  }

  @Test
  void readTailReadsSuffix() throws IOException {
    HttpInputFile inputFile = httpInputFile(url, MetricsContext.nullMetrics());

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
  void readFullyPastEndThrowsEOFException() throws IOException {
    HttpInputFile inputFile = httpInputFile(url, MetricsContext.nullMetrics());

    try (SeekableInputStream stream = inputFile.newStream()) {
      assertThatThrownBy(
              () -> ((RangeReadable) stream).readFully(DATA.length - 10, new byte[20], 0, 20))
          .isInstanceOf(EOFException.class)
          .hasMessage("Reached end of %s with 10 bytes left to read", url);
    }
  }

  @Test
  void readTailLongerThanObjectReadsWholeObject() throws IOException {
    HttpInputFile inputFile = httpInputFile(url, MetricsContext.nullMetrics());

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
    HttpInputFile inputFile = httpInputFile(url, MetricsContext.nullMetrics());

    byte[] actual = new byte[DATA.length];
    try (SeekableInputStream stream = inputFile.newStream()) {
      IOUtil.readFully(stream, actual, 0, actual.length);
    }

    assertThat(actual).isEqualTo(DATA);
    // reading past a single chunk requires at least two range fetches
    assertThat(REQUEST_COUNT.get()).isEqualTo(2);
  }

  @Test
  void sequentialReadWithinSingleChunkFetchesOnce() throws IOException {
    // a chunk larger than the object means the whole file is served by one range fetch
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
    HttpInputFile inputFile = httpInputFile(url, MetricsContext.nullMetrics());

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

    try (SeekableInputStream stream = inputFile.newStream()) {
      ((RangeReadable) stream).readFully(0, new byte[100], 0, 100);
    }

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
    HttpInputFile inputFile = httpInputFile(missingUrl, MetricsContext.nullMetrics());

    assertThatThrownBy(inputFile::getLength)
        .isInstanceOf(NotFoundException.class)
        .hasMessage("Location does not exist: %s", base + "/missing");
  }

  @Test
  void getLengthThrowsForbiddenWhenForbidden() {
    HttpInputFile inputFile = httpInputFile(forbiddenUrl, MetricsContext.nullMetrics());

    assertThatThrownBy(inputFile::getLength)
        .isInstanceOf(ForbiddenException.class)
        .hasMessage("Access forbidden for %s", base + "/forbidden");
  }

  @Test
  void getLengthThrowsWhen200HasNoContentLength() {
    HttpInputFile inputFile = httpInputFile(unknownLength200Url, MetricsContext.nullMetrics());

    assertThatThrownBy(inputFile::getLength)
        .isInstanceOf(RuntimeIOException.class)
        .hasMessage(
            "java.io.IOException: Cannot determine content length for %s",
            base + "/unknown-length-200");
  }

  @Test
  void getLengthThrowsWhen206HasUnknownTotal() {
    HttpInputFile inputFile = httpInputFile(unknownLength206Url, MetricsContext.nullMetrics());

    assertThatThrownBy(inputFile::getLength)
        .isInstanceOf(RuntimeIOException.class)
        .hasMessage(
            "java.io.IOException: Cannot determine content length for %s",
            base + "/unknown-length-206");
  }

  @Test
  void readThrowsForbiddenWithoutRetry() {
    HttpInputFile inputFile = httpInputFile(forbiddenUrl, MetricsContext.nullMetrics());

    assertThatThrownBy(
            () -> {
              try (SeekableInputStream stream = inputFile.newStream()) {
                ((RangeReadable) stream).readFully(0, new byte[16], 0, 16);
              }
            })
        .isInstanceOf(ForbiddenException.class)
        .hasMessage("Access forbidden for %s", base + "/forbidden");
    assertThat(REQUEST_COUNT.get()).isEqualTo(1);
  }

  @Test
  void readRetriesOnServerErrorThenFails() {
    HttpInputFile inputFile = httpInputFile(serverErrorUrl, MetricsContext.nullMetrics());

    assertThatThrownBy(
            () -> {
              try (SeekableInputStream stream = inputFile.newStream()) {
                ((RangeReadable) stream).readFully(0, new byte[16], 0, 16);
              }
            })
        .isInstanceOf(IOException.class)
        .hasMessage("Transient HTTP 500 for %s", base + "/server-error");
    assertThat(REQUEST_COUNT.get()).isEqualTo(BaseHttpFile.MAX_RETRIES + 1);
  }

  @Test
  void readRetriesAfterTransientFailure() throws IOException {
    HttpInputFile inputFile = httpInputFile(signed("/flaky"), MetricsContext.nullMetrics());

    byte[] buffer = new byte[16];
    try (SeekableInputStream stream = inputFile.newStream()) {
      ((RangeReadable) stream).readFully(0, buffer, 0, buffer.length);
    }

    assertThat(buffer).isEqualTo(Arrays.copyOf(DATA, buffer.length));
    assertThat(REQUEST_COUNT.get()).isEqualTo(2);
  }

  @Test
  void readRetriesOnThrottlingThenFails() {
    // throttling (429) is transient and must be retried, with backoff, rather than failing outright
    HttpInputFile inputFile = httpInputFile(throttledUrl, MetricsContext.nullMetrics());

    assertThatThrownBy(
            () -> {
              try (SeekableInputStream stream = inputFile.newStream()) {
                ((RangeReadable) stream).readFully(0, new byte[16], 0, 16);
              }
            })
        .isInstanceOf(IOException.class)
        .hasMessage("Transient HTTP 429 for %s", base + "/throttled");
    assertThat(REQUEST_COUNT.get()).isEqualTo(BaseHttpFile.MAX_RETRIES + 1);
  }

  @Test
  void readDoesNotRetryOnNonRetryableServerError() {
    // not every 5xx is transient: 501 Not Implemented is terminal and must not be retried
    HttpInputFile inputFile = httpInputFile(notImplementedUrl, MetricsContext.nullMetrics());

    assertThatThrownBy(
            () -> {
              try (SeekableInputStream stream = inputFile.newStream()) {
                ((RangeReadable) stream).readFully(0, new byte[16], 0, 16);
              }
            })
        .isInstanceOf(IOException.class)
        .hasMessage("Unexpected HTTP 501 for %s", base + "/not-implemented");
    assertThat(REQUEST_COUNT.get()).isEqualTo(1);
  }

  @Test
  void readDoesNotFollowRedirect() {
    HttpInputFile inputFile = httpInputFile(redirectUrl, MetricsContext.nullMetrics());

    assertThatThrownBy(
            () -> {
              try (SeekableInputStream stream = inputFile.newStream()) {
                stream.read();
              }
            })
        .isInstanceOf(IOException.class)
        .hasMessage("Unexpected HTTP 302 for %s", base + "/redirect");
    // only the redirect endpoint is hit; the target is never fetched
    assertThat(REQUEST_COUNT.get()).isEqualTo(1);
  }

  @Test
  void readFailsWhenServerIgnoresRange() {
    HttpInputFile inputFile = httpInputFile(ignoresRangeUrl, MetricsContext.nullMetrics());

    assertThatThrownBy(
            () -> {
              try (SeekableInputStream stream = inputFile.newStream()) {
                ((RangeReadable) stream).readFully(10, new byte[16], 0, 16);
              }
            })
        .isInstanceOf(IOException.class)
        .hasMessage("Server ignored range bytes=10-25 for %s", base + "/ignores-range");
  }

  @Test
  void readFullyWithZeroLengthSendsNoRequest() throws IOException {
    HttpInputFile inputFile = httpInputFile(url, MetricsContext.nullMetrics());

    try (SeekableInputStream stream = inputFile.newStream()) {
      ((RangeReadable) stream).readFully(0, new byte[0], 0, 0);
    }

    assertThat(REQUEST_COUNT.get()).isZero();
  }

  @Test
  void readRetriesWhenConnectionClosesEarly() {
    HttpInputFile inputFile = httpInputFile(truncatedUrl, MetricsContext.nullMetrics());

    assertThatThrownBy(
            () -> {
              try (SeekableInputStream stream = inputFile.newStream()) {
                ((RangeReadable) stream).readFully(0, new byte[16], 0, 16);
              }
            })
        .isInstanceOf(ConnectionClosedException.class)
        .hasMessage(
            "Premature end of Content-Length delimited message body (expected: 16; received: 8)");
    assertThat(REQUEST_COUNT.get()).isEqualTo(BaseHttpFile.MAX_RETRIES + 1);
  }

  @Test
  void invalidUrlIsRedacted() {
    HttpInputFile inputFile =
        httpInputFile(base + "/a b" + SIGNATURE, MetricsContext.nullMetrics());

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
    HttpInputFile inputFile = httpInputFile(ignoresRangeUrl, MetricsContext.nullMetrics());

    assertThat(inputFile.getLength()).isEqualTo(DATA.length);
  }

  @Test
  void getLengthDoesNotDownloadBodyWhenServerIgnoresRange() {
    BIG_BYTES_SENT.set(0);
    HttpInputFile inputFile = httpInputFile(bigIgnoresRangeUrl, MetricsContext.nullMetrics());

    assertThat(inputFile.getLength()).isEqualTo(BIG_SIZE);
    assertThat(BIG_BYTES_SENT.get()).isLessThan(BIG_SIZE);
  }

  @Test
  void readDoesNotDownloadBodyWhenServerIgnoresRange() {
    BIG_BYTES_SENT.set(0);
    HttpInputFile inputFile = httpInputFile(bigIgnoresRangeUrl, MetricsContext.nullMetrics());

    assertThatThrownBy(
            () -> {
              try (SeekableInputStream stream = inputFile.newStream()) {
                ((RangeReadable) stream).readFully(0, new byte[16], 0, 16);
              }
            })
        .isInstanceOf(IOException.class)
        .hasMessage("Server ignored range bytes=0-15 for %s", base + "/big-ignores-range");
    assertThat(BIG_BYTES_SENT.get()).isLessThan(BIG_SIZE);
  }

  @Test
  void getLengthIsZeroForEmptyObject() {
    HttpInputFile inputFile = httpInputFile(emptyUrl, MetricsContext.nullMetrics());

    assertThat(inputFile.getLength()).isZero();
  }

  @Test
  void existsReturnsTrueForEmptyObject() {
    HttpInputFile inputFile = httpInputFile(emptyUrl, MetricsContext.nullMetrics());

    assertThat(inputFile.exists()).isTrue();
  }

  @Test
  void existsReturnsTrueWhenPresent() {
    HttpInputFile inputFile = httpInputFile(url, MetricsContext.nullMetrics());

    assertThat(inputFile.exists()).isTrue();
  }

  @Test
  void existsReturnsTrueWhenServerIgnoresRange() {
    HttpInputFile inputFile = httpInputFile(ignoresRangeUrl, MetricsContext.nullMetrics());

    assertThat(inputFile.exists()).isTrue();
  }

  @Test
  void existsReturnsFalseWhenMissing() {
    HttpInputFile inputFile = httpInputFile(missingUrl, MetricsContext.nullMetrics());

    assertThat(inputFile.exists()).isFalse();
  }

  @Test
  void existsThrowsWhenForbidden() {
    HttpInputFile inputFile = httpInputFile(forbiddenUrl, MetricsContext.nullMetrics());

    assertThatThrownBy(inputFile::exists)
        .isInstanceOf(ForbiddenException.class)
        .hasMessage("Access forbidden for %s", base + "/forbidden");
  }

  @Test
  void existsRetriesOnServerErrorThenThrows() {
    HttpInputFile inputFile = httpInputFile(serverErrorUrl, MetricsContext.nullMetrics());

    assertThatThrownBy(inputFile::exists)
        .isInstanceOf(RuntimeIOException.class)
        .hasMessage("Failed to check existence of %s", base + "/server-error")
        .hasRootCauseMessage("Transient HTTP 500 for %s", base + "/server-error");
    assertThat(REQUEST_COUNT.get()).isEqualTo(BaseHttpFile.MAX_RETRIES + 1);
  }

  /** A {@link MetricsContext} that returns the same counter instance for a given name. */
  private static class CachingMetricsContext implements MetricsContext {
    private final Map<String, org.apache.iceberg.metrics.Counter> counters =
        Maps.newConcurrentMap();

    @Override
    public org.apache.iceberg.metrics.Counter counter(String name, Unit unit) {
      return counters.computeIfAbsent(
          name, ignored -> new DefaultMetricsContext().counter(name, unit));
    }
  }

  private static void handle(HttpExchange exchange) throws IOException {
    REQUEST_COUNT.incrementAndGet();
    String range = exchange.getRequestHeaders().getFirst("Range");
    long total = DATA.length;

    long start;
    long end;
    if (range == null) {
      start = 0;
      end = total - 1;
    } else {
      String spec = range.substring(range.indexOf('=') + 1);
      int dash = spec.indexOf('-');
      String lower = spec.substring(0, dash);
      String upper = spec.substring(dash + 1);
      if (lower.isEmpty()) {
        // suffix range: bytes=-N
        start = Math.max(0, total - Long.parseLong(upper));
        end = total - 1;
      } else {
        start = Long.parseLong(lower);
        end = upper.isEmpty() ? total - 1 : Long.parseLong(upper);
      }
    }

    if (start >= total) {
      exchange.getResponseHeaders().set("Content-Range", "bytes */" + total);
      exchange.sendResponseHeaders(416, -1);
      exchange.close();
      return;
    }

    end = Math.min(end, total - 1);
    int length = (int) (end - start + 1);
    exchange
        .getResponseHeaders()
        .set("Content-Range", String.format(Locale.ROOT, "bytes %d-%d/%d", start, end, total));
    exchange.getResponseHeaders().set("Accept-Ranges", "bytes");
    exchange.sendResponseHeaders(range == null ? 200 : 206, length);
    try (OutputStream out = exchange.getResponseBody()) {
      out.write(DATA, (int) start, length);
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
    REQUEST_COUNT.incrementAndGet();
    exchange.getResponseHeaders().set("Location", PATH);
    exchange.sendResponseHeaders(302, -1);
    exchange.close();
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
    exchange.getResponseHeaders().set("Content-Range", "bytes */0");
    exchange.sendResponseHeaders(416, -1);
    exchange.close();
  }

  /** Accepts connections and sends half of a 16-byte body before closing each socket. */
  private static void serveTruncatedResponses() {
    while (!truncatingServer.isClosed()) {
      try (Socket socket = truncatingServer.accept()) {
        REQUEST_COUNT.incrementAndGet();
        BufferedReader request =
            new BufferedReader(
                new InputStreamReader(socket.getInputStream(), StandardCharsets.US_ASCII));
        String line = request.readLine();
        while (line != null && !line.isEmpty()) {
          line = request.readLine();
        }

        OutputStream out = socket.getOutputStream();
        out.write(
            ("HTTP/1.1 206 Partial Content\r\nContent-Range: bytes 0-15/"
                    + DATA.length
                    + "\r\nContent-Length: 16\r\n\r\n")
                .getBytes(StandardCharsets.US_ASCII));
        out.write(DATA, 0, 8);
        out.flush();
      } catch (IOException e) {
        // server closed
      }
    }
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
