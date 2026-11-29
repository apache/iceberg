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
import static org.mockito.Mockito.mock;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.Locale;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.io.IOUtil;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.SeekableInputStream;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableList;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import software.amazon.awssdk.services.s3.S3Client;

class TestS3FileIOHttpUrlReads {
  private static final byte[] DATA = "pre-signed object".getBytes(StandardCharsets.UTF_8);
  private static final ImmutableMap<String, String> HTTP_URL_READS_ENABLED =
      ImmutableMap.of(CatalogProperties.IO_HTTP_URL_READS_ENABLED, "true");

  private static final String SIGNED_LOCATION = "https://bucket/key?X-Amz-Signature=secret";

  private static HttpServer server;
  private static String url;

  @BeforeAll
  static void startServer() throws IOException {
    server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
    server.createContext("/object", TestS3FileIOHttpUrlReads::handle);
    server.start();
    url =
        String.format(
            Locale.ROOT,
            "http://127.0.0.1:%d/object?X-Amz-Signature=abc",
            server.getAddress().getPort());
  }

  @AfterAll
  static void stopServer() {
    server.stop(0);
  }

  @Test
  void httpsLocationIsS3PathByDefault() {
    try (S3FileIO io = new S3FileIO(() -> mock(S3Client.class))) {
      io.initialize(ImmutableMap.of());

      assertThat(io.newInputFile("https://bucket/key")).isInstanceOf(S3InputFile.class);
      assertThat(io.newInputFile("https://bucket/key", 10L)).isInstanceOf(S3InputFile.class);
    }
  }

  @Test
  void httpLocationIsReadOverHttpWhenEnabled() throws IOException {
    try (S3FileIO io = new S3FileIO(() -> mock(S3Client.class))) {
      io.initialize(HTTP_URL_READS_ENABLED);

      InputFile inputFile = io.newInputFile(url, DATA.length);

      assertThat(inputFile).isNotInstanceOf(S3InputFile.class);
      assertThat(read(inputFile)).isEqualTo(DATA);
    }
  }

  @Test
  void httpsLocationIsNotS3PathWhenEnabled() {
    try (S3FileIO io = new S3FileIO(() -> mock(S3Client.class))) {
      io.initialize(HTTP_URL_READS_ENABLED);

      assertThat(io.newInputFile("https://bucket/key")).isNotInstanceOf(S3InputFile.class);
      assertThat(io.newInputFile("https://bucket/key", 10L)).isNotInstanceOf(S3InputFile.class);
    }
  }

  @Test
  void httpReadAfterCloseFails() {
    S3FileIO io = new S3FileIO(() -> mock(S3Client.class));
    io.initialize(HTTP_URL_READS_ENABLED);
    io.close();

    assertThatThrownBy(() -> io.newInputFile(url))
        .isInstanceOf(IllegalStateException.class)
        .hasMessage("Cannot read over HTTP: FileIO is closed");
  }

  @Test
  void httpsWriteIsS3PathByDefault() {
    try (S3FileIO io = new S3FileIO(() -> mock(S3Client.class))) {
      io.initialize(ImmutableMap.of());

      assertThat(io.newOutputFile("https://bucket/key")).isInstanceOf(S3OutputFile.class);
    }
  }

  @Test
  void writeIsRejectedForHttpLocationWhenEnabled() {
    try (S3FileIO io = new S3FileIO(() -> mock(S3Client.class))) {
      io.initialize(HTTP_URL_READS_ENABLED);

      assertThatThrownBy(() -> io.newOutputFile(SIGNED_LOCATION))
          .isInstanceOf(UnsupportedOperationException.class)
          .hasMessage("Cannot write https://bucket/key: http(s) locations are read-only");
    }
  }

  @Test
  void deleteIsRejectedForHttpLocationWhenEnabled() {
    try (S3FileIO io = new S3FileIO(() -> mock(S3Client.class))) {
      io.initialize(HTTP_URL_READS_ENABLED);

      assertThatThrownBy(() -> io.deleteFile(SIGNED_LOCATION))
          .isInstanceOf(UnsupportedOperationException.class)
          .hasMessage("Cannot delete https://bucket/key: http(s) locations are read-only");
    }
  }

  @Test
  void listIsRejectedForHttpLocationWhenEnabled() {
    try (S3FileIO io = new S3FileIO(() -> mock(S3Client.class))) {
      io.initialize(HTTP_URL_READS_ENABLED);

      assertThatThrownBy(() -> io.listPrefix(SIGNED_LOCATION))
          .isInstanceOf(UnsupportedOperationException.class)
          .hasMessage("Cannot list https://bucket/key: http(s) locations are read-only");
    }
  }

  @Test
  void deletePrefixIsRejectedForHttpLocationWhenEnabled() {
    try (S3FileIO io = new S3FileIO(() -> mock(S3Client.class))) {
      io.initialize(HTTP_URL_READS_ENABLED);

      assertThatThrownBy(() -> io.deletePrefix(SIGNED_LOCATION))
          .isInstanceOf(UnsupportedOperationException.class)
          .hasMessage("Cannot delete https://bucket/key: http(s) locations are read-only");
    }
  }

  @Test
  void bulkDeleteIsRejectedForHttpLocationWhenEnabled() {
    try (S3FileIO io = new S3FileIO(() -> mock(S3Client.class))) {
      io.initialize(HTTP_URL_READS_ENABLED);

      assertThatThrownBy(() -> io.deleteFiles(ImmutableList.of(SIGNED_LOCATION)))
          .isInstanceOf(UnsupportedOperationException.class)
          .hasMessage("Cannot delete https://bucket/key: http(s) locations are read-only");
    }
  }

  @Test
  void recoverIsRejectedForHttpLocationWhenEnabled() {
    try (S3FileIO io = new S3FileIO(() -> mock(S3Client.class))) {
      io.initialize(HTTP_URL_READS_ENABLED);

      assertThatThrownBy(() -> io.recoverFile(SIGNED_LOCATION))
          .isInstanceOf(UnsupportedOperationException.class)
          .hasMessage("Cannot recover https://bucket/key: http(s) locations are read-only");
    }
  }

  @Test
  void s3LocationIsS3PathWhenEnabled() {
    try (S3FileIO io = new S3FileIO(() -> mock(S3Client.class))) {
      io.initialize(HTTP_URL_READS_ENABLED);

      assertThat(io.newInputFile("s3://bucket/key")).isInstanceOf(S3InputFile.class);
    }
  }

  @Test
  void closeReleasesHttpConnections() {
    S3FileIO io = new S3FileIO(() -> mock(S3Client.class));
    io.initialize(HTTP_URL_READS_ENABLED);
    InputFile inputFile = io.newInputFile(url, DATA.length);
    io.close();

    // the message comes from the HTTP client's connection pool
    assertThatThrownBy(() -> read(inputFile))
        .isInstanceOf(IllegalStateException.class)
        .hasMessage("Connection pool shut down");
  }

  private static byte[] read(InputFile inputFile) throws IOException {
    byte[] bytes = new byte[DATA.length];
    try (SeekableInputStream stream = inputFile.newStream()) {
      IOUtil.readFully(stream, bytes, 0, bytes.length);
    }

    return bytes;
  }

  private static void handle(HttpExchange exchange) throws IOException {
    String range = exchange.getRequestHeaders().getFirst("Range");
    if (range == null || !range.startsWith("bytes=") || range.startsWith("bytes=-")) {
      exchange.sendResponseHeaders(400, -1);
      exchange.close();
      return;
    }

    String spec = range.substring("bytes=".length());
    int start = Integer.parseInt(spec.substring(0, spec.indexOf('-')));
    if (start >= DATA.length) {
      exchange.getResponseHeaders().set("Content-Range", "bytes */" + DATA.length);
      exchange.sendResponseHeaders(416, -1);
      exchange.close();
      return;
    }

    int end = Math.min(Integer.parseInt(spec.substring(spec.indexOf('-') + 1)), DATA.length - 1);
    int length = end - start + 1;
    exchange
        .getResponseHeaders()
        .set(
            "Content-Range", String.format(Locale.ROOT, "bytes %d-%d/%d", start, end, DATA.length));
    exchange.sendResponseHeaders(206, length);
    try (OutputStream out = exchange.getResponseBody()) {
      out.write(DATA, start, length);
    }
  }
}
