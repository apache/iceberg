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
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.inmemory.InMemoryInputFile;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class TestBaseFileIO {
  private static final byte[] DATA = "pre-signed object".getBytes(StandardCharsets.UTF_8);
  private static final Map<String, String> HTTP_URL_READS_ENABLED =
      Map.of(CatalogProperties.IO_HTTP_URL_READS_ENABLED, "true");
  private static final Set<Integer> CLIENT_PORTS = ConcurrentHashMap.newKeySet();

  private static HttpServer server;
  private static String url;

  @BeforeAll
  static void startServer() throws IOException {
    server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
    server.createContext("/object", TestBaseFileIO::handle);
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

  @BeforeEach
  void resetClientPorts() {
    CLIENT_PORTS.clear();
  }

  @ParameterizedTest
  @ValueSource(strings = {"http://host/key", "https://host/key?sig=x", "HTTPS://host/key"})
  void httpLocations(String location) {
    assertThat(BaseFileIO.isHttpLocation(location)).isTrue();
  }

  @ParameterizedTest
  @ValueSource(strings = {"s3://bucket/key", "gs://bucket/key", "/tmp/file", "file:/tmp/f"})
  void nonHttpLocations(String location) {
    assertThat(BaseFileIO.isHttpLocation(location)).isFalse();
  }

  @Test
  void nullLocationIsRejected() {
    assertThatThrownBy(() -> BaseFileIO.isHttpLocation(null))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Invalid location: null");
  }

  @Test
  void httpLocationIsDelegatedByDefault() {
    try (LocalFileIO io = new LocalFileIO()) {
      io.initialize(Map.of());

      assertThat(io.newInputFile(url)).isInstanceOf(InMemoryInputFile.class);
      assertThat(io.newInputFile(url, DATA.length)).isInstanceOf(InMemoryInputFile.class);
    }
  }

  @Test
  void nonHttpLocationIsDelegatedWhenEnabled() {
    try (LocalFileIO io = new LocalFileIO()) {
      io.initialize(HTTP_URL_READS_ENABLED);

      assertThat(io.newInputFile("s3://bucket/key")).isInstanceOf(InMemoryInputFile.class);
    }
  }

  @Test
  void readsShareOneConnection() throws IOException {
    try (LocalFileIO io = new LocalFileIO()) {
      io.initialize(HTTP_URL_READS_ENABLED);
      InputFile inputFile = io.newInputFile(url);

      assertThat(inputFile.getLength()).isEqualTo(DATA.length);
      assertThat(read(inputFile)).isEqualTo(DATA);
      assertThat(read(io.newInputFile(url, DATA.length))).isEqualTo(DATA);
    }

    assertThat(CLIENT_PORTS).hasSize(1);
  }

  @Test
  void newInputFileAfterCloseFails() {
    LocalFileIO io = new LocalFileIO();
    io.initialize(HTTP_URL_READS_ENABLED);
    io.close();

    assertThatThrownBy(() -> io.newInputFile(url))
        .isInstanceOf(IllegalStateException.class)
        .hasMessage("Cannot read over HTTP: FileIO is closed");
  }

  @Test
  void readAfterCloseFails() {
    LocalFileIO io = new LocalFileIO();
    io.initialize(HTTP_URL_READS_ENABLED);
    InputFile inputFile = io.newInputFile(url, DATA.length);
    io.close();

    // the message comes from the HTTP client's connection pool
    assertThatThrownBy(() -> read(inputFile))
        .isInstanceOf(IllegalStateException.class)
        .hasMessage("Connection pool shut down");
  }

  @Test
  void httpLocationIsRejectedWhenEnabled() {
    try (LocalFileIO io = new LocalFileIO()) {
      io.initialize(HTTP_URL_READS_ENABLED);

      assertThatThrownBy(() -> io.checkNotHttpLocation("write", "https://host/key?sig=secret"))
          .isInstanceOf(UnsupportedOperationException.class)
          .hasMessage("Cannot write https://host/key: http(s) locations are read-only");
    }
  }

  @Test
  void httpLocationIsNotRejectedByDefault() {
    try (LocalFileIO io = new LocalFileIO()) {
      io.initialize(Map.of());

      io.checkNotHttpLocation("write", "https://host/key");
      io.checkNotHttpLocations("delete", Set.of("https://host/key"));
    }
  }

  private static byte[] read(InputFile inputFile) throws IOException {
    byte[] bytes = new byte[DATA.length];
    try (SeekableInputStream stream = inputFile.newStream()) {
      IOUtil.readFully(stream, bytes, 0, bytes.length);
    }

    return bytes;
  }

  private static void handle(HttpExchange exchange) throws IOException {
    CLIENT_PORTS.add(exchange.getRemoteAddress().getPort());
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

  private static class LocalFileIO extends BaseFileIO {
    @Override
    protected InputFile newInputFileForLocation(String path) {
      return new InMemoryInputFile(path, new byte[0]);
    }

    @Override
    protected InputFile newInputFileForLocation(String path, long length) {
      return new InMemoryInputFile(path, new byte[0]);
    }

    @Override
    public OutputFile newOutputFile(String path) {
      throw new UnsupportedOperationException();
    }

    @Override
    public void deleteFile(String path) {
      throw new UnsupportedOperationException();
    }
  }
}
