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
import static org.assertj.core.api.Assertions.assertThatIllegalStateException;
import static org.assertj.core.api.Assertions.assertThatNoException;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.Locale;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import org.apache.iceberg.TestHelpers.RoundTripSerializer;
import org.apache.iceberg.inmemory.InMemoryInputFile;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

class TestBaseHttpFileIO {
  private static final byte[] DATA = "pre-signed object".getBytes(StandardCharsets.UTF_8);
  private static final Set<Integer> CLIENT_PORTS = ConcurrentHashMap.newKeySet();

  private static HttpServer server;
  private static String url;

  @BeforeAll
  static void startServer() throws IOException {
    server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
    server.createContext("/object", TestBaseHttpFileIO::handle);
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
  @ValueSource(strings = {"https://host/key?sig=x", "HTTPS://host/key"})
  void httpsLocationIsPresigned(String location) {
    try (LocalFileIO io = new LocalFileIO()) {
      assertThat(io.isPresigned(location)).isTrue();
    }
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "http://host/key",
        "s3://bucket/key",
        "gs://bucket/key",
        "/tmp/file",
        "file:/tmp/f"
      })
  void nonHttpsLocationIsNotPresigned(String location) {
    try (LocalFileIO io = new LocalFileIO()) {
      assertThat(io.isPresigned(location)).isFalse();
    }
  }

  @Test
  void nullLocationIsRejected() {
    try (LocalFileIO io = new LocalFileIO()) {
      assertThatThrownBy(() -> io.isPresigned(null))
          .isInstanceOf(IllegalArgumentException.class)
          .hasMessage("Invalid location: null");
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"s3://bucket/key", "http://host/key"})
  void nonPresignedLocationIsDelegated(String location) {
    try (LocalFileIO io = new LocalFileIO()) {
      assertThat(io.newInputFile(location)).isInstanceOf(InMemoryInputFile.class);
      InputFile withLength = io.newInputFile(location, DATA.length);
      assertThat(withLength).isInstanceOf(InMemoryInputFile.class);
      assertThat(withLength.getLength()).isEqualTo(DATA.length);
    }
  }

  @Test
  void presignedLocationUsesKnownLength() {
    try (LoopbackFileIO io = new LoopbackFileIO()) {
      assertThat(io.newInputFile(url, DATA.length - 1).getLength()).isEqualTo(DATA.length - 1);
    }

    assertThat(CLIENT_PORTS).isEmpty();
  }

  @ParameterizedTest
  @MethodSource("org.apache.iceberg.TestHelpers#serializers")
  void closedFileIOCanReadAfterSerialization(RoundTripSerializer<FileIO> roundTripSerializer)
      throws IOException, ClassNotFoundException {
    LoopbackFileIO io = new LoopbackFileIO();
    io.close();

    FileIO copy = roundTripSerializer.apply(io);
    try {
      assertThat(read(copy.newInputFile(url, DATA.length))).isEqualTo(DATA);
    } finally {
      copy.close();
    }
  }

  @Test
  void readsShareOneConnection() throws IOException {
    try (LoopbackFileIO io = new LoopbackFileIO()) {
      InputFile inputFile = io.newInputFile(url);

      assertThat(inputFile.getLength()).isEqualTo(DATA.length);
      assertThat(read(inputFile)).isEqualTo(DATA);
      assertThat(read(io.newInputFile(url, DATA.length))).isEqualTo(DATA);
    }

    assertThat(CLIENT_PORTS).hasSize(1);
  }

  @Test
  void newInputFileAfterCloseFails() {
    LoopbackFileIO io = new LoopbackFileIO();
    io.close();

    assertThatThrownBy(() -> io.newInputFile(url))
        .isInstanceOf(IllegalStateException.class)
        .hasMessage("Cannot read over HTTP: FileIO is closed");
  }

  @Test
  void readAfterCloseFails() {
    LoopbackFileIO io = new LoopbackFileIO();
    InputFile inputFile = io.newInputFile(url, DATA.length);
    io.close();

    assertThatIllegalStateException().isThrownBy(() -> read(inputFile));
  }

  @Test
  void presignedLocationIsRejected() {
    try (LocalFileIO io = new LocalFileIO()) {
      assertThatThrownBy(() -> io.checkNotPresigned("write", "https://host/key?sig=secret"))
          .isInstanceOf(UnsupportedOperationException.class)
          .hasMessage("Cannot write https://host/key: pre-signed URLs are read-only");
    }
  }

  @Test
  void nonPresignedLocationIsNotRejected() {
    try (LocalFileIO io = new LocalFileIO()) {
      assertThatNoException().isThrownBy(() -> io.checkNotPresigned("write", "s3://bucket/key"));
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

  private static class LocalFileIO extends BaseHttpFileIO {
    @Override
    protected InputFile newInputFileForLocation(String path) {
      return new InMemoryInputFile(path, new byte[0]);
    }

    @Override
    protected InputFile newInputFileForLocation(String path, long length) {
      return new InMemoryInputFile(path, new byte[(int) length]);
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

  /** Treats the local test server's plain HTTP URL as pre-signed. */
  private static class LoopbackFileIO extends LocalFileIO {
    @Override
    protected boolean isPresigned(String location) {
      return location.startsWith(url) || super.isPresigned(location);
    }
  }
}
