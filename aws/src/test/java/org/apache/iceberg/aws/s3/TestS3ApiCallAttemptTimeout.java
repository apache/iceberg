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

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import org.apache.iceberg.aws.AwsClientProperties;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import software.amazon.awssdk.core.exception.ApiCallAttemptTimeoutException;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;

/**
 * Verifies that {@link S3FileIOProperties#S3_API_CALL_ATTEMPT_TIMEOUT_MS} aborts an attempt whose
 * connection stops accepting request body bytes, and that the SDK retries on a new connection.
 *
 * <p>The server accepts connections, answers {@code Expect: 100-continue} if asked, and then never
 * reads again. Once the socket buffers fill, the client thread blocks in a socket write. Socket
 * timeouts on the HTTP client do not apply to writes, so without an attempt timeout this request
 * would block until the operating system gives up on the connection.
 */
public class TestS3ApiCallAttemptTimeout {

  // Much larger than any socket send and receive buffer, so the client must block in a write.
  private static final int BODY_SIZE = 64 * 1024 * 1024;

  private ServerSocket server;
  private final List<Socket> accepted = new CopyOnWriteArrayList<>();
  private Thread acceptor;

  @BeforeEach
  public void startStalledServer() throws IOException {
    server = new ServerSocket();
    server.setReceiveBufferSize(4 * 1024);
    server.bind(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0));
    acceptor =
        new Thread(
            () -> {
              while (!server.isClosed()) {
                try {
                  Socket socket = server.accept();
                  accepted.add(socket);
                  readHeadersAndStall(socket);
                } catch (IOException e) {
                  // server closed
                }
              }
            },
            "stalled-s3-server");
    acceptor.setDaemon(true);
    acceptor.start();
  }

  @AfterEach
  public void stopStalledServer() throws IOException, InterruptedException {
    server.close();
    for (Socket socket : accepted) {
      socket.close();
    }

    acceptor.join(10_000);
  }

  @Test
  @Timeout(60)
  public void testAttemptTimeoutAbortsStalledWriteAndRetries() {
    Map<String, String> properties =
        ImmutableMap.<String, String>builder()
            .put(S3FileIOProperties.ENDPOINT, "http://127.0.0.1:" + server.getLocalPort())
            .put(S3FileIOProperties.PATH_STYLE_ACCESS, "true")
            .put(S3FileIOProperties.ACCESS_KEY_ID, "access-key")
            .put(S3FileIOProperties.SECRET_ACCESS_KEY, "secret-key")
            .put(AwsClientProperties.CLIENT_REGION, "us-east-1")
            .put(S3FileIOProperties.S3_API_CALL_ATTEMPT_TIMEOUT_MS, "2000")
            .put(S3FileIOProperties.S3_RETRY_NUM_RETRIES, "1")
            .put(S3FileIOProperties.S3_RETRY_MIN_WAIT_MS, "10")
            .put(S3FileIOProperties.S3_RETRY_MAX_WAIT_MS, "10")
            .buildOrThrow();

    DefaultS3FileIOAwsClientFactory factory = new DefaultS3FileIOAwsClientFactory();
    factory.initialize(properties);

    try (S3Client s3 = factory.s3()) {
      PutObjectRequest request = PutObjectRequest.builder().bucket("bucket").key("key").build();
      long start = System.nanoTime();

      assertThatThrownBy(() -> s3.putObject(request, RequestBody.fromBytes(new byte[BODY_SIZE])))
          .isInstanceOf(ApiCallAttemptTimeoutException.class)
          .hasMessageContaining("did not complete before the specified timeout");

      long elapsedMs = (System.nanoTime() - start) / 1_000_000;
      assertThat(elapsedMs)
          .as("two attempts bounded by the attempt timeout")
          .isGreaterThanOrEqualTo(4_000)
          .isLessThan(30_000);
    }

    assertThat(accepted).as("the retry should use a new connection").hasSize(2);
  }

  private static void readHeadersAndStall(Socket socket) throws IOException {
    InputStream in = socket.getInputStream();
    StringBuilder headers = new StringBuilder();
    while (!headers.toString().endsWith("\r\n\r\n")) {
      int next = in.read();
      if (next < 0) {
        return;
      }

      headers.append((char) next);
    }

    if (headers.toString().toLowerCase(Locale.ROOT).contains("expect: 100-continue")) {
      OutputStream out = socket.getOutputStream();
      out.write("HTTP/1.1 100 Continue\r\n\r\n".getBytes(StandardCharsets.US_ASCII));
      out.flush();
    }

    // never read the body
  }
}
