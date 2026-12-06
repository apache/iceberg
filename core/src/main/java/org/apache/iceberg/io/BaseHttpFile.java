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

import java.io.IOException;
import java.net.SocketException;
import java.net.SocketTimeoutException;
import java.util.Locale;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import javax.net.ssl.SSLException;
import org.apache.hc.client5.http.classic.methods.HttpGet;
import org.apache.hc.client5.http.config.ConnectionConfig;
import org.apache.hc.client5.http.impl.classic.CloseableHttpClient;
import org.apache.hc.client5.http.impl.classic.CloseableHttpResponse;
import org.apache.hc.client5.http.impl.classic.HttpClients;
import org.apache.hc.client5.http.impl.io.PoolingHttpClientConnectionManagerBuilder;
import org.apache.hc.core5.http.ConnectionClosedException;
import org.apache.hc.core5.http.HttpException;
import org.apache.hc.core5.http.HttpHeaders;
import org.apache.hc.core5.http.HttpStatus;
import org.apache.hc.core5.http.NoHttpResponseException;
import org.apache.hc.core5.http.io.HttpClientResponseHandler;
import org.apache.hc.core5.io.CloseMode;
import org.apache.iceberg.exceptions.ForbiddenException;
import org.apache.iceberg.exceptions.NotFoundException;
import org.apache.iceberg.metrics.MetricsContext;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.util.Tasks;

abstract class BaseHttpFile {
  static final int MAX_RETRIES = 3;
  private static final int MIN_RETRY_WAIT_MS = 100;
  private static final int MAX_RETRY_WAIT_MS = 5_000;
  private static final int MAX_RETRY_DURATION_MS = 30_000;
  private static final double RETRY_SCALE_FACTOR = 2.0;
  private static final int MAX_CONNECTIONS = 100;
  private static final int MAX_CONNECTIONS_PER_ROUTE = 100;
  private static final int CONNECT_TIMEOUT_MS = 10_000;
  private static final int SOCKET_TIMEOUT_MS = 30_000;
  private static final Set<Integer> RETRYABLE_STATUS_CODES =
      Set.of(
          HttpStatus.SC_REQUEST_TIMEOUT,
          HttpStatus.SC_TOO_MANY_REQUESTS,
          HttpStatus.SC_INTERNAL_SERVER_ERROR,
          HttpStatus.SC_BAD_GATEWAY,
          HttpStatus.SC_SERVICE_UNAVAILABLE,
          HttpStatus.SC_GATEWAY_TIMEOUT);

  private final CloseableHttpClient client;
  private final String location;
  private final String url;
  private final MetricsContext metrics;

  BaseHttpFile(CloseableHttpClient client, String location, String url, MetricsContext metrics) {
    Preconditions.checkNotNull(client, "Invalid http client: null");
    Preconditions.checkNotNull(location, "Invalid location: null");
    Preconditions.checkNotNull(url, "Invalid url: null");
    Preconditions.checkNotNull(metrics, "Invalid metrics context: null");
    this.client = client;
    this.location = location;
    this.url = url;
    this.metrics = metrics;
  }

  public String location() {
    return location;
  }

  protected String url() {
    return url;
  }

  protected MetricsContext metrics() {
    return metrics;
  }

  protected CloseableHttpClient client() {
    return client;
  }

  static CloseableHttpClient newHttpClient() {
    return HttpClients.custom()
        .useSystemProperties()
        // Pre-signed URLs resolve directly to object bytes (200/206); never follow redirects.
        .disableRedirectHandling()
        .disableAutomaticRetries()
        // Decoding a compressed response would no longer match the requested byte range.
        .disableContentCompression()
        .setConnectionManager(
            PoolingHttpClientConnectionManagerBuilder.create()
                .useSystemProperties()
                .setMaxConnTotal(MAX_CONNECTIONS)
                .setMaxConnPerRoute(MAX_CONNECTIONS_PER_ROUTE)
                .setDefaultConnectionConfig(
                    ConnectionConfig.custom()
                        .setConnectTimeout(CONNECT_TIMEOUT_MS, TimeUnit.MILLISECONDS)
                        .setSocketTimeout(SOCKET_TIMEOUT_MS, TimeUnit.MILLISECONDS)
                        .build())
                .build())
        .build();
  }

  /**
   * Sends a range GET for this file, retrying transient failures, and returns the handler's result.
   *
   * <p>The handler must fully consume a response entity for the connection to be reused; any entity
   * it leaves unread is discarded rather than downloaded.
   */
  <T> T rangeGet(String range, HttpClientResponseHandler<T> handler) throws IOException {
    AtomicReference<T> result = new AtomicReference<>();
    Tasks.range(1)
        .retry(MAX_RETRIES)
        .exponentialBackoff(
            MIN_RETRY_WAIT_MS, MAX_RETRY_WAIT_MS, MAX_RETRY_DURATION_MS, RETRY_SCALE_FACTOR)
        .onlyRetryOn(
            TransientHttpException.class,
            NoHttpResponseException.class,
            ConnectionClosedException.class,
            SocketException.class,
            SocketTimeoutException.class,
            SSLException.class)
        .run(ignored -> result.set(rangeGetOnce(range, handler)), IOException.class);
    return result.get();
  }

  private <T> T rangeGetOnce(String range, HttpClientResponseHandler<T> handler)
      throws IOException {
    HttpGet request = newGet(url);
    request.setHeader(HttpHeaders.RANGE, range);
    CloseableHttpResponse response =
        CloseableHttpResponse.adapt(client.executeOpen(null, request, null));
    try {
      return handler.handleResponse(response);
    } catch (HttpException e) {
      throw new IOException("Invalid HTTP response for " + redact(url), e);
    } finally {
      response.close(CloseMode.IMMEDIATE);
    }
  }

  private static HttpGet newGet(String url) {
    try {
      return new HttpGet(url);
    } catch (IllegalArgumentException e) {
      // the parser's message repeats the full URL, including any signature
      throw new IllegalArgumentException("Invalid URL: " + redact(url));
    }
  }

  /** Throws the exception for an HTTP status the caller does not handle. */
  <T> T throwForStatus(int statusCode) throws IOException {
    if (statusCode == HttpStatus.SC_NOT_FOUND) {
      throw new NotFoundException("Location does not exist: %s", redact(url));
    } else if (statusCode == HttpStatus.SC_FORBIDDEN) {
      throw new ForbiddenException("Access forbidden for %s", redact(url));
    } else if (RETRYABLE_STATUS_CODES.contains(statusCode)) {
      throw new TransientHttpException(
          String.format(Locale.ROOT, "Transient HTTP %d for %s", statusCode, redact(url)));
    } else {
      throw new IOException(
          String.format(Locale.ROOT, "Unexpected HTTP %d for %s", statusCode, redact(url)));
    }
  }

  /**
   * Returns {@code url} reduced to {@code scheme://host[:port]/path}, dropping the query, user
   * info, and fragment so a pre-signed URL can be logged without exposing the signature or
   * credentials those components carry.
   */
  static String redact(String url) {
    if (url == null) {
      return "null";
    }

    int end = url.length();
    int query = url.indexOf('?');
    if (query >= 0) {
      end = query;
    }

    int fragment = url.indexOf('#');
    if (fragment >= 0 && fragment < end) {
      end = fragment;
    }

    String withoutQuery = url.substring(0, end);
    int schemeEnd = withoutQuery.indexOf("://");
    if (schemeEnd < 0) {
      return "<redacted>";
    }

    int authorityStart = schemeEnd + "://".length();
    int pathStart = withoutQuery.indexOf('/', authorityStart);
    int authorityEnd = pathStart < 0 ? withoutQuery.length() : pathStart;
    int userInfoEnd = withoutQuery.lastIndexOf('@', authorityEnd - 1);
    if (userInfoEnd >= authorityStart) {
      return withoutQuery.substring(0, authorityStart) + withoutQuery.substring(userInfoEnd + 1);
    }

    return withoutQuery;
  }

  /** Marks an IOException as retryable: throttling or a transient server error. */
  private static final class TransientHttpException extends IOException {
    TransientHttpException(String message) {
      super(message);
    }
  }
}
