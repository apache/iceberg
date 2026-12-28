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

import java.util.concurrent.TimeUnit;
import org.apache.hc.client5.http.config.ConnectionConfig;
import org.apache.hc.client5.http.impl.classic.CloseableHttpClient;
import org.apache.hc.client5.http.impl.classic.HttpClients;
import org.apache.hc.client5.http.impl.io.PoolingHttpClientConnectionManagerBuilder;
import org.apache.hc.core5.io.CloseMode;
import org.apache.iceberg.metrics.MetricsContext;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;

/**
 * Base {@link FileIO} that reads pre-signed {@code https} URLs, such as those vended by a catalog,
 * directly over HTTP.
 *
 * <p>Subclasses that override {@link #close()} must call the super implementation.
 */
public abstract class BaseHttpFileIO implements FileIO {
  private static final String HTTPS_SCHEME = "https:";
  private static final int MAX_CONNECTIONS = 100;
  private static final int MAX_CONNECTIONS_PER_ROUTE = 100;
  private static final int CONNECT_TIMEOUT_MS = 10_000;
  private static final int SOCKET_TIMEOUT_MS = 30_000;

  private transient boolean httpClientClosed = false;
  private transient volatile CloseableHttpClient httpClient;

  @Override
  public final InputFile newInputFile(String path) {
    if (isPresigned(path)) {
      return HttpInputFile.fromLocation(path, httpClient(), metrics());
    }

    return newInputFileForLocation(path);
  }

  @Override
  public final InputFile newInputFile(String path, long length) {
    if (isPresigned(path)) {
      return HttpInputFile.fromLocation(path, length, httpClient(), metrics());
    }

    return newInputFileForLocation(path, length);
  }

  @Override
  public void close() {
    CloseableHttpClient client;
    synchronized (this) {
      this.httpClientClosed = true;
      client = httpClient;
      this.httpClient = null;
    }

    if (client != null) {
      client.close(CloseMode.GRACEFUL);
    }
  }

  /**
   * Returns an input file for a location that is not a pre-signed URL.
   *
   * @param path a file location
   * @return an input file for the location
   */
  protected abstract InputFile newInputFileForLocation(String path);

  /**
   * Returns an input file with a known length for a location that is not a pre-signed URL.
   *
   * @param path a file location
   * @param length the length of the file in bytes
   * @return an input file for the location
   */
  protected abstract InputFile newInputFileForLocation(String path, long length);

  /**
   * Returns the context used to report read metrics for pre-signed URLs.
   *
   * @return a metrics context
   */
  protected MetricsContext metrics() {
    return MetricsContext.nullMetrics();
  }

  /**
   * Returns whether a location is a pre-signed URL that is read directly over HTTP.
   *
   * <p>Any {@code https} location is treated as pre-signed by default. Implementations can narrow
   * this to the pre-signed URL format of their storage.
   *
   * @param location a file location
   * @return true if the location is a pre-signed URL
   */
  protected boolean isPresigned(String location) {
    Preconditions.checkArgument(location != null, "Invalid location: null");
    return location.regionMatches(true, 0, HTTPS_SCHEME, 0, HTTPS_SCHEME.length());
  }

  /**
   * Rejects an operation on a pre-signed URL, which is read-only.
   *
   * @param operation the rejected operation, used in the error message
   * @param location a file location
   * @throws UnsupportedOperationException if the location is a pre-signed URL
   */
  protected void checkNotPresigned(String operation, String location) {
    if (isPresigned(location)) {
      throw new UnsupportedOperationException(
          "Cannot "
              + operation
              + " "
              + BaseHttpFile.redact(location)
              + ": pre-signed URLs are read-only");
    }
  }

  private CloseableHttpClient httpClient() {
    CloseableHttpClient client = httpClient;
    if (client == null) {
      synchronized (this) {
        client = httpClient;
        if (client == null) {
          Preconditions.checkState(!httpClientClosed, "Cannot read over HTTP: FileIO is closed");
          client = newHttpClient();
          this.httpClient = client;
        }
      }
    }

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
}
