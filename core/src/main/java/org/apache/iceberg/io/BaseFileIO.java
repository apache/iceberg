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

import java.util.Locale;
import java.util.Map;
import java.util.Set;
import org.apache.hc.client5.http.impl.classic.CloseableHttpClient;
import org.apache.hc.core5.io.CloseMode;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.metrics.MetricsContext;
import org.apache.iceberg.relocated.com.google.common.annotations.VisibleForTesting;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.util.PropertyUtil;

/**
 * Base {@link FileIO} that can read {@code http(s)} locations directly, such as pre-signed URLs
 * vended by a catalog, when {@link CatalogProperties#IO_HTTP_URL_READS_ENABLED} is set.
 *
 * <p>Subclasses that override {@link #initialize(Map)} or {@link #close()} must call the super
 * implementation.
 */
public abstract class BaseFileIO implements FileIO {
  private static final Set<String> HTTP_SCHEMES = Set.of("http", "https");

  private boolean httpUrlReadsEnabled = CatalogProperties.IO_HTTP_URL_READS_ENABLED_DEFAULT;
  private boolean httpClientClosed = false;
  private transient volatile CloseableHttpClient httpClient;

  @Override
  public InputFile newInputFile(String path) {
    if (readsOverHttp(path)) {
      return HttpInputFile.fromLocation(path, httpClient(), metrics());
    }

    return newInputFileForLocation(path);
  }

  @Override
  public InputFile newInputFile(String path, long length) {
    if (readsOverHttp(path)) {
      return HttpInputFile.fromLocation(path, length, httpClient(), metrics());
    }

    return newInputFileForLocation(path, length);
  }

  @Override
  public void initialize(Map<String, String> properties) {
    this.httpUrlReadsEnabled =
        PropertyUtil.propertyAsBoolean(
            properties,
            CatalogProperties.IO_HTTP_URL_READS_ENABLED,
            CatalogProperties.IO_HTTP_URL_READS_ENABLED_DEFAULT);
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
   * Returns an input file for a location that is not read over HTTP.
   *
   * @param path a file location
   * @return an input file for the location
   */
  protected abstract InputFile newInputFileForLocation(String path);

  /**
   * Returns an input file with a known length for a location that is not read over HTTP.
   *
   * @param path a file location
   * @param length the length of the file in bytes
   * @return an input file for the location
   */
  protected abstract InputFile newInputFileForLocation(String path, long length);

  /**
   * Returns the context used to report read metrics for {@code http(s)} locations.
   *
   * @return a metrics context
   */
  protected MetricsContext metrics() {
    return MetricsContext.nullMetrics();
  }

  /**
   * Rejects an operation on a location that is read over HTTP, which is read-only.
   *
   * @param operation the rejected operation, used in the error message
   * @param location a file location
   * @throws UnsupportedOperationException if the location is read over HTTP
   */
  protected void checkNotHttpLocation(String operation, String location) {
    if (readsOverHttp(location)) {
      // drop the query string, which carries the signature of a pre-signed URL
      int query = location.indexOf('?');
      String unsigned = query < 0 ? location : location.substring(0, query);
      throw new UnsupportedOperationException(
          "Cannot " + operation + " " + unsigned + ": http(s) locations are read-only");
    }
  }

  /**
   * Rejects an operation if any of the locations is read over HTTP, which is read-only.
   *
   * @param operation the rejected operation, used in the error message
   * @param locations file locations
   * @throws UnsupportedOperationException if any location is read over HTTP
   */
  protected void checkNotHttpLocations(String operation, Iterable<String> locations) {
    if (httpUrlReadsEnabled) {
      for (String location : locations) {
        checkNotHttpLocation(operation, location);
      }
    }
  }

  private boolean readsOverHttp(String location) {
    return httpUrlReadsEnabled && isHttpLocation(location);
  }

  private CloseableHttpClient httpClient() {
    CloseableHttpClient client = httpClient;
    if (client == null) {
      synchronized (this) {
        client = httpClient;
        if (client == null) {
          Preconditions.checkState(!httpClientClosed, "Cannot read over HTTP: FileIO is closed");
          client = BaseHttpFile.newHttpClient();
          this.httpClient = client;
        }
      }
    }

    return client;
  }

  @VisibleForTesting
  static boolean isHttpLocation(String location) {
    Preconditions.checkArgument(location != null, "Invalid location: null");
    int colonPos = location.indexOf(':');
    return colonPos > 0
        && HTTP_SCHEMES.contains(location.substring(0, colonPos).toLowerCase(Locale.ROOT));
  }
}
