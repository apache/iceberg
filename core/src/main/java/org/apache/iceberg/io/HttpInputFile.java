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
import org.apache.hc.client5.http.impl.classic.CloseableHttpClient;
import org.apache.hc.core5.http.ClassicHttpResponse;
import org.apache.hc.core5.http.Header;
import org.apache.hc.core5.http.HttpHeaders;
import org.apache.hc.core5.http.HttpStatus;
import org.apache.hc.core5.http.io.entity.EntityUtils;
import org.apache.iceberg.exceptions.RuntimeIOException;
import org.apache.iceberg.metrics.MetricsContext;
import org.apache.iceberg.relocated.com.google.common.annotations.VisibleForTesting;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;

/**
 * An {@link InputFile} backed by an HTTP URL, typically a pre-signed object-store URL that encodes
 * auth in its query parameters.
 *
 * <p>A known content length is returned directly; otherwise it is fetched lazily via a {@code GET
 * Range: bytes=0-0} request, which (unlike HEAD) works with pre-signed GET URLs.
 */
class HttpInputFile extends BaseHttpFile implements InputFile {
  static final int CHUNK_SIZE_BYTES = 8 * 1024 * 1024;
  static final long UNKNOWN_LENGTH = -1L;
  private static final String FIRST_BYTE = "bytes=0-0";

  private final int chunkSize;

  private long length;

  static HttpInputFile fromLocation(
      String location, CloseableHttpClient client, MetricsContext metrics) {
    return fromLocation(location, UNKNOWN_LENGTH, client, metrics);
  }

  static HttpInputFile fromLocation(
      String location, long length, CloseableHttpClient client, MetricsContext metrics) {
    return new HttpInputFile(client, location, location, length, CHUNK_SIZE_BYTES, metrics);
  }

  HttpInputFile(
      CloseableHttpClient client,
      String location,
      String url,
      int chunkSize,
      MetricsContext metrics) {
    this(client, location, url, UNKNOWN_LENGTH, chunkSize, metrics);
  }

  HttpInputFile(
      CloseableHttpClient client,
      String location,
      String url,
      long length,
      int chunkSize,
      MetricsContext metrics) {
    super(client, location, url, metrics);
    Preconditions.checkArgument(chunkSize > 0, "Invalid chunk size: %s (must be > 0)", chunkSize);
    this.chunkSize = chunkSize;
    this.length = length;
  }

  @Override
  public long getLength() {
    if (length == UNKNOWN_LENGTH) {
      long fetchedLength = fetchContentLength();
      if (fetchedLength == UNKNOWN_LENGTH) {
        throw new RuntimeIOException(
            "Cannot determine content length for %s", BaseHttpFile.redact(location()));
      }

      this.length = fetchedLength;
    }

    return length;
  }

  @Override
  public SeekableInputStream newStream() {
    return new HttpInputStream(this, chunkSize);
  }

  @Override
  public boolean exists() {
    try {
      return rangeGet(
          FIRST_BYTE,
          response ->
              switch (response.getCode()) {
                  // 416 means the object exists but is empty
                case HttpStatus.SC_PARTIAL_CONTENT, HttpStatus.SC_REQUESTED_RANGE_NOT_SATISFIABLE ->
                    consumed(response, true);
                case HttpStatus.SC_OK -> true;
                case HttpStatus.SC_NOT_FOUND -> false;
                default -> throwForStatus(response.getCode());
              });
    } catch (IOException e) {
      throw new RuntimeIOException(
          e, "Failed to check existence of %s", BaseHttpFile.redact(location()));
    }
  }

  /**
   * Fetches the content length via {@code GET Range: bytes=0-0}, reading the total from the {@code
   * Content-Range} header. Works with pre-signed GET URLs, unlike a {@code HEAD} request.
   */
  private long fetchContentLength() {
    try {
      return rangeGet(
          FIRST_BYTE,
          response ->
              switch (response.getCode()) {
                case HttpStatus.SC_PARTIAL_CONTENT, HttpStatus.SC_REQUESTED_RANGE_NOT_SATISFIABLE ->
                    consumed(response, parseTotalFromContentRange(response));
                case HttpStatus.SC_OK -> parseLengthFrom200(response);
                default -> throwForStatus(response.getCode());
              });
    } catch (IOException e) {
      throw new RuntimeIOException(
          e, "Failed to fetch content length for %s", BaseHttpFile.redact(location()));
    }
  }

  /** Reads the rest of a small response body so its connection can be reused. */
  private static <T> T consumed(ClassicHttpResponse response, T value) throws IOException {
    EntityUtils.consume(response.getEntity());
    return value;
  }

  private static long parseTotalFromContentRange(ClassicHttpResponse response) {
    Header contentRange = response.getFirstHeader(HttpHeaders.CONTENT_RANGE);
    if (contentRange != null) {
      long total = parseTotalFromContentRange(contentRange.getValue());
      if (total >= 0) {
        return total;
      }
    }

    return UNKNOWN_LENGTH;
  }

  private static long parseLengthFrom200(ClassicHttpResponse response) {
    long contentLength =
        response.getEntity() != null ? response.getEntity().getContentLength() : UNKNOWN_LENGTH;
    if (contentLength >= 0) {
      return contentLength;
    }

    Header header = response.getFirstHeader(HttpHeaders.CONTENT_LENGTH);
    if (header != null) {
      try {
        return Long.parseLong(header.getValue());
      } catch (NumberFormatException e) {
        // fall through to UNKNOWN_LENGTH
      }
    }

    return UNKNOWN_LENGTH;
  }

  @VisibleForTesting
  static long parseTotalFromContentRange(String contentRange) {
    int slash = contentRange.lastIndexOf('/');
    if (slash < 0) {
      return UNKNOWN_LENGTH;
    }

    String totalStr = contentRange.substring(slash + 1).trim();
    if ("*".equals(totalStr)) {
      return UNKNOWN_LENGTH;
    }

    try {
      return Long.parseLong(totalStr);
    } catch (NumberFormatException e) {
      return UNKNOWN_LENGTH;
    }
  }
}
