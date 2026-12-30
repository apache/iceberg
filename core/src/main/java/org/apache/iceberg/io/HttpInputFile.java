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
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.apache.hc.client5.http.impl.classic.CloseableHttpClient;
import org.apache.hc.core5.http.ClassicHttpResponse;
import org.apache.hc.core5.http.Header;
import org.apache.hc.core5.http.HttpHeaders;
import org.apache.hc.core5.http.HttpStatus;
import org.apache.iceberg.exceptions.NotFoundException;
import org.apache.iceberg.exceptions.RuntimeIOException;
import org.apache.iceberg.metrics.MetricsContext;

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
  private static final Pattern CONTENT_RANGE_TOTAL = Pattern.compile("/\\s*(\\d{1,18})\\s*$");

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
      long length,
      int chunkSize,
      MetricsContext metrics) {
    super(client, location, url, metrics);
    this.chunkSize = chunkSize;
    this.length = length > 0 ? length : UNKNOWN_LENGTH;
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
      fetchContentLength();
      return true;
    } catch (NotFoundException e) {
      return false;
    }
  }

  private long fetchContentLength() {
    try {
      return rangeGet(
          FIRST_BYTE,
          response ->
              switch (response.getCode()) {
                  // 416 means the object exists but is empty
                case HttpStatus.SC_PARTIAL_CONTENT, HttpStatus.SC_REQUESTED_RANGE_NOT_SATISFIABLE ->
                    parseTotalFromContentRange(response);
                case HttpStatus.SC_OK -> response.getEntity().getContentLength();
                default -> throwForStatus(response);
              });
    } catch (IOException e) {
      throw new RuntimeIOException(
          e, "Failed to fetch content length for %s", BaseHttpFile.redact(location()));
    }
  }

  static long parseTotalFromContentRange(ClassicHttpResponse response) {
    Header contentRange = response.getFirstHeader(HttpHeaders.CONTENT_RANGE);
    if (contentRange != null) {
      Matcher total = CONTENT_RANGE_TOTAL.matcher(contentRange.getValue());
      if (total.find()) {
        return Long.parseLong(total.group(1));
      }
    }

    return UNKNOWN_LENGTH;
  }
}
