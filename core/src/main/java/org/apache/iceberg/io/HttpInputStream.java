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

import java.io.EOFException;
import java.io.IOException;
import java.util.Arrays;
import java.util.Locale;
import org.apache.hc.core5.http.ClassicHttpResponse;
import org.apache.hc.core5.http.HttpStatus;
import org.apache.hc.core5.http.io.HttpClientResponseHandler;
import org.apache.iceberg.metrics.Counter;
import org.apache.iceberg.metrics.MetricsContext.Unit;
import org.apache.iceberg.relocated.com.google.common.base.Joiner;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * A {@link SeekableInputStream} that reads an HTTP URL via range GETs, for pre-signed object-store
 * URLs that need no object-store credentials on the reader.
 */
class HttpInputStream extends SeekableInputStream implements RangeReadable {
  private static final Logger LOG = LoggerFactory.getLogger(HttpInputStream.class);

  private final StackTraceElement[] createStack;
  private final BaseHttpFile file;
  private final int chunkSize;

  private final Counter readBytes;
  private final Counter readOperations;

  /** Cached chunk buffer. {@code bufferFileStart} is the file offset of {@code buffer[0]}. */
  private byte[] buffer = new byte[0];

  private long bufferFileStart = 0L;
  private int bufferLimit = 0;

  private long fileLength = HttpInputFile.UNKNOWN_LENGTH;
  private long next = 0;
  private boolean closed = false;

  HttpInputStream(BaseHttpFile file, int chunkSize) {
    this.file = file;
    this.chunkSize = chunkSize;
    this.readBytes = file.metrics().counter(FileIOMetricsContext.READ_BYTES, Unit.BYTES);
    this.readOperations = file.metrics().counter(FileIOMetricsContext.READ_OPERATIONS);
    this.createStack = Thread.currentThread().getStackTrace();
  }

  @Override
  public long getPos() {
    return next;
  }

  @Override
  public void seek(long newPos) {
    Preconditions.checkState(!closed, "Cannot seek: already closed");
    Preconditions.checkArgument(newPos >= 0, "position is negative: %s", newPos);
    next = newPos;
  }

  @Override
  public int read() throws IOException {
    Preconditions.checkState(!closed, "Cannot read: already closed");
    if (!ensureBuffered()) {
      return -1; // EOF
    }

    int bufPos = (int) (next - bufferFileStart);
    next += 1;
    readBytes.increment();
    readOperations.increment();
    return buffer[bufPos] & 0xFF;
  }

  @Override
  public int read(byte[] b, int off, int len) throws IOException {
    Preconditions.checkState(!closed, "Cannot read: already closed");
    Preconditions.checkPositionIndexes(off, off + len, b.length);
    if (len == 0) {
      return 0;
    }

    if (!ensureBuffered()) {
      return -1; // EOF
    }

    int bufPos = (int) (next - bufferFileStart);
    int available = bufferLimit - bufPos;
    int toCopy = Math.min(len, available);
    System.arraycopy(buffer, bufPos, b, off, toCopy);
    next += toCopy;
    readBytes.increment(toCopy);
    readOperations.increment();
    return toCopy;
  }

  @Override
  public void readFully(long position, byte[] out, int offset, int length) throws IOException {
    Preconditions.checkState(!closed, "Cannot read: already closed");
    Preconditions.checkPositionIndexes(offset, offset + length, out.length);
    Preconditions.checkArgument(position >= 0, "Invalid position: %s (must be >= 0)", position);
    if (length == 0) {
      return;
    }

    String range = String.format(Locale.ROOT, "bytes=%s-%s", position, position + length - 1);
    int bytesRead = fetchRange(range, response -> readInto(response, out, offset, length));
    if (bytesRead < length) {
      throw new EOFException(
          "Reached end of "
              + BaseHttpFile.redact(file.location())
              + " with "
              + (length - bytesRead)
              + " bytes left to read");
    }

    readBytes.increment(length);
    readOperations.increment();
  }

  @Override
  public int readTail(byte[] out, int offset, int length) throws IOException {
    Preconditions.checkState(!closed, "Cannot read: already closed");
    Preconditions.checkPositionIndexes(offset, offset + length, out.length);
    if (length == 0) {
      return 0;
    }

    String range = String.format(Locale.ROOT, "bytes=-%s", length);
    int bytesRead = fetchRange(range, response -> readInto(response, out, offset, length));
    if (bytesRead > 0) {
      readBytes.increment(bytesRead);
      readOperations.increment();
    }

    return bytesRead;
  }

  @Override
  public void close() throws IOException {
    try {
      super.close();
    } finally {
      closed = true;
      buffer = null;
    }
  }

  private boolean ensureBuffered() throws IOException {
    if (next >= bufferFileStart && next < bufferFileStart + bufferLimit) {
      return true;
    } else if (fileLength != HttpInputFile.UNKNOWN_LENGTH && next >= fileLength) {
      return false;
    }

    // a failed fetch can leave the buffer partly overwritten
    this.bufferLimit = 0;
    String range = String.format(Locale.ROOT, "bytes=%s-%s", next, next + chunkSize - 1);
    this.bufferLimit = fetchRange(range, this::readChunk);
    this.bufferFileStart = next;
    return bufferLimit > 0;
  }

  private int readChunk(ClassicHttpResponse response) throws IOException {
    this.fileLength = HttpInputFile.parseTotalFromContentRange(response);
    long contentLength = response.getEntity().getContentLength();
    int length = contentLength < 0 ? chunkSize : (int) Math.min(contentLength, chunkSize);
    if (buffer.length < length) {
      this.buffer = new byte[length];
    }

    return readInto(response, buffer, 0, length);
  }

  private static int readInto(ClassicHttpResponse response, byte[] out, int offset, int length)
      throws IOException {
    return IOUtil.readRemaining(response.getEntity().getContent(), out, offset, length);
  }

  private int fetchRange(String range, HttpClientResponseHandler<Integer> readBody)
      throws IOException {
    return file.rangeGet(
        range,
        response ->
            switch (response.getCode()) {
              case HttpStatus.SC_PARTIAL_CONTENT -> readBody.handleResponse(response);
              case HttpStatus.SC_OK ->
                  throw new IOException(
                      String.format(
                          Locale.ROOT,
                          "Server ignored range %s for %s",
                          range,
                          BaseHttpFile.redact(file.url())));
                // the range starts at or past the end of the file
              case HttpStatus.SC_REQUESTED_RANGE_NOT_SATISFIABLE -> 0;
              default -> file.throwForStatus(response);
            });
  }

  @SuppressWarnings({"checkstyle:NoFinalizer", "Finalize", "deprecation"})
  @Override
  protected void finalize() throws Throwable {
    super.finalize();
    if (!closed) {
      close();
      String trace = Joiner.on("\n\t").join(Arrays.copyOfRange(createStack, 1, createStack.length));
      LOG.warn("Unclosed input stream created by:\n\t{}", trace);
    }
  }
}
