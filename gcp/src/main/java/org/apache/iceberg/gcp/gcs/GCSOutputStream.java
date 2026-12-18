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
package org.apache.iceberg.gcp.gcs;

import com.google.cloud.WriteChannel;
import com.google.cloud.storage.Blob;
import com.google.cloud.storage.BlobId;
import com.google.cloud.storage.BlobInfo;
import com.google.cloud.storage.Storage;
import com.google.cloud.storage.Storage.BlobGetOption;
import com.google.cloud.storage.Storage.BlobWriteOption;
import com.google.cloud.storage.StorageException;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.channels.Channels;
import java.nio.file.FileAlreadyExistsException;
import java.util.Arrays;
import java.util.List;
import org.apache.iceberg.exceptions.AlreadyExistsException;
import org.apache.iceberg.gcp.GCPProperties;
import org.apache.iceberg.io.FileIOMetricsContext;
import org.apache.iceberg.io.PositionOutputStream;
import org.apache.iceberg.metrics.Counter;
import org.apache.iceberg.metrics.MetricsContext;
import org.apache.iceberg.metrics.MetricsContext.Unit;
import org.apache.iceberg.relocated.com.google.common.base.Joiner;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The GCSOutputStream leverages native streaming channels from the GCS API for streaming uploads.
 * See <a href="https://cloud.google.com/storage/docs/streaming">Streaming Transfers</a>
 */
class GCSOutputStream extends PositionOutputStream {
  private static final Logger LOG = LoggerFactory.getLogger(GCSOutputStream.class);

  private final StackTraceElement[] createStack;
  private final Storage storage;
  private final BlobId blobId;
  private final GCPProperties gcpProperties;
  private final boolean createOnly;

  private OutputStream stream;

  private final Counter writeBytes;
  private final Counter writeOperations;

  private long pos = 0;
  private boolean closed = false;

  GCSOutputStream(
      Storage storage,
      BlobId blobId,
      GCPProperties gcpProperties,
      MetricsContext metrics,
      boolean overwrite)
      throws IOException {
    this.storage = storage;
    this.blobId = blobId;
    this.gcpProperties = gcpProperties;
    this.createOnly = gcpProperties.writeGenerationMatchEnabled() && !overwrite;

    createStack = Thread.currentThread().getStackTrace();

    this.writeBytes = metrics.counter(FileIOMetricsContext.WRITE_BYTES, Unit.BYTES);
    this.writeOperations = metrics.counter(FileIOMetricsContext.WRITE_OPERATIONS);

    openStream(overwrite);
  }

  @Override
  public long getPos() {
    return pos;
  }

  @Override
  public void flush() throws IOException {
    try {
      stream.flush();
    } catch (IOException | StorageException e) {
      checkCreateConflict(e);
      throw e;
    }
  }

  @Override
  public void write(int b) throws IOException {
    try {
      stream.write(b);
    } catch (IOException | StorageException e) {
      checkCreateConflict(e);
      throw e;
    }

    pos += 1;
    writeBytes.increment();
    writeOperations.increment();
  }

  @Override
  public void write(byte[] b, int off, int len) throws IOException {
    try {
      stream.write(b, off, len);
    } catch (IOException | StorageException e) {
      checkCreateConflict(e);
      throw e;
    }

    pos += len;
    writeBytes.increment(len);
    writeOperations.increment();
  }

  private void openStream(boolean overwrite) {
    List<BlobWriteOption> writeOptions = Lists.newArrayList();

    gcpProperties
        .encryptionKey()
        .ifPresent(key -> writeOptions.add(BlobWriteOption.encryptionKey(key)));
    gcpProperties
        .kmsKeyName()
        .ifPresent(kmsKeyName -> writeOptions.add(BlobWriteOption.kmsKeyName(kmsKeyName)));
    gcpProperties
        .userProject()
        .ifPresent(userProject -> writeOptions.add(BlobWriteOption.userProject(userProject)));

    if (gcpProperties.writeGenerationMatchEnabled()) {
      if (overwrite) {
        List<BlobGetOption> getOptions =
            Lists.newArrayList(BlobGetOption.fields(Storage.BlobField.GENERATION));
        gcpProperties
            .userProject()
            .ifPresent(project -> getOptions.add(BlobGetOption.userProject(project)));
        Blob existing = storage.get(blobId, getOptions.toArray(new BlobGetOption[0]));
        // Keep the condition fixed across retries to avoid replacing a concurrent write.
        writeOptions.add(
            BlobWriteOption.generationMatch(existing == null ? 0L : existing.getGeneration()));
      } else {
        writeOptions.add(BlobWriteOption.doesNotExist());
      }
    }

    try {
      WriteChannel channel =
          storage.writer(
              BlobInfo.newBuilder(blobId).build(), writeOptions.toArray(new BlobWriteOption[0]));

      gcpProperties.channelWriteChunkSize().ifPresent(channel::setChunkSize);

      stream = Channels.newOutputStream(channel);
    } catch (StorageException e) {
      checkCreateConflict(e);
      throw e;
    }
  }

  @Override
  public void close() throws IOException {
    if (closed) {
      return;
    }

    super.close();
    closed = true;
    try {
      stream.close();
    } catch (IOException | StorageException e) {
      checkCreateConflict(e);
      throw e;
    }
  }

  private void checkCreateConflict(Exception failure) {
    if (createOnly) {
      Throwable cause = failure;
      while (cause != null) {
        if ((cause instanceof StorageException storageException
                && storageException.getCode() == 412)
            || cause instanceof FileAlreadyExistsException) {
          throw new AlreadyExistsException(
              failure, "Location already exists: %s", blobId.toGsUtilUri());
        }

        cause = cause.getCause();
      }
    }
  }

  @SuppressWarnings({"checkstyle:NoFinalizer", "Finalize", "deprecation"})
  @Override
  protected void finalize() throws Throwable {
    super.finalize();
    if (!closed) {
      close(); // releasing resources is more important than printing the warning
      String trace = Joiner.on("\n\t").join(Arrays.copyOfRange(createStack, 1, createStack.length));
      LOG.warn("Unclosed output stream created by:\n\t{}", trace);
    }
  }
}
