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
package org.apache.iceberg;

import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.relocated.com.google.common.base.MoreObjects;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.util.ByteBuffers;
import org.apache.iceberg.util.LocationUtil;

/** A {@link ManifestFile} for the root manifest of an adaptive metadata tree. */
class RootManifestFile implements ManifestFile {
  private static final int FORMAT_VERSION = 4;

  static RootManifestFile from(Snapshot snapshot, String tableLocation, FileIO io) {
    if (snapshot.encryptedKeyMetadata() != null) {
      throw new UnsupportedOperationException("Encrypted v4 root manifests are not supported");
    }

    String location = LocationUtil.resolveLocation(tableLocation, snapshot.rootManifestLocation());
    return new RootManifestFile(
        location,
        io.newInputFile(location).getLength(),
        snapshot.snapshotId(),
        snapshot.sequenceNumber(),
        TimeUnit.MILLISECONDS.toMicros(snapshot.timestampMillis()),
        snapshot.firstRowId(),
        /* keyMetadata= */ null);
  }

  private final String location;
  private final long length;
  private final long snapshotId;
  private final long sequenceNumber;
  private final long snapshotTimestampMicros;
  private final Long firstRowId;
  private final byte[] keyMetadata;

  RootManifestFile(
      String location,
      long length,
      long snapshotId,
      long sequenceNumber,
      long snapshotTimestampMicros,
      Long firstRowId,
      ByteBuffer keyMetadata) {
    Preconditions.checkArgument(location != null, "Invalid location: null");
    this.location = location;
    this.length = length;
    this.snapshotId = snapshotId;
    this.sequenceNumber = sequenceNumber;
    this.snapshotTimestampMicros = snapshotTimestampMicros;
    this.firstRowId = firstRowId;
    this.keyMetadata = ByteBuffers.toByteArray(keyMetadata);
  }

  @Override
  public String path() {
    return location;
  }

  @Override
  public long length() {
    return length;
  }

  @Override
  public int partitionSpecId() {
    throw new UnsupportedOperationException("Root manifest has no partition spec");
  }

  @Override
  public ManifestContent content() {
    return ManifestContent.DATA;
  }

  @Override
  public long sequenceNumber() {
    return sequenceNumber;
  }

  @Override
  public long minSequenceNumber() {
    throw new UnsupportedOperationException("Root manifest has no minimum sequence number");
  }

  @Override
  public Long snapshotId() {
    return snapshotId;
  }

  @Override
  public Integer addedFilesCount() {
    throw new UnsupportedOperationException("Root manifest has no added files count");
  }

  @Override
  public Long addedRowsCount() {
    throw new UnsupportedOperationException("Root manifest has no added rows count");
  }

  @Override
  public Integer existingFilesCount() {
    throw new UnsupportedOperationException("Root manifest has no existing files count");
  }

  @Override
  public Long existingRowsCount() {
    throw new UnsupportedOperationException("Root manifest has no existing rows count");
  }

  @Override
  public Integer deletedFilesCount() {
    throw new UnsupportedOperationException("Root manifest has no deleted files count");
  }

  @Override
  public Long deletedRowsCount() {
    throw new UnsupportedOperationException("Root manifest has no deleted rows count");
  }

  @Override
  public List<PartitionFieldSummary> partitions() {
    throw new UnsupportedOperationException("Root manifest has no partition summaries");
  }

  @Override
  public ByteBuffer keyMetadata() {
    return keyMetadata == null ? null : ByteBuffer.wrap(keyMetadata);
  }

  @Override
  public Long snapshotTimestampMicros() {
    return snapshotTimestampMicros;
  }

  @Override
  public Long firstRowId() {
    return firstRowId;
  }

  @Override
  public int formatVersion() {
    return FORMAT_VERSION;
  }

  @Override
  public ManifestFile copy() {
    ByteBuffer keyMetadataCopy =
        keyMetadata == null
            ? null
            : ByteBuffer.wrap(Arrays.copyOf(keyMetadata, keyMetadata.length));
    return new RootManifestFile(
        location,
        length,
        snapshotId,
        sequenceNumber,
        snapshotTimestampMicros,
        firstRowId,
        keyMetadataCopy);
  }

  @Override
  public String toString() {
    return MoreObjects.toStringHelper(this)
        .add("location", location)
        .add("length", length)
        .add("snapshot_id", snapshotId)
        .add("sequence_number", sequenceNumber)
        .add("snapshot_timestamp_micros", snapshotTimestampMicros)
        .add("first_row_id", firstRowId)
        .add("key_metadata", keyMetadata == null ? "null" : "(redacted)")
        .toString();
  }
}
