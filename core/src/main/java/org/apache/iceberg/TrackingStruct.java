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

import java.io.Serializable;
import java.nio.ByteBuffer;
import java.util.Arrays;
import org.apache.iceberg.avro.SupportsIndexProjection;
import org.apache.iceberg.mumbling.MumblingBitmaps;
import org.apache.iceberg.relocated.com.google.common.base.MoreObjects;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.ByteBuffers;

/** Mutable {@link StructLike} implementation of {@link Tracking}. */
class TrackingStruct extends SupportsIndexProjection implements Tracking, Serializable {
  // Package-private only for read projection.
  static final Types.StructType BASE_TYPE =
      Types.StructType.of(
          Tracking.STATUS,
          Tracking.SNAPSHOT_ID,
          Tracking.SEQUENCE_NUMBER,
          Tracking.FILE_SEQUENCE_NUMBER,
          Tracking.MODIFIED_SNAPSHOT_ID,
          Tracking.FIRST_ROW_ID,
          Tracking.DELETED_POSITIONS,
          Tracking.REPLACED_POSITIONS,
          Tracking.SNAPSHOT_TIMESTAMP,
          MetadataColumns.FILE_PATH,
          MetadataColumns.ROW_POSITION);

  // tracking fields read on the scan path; row_position backs manifestPos.
  // Package-private only for read projection.
  static final Types.StructType SCAN_TYPE =
      Types.StructType.of(
          Tracking.STATUS,
          Tracking.SNAPSHOT_ID,
          Tracking.SEQUENCE_NUMBER,
          Tracking.FILE_SEQUENCE_NUMBER,
          Tracking.FIRST_ROW_ID,
          Tracking.SNAPSHOT_TIMESTAMP,
          MetadataColumns.FILE_PATH,
          MetadataColumns.ROW_POSITION);

  private EntryStatus status = null;
  private Long snapshotId = null;
  private Long dataSequenceNumber = null;
  private Long fileSequenceNumber = null;
  private Long modifiedSnapshotId = null;
  private Long firstRowId = null;
  private byte[] deletedPositions = null;
  private byte[] replacedPositions = null;
  private Long snapshotTimestampMicros = null;

  private transient ManifestBitmap deletedPositionsBitmap = null;
  private transient ManifestBitmap replacedPositionsBitmap = null;

  // set by manifest readers, not written to manifests
  private String manifestLocation = null;
  private long manifestPos = -1L;

  TrackingStruct(Types.StructType type) {
    super(BASE_TYPE, type);
  }

  /** Constructor for Java serialization. */
  TrackingStruct() {
    super(BASE_TYPE.fields().size());
  }

  private TrackingStruct(TrackingStruct toCopy) {
    super(toCopy);
    this.status = toCopy.status;
    this.snapshotId = toCopy.snapshotId;
    this.dataSequenceNumber = toCopy.dataSequenceNumber;
    this.fileSequenceNumber = toCopy.fileSequenceNumber;
    this.modifiedSnapshotId = toCopy.modifiedSnapshotId;
    this.firstRowId = toCopy.firstRowId;
    this.deletedPositions =
        toCopy.deletedPositions != null
            ? Arrays.copyOf(toCopy.deletedPositions, toCopy.deletedPositions.length)
            : null;
    this.replacedPositions =
        toCopy.replacedPositions != null
            ? Arrays.copyOf(toCopy.replacedPositions, toCopy.replacedPositions.length)
            : null;
    this.snapshotTimestampMicros = toCopy.snapshotTimestampMicros;
    this.manifestLocation = toCopy.manifestLocation;
    this.manifestPos = toCopy.manifestPos;
  }

  TrackingStruct(
      EntryStatus status,
      Long snapshotId,
      Long dataSequenceNumber,
      Long fileSequenceNumber,
      Long modifiedSnapshotId,
      Long firstRowId,
      ManifestBitmap deletedPositions,
      ManifestBitmap replacedPositions,
      Long snapshotTimestampMicros) {
    super(BASE_TYPE.fields().size());
    this.status = status;
    this.snapshotId = snapshotId;
    this.dataSequenceNumber = dataSequenceNumber;
    this.fileSequenceNumber = fileSequenceNumber;
    this.modifiedSnapshotId = modifiedSnapshotId;
    this.firstRowId = firstRowId;
    this.deletedPositions =
        deletedPositions != null ? ByteBuffers.toByteArray(deletedPositions.buffer()) : null;
    this.replacedPositions =
        replacedPositions != null ? ByteBuffers.toByteArray(replacedPositions.buffer()) : null;
    this.snapshotTimestampMicros = snapshotTimestampMicros;
  }

  /**
   * Inherit a commit's snapshot ID if it is unset.
   *
   * <p>Used when rewriting uncommitted manifests before the sequence number is determined.
   *
   * @param manifestSnapshotId the manifest's snapshot ID
   */
  void inherit(long manifestSnapshotId) {
    if (null == snapshotId) {
      this.snapshotId = manifestSnapshotId;
    }
  }

  /**
   * Inherit a commit's snapshot ID, sequence number, and snapshot timestamp if any is unset.
   *
   * @param manifestSnapshotId the manifest's snapshot ID
   * @param manifestSeqNumber the manifest's sequence number, determined by a successful commit
   * @param manifestSnapshotTimestampMicros the timestamp in microseconds of the manifest's snapshot
   */
  void inherit(
      long manifestSnapshotId, long manifestSeqNumber, long manifestSnapshotTimestampMicros) {
    if (null == snapshotId) {
      this.snapshotId = manifestSnapshotId;
    }

    boolean isAdded = status == EntryStatus.ADDED;
    boolean isModified = status == EntryStatus.MODIFIED;

    if (null == dataSequenceNumber && (isAdded || isModified || manifestSeqNumber == 0)) {
      this.dataSequenceNumber = manifestSeqNumber;
    }

    if (null == fileSequenceNumber && (isAdded || manifestSeqNumber == 0)) {
      this.fileSequenceNumber = manifestSeqNumber;
    }

    if (null == snapshotTimestampMicros && (isAdded || isModified)) {
      this.snapshotTimestampMicros = manifestSnapshotTimestampMicros;
    }
  }

  /**
   * Assign the first row ID to the given next row ID if it is unassigned.
   *
   * <p>If the {@code nextRowId} is null, the first row ID will also be set to null. This is used
   * when reading snapshots from older format versions that do not have assigned row IDs.
   *
   * @param nextRowId the next row ID to assign, or null when reading v2 or earlier snapshots
   * @return true if the first row ID is assigned a non-null value
   */
  boolean assignFirstRowId(Long nextRowId) {
    if (null == nextRowId) {
      // null manifest first row ID from pre-v3 upgrade path
      // defensively set the first row ID for every entry to be null
      this.firstRowId = null;
      return false;
    }

    // ADDED will assign for new files
    // EXISTING will assign to handle existing files upgraded from pre-v3
    // MODIFIED must assign when a pre-v3 EXISTING file is modified in the first v4 commit
    if (status.isLive() && null == firstRowId) {
      this.firstRowId = nextRowId;
      return true;
    }

    return false;
  }

  /**
   * Mark this entry as deleted in the given snapshot.
   *
   * @param newSnapshotId the snapshot ID in which the entry was deleted
   */
  void markDeleted(long newSnapshotId) {
    this.status = EntryStatus.DELETED;
    this.snapshotId = newSnapshotId;
  }

  /**
   * Mark this entry as replaced in the given snapshot.
   *
   * @param newSnapshotId the snapshot ID in which the entry was replaced
   */
  void markReplaced(long newSnapshotId) {
    this.status = EntryStatus.REPLACED;
    this.snapshotId = newSnapshotId;
  }

  @Override
  public EntryStatus status() {
    return status;
  }

  @Override
  public Long snapshotId() {
    return snapshotId;
  }

  @Override
  public Long dataSequenceNumber() {
    return dataSequenceNumber;
  }

  @Override
  public Long fileSequenceNumber() {
    return fileSequenceNumber;
  }

  @Override
  public Long modifiedSnapshotId() {
    return modifiedSnapshotId;
  }

  @Override
  public Long firstRowId() {
    return firstRowId;
  }

  @Override
  public ManifestBitmap deletedPositions() {
    if (deletedPositionsBitmap == null && deletedPositions != null) {
      this.deletedPositionsBitmap = MumblingBitmaps.read(ByteBuffer.wrap(deletedPositions));
    }

    return deletedPositionsBitmap;
  }

  @Override
  public ManifestBitmap replacedPositions() {
    if (replacedPositionsBitmap == null && replacedPositions != null) {
      this.replacedPositionsBitmap = MumblingBitmaps.read(ByteBuffer.wrap(replacedPositions));
    }

    return replacedPositionsBitmap;
  }

  @Override
  public Long snapshotTimestampMicros() {
    return snapshotTimestampMicros;
  }

  @Override
  public String manifestLocation() {
    return manifestLocation;
  }

  @Override
  public long manifestPos() {
    return manifestPos;
  }

  @Override
  public TrackingStruct copy() {
    return new TrackingStruct(this);
  }

  @Override
  protected <T> T internalGet(int pos, Class<T> javaClass) {
    return javaClass.cast(getByPos(pos));
  }

  private Object getByPos(int pos) {
    switch (pos) {
      case 0:
        return status != null ? status.id() : null;
      case 1:
        return snapshotId();
      case 2:
        return dataSequenceNumber();
      case 3:
        return fileSequenceNumber();
      case 4:
        return modifiedSnapshotId;
      case 5:
        return firstRowId;
      case 6:
        return deletedPositions != null ? ByteBuffer.wrap(deletedPositions) : null;
      case 7:
        return replacedPositions != null ? ByteBuffer.wrap(replacedPositions) : null;
      case 8:
        return snapshotTimestampMicros;
      case 9:
        return manifestLocation;
      case 10:
        return manifestPos;
      default:
        throw new UnsupportedOperationException("Unknown field ordinal: " + pos);
    }
  }

  @Override
  protected <T> void internalSet(int pos, T value) {
    switch (pos) {
      case 0:
        this.status = EntryStatus.fromId((Integer) value);
        break;
      case 1:
        this.snapshotId = (Long) value;
        break;
      case 2:
        this.dataSequenceNumber = (Long) value;
        break;
      case 3:
        this.fileSequenceNumber = (Long) value;
        break;
      case 4:
        this.modifiedSnapshotId = (Long) value;
        break;
      case 5:
        this.firstRowId = (Long) value;
        break;
      case 6:
        this.deletedPositions = ByteBuffers.toByteArray((ByteBuffer) value);
        this.deletedPositionsBitmap = null;
        break;
      case 7:
        this.replacedPositions = ByteBuffers.toByteArray((ByteBuffer) value);
        this.replacedPositionsBitmap = null;
        break;
      case 8:
        this.snapshotTimestampMicros = (Long) value;
        break;
      case 9:
        this.manifestLocation = (String) value;
        break;
      case 10:
        this.manifestPos = (long) value;
        break;
      default:
        // ignore the object, it must be from a newer version of the format
    }
  }

  @Override
  public String toString() {
    return MoreObjects.toStringHelper(this)
        .add("status", status)
        .add("snapshot_id", snapshotId)
        .add("data_sequence_number", dataSequenceNumber)
        .add("file_sequence_number", fileSequenceNumber)
        .add("modified_snapshot_id", modifiedSnapshotId)
        .add("first_row_id", firstRowId)
        .add("deleted_positions", deletedPositions == null ? "null" : "(binary)")
        .add("replaced_positions", replacedPositions == null ? "null" : "(binary)")
        .add("snapshot_timestamp_micros", snapshotTimestampMicros)
        .toString();
  }
}
