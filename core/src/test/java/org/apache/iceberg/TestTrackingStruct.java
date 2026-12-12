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

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.List;
import org.apache.iceberg.mumbling.MumblingBitmaps;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.FieldSource;
import org.junit.jupiter.params.provider.MethodSource;

class TestTrackingStruct {
  private static final ManifestBitmap DELETED_POSITIONS = MumblingBitmaps.newMutableBitmap(1, 3);
  private static final ManifestBitmap REPLACED_POSITIONS = MumblingBitmaps.newMutableBitmap(2, 4);

  private static final int MANIFEST_LOCATION_ORDINAL = Tracking.schema().fields().size();
  private static final int MANIFEST_POSITION_ORDINAL = Tracking.schema().fields().size() + 1;

  @Test
  void fieldAccess() {
    TrackingStruct tracking =
        new TrackingStruct(
            EntryStatus.ADDED,
            42L, // snapshotId
            10L, // dataSequenceNumber
            11L, // fileSequenceNumber
            43L, // modifiedSnapshotId
            1000L, // firstRowId
            DELETED_POSITIONS,
            REPLACED_POSITIONS,
            1_700_000_000_123_456L); // snapshotTimestampMicros
    tracking.set(MANIFEST_LOCATION_ORDINAL, "manifest-location");
    tracking.set(MANIFEST_POSITION_ORDINAL, 7L);

    assertThat(tracking.status()).isEqualTo(EntryStatus.ADDED);
    assertThat(tracking.snapshotId()).isEqualTo(42L);
    assertThat(tracking.dataSequenceNumber()).isEqualTo(10L);
    assertThat(tracking.fileSequenceNumber()).isEqualTo(11L);
    assertThat(tracking.modifiedSnapshotId()).isEqualTo(43L);
    assertThat(tracking.firstRowId()).isEqualTo(1000L);
    assertThat(tracking.deletedPositions().buffer()).isEqualTo(DELETED_POSITIONS.buffer());
    assertThat(tracking.replacedPositions().buffer()).isEqualTo(REPLACED_POSITIONS.buffer());
    assertThat(tracking.snapshotTimestampMicros()).isEqualTo(1_700_000_000_123_456L);
    assertThat(tracking.manifestLocation()).isEqualTo("manifest-location");
    assertThat(tracking.manifestPos()).isEqualTo(7L);
  }

  @Test
  void setByPosition() {
    TrackingStruct tracking = new TrackingStruct();

    tracking.set(pos("status"), EntryStatus.ADDED.id());
    tracking.set(pos("snapshot_id"), 42L);
    tracking.set(pos("sequence_number"), 10L);
    tracking.set(pos("file_sequence_number"), 11L);
    tracking.set(pos("modified_snapshot_id"), 43L);
    tracking.set(pos("first_row_id"), 1000L);
    tracking.set(pos("deleted_positions"), DELETED_POSITIONS.buffer());
    tracking.set(pos("replaced_positions"), REPLACED_POSITIONS.buffer());
    tracking.set(pos("snapshot_timestamp"), 1_700_000_000_123_456L);
    tracking.set(MANIFEST_LOCATION_ORDINAL, "manifest-location");
    tracking.set(MANIFEST_POSITION_ORDINAL, 7L);

    assertThat(tracking.status()).isEqualTo(EntryStatus.ADDED);
    assertThat(tracking.snapshotId()).isEqualTo(42L);
    assertThat(tracking.dataSequenceNumber()).isEqualTo(10L);
    assertThat(tracking.fileSequenceNumber()).isEqualTo(11L);
    assertThat(tracking.modifiedSnapshotId()).isEqualTo(43L);
    assertThat(tracking.firstRowId()).isEqualTo(1000L);
    assertThat(tracking.deletedPositions().buffer()).isEqualTo(DELETED_POSITIONS.buffer());
    assertThat(tracking.replacedPositions().buffer()).isEqualTo(REPLACED_POSITIONS.buffer());
    assertThat(tracking.snapshotTimestampMicros()).isEqualTo(1_700_000_000_123_456L);
    assertThat(tracking.manifestLocation()).isEqualTo("manifest-location");
    assertThat(tracking.manifestPos()).isEqualTo(7L);
  }

  @Test
  void setReplacesPreviouslyReadPositions() {
    TrackingStruct tracking = new TrackingStruct();
    tracking.set(pos("deleted_positions"), DELETED_POSITIONS.buffer());
    tracking.set(pos("replaced_positions"), REPLACED_POSITIONS.buffer());
    assertThat(tracking.deletedPositions().buffer()).isEqualTo(DELETED_POSITIONS.buffer());
    assertThat(tracking.replacedPositions().buffer()).isEqualTo(REPLACED_POSITIONS.buffer());

    tracking.set(pos("deleted_positions"), REPLACED_POSITIONS.buffer());
    tracking.set(pos("replaced_positions"), null);

    assertThat(tracking.deletedPositions().buffer()).isEqualTo(REPLACED_POSITIONS.buffer());
    assertThat(tracking.replacedPositions()).isNull();
  }

  @Test
  void getByPosition() {
    TrackingStruct tracking =
        new TrackingStruct(
            EntryStatus.ADDED,
            42L, // snapshotId
            10L, // dataSequenceNumber
            11L, // fileSequenceNumber
            43L, // modifiedSnapshotId
            1000L, // firstRowId
            DELETED_POSITIONS,
            REPLACED_POSITIONS,
            1_700_000_000_123_456L); // snapshotTimestampMicros
    tracking.set(MANIFEST_LOCATION_ORDINAL, "manifest-location");
    tracking.set(MANIFEST_POSITION_ORDINAL, 7L);

    assertThat(tracking.get(pos("status"), Integer.class)).isEqualTo(EntryStatus.ADDED.id());
    assertThat(tracking.get(pos("snapshot_id"), Long.class)).isEqualTo(42L);
    assertThat(tracking.get(pos("sequence_number"), Long.class)).isEqualTo(10L);
    assertThat(tracking.get(pos("file_sequence_number"), Long.class)).isEqualTo(11L);
    assertThat(tracking.get(pos("modified_snapshot_id"), Long.class)).isEqualTo(43L);
    assertThat(tracking.get(pos("first_row_id"), Long.class)).isEqualTo(1000L);
    assertThat(tracking.get(pos("deleted_positions"), ByteBuffer.class))
        .isEqualTo(DELETED_POSITIONS.buffer());
    assertThat(tracking.get(pos("replaced_positions"), ByteBuffer.class))
        .isEqualTo(REPLACED_POSITIONS.buffer());
    assertThat(tracking.get(pos("snapshot_timestamp"), Long.class))
        .isEqualTo(1_700_000_000_123_456L);
    assertThat(tracking.get(MANIFEST_LOCATION_ORDINAL, String.class))
        .isEqualTo("manifest-location");
    assertThat(tracking.get(MANIFEST_POSITION_ORDINAL, Long.class)).isEqualTo(7L);
  }

  @Test
  void copy() {
    TrackingStruct tracking =
        new TrackingStruct(
            EntryStatus.MODIFIED,
            42L, // snapshotId
            10L, // dataSequenceNumber
            11L, // fileSequenceNumber
            43L, // modifiedSnapshotId
            1000L, // firstRowId
            DELETED_POSITIONS,
            REPLACED_POSITIONS,
            1_700_000_000_123_456L); // snapshotTimestampMicros
    tracking.set(MANIFEST_LOCATION_ORDINAL, "manifest-location");
    tracking.set(MANIFEST_POSITION_ORDINAL, 7L);

    TrackingStruct copy = tracking.copy();

    assertThat(copy.status()).isEqualTo(EntryStatus.MODIFIED);
    assertThat(copy.snapshotId()).isEqualTo(tracking.snapshotId());
    assertThat(copy.dataSequenceNumber()).isEqualTo(tracking.dataSequenceNumber());
    assertThat(copy.fileSequenceNumber()).isEqualTo(tracking.fileSequenceNumber());
    assertThat(copy.modifiedSnapshotId()).isEqualTo(tracking.modifiedSnapshotId());
    assertThat(copy.firstRowId()).isEqualTo(tracking.firstRowId());
    assertThat(copy.deletedPositions().buffer()).isEqualTo(tracking.deletedPositions().buffer());
    assertThat(copy.replacedPositions().buffer()).isEqualTo(tracking.replacedPositions().buffer());
    assertThat(copy.snapshotTimestampMicros()).isEqualTo(tracking.snapshotTimestampMicros());
    assertThat(copy.manifestLocation()).isEqualTo(tracking.manifestLocation());
    assertThat(copy.manifestPos()).isEqualTo(tracking.manifestPos());

    byte[] originalDeleted = tracking.get(pos("deleted_positions"), ByteBuffer.class).array();
    assertThat(copy.get(pos("deleted_positions"), ByteBuffer.class).array())
        .as("copy should not share the deleted positions array")
        .isNotSameAs(originalDeleted)
        .containsExactly(originalDeleted);
    byte[] originalReplaced = tracking.get(pos("replaced_positions"), ByteBuffer.class).array();
    assertThat(copy.get(pos("replaced_positions"), ByteBuffer.class).array())
        .as("copy should not share the replaced positions array")
        .isNotSameAs(originalReplaced)
        .containsExactly(originalReplaced);
  }

  @ParameterizedTest
  @EnumSource(EntryStatus.class)
  void inheritSnapshotIdOnly(EntryStatus status) {
    TrackingStruct tracking =
        new TrackingStruct(status, null, null, null, null, null, null, null, null);

    tracking.inherit(100L);

    assertThat(tracking.snapshotId()).isEqualTo(100L);
    assertThat(tracking.dataSequenceNumber()).isNull();
    assertThat(tracking.snapshotTimestampMicros()).isNull();
  }

  @ParameterizedTest
  @EnumSource(EntryStatus.class)
  void inheritSnapshotId(EntryStatus status) {
    TrackingStruct tracking =
        new TrackingStruct(status, null, null, null, null, null, null, null, null);

    tracking.inherit(100L, 60L, 1_700_000_000_123_456L);

    assertThat(tracking.snapshotId()).isEqualTo(100L);
  }

  @ParameterizedTest
  @EnumSource(EntryStatus.class)
  void inheritancePreservesExplicitValues(EntryStatus status) {
    TrackingStruct tracking =
        new TrackingStruct(status, 200L, 75L, 76L, null, null, null, null, 1_600_000_000_123_456L);

    tracking.inherit(100L, 60L, 1_700_000_000_123_456L);

    assertThat(tracking.snapshotId()).isEqualTo(200L);
    assertThat(tracking.dataSequenceNumber()).isEqualTo(75L);
    assertThat(tracking.fileSequenceNumber()).isEqualTo(76L);
    assertThat(tracking.snapshotTimestampMicros()).isEqualTo(1_600_000_000_123_456L);
  }

  @ParameterizedTest
  @EnumSource(EntryStatus.class)
  void inheritanceAllStatusesInheritSeq0(EntryStatus status) {
    // Sequence number 0 is inherited for all statuses for reading pre-seq v1 tables
    TrackingStruct tracking =
        new TrackingStruct(status, 42L, null, null, null, null, null, null, null);

    tracking.inherit(100L, 0L, 1_700_000_000_123_456L);

    assertThat(tracking.dataSequenceNumber()).isEqualTo(0L);
    assertThat(tracking.fileSequenceNumber()).isEqualTo(0L);
  }

  @Test
  void inheritanceAddedEntriesInheritSequenceNumberAndTimestamp() {
    TrackingStruct tracking =
        new TrackingStruct(EntryStatus.ADDED, 42L, null, null, null, null, null, null, null);

    tracking.inherit(100L, 60L, 1_700_000_000_123_456L);

    assertThat(tracking.dataSequenceNumber()).isEqualTo(60L);
    assertThat(tracking.fileSequenceNumber()).isEqualTo(60L);
    assertThat(tracking.snapshotTimestampMicros()).isEqualTo(1_700_000_000_123_456L);
  }

  @Test
  void inheritanceModifiedEntriesInheritDataSequenceNumberAndTimestamp() {
    TrackingStruct tracking =
        new TrackingStruct(EntryStatus.MODIFIED, 42L, null, null, null, null, null, null, null);

    tracking.inherit(100L, 60L, 1_700_000_000_123_456L);

    assertThat(tracking.dataSequenceNumber()).isEqualTo(60L);
    assertThat(tracking.fileSequenceNumber()).isNull();
    assertThat(tracking.snapshotTimestampMicros()).isEqualTo(1_700_000_000_123_456L);
  }

  private static final List<EntryStatus> NON_INHERITING_STATUSES =
      List.of(EntryStatus.EXISTING, EntryStatus.DELETED, EntryStatus.REPLACED);

  @ParameterizedTest
  @FieldSource("NON_INHERITING_STATUSES")
  void inheritanceWithNonInheritingStatus(EntryStatus status) {
    TrackingStruct tracking =
        new TrackingStruct(status, 42L, null, null, null, null, null, null, null);

    tracking.inherit(100L, 60L, 1_700_000_000_123_456L);

    assertThat(tracking.dataSequenceNumber()).isNull();
    assertThat(tracking.fileSequenceNumber()).isNull();
    assertThat(tracking.snapshotTimestampMicros()).isNull();
  }

  private static final List<EntryStatus> ASSIGNING_STATUSES =
      List.of(EntryStatus.ADDED, EntryStatus.EXISTING, EntryStatus.MODIFIED);
  private static final List<EntryStatus> NON_ASSIGNING_STATUSES =
      List.of(EntryStatus.DELETED, EntryStatus.REPLACED);

  @ParameterizedTest
  @FieldSource("ASSIGNING_STATUSES")
  void assignmentFirstRowIdAssigned(EntryStatus status) {
    TrackingStruct tracking =
        new TrackingStruct(status, 42L, null, null, null, null, null, null, null);

    assertThat(tracking.assignFirstRowId(10_000L)).as("Should return true when assigned").isTrue();

    assertThat(tracking.firstRowId()).isEqualTo(10_000L);
  }

  @ParameterizedTest
  @FieldSource("NON_ASSIGNING_STATUSES")
  void assignmentFirstRowIdNotAssigned(EntryStatus status) {
    TrackingStruct tracking =
        new TrackingStruct(status, 42L, null, null, null, null, null, null, null);

    assertThat(tracking.assignFirstRowId(10_000L))
        .as("Should return false when not assigned")
        .isFalse();

    assertThat(tracking.firstRowId()).isNull();
  }

  @ParameterizedTest
  @EnumSource(EntryStatus.class)
  void assignmentFirstRowIdAlreadyAssigned(EntryStatus status) {
    TrackingStruct tracking =
        new TrackingStruct(status, 42L, null, null, null, 5_000L, null, null, null);

    assertThat(tracking.assignFirstRowId(10_000L))
        .as("Should return false when not assigned")
        .isFalse();

    assertThat(tracking.firstRowId())
        .as("Should use existing value when already assigned")
        .isEqualTo(5_000L);
  }

  @ParameterizedTest
  @EnumSource(EntryStatus.class)
  void assignmentNullFirstRowId(EntryStatus status) {
    TrackingStruct tracking =
        new TrackingStruct(status, 42L, null, null, null, 10_000L, null, null, null);

    assertThat(tracking.assignFirstRowId(null))
        .as("Should return false when not assigned")
        .isFalse();

    assertThat(tracking.firstRowId()).as("Should override a value with null").isNull();
  }

  @ParameterizedTest
  @EnumSource(EntryStatus.class)
  void isLiveDelegatesToStatus(EntryStatus status) {
    TrackingStruct tracking =
        new TrackingStruct(status, null, null, null, null, null, null, null, null);

    assertThat(tracking.isLive()).isEqualTo(status.isLive());
  }

  @Test
  void internalSetIgnoresUnknownOrdinal() {
    TrackingStruct tracking =
        new TrackingStruct(
            EntryStatus.ADDED,
            42L, // snapshotId
            10L, // dataSequenceNumber
            11L, // fileSequenceNumber
            43L, // modifiedSnapshotId
            1000L, // firstRowId
            DELETED_POSITIONS,
            REPLACED_POSITIONS,
            1_700_000_000_123_456L); // snapshotTimestampMicros

    // unknown ordinals from a newer format version are silently ignored
    tracking.internalSet(99, "value from a newer format");

    // every field is unchanged
    assertThat(tracking.status()).isEqualTo(EntryStatus.ADDED);
    assertThat(tracking.snapshotId()).isEqualTo(42L);
    assertThat(tracking.dataSequenceNumber()).isEqualTo(10L);
    assertThat(tracking.fileSequenceNumber()).isEqualTo(11L);
    assertThat(tracking.modifiedSnapshotId()).isEqualTo(43L);
    assertThat(tracking.firstRowId()).isEqualTo(1000L);
    assertThat(tracking.deletedPositions().buffer()).isEqualTo(DELETED_POSITIONS.buffer());
    assertThat(tracking.replacedPositions().buffer()).isEqualTo(REPLACED_POSITIONS.buffer());
    assertThat(tracking.snapshotTimestampMicros()).isEqualTo(1_700_000_000_123_456L);
  }

  @Test
  void projectedStructLike() {
    // project only snapshot_id (field ID 1) and first_row_id (field ID 142)
    Types.StructType projection = Types.StructType.of(Tracking.SNAPSHOT_ID, Tracking.FIRST_ROW_ID);

    TrackingStruct tracking = new TrackingStruct(projection);
    assertThat(tracking.size()).isEqualTo(2);

    // projected position 0 maps to internal position 1 (snapshot_id)
    // projected position 1 maps to internal position 5 (first_row_id)
    tracking.set(0, 42L);
    tracking.set(1, 1000L);

    assertThat(tracking.snapshotId()).isEqualTo(42L);
    assertThat(tracking.firstRowId()).isEqualTo(1000L);
    assertThat(tracking.get(0, Long.class)).isEqualTo(42L);
    assertThat(tracking.get(1, Long.class)).isEqualTo(1000L);
  }

  @ParameterizedTest
  @MethodSource("org.apache.iceberg.TestHelpers#serializers")
  void serializationRoundTrip(TestHelpers.RoundTripSerializer<Tracking> roundTripSerializer)
      throws IOException, ClassNotFoundException {
    TrackingStruct tracking =
        new TrackingStruct(
            EntryStatus.MODIFIED,
            42L, // snapshotId
            10L, // dataSequenceNumber
            11L, // fileSequenceNumber
            43L, // modifiedSnapshotId
            1000L, // firstRowId
            DELETED_POSITIONS,
            REPLACED_POSITIONS,
            1_700_000_000_123_456L); // snapshotTimestampMicros
    tracking.set(MANIFEST_LOCATION_ORDINAL, "manifest-location");
    tracking.set(MANIFEST_POSITION_ORDINAL, 7L);
    // parse the positions so the round trip starts from a struct with parsed bitmaps
    tracking.deletedPositions();
    tracking.replacedPositions();

    Tracking deserialized = roundTripSerializer.apply(tracking);

    assertThat(deserialized.status()).isEqualTo(EntryStatus.MODIFIED);
    assertThat(deserialized.snapshotId()).isEqualTo(42L);
    assertThat(deserialized.dataSequenceNumber()).isEqualTo(10L);
    assertThat(deserialized.fileSequenceNumber()).isEqualTo(11L);
    assertThat(deserialized.modifiedSnapshotId()).isEqualTo(43L);
    assertThat(deserialized.firstRowId()).isEqualTo(1000L);
    assertThat(deserialized.deletedPositions().buffer()).isEqualTo(DELETED_POSITIONS.buffer());
    assertThat(deserialized.replacedPositions().buffer()).isEqualTo(REPLACED_POSITIONS.buffer());
    assertThat(deserialized.snapshotTimestampMicros()).isEqualTo(1_700_000_000_123_456L);
    assertThat(deserialized.manifestLocation()).isEqualTo("manifest-location");
    assertThat(deserialized.manifestPos()).isEqualTo(7L);
  }

  // Returns the positions of fields within the Tracking schema by name. For internal fields like
  // '_pos' introduce a constant instead of using this function.
  private static int pos(String fieldName) {
    List<Types.NestedField> fields = Tracking.schema().fields();
    for (int i = 0; i < fields.size(); i++) {
      if (fields.get(i).name().equals(fieldName)) {
        return i;
      }
    }

    throw new IllegalArgumentException("Field not found in schema: " + fieldName);
  }
}
