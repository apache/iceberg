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
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.IOException;
import java.nio.ByteBuffer;
import org.apache.iceberg.mumbling.MumblingTestUtil;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class TestManifestInfoStruct {
  private static final int DV_ORDINAL = ManifestInfo.schema().fields().indexOf(ManifestInfo.DV);

  @Test
  void fieldAccess() {
    ManifestInfoStruct info =
        new ManifestInfoStruct(
            10,
            20,
            3,
            2,
            1,
            1000L,
            2000L,
            300L,
            200L,
            100L,
            5L,
            MumblingTestUtil.onlyFirstBitSet(),
            4);

    assertThat(info.addedFilesCount()).isEqualTo(10);
    assertThat(info.existingFilesCount()).isEqualTo(20);
    assertThat(info.deletedFilesCount()).isEqualTo(3);
    assertThat(info.replacedFilesCount()).isEqualTo(2);
    assertThat(info.modifiedFilesCount()).isEqualTo(1);
    assertThat(info.addedRowsCount()).isEqualTo(1000L);
    assertThat(info.existingRowsCount()).isEqualTo(2000L);
    assertThat(info.deletedRowsCount()).isEqualTo(300L);
    assertThat(info.replacedRowsCount()).isEqualTo(200L);
    assertThat(info.modifiedRowsCount()).isEqualTo(100L);
    assertThat(info.minSequenceNumber()).isEqualTo(5L);
    assertThat(info.manifestDeletionVector().buffer())
        .isEqualTo(ByteBuffer.wrap(MumblingTestUtil.onlyFirstBitSetBytes()));
    assertThat(info.manifestDeletionVector().cardinality()).isEqualTo(1);
    assertThat(info.formatVersion()).isEqualTo(4);
  }

  @Test
  void copy() {
    ManifestInfoStruct info =
        ManifestInfoStruct.builder()
            .addedFilesCount(10)
            .existingFilesCount(20)
            .deletedFilesCount(3)
            .replacedFilesCount(2)
            .modifiedFilesCount(1)
            .addedRowsCount(1000L)
            .existingRowsCount(2000L)
            .deletedRowsCount(300L)
            .replacedRowsCount(200L)
            .modifiedRowsCount(100L)
            .minSequenceNumber(5L)
            .dv(MumblingTestUtil.onlyFirstBitSet())
            .formatVersion(4)
            .build();

    ManifestInfoStruct copy = info.copy();

    assertThat(copy.addedFilesCount()).isEqualTo(10);
    assertThat(copy.existingFilesCount()).isEqualTo(20);
    assertThat(copy.deletedFilesCount()).isEqualTo(3);
    assertThat(copy.replacedFilesCount()).isEqualTo(2);
    assertThat(copy.modifiedFilesCount()).isEqualTo(1);
    assertThat(copy.addedRowsCount()).isEqualTo(1000L);
    assertThat(copy.existingRowsCount()).isEqualTo(2000L);
    assertThat(copy.deletedRowsCount()).isEqualTo(300L);
    assertThat(copy.replacedRowsCount()).isEqualTo(200L);
    assertThat(copy.modifiedRowsCount()).isEqualTo(100L);
    assertThat(copy.minSequenceNumber()).isEqualTo(5L);
    assertThat(copy.formatVersion()).isEqualTo(4);

    // verify deep copy of dv byte array
    byte[] originalDV = info.get(DV_ORDINAL, ByteBuffer.class).array();
    assertThat(copy.get(DV_ORDINAL, ByteBuffer.class).array())
        .isNotSameAs(originalDV)
        .containsExactly(originalDV);
  }

  @Test
  void nullableFields() {
    ManifestInfoStruct info =
        ManifestInfoStruct.builder()
            .addedFilesCount(0)
            .existingFilesCount(0)
            .deletedFilesCount(0)
            .replacedFilesCount(0)
            .modifiedFilesCount(0)
            .addedRowsCount(0L)
            .existingRowsCount(0L)
            .deletedRowsCount(0L)
            .replacedRowsCount(0L)
            .modifiedRowsCount(0L)
            .minSequenceNumber(0L)
            .formatVersion(4)
            .build();

    assertThat(info.manifestDeletionVector()).isNull();
  }

  @Test
  void projectedStructLike() {
    // project only added_files_count (field ID 504) and min_sequence_number (field ID 516)
    Types.StructType projection =
        Types.StructType.of(ManifestInfo.ADDED_FILES_COUNT, ManifestInfo.MIN_SEQUENCE_NUMBER);

    ManifestInfoStruct info = new ManifestInfoStruct(projection);
    assertThat(info.size()).isEqualTo(2);

    // projected position 0 maps to internal position 0 (added_files_count)
    // projected position 1 maps to internal position 10 (min_sequence_number)
    info.set(0, 10);
    info.set(1, 5L);

    assertThat(info.addedFilesCount()).isEqualTo(10);
    assertThat(info.minSequenceNumber()).isEqualTo(5L);
    assertThat(info.get(0, Integer.class)).isEqualTo(10);
    assertThat(info.get(1, Long.class)).isEqualTo(5L);
  }

  @Test
  void internalSetIgnoresUnknownOrdinal() {
    ManifestInfoStruct info =
        ManifestInfoStruct.builder()
            .addedFilesCount(10)
            .existingFilesCount(20)
            .deletedFilesCount(3)
            .replacedFilesCount(2)
            .modifiedFilesCount(1)
            .addedRowsCount(1000L)
            .existingRowsCount(2000L)
            .deletedRowsCount(300L)
            .replacedRowsCount(200L)
            .modifiedRowsCount(100L)
            .minSequenceNumber(5L)
            .dv(MumblingTestUtil.onlyFirstBitSet())
            .formatVersion(4)
            .build();
    ManifestBitmap mdv = info.manifestDeletionVector();

    // unknown ordinals from a newer format version are silently ignored
    info.internalSet(99, "value from a newer format");

    // every field is unchanged
    assertThat(info.addedFilesCount()).isEqualTo(10);
    assertThat(info.existingFilesCount()).isEqualTo(20);
    assertThat(info.deletedFilesCount()).isEqualTo(3);
    assertThat(info.replacedFilesCount()).isEqualTo(2);
    assertThat(info.modifiedFilesCount()).isEqualTo(1);
    assertThat(info.addedRowsCount()).isEqualTo(1000L);
    assertThat(info.existingRowsCount()).isEqualTo(2000L);
    assertThat(info.deletedRowsCount()).isEqualTo(300L);
    assertThat(info.replacedRowsCount()).isEqualTo(200L);
    assertThat(info.modifiedRowsCount()).isEqualTo(100L);
    assertThat(info.minSequenceNumber()).isEqualTo(5L);
    assertThat(info.formatVersion()).isEqualTo(4);
    assertThat(info.manifestDeletionVector()).isSameAs(mdv);
  }

  @Test
  void javaSerializationRoundTrip() throws IOException, ClassNotFoundException {
    ManifestInfoStruct info =
        ManifestInfoStruct.builder()
            .addedFilesCount(10)
            .existingFilesCount(20)
            .deletedFilesCount(3)
            .replacedFilesCount(2)
            .modifiedFilesCount(1)
            .addedRowsCount(1000L)
            .existingRowsCount(2000L)
            .deletedRowsCount(300L)
            .replacedRowsCount(200L)
            .modifiedRowsCount(100L)
            .minSequenceNumber(5L)
            .dv(MumblingTestUtil.onlyFirstBitSet())
            .formatVersion(4)
            .build();

    ManifestInfoStruct deserialized = TestHelpers.roundTripSerialize(info);

    assertThat(deserialized.addedFilesCount()).isEqualTo(10);
    assertThat(deserialized.existingFilesCount()).isEqualTo(20);
    assertThat(deserialized.deletedFilesCount()).isEqualTo(3);
    assertThat(deserialized.replacedFilesCount()).isEqualTo(2);
    assertThat(deserialized.modifiedFilesCount()).isEqualTo(1);
    assertThat(deserialized.addedRowsCount()).isEqualTo(1000L);
    assertThat(deserialized.existingRowsCount()).isEqualTo(2000L);
    assertThat(deserialized.deletedRowsCount()).isEqualTo(300L);
    assertThat(deserialized.replacedRowsCount()).isEqualTo(200L);
    assertThat(deserialized.modifiedRowsCount()).isEqualTo(100L);
    assertThat(deserialized.minSequenceNumber()).isEqualTo(5L);
    assertThat(deserialized.formatVersion()).isEqualTo(4);
    assertThat(deserialized.manifestDeletionVector().buffer())
        .isEqualTo(ByteBuffer.wrap(MumblingTestUtil.onlyFirstBitSetBytes()));
  }

  @Test
  void builderMissingAddedFilesCount() {
    assertThatThrownBy(
            () ->
                ManifestInfoStruct.builder()
                    .existingFilesCount(0)
                    .deletedFilesCount(0)
                    .replacedFilesCount(0)
                    .modifiedFilesCount(0)
                    .addedRowsCount(0L)
                    .existingRowsCount(0L)
                    .deletedRowsCount(0L)
                    .replacedRowsCount(0L)
                    .modifiedRowsCount(0L)
                    .minSequenceNumber(0L)
                    .build())
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Missing required value: added files count");
  }

  @Test
  void builderMissingExistingFilesCount() {
    assertThatThrownBy(
            () ->
                ManifestInfoStruct.builder()
                    .addedFilesCount(0)
                    .deletedFilesCount(0)
                    .replacedFilesCount(0)
                    .modifiedFilesCount(0)
                    .addedRowsCount(0L)
                    .existingRowsCount(0L)
                    .deletedRowsCount(0L)
                    .replacedRowsCount(0L)
                    .modifiedRowsCount(0L)
                    .minSequenceNumber(0L)
                    .build())
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Missing required value: existing files count");
  }

  @Test
  void builderMissingDeletedFilesCount() {
    assertThatThrownBy(
            () ->
                ManifestInfoStruct.builder()
                    .addedFilesCount(0)
                    .existingFilesCount(0)
                    .replacedFilesCount(0)
                    .modifiedFilesCount(0)
                    .addedRowsCount(0L)
                    .existingRowsCount(0L)
                    .deletedRowsCount(0L)
                    .replacedRowsCount(0L)
                    .modifiedRowsCount(0L)
                    .minSequenceNumber(0L)
                    .build())
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Missing required value: deleted files count");
  }

  @Test
  void builderMissingReplacedFilesCount() {
    assertThatThrownBy(
            () ->
                ManifestInfoStruct.builder()
                    .addedFilesCount(0)
                    .existingFilesCount(0)
                    .deletedFilesCount(0)
                    .modifiedFilesCount(0)
                    .addedRowsCount(0L)
                    .existingRowsCount(0L)
                    .deletedRowsCount(0L)
                    .replacedRowsCount(0L)
                    .modifiedRowsCount(0L)
                    .minSequenceNumber(0L)
                    .build())
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Missing required value: replaced files count");
  }

  @Test
  void builderMissingAddedRowsCount() {
    assertThatThrownBy(
            () ->
                ManifestInfoStruct.builder()
                    .addedFilesCount(0)
                    .existingFilesCount(0)
                    .deletedFilesCount(0)
                    .replacedFilesCount(0)
                    .modifiedFilesCount(0)
                    .existingRowsCount(0L)
                    .deletedRowsCount(0L)
                    .replacedRowsCount(0L)
                    .modifiedRowsCount(0L)
                    .minSequenceNumber(0L)
                    .build())
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Missing required value: added rows count");
  }

  @Test
  void builderMissingExistingRowsCount() {
    assertThatThrownBy(
            () ->
                ManifestInfoStruct.builder()
                    .addedFilesCount(0)
                    .existingFilesCount(0)
                    .deletedFilesCount(0)
                    .replacedFilesCount(0)
                    .modifiedFilesCount(0)
                    .addedRowsCount(0L)
                    .deletedRowsCount(0L)
                    .replacedRowsCount(0L)
                    .modifiedRowsCount(0L)
                    .minSequenceNumber(0L)
                    .build())
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Missing required value: existing rows count");
  }

  @Test
  void builderMissingDeletedRowsCount() {
    assertThatThrownBy(
            () ->
                ManifestInfoStruct.builder()
                    .addedFilesCount(0)
                    .existingFilesCount(0)
                    .deletedFilesCount(0)
                    .replacedFilesCount(0)
                    .modifiedFilesCount(0)
                    .addedRowsCount(0L)
                    .existingRowsCount(0L)
                    .replacedRowsCount(0L)
                    .modifiedRowsCount(0L)
                    .minSequenceNumber(0L)
                    .build())
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Missing required value: deleted rows count");
  }

  @Test
  void builderMissingReplacedRowsCount() {
    assertThatThrownBy(
            () ->
                ManifestInfoStruct.builder()
                    .addedFilesCount(0)
                    .existingFilesCount(0)
                    .deletedFilesCount(0)
                    .replacedFilesCount(0)
                    .modifiedFilesCount(0)
                    .addedRowsCount(0L)
                    .existingRowsCount(0L)
                    .deletedRowsCount(0L)
                    .modifiedRowsCount(0L)
                    .minSequenceNumber(0L)
                    .build())
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Missing required value: replaced rows count");
  }

  @Test
  void builderMissingModifiedFilesCount() {
    assertThatThrownBy(
            () ->
                ManifestInfoStruct.builder()
                    .addedFilesCount(0)
                    .existingFilesCount(0)
                    .deletedFilesCount(0)
                    .replacedFilesCount(0)
                    .addedRowsCount(0L)
                    .existingRowsCount(0L)
                    .deletedRowsCount(0L)
                    .replacedRowsCount(0L)
                    .modifiedRowsCount(0L)
                    .minSequenceNumber(0L)
                    .build())
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Missing required value: modified files count");
  }

  @Test
  void builderMissingModifiedRowsCount() {
    assertThatThrownBy(
            () ->
                ManifestInfoStruct.builder()
                    .addedFilesCount(0)
                    .existingFilesCount(0)
                    .deletedFilesCount(0)
                    .replacedFilesCount(0)
                    .modifiedFilesCount(0)
                    .addedRowsCount(0L)
                    .existingRowsCount(0L)
                    .deletedRowsCount(0L)
                    .replacedRowsCount(0L)
                    .minSequenceNumber(0L)
                    .build())
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Missing required value: modified rows count");
  }

  @Test
  void builderMissingMinSequenceNumber() {
    assertThatThrownBy(
            () ->
                ManifestInfoStruct.builder()
                    .addedFilesCount(0)
                    .existingFilesCount(0)
                    .deletedFilesCount(0)
                    .replacedFilesCount(0)
                    .modifiedFilesCount(0)
                    .addedRowsCount(0L)
                    .existingRowsCount(0L)
                    .deletedRowsCount(0L)
                    .replacedRowsCount(0L)
                    .modifiedRowsCount(0L)
                    .build())
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Missing required value: min sequence number");
  }

  @Test
  void builderRejectsNegativeAddedFilesCount() {
    assertThatThrownBy(() -> ManifestInfoStruct.builder().addedFilesCount(-1))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Invalid added files count: -1 (must be >= 0)");
  }

  @Test
  void builderRejectsNegativeExistingFilesCount() {
    assertThatThrownBy(() -> ManifestInfoStruct.builder().existingFilesCount(-1))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Invalid existing files count: -1 (must be >= 0)");
  }

  @Test
  void builderRejectsNegativeDeletedFilesCount() {
    assertThatThrownBy(() -> ManifestInfoStruct.builder().deletedFilesCount(-1))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Invalid deleted files count: -1 (must be >= 0)");
  }

  @Test
  void builderRejectsNegativeReplacedFilesCount() {
    assertThatThrownBy(() -> ManifestInfoStruct.builder().replacedFilesCount(-1))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Invalid replaced files count: -1 (must be >= 0)");
  }

  @Test
  void builderRejectsNegativeModifiedFilesCount() {
    assertThatThrownBy(() -> ManifestInfoStruct.builder().modifiedFilesCount(-1))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Invalid modified files count: -1 (must be >= 0)");
  }

  @Test
  void builderRejectsNegativeAddedRowsCount() {
    assertThatThrownBy(() -> ManifestInfoStruct.builder().addedRowsCount(-1L))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Invalid added rows count: -1 (must be >= 0)");
  }

  @Test
  void builderRejectsNegativeExistingRowsCount() {
    assertThatThrownBy(() -> ManifestInfoStruct.builder().existingRowsCount(-1L))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Invalid existing rows count: -1 (must be >= 0)");
  }

  @Test
  void builderRejectsNegativeDeletedRowsCount() {
    assertThatThrownBy(() -> ManifestInfoStruct.builder().deletedRowsCount(-1L))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Invalid deleted rows count: -1 (must be >= 0)");
  }

  @Test
  void builderRejectsNegativeReplacedRowsCount() {
    assertThatThrownBy(() -> ManifestInfoStruct.builder().replacedRowsCount(-1L))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Invalid replaced rows count: -1 (must be >= 0)");
  }

  @Test
  void builderRejectsNegativeModifiedRowsCount() {
    assertThatThrownBy(() -> ManifestInfoStruct.builder().modifiedRowsCount(-1L))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Invalid modified rows count: -1 (must be >= 0)");
  }

  @Test
  void builderRejectsNegativeMinSequenceNumber() {
    assertThatThrownBy(() -> ManifestInfoStruct.builder().minSequenceNumber(-1L))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Invalid min sequence number: -1 (must be >= 0)");
  }

  @Test
  void builderRejectsRowsWithoutFiles() {
    assertThatThrownBy(
            () ->
                ManifestInfoStruct.builder()
                    .addedFilesCount(0)
                    .existingFilesCount(0)
                    .deletedFilesCount(0)
                    .replacedFilesCount(0)
                    .modifiedFilesCount(0)
                    .addedRowsCount(10L)
                    .existingRowsCount(0L)
                    .deletedRowsCount(0L)
                    .replacedRowsCount(0L)
                    .modifiedRowsCount(0L)
                    .minSequenceNumber(0L)
                    .formatVersion(4)
                    .build())
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Invalid added counts: 10 rows in 0 files");

    assertThatThrownBy(
            () ->
                ManifestInfoStruct.builder()
                    .addedFilesCount(0)
                    .existingFilesCount(0)
                    .deletedFilesCount(0)
                    .replacedFilesCount(0)
                    .modifiedFilesCount(0)
                    .addedRowsCount(0L)
                    .existingRowsCount(5L)
                    .deletedRowsCount(0L)
                    .replacedRowsCount(0L)
                    .modifiedRowsCount(0L)
                    .minSequenceNumber(0L)
                    .formatVersion(4)
                    .build())
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Invalid existing counts: 5 rows in 0 files");

    assertThatThrownBy(
            () ->
                ManifestInfoStruct.builder()
                    .addedFilesCount(0)
                    .existingFilesCount(0)
                    .deletedFilesCount(0)
                    .replacedFilesCount(0)
                    .modifiedFilesCount(0)
                    .addedRowsCount(0L)
                    .existingRowsCount(0L)
                    .deletedRowsCount(3L)
                    .replacedRowsCount(0L)
                    .modifiedRowsCount(0L)
                    .minSequenceNumber(0L)
                    .formatVersion(4)
                    .build())
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Invalid deleted counts: 3 rows in 0 files");

    assertThatThrownBy(
            () ->
                ManifestInfoStruct.builder()
                    .addedFilesCount(0)
                    .existingFilesCount(0)
                    .deletedFilesCount(0)
                    .replacedFilesCount(0)
                    .modifiedFilesCount(0)
                    .addedRowsCount(0L)
                    .existingRowsCount(0L)
                    .deletedRowsCount(0L)
                    .replacedRowsCount(7L)
                    .modifiedRowsCount(0L)
                    .minSequenceNumber(0L)
                    .formatVersion(4)
                    .build())
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Invalid replaced counts: 7 rows in 0 files");

    assertThatThrownBy(
            () ->
                ManifestInfoStruct.builder()
                    .addedFilesCount(0)
                    .existingFilesCount(0)
                    .deletedFilesCount(0)
                    .replacedFilesCount(0)
                    .modifiedFilesCount(0)
                    .addedRowsCount(0L)
                    .existingRowsCount(0L)
                    .deletedRowsCount(0L)
                    .replacedRowsCount(0L)
                    .modifiedRowsCount(4L)
                    .minSequenceNumber(0L)
                    .formatVersion(4)
                    .build())
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Invalid modified counts: 4 rows in 0 files");
  }

  @Test
  void builderAllowsFilesWithoutRows() {
    ManifestInfoStruct info =
        ManifestInfoStruct.builder()
            .addedFilesCount(5)
            .existingFilesCount(5)
            .deletedFilesCount(5)
            .replacedFilesCount(5)
            .modifiedFilesCount(5)
            .addedRowsCount(0L)
            .existingRowsCount(0L)
            .deletedRowsCount(0L)
            .replacedRowsCount(0L)
            .modifiedRowsCount(0L)
            .minSequenceNumber(0L)
            .formatVersion(4)
            .build();

    assertThat(info.addedFilesCount()).isEqualTo(5);
    assertThat(info.existingFilesCount()).isEqualTo(5);
    assertThat(info.deletedFilesCount()).isEqualTo(5);
    assertThat(info.replacedFilesCount()).isEqualTo(5);
    assertThat(info.modifiedFilesCount()).isEqualTo(5);
    assertThat(info.addedRowsCount()).isEqualTo(0L);
    assertThat(info.existingRowsCount()).isEqualTo(0L);
    assertThat(info.deletedRowsCount()).isEqualTo(0L);
    assertThat(info.replacedRowsCount()).isEqualTo(0L);
    assertThat(info.modifiedRowsCount()).isEqualTo(0L);
  }

  @Test
  void kryoSerializationRoundTrip() throws IOException {
    ManifestInfoStruct info =
        ManifestInfoStruct.builder()
            .addedFilesCount(10)
            .existingFilesCount(20)
            .deletedFilesCount(3)
            .replacedFilesCount(2)
            .modifiedFilesCount(1)
            .addedRowsCount(1000L)
            .existingRowsCount(2000L)
            .deletedRowsCount(300L)
            .replacedRowsCount(200L)
            .modifiedRowsCount(100L)
            .minSequenceNumber(5L)
            .dv(MumblingTestUtil.onlyFirstBitSet())
            .formatVersion(4)
            .build();

    ManifestInfoStruct deserialized = TestHelpers.KryoHelpers.roundTripSerialize(info);

    assertThat(deserialized.addedFilesCount()).isEqualTo(10);
    assertThat(deserialized.existingFilesCount()).isEqualTo(20);
    assertThat(deserialized.deletedFilesCount()).isEqualTo(3);
    assertThat(deserialized.replacedFilesCount()).isEqualTo(2);
    assertThat(deserialized.modifiedFilesCount()).isEqualTo(1);
    assertThat(deserialized.addedRowsCount()).isEqualTo(1000L);
    assertThat(deserialized.existingRowsCount()).isEqualTo(2000L);
    assertThat(deserialized.deletedRowsCount()).isEqualTo(300L);
    assertThat(deserialized.replacedRowsCount()).isEqualTo(200L);
    assertThat(deserialized.modifiedRowsCount()).isEqualTo(100L);
    assertThat(deserialized.minSequenceNumber()).isEqualTo(5L);
    assertThat(deserialized.formatVersion()).isEqualTo(4);
    assertThat(deserialized.manifestDeletionVector().buffer())
        .isEqualTo(ByteBuffer.wrap(MumblingTestUtil.onlyFirstBitSetBytes()));
  }

  @Test
  void builderMissingFormatVersion() {
    assertThatThrownBy(
            () ->
                ManifestInfoStruct.builder()
                    .addedFilesCount(0)
                    .existingFilesCount(0)
                    .deletedFilesCount(0)
                    .replacedFilesCount(0)
                    .modifiedFilesCount(0)
                    .addedRowsCount(0L)
                    .existingRowsCount(0L)
                    .deletedRowsCount(0L)
                    .replacedRowsCount(0L)
                    .modifiedRowsCount(0L)
                    .minSequenceNumber(0L)
                    .build())
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Missing required value: format version");
  }

  @ParameterizedTest
  @ValueSource(ints = {-1, 1, 2, 3})
  void builderRejectsUndefinedFormatVersion(int version) {
    assertThatThrownBy(() -> ManifestInfoStruct.builder().formatVersion(version))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Invalid format version: " + version + " (must be 0 or >= 4)");
  }

  @ParameterizedTest
  @ValueSource(ints = {0, 4, 5})
  void builderAcceptsValidFormatVersion(int version) {
    ManifestInfoStruct info =
        ManifestInfoStruct.builder()
            .addedFilesCount(0)
            .existingFilesCount(0)
            .deletedFilesCount(0)
            .replacedFilesCount(0)
            .modifiedFilesCount(0)
            .addedRowsCount(0L)
            .existingRowsCount(0L)
            .deletedRowsCount(0L)
            .replacedRowsCount(0L)
            .modifiedRowsCount(0L)
            .minSequenceNumber(0L)
            .formatVersion(version)
            .build();

    assertThat(info.formatVersion()).isEqualTo(version);
  }
}
