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
package org.apache.iceberg.index;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.File;
import java.io.IOException;
import java.nio.file.Path;
import java.util.List;
import org.apache.iceberg.Files;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableList;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.apache.parquet.io.LocalInputFile;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

public class TestLeafFile {

  @TempDir private Path tempDir;

  private static final Types.NestedField STRING_KEY_FIELD =
      Types.NestedField.required(3, "order_id", Types.StringType.get());
  private static final Types.NestedField LONG_KEY_FIELD =
      Types.NestedField.required(7, "created_at", Types.LongType.get());
  private static final Types.NestedField INT_KEY_FIELD =
      Types.NestedField.required(9, "shard", Types.IntegerType.get());

  private File newFile(String name) {
    return new File(tempDir.toFile(), name);
  }

  @Test
  void writeAndReadAllRoundTrip() {
    File file = newFile("leaf-roundtrip.parquet");

    try (LeafFileWriter writer = new LeafFileWriter(Files.localOutput(file), STRING_KEY_FIELD)) {
      writer.add(
          LeafFileEntry.builder()
              .keyValue("abc-123")
              .transformValue(42L)
              .filePath("s3://warehouse/orders/data-0.parquet")
              .position(17L)
              .build());
      writer.add(
          LeafFileEntry.builder()
              .keyValue("def-456")
              .transformValue(42L)
              .filePath("s3://warehouse/orders/data-0.parquet")
              .position(203L)
              .build());
    }

    List<LeafFileEntry> entries = LeafFileReader.readAll(Files.localInput(file), STRING_KEY_FIELD);

    assertThat(entries).hasSize(2);
    assertThat(entries.get(0).keyValue()).isEqualTo("abc-123");
    assertThat(entries.get(0).transformValue()).isEqualTo(42L);
    assertThat(entries.get(0).filePath()).isEqualTo("s3://warehouse/orders/data-0.parquet");
    assertThat(entries.get(0).position()).isEqualTo(17L);
    assertThat(entries.get(1).keyValue()).isEqualTo("def-456");
    assertThat(entries.get(1).position()).isEqualTo(203L);
  }

  @Test
  void readMatchingFindsExactEqualityMatch() {
    File file = newFile("leaf-equality.parquet");

    try (LeafFileWriter writer = new LeafFileWriter(Files.localOutput(file), STRING_KEY_FIELD)) {
      writer.addAll(
          List.of(
              LeafFileEntry.builder()
                  .keyValue("aaa")
                  .transformValue(1L)
                  .filePath("f1.parquet")
                  .position(0L)
                  .build(),
              LeafFileEntry.builder()
                  .keyValue("bbb")
                  .transformValue(1L)
                  .filePath("f1.parquet")
                  .position(1L)
                  .build(),
              LeafFileEntry.builder()
                  .keyValue("ccc")
                  .transformValue(1L)
                  .filePath("f1.parquet")
                  .position(2L)
                  .build()));
    }

    List<LeafFileEntry> matches =
        LeafFileReader.readMatching(
            Files.localInput(file),
            STRING_KEY_FIELD,
            Expressions.equal(STRING_KEY_FIELD.name(), "bbb"));

    assertThat(matches).hasSize(1);
    assertThat(matches.get(0).keyValue()).isEqualTo("bbb");
    assertThat(matches.get(0).position()).isEqualTo(1L);
  }

  @Test
  void readMatchingFindsNoMatchForAbsentKey() {
    File file = newFile("leaf-nomatch.parquet");

    try (LeafFileWriter writer = new LeafFileWriter(Files.localOutput(file), STRING_KEY_FIELD)) {
      writer.add(
          LeafFileEntry.builder()
              .keyValue("aaa")
              .transformValue(1L)
              .filePath("f1.parquet")
              .position(0L)
              .build());
    }

    List<LeafFileEntry> matches =
        LeafFileReader.readMatching(
            Files.localInput(file),
            STRING_KEY_FIELD,
            Expressions.equal(STRING_KEY_FIELD.name(), "does-not-exist"));

    assertThat(matches).isEmpty();
  }

  @Test
  void readMatchingRangeFindsRangeMatchesForLongKey() {
    File file = newFile("leaf-range.parquet");

    try (LeafFileWriter writer = new LeafFileWriter(Files.localOutput(file), LONG_KEY_FIELD)) {
      writer.addAll(
          List.of(
              LeafFileEntry.builder()
                  .keyValue(100L)
                  .transformValue(100L)
                  .filePath("f1.parquet")
                  .position(0L)
                  .build(),
              LeafFileEntry.builder()
                  .keyValue(200L)
                  .transformValue(200L)
                  .filePath("f1.parquet")
                  .position(1L)
                  .build(),
              LeafFileEntry.builder()
                  .keyValue(300L)
                  .transformValue(300L)
                  .filePath("f1.parquet")
                  .position(2L)
                  .build(),
              LeafFileEntry.builder()
                  .keyValue(400L)
                  .transformValue(400L)
                  .filePath("f1.parquet")
                  .position(3L)
                  .build()));
    }

    List<LeafFileEntry> matches =
        LeafFileReader.readMatching(
            Files.localInput(file),
            LONG_KEY_FIELD,
            Expressions.and(
                Expressions.greaterThanOrEqual(LONG_KEY_FIELD.name(), 150L),
                Expressions.lessThanOrEqual(LONG_KEY_FIELD.name(), 350L)));

    assertThat(matches).hasSize(2);
    assertThat(matches.get(0).keyValue()).isEqualTo(200L);
    assertThat(matches.get(1).keyValue()).isEqualTo(300L);
  }

  @Test
  void leafFileEntryBuilderRejectsMissingFields() {
    assertThatThrownBy(() -> LeafFileEntry.builder().transformValue(1L).position(0L).build())
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("at least one key value is required");

    assertThatThrownBy(() -> LeafFileEntry.builder().keyValue("x").position(-1L).build())
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("filePath is required");

    assertThatThrownBy(
            () -> LeafFileEntry.builder().keyValue("x").filePath("f.parquet").position(-1L).build())
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("position must be >= 0");
  }

  @Test
  void writerRejectsOutOfOrderTransformValue() {
    File file = newFile("leaf-unsorted-transform-value.parquet");

    try (LeafFileWriter writer = new LeafFileWriter(Files.localOutput(file), STRING_KEY_FIELD)) {
      writer.add(
          LeafFileEntry.builder()
              .keyValue("aaa")
              .transformValue(5L)
              .filePath("f1.parquet")
              .position(0L)
              .build());

      assertThatThrownBy(
              () ->
                  writer.add(
                      LeafFileEntry.builder()
                          .keyValue("bbb")
                          .transformValue(4L)
                          .filePath("f1.parquet")
                          .position(1L)
                          .build()))
          .isInstanceOf(IllegalStateException.class)
          .hasMessageContaining("must be added in non-decreasing")
          .hasMessageContaining("(4, [bbb])")
          .hasMessageContaining("(5, [aaa])");
    }
  }

  @Test
  void writerRejectsOutOfOrderKeyValueWithinSameTransformValue() {
    File file = newFile("leaf-unsorted-key.parquet");

    try (LeafFileWriter writer = new LeafFileWriter(Files.localOutput(file), STRING_KEY_FIELD)) {
      writer.add(
          LeafFileEntry.builder()
              .keyValue("bbb")
              .transformValue(1L)
              .filePath("f1.parquet")
              .position(0L)
              .build());

      assertThatThrownBy(
              () ->
                  writer.add(
                      LeafFileEntry.builder()
                          .keyValue("aaa")
                          .transformValue(1L)
                          .filePath("f1.parquet")
                          .position(1L)
                          .build()))
          .isInstanceOf(IllegalStateException.class)
          .hasMessageContaining("must be added in non-decreasing");
    }
  }

  @Test
  void writerAllowsEqualConsecutiveKeys() {
    File file = newFile("leaf-duplicate-keys.parquet");

    try (LeafFileWriter writer = new LeafFileWriter(Files.localOutput(file), STRING_KEY_FIELD)) {
      writer.add(
          LeafFileEntry.builder()
              .keyValue("aaa")
              .transformValue(1L)
              .filePath("f1.parquet")
              .position(0L)
              .build());
      // Same (transform_value, key_value) as the previous entry -- must not throw, since a key
      // value is not required to be unique across rows.
      writer.add(
          LeafFileEntry.builder()
              .keyValue("aaa")
              .transformValue(1L)
              .filePath("f1.parquet")
              .position(1L)
              .build());
    }

    List<LeafFileEntry> entries = LeafFileReader.readAll(Files.localInput(file), STRING_KEY_FIELD);
    assertThat(entries).hasSize(2);
  }

  @Test
  void storedKeyTypeReturnsPhysicalTypeWhenKeyColumnWasPromoted() {
    // A leaf file physically written for an int key column. Reading its stored key type with a
    // field that shares the same field ID but has been promoted to long must report the physical
    // type (int) it was built with, not the promoted type -- this is exactly the signal the read
    // path uses to detect a type promotion and fall back rather than trust stale HASH buckets.
    File file = newFile("leaf-int-key.parquet");

    try (LeafFileWriter writer = new LeafFileWriter(Files.localOutput(file), INT_KEY_FIELD)) {
      writer.add(
          LeafFileEntry.builder()
              .keyValue(-1)
              .transformValue(255L)
              .filePath("f1.parquet")
              .position(0L)
              .build());
    }

    Types.NestedField promotedKeyField =
        Types.NestedField.required(
            INT_KEY_FIELD.fieldId(), INT_KEY_FIELD.name(), Types.LongType.get());

    Type storedType = LeafFileReader.storedKeyType(Files.localInput(file), promotedKeyField);

    assertThat(storedType).isEqualTo(Types.IntegerType.get());
  }

  @Test
  void storedKeyTypeMatchesWhenKeyColumnUnchanged() {
    File file = newFile("leaf-long-key.parquet");

    try (LeafFileWriter writer = new LeafFileWriter(Files.localOutput(file), LONG_KEY_FIELD)) {
      writer.add(
          LeafFileEntry.builder()
              .keyValue(100L)
              .transformValue(100L)
              .filePath("f1.parquet")
              .position(0L)
              .build());
    }

    Type storedType = LeafFileReader.storedKeyType(Files.localInput(file), LONG_KEY_FIELD);

    assertThat(storedType).isEqualTo(Types.LongType.get());
  }

  private LeafFileWriter writerWithoutPosition(File file, Types.NestedField keyField) {
    return new LeafFileWriter(
        Files.localOutput(file),
        ImmutableList.of(keyField),
        LeafFileWriter.DEFAULT_ROW_GROUP_SIZE_BYTES,
        false);
  }

  private static LeafFileEntry entryWithoutPosition(String key, long transformValue) {
    return LeafFileEntry.builder()
        .keyValue(key)
        .transformValue(transformValue)
        .filePath("s3://warehouse/orders/data-0.parquet")
        .build();
  }

  @Test
  void entriesWithoutPositionRoundTrip() {
    File file = newFile("leaf-no-position.parquet");

    try (LeafFileWriter writer = writerWithoutPosition(file, STRING_KEY_FIELD)) {
      writer.add(entryWithoutPosition("abc-123", 42L));
      writer.add(entryWithoutPosition("def-456", 42L));
    }

    List<LeafFileEntry> entries = LeafFileReader.readAll(Files.localInput(file), STRING_KEY_FIELD);

    assertThat(entries).hasSize(2);
    assertThat(entries.get(0).keyValue()).isEqualTo("abc-123");
    assertThat(entries.get(1).keyValue()).isEqualTo("def-456");
    assertThat(entries)
        .allSatisfy(
            entry -> {
              assertThat(entry.transformValue()).isEqualTo(42L);
              assertThat(entry.filePath()).isEqualTo("s3://warehouse/orders/data-0.parquet");
              assertThat(entry.position()).isNull();
            });
  }

  @Test
  void leafSchemaOmitsThePositionOnlyWhenAsked() {
    assertThat(LeafFileEntry.schema(ImmutableList.of(STRING_KEY_FIELD)).findField("position"))
        .isNotNull();
    assertThat(LeafFileEntry.schema(ImmutableList.of(STRING_KEY_FIELD), true).findField("position"))
        .isNotNull();
    assertThat(
            LeafFileEntry.schema(ImmutableList.of(STRING_KEY_FIELD), false).findField("position"))
        .isNull();
  }

  @Test
  void readMatchingWorksOnAFileWithoutPosition() {
    File file = newFile("leaf-no-position-matching.parquet");

    try (LeafFileWriter writer = writerWithoutPosition(file, STRING_KEY_FIELD)) {
      writer.add(entryWithoutPosition("aaa", 1L));
      writer.add(entryWithoutPosition("bbb", 1L));
      writer.add(entryWithoutPosition("ccc", 2L));
    }

    List<LeafFileEntry> matches =
        LeafFileReader.readMatching(
            Files.localInput(file), STRING_KEY_FIELD, Expressions.equal("order_id", "bbb"));

    assertThat(matches).hasSize(1);
    assertThat(matches.get(0).keyValue()).isEqualTo("bbb");
    assertThat(matches.get(0).position()).isNull();
  }

  @Test
  void storedKeyTypeIsReadFromAFileWithoutPosition() {
    File file = newFile("leaf-no-position-type.parquet");

    try (LeafFileWriter writer = writerWithoutPosition(file, LONG_KEY_FIELD)) {
      writer.add(
          LeafFileEntry.builder()
              .keyValue(5L)
              .transformValue(5L)
              .filePath("s3://warehouse/orders/data-0.parquet")
              .build());
    }

    Type storedType = LeafFileReader.storedKeyType(Files.localInput(file), LONG_KEY_FIELD);

    assertThat(storedType).isEqualTo(Types.LongType.get());
  }

  @Test
  void writerThatStoresPositionsRejectsAnEntryWithoutOne() {
    File file = newFile("leaf-missing-position.parquet");

    try (LeafFileWriter writer = new LeafFileWriter(Files.localOutput(file), STRING_KEY_FIELD)) {
      assertThatThrownBy(() -> writer.add(entryWithoutPosition("abc", 1L)))
          .isInstanceOf(IllegalArgumentException.class)
          .hasMessageContaining("no position");
    }
  }

  @Test
  void entryBuilderAllowsAnEntryWithoutPosition() {
    LeafFileEntry entry = entryWithoutPosition("abc", 1L);

    assertThat(entry.position()).isNull();
  }

  private static CompressionCodecName codecOf(File file) throws IOException {
    try (ParquetFileReader reader = ParquetFileReader.open(new LocalInputFile(file.toPath()))) {
      return reader.getFooter().getBlocks().get(0).getColumns().get(0).getCodec();
    }
  }

  private static LeafFileEntry entryWithPosition(String key, long position) {
    return LeafFileEntry.builder()
        .keyValue(key)
        .transformValue(1L)
        .filePath("s3://warehouse/orders/data-0.parquet")
        .position(position)
        .build();
  }

  @Test
  void leafFilesAreGzipCompressedByDefault() throws IOException {
    File file = newFile("leaf-default-codec.parquet");

    try (LeafFileWriter writer = new LeafFileWriter(Files.localOutput(file), STRING_KEY_FIELD)) {
      writer.add(entryWithPosition("abc", 0L));
    }

    assertThat(codecOf(file)).isEqualTo(CompressionCodecName.GZIP);
  }

  @Test
  void leafFileCanBeCompressedWithAnotherCodec() throws IOException {
    File file = newFile("leaf-zstd.parquet");

    try (LeafFileWriter writer =
        new LeafFileWriter(
            Files.localOutput(file),
            ImmutableList.of(STRING_KEY_FIELD),
            LeafFileWriter.DEFAULT_ROW_GROUP_SIZE_BYTES,
            true,
            "zstd")) {
      writer.add(entryWithPosition("abc", 3L));
      writer.add(entryWithPosition("def", 4L));
    }

    assertThat(codecOf(file)).isEqualTo(CompressionCodecName.ZSTD);
    List<LeafFileEntry> entries = LeafFileReader.readAll(Files.localInput(file), STRING_KEY_FIELD);
    assertThat(entries).hasSize(2);
    assertThat(entries.get(0).keyValue()).isEqualTo("abc");
    assertThat(entries.get(1).position()).isEqualTo(4L);
  }

  @Test
  void fileIdsRoundTrip() {
    File file = newFile("leaf-file-ids.parquet");
    try (LeafFileWriter writer =
        new LeafFileWriter(
            Files.localOutput(file),
            ImmutableList.of(STRING_KEY_FIELD),
            LeafFileWriter.DEFAULT_ROW_GROUP_SIZE_BYTES,
            false,
            null,
            true)) {
      writer.add(LeafFileEntry.builder().keyValue("a").transformValue(1L).fileId(0).build());
      writer.add(LeafFileEntry.builder().keyValue("b").transformValue(1L).fileId(39_999).build());
    }

    List<LeafFileEntry> entries = LeafFileReader.readAll(Files.localInput(file), STRING_KEY_FIELD);

    assertThat(entries).extracting(LeafFileEntry::fileId).containsExactly(0, 39_999);
    assertThat(entries).extracting(LeafFileEntry::filePath).containsOnlyNulls();
    assertThat(
            LeafFileReader.readMatching(
                Files.localInput(file),
                STRING_KEY_FIELD,
                Expressions.equal(STRING_KEY_FIELD.name(), "b")))
        .extracting(LeafFileEntry::fileId)
        .containsExactly(39_999);
  }

  @Test
  void pathLeafStillReadsWithTheSameProjection() {
    File file = newFile("leaf-paths.parquet");
    try (LeafFileWriter writer = new LeafFileWriter(Files.localOutput(file), STRING_KEY_FIELD)) {
      writer.add(
          LeafFileEntry.builder()
              .keyValue("a")
              .transformValue(1L)
              .filePath("s3://warehouse/t/data-0.parquet")
              .position(3L)
              .build());
    }

    LeafFileEntry entry = LeafFileReader.readAll(Files.localInput(file), STRING_KEY_FIELD).get(0);

    assertThat(entry.filePath()).isEqualTo("s3://warehouse/t/data-0.parquet");
    assertThat(entry.fileId()).isNull();
  }

  @Test
  void idWriterRejectsAnEntryWithoutAFileId() {
    File file = newFile("leaf-missing-id.parquet");
    try (LeafFileWriter writer =
        new LeafFileWriter(
            Files.localOutput(file),
            ImmutableList.of(STRING_KEY_FIELD),
            LeafFileWriter.DEFAULT_ROW_GROUP_SIZE_BYTES,
            false,
            null,
            true)) {
      assertThatThrownBy(
              () ->
                  writer.add(
                      LeafFileEntry.builder()
                          .keyValue("a")
                          .transformValue(1L)
                          .filePath("s3://warehouse/t/data-0.parquet")
                          .build()))
          .isInstanceOf(IllegalArgumentException.class)
          .hasMessageContaining("file ID");
    }
  }
}
