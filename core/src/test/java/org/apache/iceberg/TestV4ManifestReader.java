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

import static org.apache.iceberg.V4TestHelpers.ADDED_TRACKING;
import static org.apache.iceberg.V4TestHelpers.FILE_SIZE_IN_BYTES;
import static org.apache.iceberg.V4TestHelpers.FORMAT_VERSION_V4;
import static org.apache.iceberg.V4TestHelpers.RECORD_COUNT;
import static org.apache.iceberg.V4TestHelpers.SNAPSHOT_ID;
import static org.apache.iceberg.V4TestHelpers.columnFile;
import static org.apache.iceberg.V4TestHelpers.dataFile;
import static org.apache.iceberg.V4TestHelpers.dataFileWithColumnFiles;
import static org.apache.iceberg.V4TestHelpers.dataFileWithDV;
import static org.apache.iceberg.V4TestHelpers.dataFileWithStats;
import static org.apache.iceberg.V4TestHelpers.deletionVector;
import static org.apache.iceberg.V4TestHelpers.manifestRef;
import static org.apache.iceberg.V4TestHelpers.manifestRefWithColumnFiles;
import static org.apache.iceberg.V4TestHelpers.manifestRefWithStats;
import static org.apache.iceberg.V4TestHelpers.partition;
import static org.apache.iceberg.V4TestHelpers.writeTrackedFiles;
import static org.apache.iceberg.types.Types.NestedField.optional;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.tuple;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Collection;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Consumer;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.inmemory.InMemoryFileIO;
import org.apache.iceberg.io.CloseableIterator;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.metrics.DefaultMetricsContext;
import org.apache.iceberg.metrics.ScanMetrics;
import org.apache.iceberg.mumbling.MumblingTestUtil;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableList;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.relocated.com.google.common.collect.Iterables;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.transforms.Transform;
import org.apache.iceberg.transforms.Transforms;
import org.apache.iceberg.types.TypeUtil;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Named;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.FieldSource;
import org.mockito.Mockito;

class TestV4ManifestReader {
  private static final ManifestFile UNREAD_MANIFEST_FILE = Mockito.mock(ManifestFile.class);

  static {
    Mockito.when(UNREAD_MANIFEST_FILE.path())
        .thenReturn(FileFormat.PARQUET.addExtension("manifest"));
    Mockito.when(UNREAD_MANIFEST_FILE.formatVersion()).thenReturn(4);
    Mockito.when(UNREAD_MANIFEST_FILE.content()).thenReturn(ManifestContent.DATA);
  }

  private static final long MANIFEST_SEQ = 309L;
  private static final long SNAPSHOT_TS = 1_700_000_000_123_456L;
  private static final long MANIFEST_SNAPSHOT_TS = 1_800_000_000_123_456L;
  private static final DeletionVector DV = deletionVector("s3://bucket/dv.puffin");

  private static final ManifestInfo MANIFEST_INFO =
      new ManifestInfoStruct(49, 51, 0, 0, 1, 4_900L, 5_100L, 0L, 0L, 100L, 1L, null, 4);

  private static final Schema TABLE_SCHEMA =
      new Schema(
          optional(1, "id", Types.IntegerType.get()), optional(2, "data", Types.StringType.get()));
  private static final Schema LOCATION_ONLY_SCHEMA = new Schema(TrackedFile.LOCATION);

  private static final PartitionSpec ID_PARTITIONED =
      PartitionSpec.builderFor(TABLE_SCHEMA).withSpecId(1).identity("id").build();
  private static final Types.StructType ID_PARTITIONED_TYPE = ID_PARTITIONED.partitionType();
  private static final Map<Integer, PartitionSpec> ID_PARTITIONING_SPECS =
      ImmutableMap.of(ID_PARTITIONED.specId(), ID_PARTITIONED);

  private static final Types.StructType UNPARTITIONED_TYPE = Types.StructType.of();
  private static final Map<Integer, PartitionSpec> UNPARTITIONED_SPECS =
      ImmutableMap.of(PartitionSpec.unpartitioned().specId(), PartitionSpec.unpartitioned());

  private static final MetricsConfig METRICS_CONFIG =
      MetricsTestUtil.from(ImmutableMap.of(), TABLE_SCHEMA);
  private static final Types.StructType STATS_TYPE =
      StatsUtil.statsWriteSchema(TABLE_SCHEMA, METRICS_CONFIG);
  private static final Types.StructType ID_ONLY_STATS_TYPE =
      Types.StructType.of(STATS_TYPE.field("id"));
  private static final Types.StructType DATA_ONLY_STATS_TYPE =
      Types.StructType.of(STATS_TYPE.field("data"));

  private static final FieldStatsStruct<Integer> ID_STATS =
      new FieldStatsStruct<>(
          STATS_TYPE.fieldType("id").asStructType(), 0, 99, RECORD_COUNT, 0L, 0L, 0L);
  private static final FieldStatsStruct<String> DATA_STATS =
      new FieldStatsStruct<>(
          STATS_TYPE.fieldType("data").asStructType(), "a", "z", RECORD_COUNT, 20L, 0L, 2L);
  private static final ContentStatsStruct CONTENT_STATS = new ContentStatsStruct(STATS_TYPE);

  static {
    CONTENT_STATS.setStats(1, ID_STATS);
    CONTENT_STATS.setStats(2, DATA_STATS);
  }

  private static final Comparator<TrackedFile> FILE_COMPARATOR =
      V4TestComparators.trackedFileStatusOnly(ID_PARTITIONED_TYPE);
  private static final Comparator<TrackedFile> UNPARTITIONED_FILE_COMPARATOR =
      V4TestComparators.trackedFileStatusOnly(UNPARTITIONED_TYPE);
  private static final Comparator<TrackedFile> FILE_AND_TRACKING_COMPARATOR =
      V4TestComparators.trackedFile(UNPARTITIONED_TYPE);

  // shared data files: FILE_A is in partition id=1, FILE_B in partition id=2
  private static final TrackedFile UNPARTITIONED_FILE =
      unpartitionedFileWithoutStats("s3://bucket/table/unpartitioned.parquet");
  private static final TrackedFile FILE_A =
      idPartitionedDataFileWithoutStats("s3://bucket/table/id=1/file-a.parquet", idPartition(1));
  private static final TrackedFile FILE_B =
      idPartitionedDataFileWithoutStats("s3://bucket/table/id=2/file-b.parquet", idPartition(2));
  private static final TrackedFile FILE_C =
      dataFileWithStats("s3://bucket/table/file-c.parquet", CONTENT_STATS);
  private static final TrackedFile FILE_D =
      unpartitionedFileWithoutStats("s3://bucket/table/file-d.parquet");
  private static final TrackedFile DATA_MANIFEST_REF =
      manifestRefWithoutStats(FileContent.DATA_MANIFEST, "s3://bucket/table/data-leaf.parquet");
  private static final TrackedFile DELETE_MANIFEST_REF =
      manifestRefWithoutStats(FileContent.DELETE_MANIFEST, "s3://bucket/table/delete-leaf.parquet");
  private static final TrackedFile DATA_MANIFEST_WITH_STATS_REF =
      manifestRefWithStats(
          FileContent.DATA_MANIFEST,
          "s3://bucket/table/metadata/data-leaf-stats.parquet",
          CONTENT_STATS,
          MANIFEST_INFO);

  private static final List<FileFormat> MANIFEST_FORMATS =
      ImmutableList.of(FileFormat.AVRO, FileFormat.PARQUET);

  // each manifest format with no row filter and with a filter a file without stats may match
  private static final List<Arguments> FORMATS_AND_FILTERS =
      ImmutableList.of(
          Arguments.of(FileFormat.AVRO, Expressions.alwaysTrue()),
          Arguments.of(FileFormat.AVRO, Expressions.equal("id", 1)),
          Arguments.of(FileFormat.PARQUET, Expressions.alwaysTrue()),
          Arguments.of(FileFormat.PARQUET, Expressions.equal("id", 1)));

  private static final InMemoryFileIO IO = new InMemoryFileIO();

  static {
    // avoid failing that file doesn't exist for tests that do not read
    IO.addFile(UNREAD_MANIFEST_FILE.path(), new byte[0]);
  }

  private static final ColumnFile COLUMN_FILE_1 =
      columnFile(
          "s3a://bucket/column_file_1.parquet",
          Set.of(1, 3),
          ByteBuffer.wrap(new byte[] {1, 2, 3}));
  private static final ColumnFile COLUMN_FILE_2 =
      columnFile(
          "s3a://bucket/column_file_2.parquet",
          Set.of(2),
          ByteBuffer.wrap(new byte[] {1, 2, 3, 4}));
  private static final List<ColumnFile> COLUMN_FILES =
      ImmutableList.of(COLUMN_FILE_1, COLUMN_FILE_2);

  @ParameterizedTest
  @FieldSource("MANIFEST_FORMATS")
  public void readDataFile(FileFormat format) throws IOException {
    TrackedFile file =
        new TrackedFileStruct(
            ADDED_TRACKING,
            FileContent.DATA,
            "s3://bucket/data/file.parquet",
            FileFormat.PARQUET,
            RECORD_COUNT,
            FILE_SIZE_IN_BYTES,
            ID_PARTITIONED.specId(),
            idPartition(7),
            CONTENT_STATS,
            true, // tight stats
            SortOrder.unsorted().orderId(),
            DV,
            null, // manifest info
            ByteBuffer.wrap(new byte[] {1, 2, 3}), // key metadata
            ImmutableList.of(50L, 100L),
            COLUMN_FILES);

    ManifestFile manifest = writeManifest(format, ID_PARTITIONED_TYPE, file);

    V4ManifestReader.Builder builder =
        V4ManifestReader.builder(manifest, IO, TABLE_SCHEMA, ID_PARTITIONING_SPECS)
            .metricsConfig(METRICS_CONFIG);
    TrackedFile actual = readOne(builder);

    assertThat(actual).usingComparator(FILE_COMPARATOR).isEqualTo(file);
  }

  @ParameterizedTest
  @FieldSource("MANIFEST_FORMATS")
  public void readForScanPlanningDoesNotCopyStats(FileFormat format) throws IOException {
    TrackedFile file =
        new TrackedFileStruct(
            ADDED_TRACKING,
            FileContent.DATA,
            "s3://bucket/data/file.parquet",
            FileFormat.PARQUET,
            RECORD_COUNT,
            FILE_SIZE_IN_BYTES,
            ID_PARTITIONED.specId(),
            idPartition(7),
            CONTENT_STATS,
            true, // tight stats
            SortOrder.unsorted().orderId(),
            DV,
            null, // manifest info
            ByteBuffer.wrap(new byte[] {1, 2, 3}), // key metadata
            ImmutableList.of(50L, 100L),
            COLUMN_FILES);

    ManifestFile manifest = writeManifest(format, ID_PARTITIONED_TYPE, file);

    V4ManifestReader.Builder builder =
        V4ManifestReader.builder(manifest, IO, TABLE_SCHEMA, ID_PARTITIONING_SPECS)
            .forScanPlanning()
            .metricsConfig(METRICS_CONFIG);
    TrackedFile actual = readOne(builder);

    assertThat(actual).usingComparator(FILE_COMPARATOR).isEqualTo(file.copyWithoutStats());
  }

  @ParameterizedTest
  @FieldSource("MANIFEST_FORMATS")
  public void readForScanPlanningCopiesRequestedStats(FileFormat format) throws IOException {
    int idFieldId = TABLE_SCHEMA.findField("id").fieldId();
    TrackedFile file =
        new TrackedFileStruct(
            ADDED_TRACKING,
            FileContent.DATA,
            "s3://bucket/data/file.parquet",
            FileFormat.PARQUET,
            RECORD_COUNT,
            FILE_SIZE_IN_BYTES,
            ID_PARTITIONED.specId(),
            idPartition(7),
            CONTENT_STATS,
            false, // tight stats
            SortOrder.unsorted().orderId(),
            DV,
            null, // manifest info
            ByteBuffer.wrap(new byte[] {1, 2, 3}), // key metadata
            ImmutableList.of(50L, 100L),
            COLUMN_FILES);

    ManifestFile manifest = writeManifest(format, ID_PARTITIONED_TYPE, file);

    V4ManifestReader.Builder builder =
        V4ManifestReader.builder(manifest, IO, TABLE_SCHEMA, ID_PARTITIONING_SPECS)
            .forScanPlanning()
            .metricsConfig(METRICS_CONFIG)
            .projectStats(idFieldId);
    TrackedFile actual = readOne(builder);

    assertThat(actual)
        .usingComparator(FILE_COMPARATOR)
        .isEqualTo(file.copyWithStats(Set.of(idFieldId)));
  }

  @ParameterizedTest
  @FieldSource("MANIFEST_FORMATS")
  public void readManifestFile(FileFormat format) throws IOException {
    TrackedFile manifestRef =
        new TrackedFileStruct(
            ADDED_TRACKING,
            FileContent.DATA_MANIFEST,
            "s3://bucket/leaf-manifest.parquet",
            FileFormat.PARQUET,
            RECORD_COUNT,
            FILE_SIZE_IN_BYTES,
            null, // spec id
            null, // partition
            CONTENT_STATS,
            false, // tight stats
            null, // sort order id
            null, // dv
            MANIFEST_INFO,
            ByteBuffer.wrap(new byte[] {1, 2, 3}), // key metadata
            null, // split offsets
            COLUMN_FILES);

    ManifestFile manifest = writeManifest(format, ID_PARTITIONED_TYPE, manifestRef);

    V4ManifestReader.Builder builder =
        V4ManifestReader.builder(manifest, IO, TABLE_SCHEMA, ID_PARTITIONING_SPECS)
            .metricsConfig(METRICS_CONFIG);
    TrackedFile actual = readOne(builder);

    assertThat(actual).usingComparator(FILE_COMPARATOR).isEqualTo(manifestRef);
  }

  @ParameterizedTest
  @FieldSource("MANIFEST_FORMATS")
  public void statusFilter(FileFormat format) throws IOException {
    List<TrackedFile> files =
        List.of(
            dataFile(
                new TrackingStruct(
                    EntryStatus.ADDED, 42L, null, null, null, null, null, null, null),
                "s3://bucket/added.parquet"),
            dataFile(
                new TrackingStruct(
                    EntryStatus.MODIFIED, 40L, 5L, 5L, 42L, 5_000L, null, null, SNAPSHOT_TS),
                "s3://bucket/modified.parquet"),
            dataFile(
                new TrackingStruct(
                    EntryStatus.DELETED, 42L, 2L, 2L, null, 1_000L, null, null, SNAPSHOT_TS),
                "s3://bucket/deleted.parquet"),
            dataFile(
                new TrackingStruct(
                    EntryStatus.EXISTING, 38L, 4L, 4L, null, 3_000L, null, null, SNAPSHOT_TS),
                "s3://bucket/existing.parquet"),
            dataFile(
                new TrackingStruct(
                    EntryStatus.REPLACED, 42L, 2L, 2L, 40L, 2_000L, null, null, SNAPSHOT_TS),
                "s3://bucket/replaced.parquet"));

    ManifestFile manifest = writeManifest(format, UNPARTITIONED_TYPE, files);
    when(manifest.firstRowId()).thenReturn(10_000L);

    List<TrackedFile> expectedFiles =
        List.of(
            // inherits seq number and assigned first row ID
            dataFile(
                new TrackingStruct(
                    EntryStatus.ADDED,
                    42L, // snapshotId
                    MANIFEST_SEQ,
                    MANIFEST_SEQ,
                    null, // modifiedSnapshotId
                    10_000L, // firstRowId
                    null, // deletedPositions
                    null, // replacedPositions
                    MANIFEST_SNAPSHOT_TS),
                "s3://bucket/added.parquet"),
            dataFile(
                new TrackingStruct(
                    EntryStatus.MODIFIED, 40L, 5L, 5L, 42L, 5_000L, null, null, SNAPSHOT_TS),
                "s3://bucket/modified.parquet"),
            dataFile(
                new TrackingStruct(
                    EntryStatus.DELETED, 42L, 2L, 2L, null, 1_000L, null, null, SNAPSHOT_TS),
                "s3://bucket/deleted.parquet"),
            dataFile(
                new TrackingStruct(
                    EntryStatus.EXISTING, 38L, 4L, 4L, null, 3_000L, null, null, SNAPSHOT_TS),
                "s3://bucket/existing.parquet"),
            dataFile(
                new TrackingStruct(
                    EntryStatus.REPLACED, 42L, 2L, 2L, 40L, 2_000L, null, null, SNAPSHOT_TS),
                "s3://bucket/replaced.parquet"));

    V4ManifestReader.Builder builder =
        V4ManifestReader.builder(manifest, IO, TABLE_SCHEMA, UNPARTITIONED_SPECS)
            .metricsConfig(METRICS_CONFIG);

    List<TrackedFile> liveFiles = read(builder);
    assertThat(liveFiles)
        .usingComparatorForType(FILE_AND_TRACKING_COMPARATOR, TrackedFile.class)
        .containsExactly(expectedFiles.get(0), expectedFiles.get(1), expectedFiles.get(3));
  }

  @ParameterizedTest
  @FieldSource("MANIFEST_FORMATS")
  public void mdvFilter(FileFormat format) throws IOException {
    List<TrackedFile> files =
        List.of(
            dataFile(
                new TrackingStruct(
                    EntryStatus.ADDED, 42L, null, null, null, null, null, null, null),
                "s3://bucket/added.parquet"),
            dataFile(
                new TrackingStruct(
                    EntryStatus.MODIFIED, 40L, 5L, 5L, 42L, 5_000L, null, null, SNAPSHOT_TS),
                "s3://bucket/modified.parquet"),
            dataFile(
                new TrackingStruct(
                    EntryStatus.DELETED, 42L, 2L, 2L, null, 1_000L, null, null, SNAPSHOT_TS),
                "s3://bucket/deleted.parquet"),
            dataFile(
                new TrackingStruct(
                    EntryStatus.EXISTING, 38L, 4L, 4L, null, 3_000L, null, null, SNAPSHOT_TS),
                "s3://bucket/existing.parquet"),
            dataFile(
                new TrackingStruct(
                    EntryStatus.REPLACED, 42L, 2L, 2L, 40L, 2_000L, null, null, SNAPSHOT_TS),
                "s3://bucket/replaced.parquet"));

    ManifestFile manifest = writeManifest(format, UNPARTITIONED_TYPE, files);

    // this bitmap deletes a MODIFIED entry and an already DELETED entry
    when(manifest.manifestDeletionVector())
        .thenReturn(MumblingTestUtil.bitmap(MumblingTestUtil.sparse(1, 2)));
    when(manifest.firstRowId()).thenReturn(10_000L);

    List<TrackedFile> expectedFiles =
        List.of(
            // inherits seq number and assigned first row ID
            dataFile(
                new TrackingStruct(
                    EntryStatus.ADDED,
                    42L, // snapshotId
                    MANIFEST_SEQ,
                    MANIFEST_SEQ,
                    null, // modifiedSnapshotId
                    10_000L, // firstRowId
                    null, // deletedPositions
                    null, // replacedPositions
                    MANIFEST_SNAPSHOT_TS),
                "s3://bucket/added.parquet"),
            // status changed to DELETED, delete snapshot ID is unknown
            dataFile(
                new TrackingStruct(
                    EntryStatus.DELETED, null, 5L, 5L, 42L, 5_000L, null, null, null),
                "s3://bucket/modified.parquet"),
            // status already DELETED, no modification
            dataFile(
                new TrackingStruct(
                    EntryStatus.DELETED, 42L, 2L, 2L, null, 1_000L, null, null, SNAPSHOT_TS),
                "s3://bucket/deleted.parquet"),
            dataFile(
                new TrackingStruct(
                    EntryStatus.EXISTING, 38L, 4L, 4L, null, 3_000L, null, null, SNAPSHOT_TS),
                "s3://bucket/existing.parquet"),
            dataFile(
                new TrackingStruct(
                    EntryStatus.REPLACED, 42L, 2L, 2L, 40L, 2_000L, null, null, SNAPSHOT_TS),
                "s3://bucket/replaced.parquet"));

    V4ManifestReader.Builder builder =
        V4ManifestReader.builder(manifest, IO, TABLE_SCHEMA, UNPARTITIONED_SPECS)
            .metricsConfig(METRICS_CONFIG);

    List<TrackedFile> liveFiles = read(builder);
    assertThat(liveFiles)
        .usingComparatorForType(FILE_AND_TRACKING_COMPARATOR, TrackedFile.class)
        .containsExactly(expectedFiles.get(0), expectedFiles.get(3));
  }

  @ParameterizedTest
  @FieldSource("MANIFEST_FORMATS")
  public void changesEmitsWrittenStatusesAndDropsExisting(FileFormat format) throws IOException {
    List<TrackedFile> files =
        List.of(
            dataFile(
                new TrackingStruct(
                    EntryStatus.ADDED, 42L, null, null, null, null, null, null, null),
                "s3://bucket/added.parquet"),
            dataFile(
                new TrackingStruct(
                    EntryStatus.MODIFIED, 40L, 5L, 5L, 42L, 5_000L, null, null, null),
                "s3://bucket/modified.parquet"),
            dataFile(
                new TrackingStruct(
                    EntryStatus.DELETED, 42L, 2L, 2L, null, 1_000L, null, null, null),
                "s3://bucket/deleted.parquet"),
            dataFile(
                new TrackingStruct(
                    EntryStatus.EXISTING, 38L, 4L, 4L, null, 3_000L, null, null, null),
                "s3://bucket/existing.parquet"),
            dataFile(
                new TrackingStruct(
                    EntryStatus.REPLACED, 42L, 2L, 2L, 40L, 2_000L, null, null, null),
                "s3://bucket/replaced.parquet"));

    ManifestFile manifest = writeManifest(format, UNPARTITIONED_TYPE, files);
    when(manifest.firstRowId()).thenReturn(10_000L);

    // added, modified, deleted, and replaced entries are emitted; the unchanged existing entry
    // is dropped since no position bitmap marks it as a change
    List<TrackedFile> expected =
        List.of(
            dataFile(
                new TrackingStruct(
                    EntryStatus.ADDED,
                    42L,
                    MANIFEST_SEQ,
                    MANIFEST_SEQ,
                    null,
                    10_000L,
                    null,
                    null,
                    MANIFEST_SNAPSHOT_TS),
                "s3://bucket/added.parquet"),
            dataFile(
                new TrackingStruct(
                    EntryStatus.MODIFIED,
                    40L,
                    5L,
                    5L,
                    42L,
                    5_000L,
                    null,
                    null,
                    MANIFEST_SNAPSHOT_TS),
                "s3://bucket/modified.parquet"),
            dataFile(
                new TrackingStruct(
                    EntryStatus.DELETED, 42L, 2L, 2L, null, 1_000L, null, null, null),
                "s3://bucket/deleted.parquet"),
            dataFile(
                new TrackingStruct(
                    EntryStatus.REPLACED, 42L, 2L, 2L, 40L, 2_000L, null, null, null),
                "s3://bucket/replaced.parquet"));

    V4ManifestReader.Builder builder =
        V4ManifestReader.changes(manifest, SNAPSHOT_ID, IO, TABLE_SCHEMA, UNPARTITIONED_SPECS);

    assertThat(read(builder))
        .usingComparatorForType(FILE_AND_TRACKING_COMPARATOR, TrackedFile.class)
        .containsExactly(expected.get(0), expected.get(1), expected.get(2), expected.get(3));
  }

  @ParameterizedTest
  @FieldSource("MANIFEST_FORMATS")
  public void changesScopesPhysicalNonLiveEntriesToSnapshot(FileFormat format) throws IOException {
    List<TrackedFile> files =
        List.of(
            dataFile(
                new TrackingStruct(
                    EntryStatus.DELETED, 99L, 4L, 4L, null, 3_000L, null, null, null),
                "s3://bucket/deleted-now.parquet"),
            dataFile(
                new TrackingStruct(
                    EntryStatus.DELETED, 40L, 2L, 2L, null, 2_000L, null, null, null),
                "s3://bucket/deleted-earlier.parquet"),
            dataFile(
                new TrackingStruct(
                    EntryStatus.REPLACED, 40L, 3L, 3L, 38L, 1_000L, null, null, null),
                "s3://bucket/replaced-earlier.parquet"));

    ManifestFile manifest = writeManifest(format, UNPARTITIONED_TYPE, files);
    when(manifest.firstRowId()).thenReturn(10_000L);
    when(manifest.snapshotId()).thenReturn(99L);

    TrackedFile expected =
        dataFile(
            new TrackingStruct(EntryStatus.DELETED, 99L, 4L, 4L, null, 3_000L, null, null, null),
            "s3://bucket/deleted-now.parquet");

    V4ManifestReader.Builder builder =
        V4ManifestReader.changes(manifest, 99L, IO, TABLE_SCHEMA, UNPARTITIONED_SPECS);

    assertThat(read(builder))
        .as("only non-live entries from the snapshot being read are emitted")
        .usingComparatorForType(FILE_AND_TRACKING_COMPARATOR, TrackedFile.class)
        .containsExactly(expected);
  }

  @ParameterizedTest
  @FieldSource("FORMATS_AND_FILTERS")
  public void changesDropsEmptyDataFiles(FileFormat format, Expression filter) throws IOException {
    TrackedFile emptyData =
        new TrackedFileStruct(
            new TrackingStruct(
                EntryStatus.ADDED, SNAPSHOT_ID, 5L, 5L, null, 7_000L, null, null, null),
            FileContent.DATA,
            "s3://bucket/empty.parquet",
            FileFormat.PARQUET,
            0L, // record count
            FILE_SIZE_IN_BYTES,
            null, // spec id
            null, // partition
            null, // content stats
            false, // tight stats
            null, // sort order id
            null, // dv
            null, // manifest info
            null, // key metadata
            null, // split offsets
            null); // column files
    TrackedFile emptyManifestRef =
        new TrackedFileStruct(
            new TrackingStruct(
                EntryStatus.ADDED, SNAPSHOT_ID, 5L, 5L, null, null, null, null, null),
            FileContent.DATA_MANIFEST,
            "s3://bucket/leaf.parquet",
            FileFormat.PARQUET,
            0L, // record count
            FILE_SIZE_IN_BYTES,
            null, // spec id
            null, // partition
            null, // content stats
            false, // tight stats
            null, // sort order id
            null, // dv
            new ManifestInfoStruct(0, 0, 0, 0, 0, 0L, 0L, 0L, 0L, 0L, 5L, null, FORMAT_VERSION_V4),
            null, // key metadata
            null, // split offsets
            null); // column files

    ManifestFile manifest =
        writeManifest(format, UNPARTITIONED_TYPE, List.of(emptyData, emptyManifestRef));
    when(manifest.firstRowId()).thenReturn(10_000L);

    V4ManifestReader.Builder builder =
        V4ManifestReader.changes(manifest, SNAPSHOT_ID, IO, TABLE_SCHEMA, UNPARTITIONED_SPECS)
            .filter(filter);

    // an empty data file carries no change, but a manifest reference is kept regardless of count
    assertThat(read(builder))
        .extracting(TrackedFile::location)
        .containsExactly("s3://bucket/leaf.parquet");
  }

  @ParameterizedTest
  @FieldSource("MANIFEST_FORMATS")
  public void changesOverridesPhysicalLiveStatusWithBitmaps(FileFormat format) throws IOException {
    List<TrackedFile> files =
        List.of(
            dataFile(
                new TrackingStruct(EntryStatus.ADDED, 42L, 5L, 5L, null, 5_000L, null, null, null),
                "s3://bucket/added-then-deleted.parquet"),
            dataFile(
                new TrackingStruct(
                    EntryStatus.MODIFIED, 40L, 6L, 6L, 42L, 6_000L, null, null, null),
                "s3://bucket/modified-then-replaced.parquet"),
            dataFile(
                new TrackingStruct(EntryStatus.ADDED, 42L, 7L, 7L, null, 7_000L, null, null, null),
                "s3://bucket/added-still-live.parquet"),
            dataFile(
                new TrackingStruct(
                    EntryStatus.MODIFIED, 35L, 8L, 8L, 40L, 8_000L, null, null, null),
                "s3://bucket/modified-earlier.parquet"));

    ManifestFile manifest = writeManifest(format, UNPARTITIONED_TYPE, files);
    when(manifest.firstRowId()).thenReturn(10_000L);

    ManifestBitmap deletedPositions = positions(0);
    ManifestBitmap replacedPositions = positions(1);
    when(manifest.tracking())
        .thenReturn(
            new TrackingStruct(
                EntryStatus.MODIFIED,
                SNAPSHOT_ID,
                MANIFEST_SEQ,
                MANIFEST_SEQ,
                99L,
                null,
                deletedPositions,
                replacedPositions,
                null));

    List<TrackedFile> expected =
        List.of(
            // physical ADDED overridden to DELETED, stamped with the snapshot being read
            dataFile(
                new TrackingStruct(
                    EntryStatus.DELETED,
                    99L,
                    5L,
                    5L,
                    null,
                    5_000L,
                    null,
                    null,
                    MANIFEST_SNAPSHOT_TS),
                "s3://bucket/added-then-deleted.parquet"),
            // physical MODIFIED overridden to REPLACED, keeping its modified snapshot ID
            dataFile(
                new TrackingStruct(
                    EntryStatus.REPLACED,
                    99L,
                    6L,
                    6L,
                    42L,
                    6_000L,
                    null,
                    null,
                    MANIFEST_SNAPSHOT_TS),
                "s3://bucket/modified-then-replaced.parquet"));

    V4ManifestReader.Builder builder =
        V4ManifestReader.changes(manifest, 99L, IO, TABLE_SCHEMA, UNPARTITIONED_SPECS);

    assertThat(read(builder))
        .as("unmarked entries that did not change in the snapshot are dropped")
        .usingComparatorForType(FILE_AND_TRACKING_COMPARATOR, TrackedFile.class)
        .containsExactly(expected.get(0), expected.get(1));
  }

  @ParameterizedTest
  @FieldSource("MANIFEST_FORMATS")
  public void changesInheritsBeforeReclassifying(FileFormat format) throws IOException {
    List<TrackedFile> files =
        List.of(
            dataFile(
                new TrackingStruct(
                    EntryStatus.ADDED, null, null, null, null, null, null, null, null),
                "s3://bucket/added-deleted-0.parquet"),
            dataFile(
                new TrackingStruct(
                    EntryStatus.ADDED, null, null, null, null, null, null, null, null),
                "s3://bucket/added-deleted-1.parquet"));

    ManifestFile manifest = writeManifest(format, UNPARTITIONED_TYPE, files);
    when(manifest.firstRowId()).thenReturn(10_000L);
    ManifestBitmap deletedPositions = positions(0, 1);
    when(manifest.tracking())
        .thenReturn(
            new TrackingStruct(
                EntryStatus.MODIFIED,
                SNAPSHOT_ID,
                MANIFEST_SEQ,
                MANIFEST_SEQ,
                99L,
                null,
                deletedPositions,
                null,
                null));

    List<TrackedFile> expected =
        List.of(
            dataFile(
                new TrackingStruct(
                    EntryStatus.DELETED,
                    99L,
                    MANIFEST_SEQ,
                    MANIFEST_SEQ,
                    null,
                    10_000L,
                    null,
                    null,
                    MANIFEST_SNAPSHOT_TS),
                "s3://bucket/added-deleted-0.parquet"),
            dataFile(
                new TrackingStruct(
                    EntryStatus.DELETED,
                    99L,
                    MANIFEST_SEQ,
                    MANIFEST_SEQ,
                    null,
                    10_000L + RECORD_COUNT,
                    null,
                    null,
                    MANIFEST_SNAPSHOT_TS),
                "s3://bucket/added-deleted-1.parquet"));

    V4ManifestReader.Builder builder =
        V4ManifestReader.changes(manifest, 99L, IO, TABLE_SCHEMA, UNPARTITIONED_SPECS);

    assertThat(read(builder))
        .usingComparatorForType(FILE_AND_TRACKING_COMPARATOR, TrackedFile.class)
        .containsExactly(expected.get(0), expected.get(1));
  }

  @ParameterizedTest
  @FieldSource("MANIFEST_FORMATS")
  public void changesPreservesManifestPositionWhenReclassifying(FileFormat format)
      throws IOException {
    ManifestFile manifest =
        writeManifest(
            format,
            UNPARTITIONED_TYPE,
            List.of(
                dataFile(
                    new TrackingStruct(
                        EntryStatus.EXISTING, 37L, 2L, 2L, null, 2_000L, null, null, null),
                    "s3://bucket/unchanged.parquet"),
                dataFile(
                    new TrackingStruct(
                        EntryStatus.EXISTING, 38L, 4L, 4L, null, 3_000L, null, null, null),
                    "s3://bucket/reclassified.parquet")));
    when(manifest.firstRowId()).thenReturn(10_000L);
    ManifestBitmap deletedPositions = positions(1);
    when(manifest.tracking())
        .thenReturn(
            new TrackingStruct(
                EntryStatus.MODIFIED,
                SNAPSHOT_ID,
                MANIFEST_SEQ, // dataSequenceNumber
                MANIFEST_SEQ, // fileSequenceNumber
                99L, // modifiedSnapshotId
                null, // firstRowId
                deletedPositions,
                null, // replacedPositions
                null)); // snapshotTimestampMicros

    V4ManifestReader.Builder builder =
        V4ManifestReader.changes(manifest, 99L, IO, TABLE_SCHEMA, UNPARTITIONED_SPECS);

    Tracking tracking = readOne(builder).tracking();
    assertThat(tracking.status()).isEqualTo(EntryStatus.DELETED);
    assertThat(tracking.manifestPos())
        .as("reclassified entry keeps its manifest position")
        .isEqualTo(1L);
  }

  @ParameterizedTest
  @FieldSource("MANIFEST_FORMATS")
  public void changesReadsLeafThroughModifiedRootReference(FileFormat format) throws IOException {
    List<TrackedFile> leafFiles =
        List.of(
            // position 0: unchanged
            dataFile(
                new TrackingStruct(
                    EntryStatus.EXISTING, 37L, 2L, 2L, null, 1_000L, null, null, null),
                "s3://bucket/unchanged.parquet"),
            // position 1: deleted in snapshot 99
            dataFile(
                new TrackingStruct(EntryStatus.ADDED, 30L, 3L, 3L, null, 1_100L, null, null, null),
                "s3://bucket/deleted.parquet"),
            // position 2: replaced in snapshot 99
            dataFile(
                new TrackingStruct(
                    EntryStatus.MODIFIED, 30L, 3L, 3L, 40L, 1_200L, null, null, null),
                "s3://bucket/replaced.parquet"),
            // position 3: removed by the manifest DV in an earlier snapshot
            dataFile(
                new TrackingStruct(
                    EntryStatus.EXISTING, 37L, 2L, 2L, null, 1_300L, null, null, null),
                "s3://bucket/removed-earlier.parquet"));
    String leafLocation =
        format.addExtension("s3://bucket/table/metadata/leaf-" + System.nanoTime());
    OutputFile leafFile =
        writeTrackedFiles(
            IO.newOutputFile(leafLocation), format, UNPARTITIONED_TYPE, STATS_TYPE, leafFiles);

    ManifestInfo leafInfo =
        ManifestInfoStruct.builder()
            .addedFilesCount(1)
            .existingFilesCount(2)
            .deletedFilesCount(0)
            .replacedFilesCount(0)
            .modifiedFilesCount(1)
            .addedRowsCount(RECORD_COUNT)
            .existingRowsCount(2 * RECORD_COUNT)
            .deletedRowsCount(0L)
            .replacedRowsCount(0L)
            .modifiedRowsCount(RECORD_COUNT)
            .minSequenceNumber(2L)
            .dv(positions(1, 2, 3))
            .formatVersion(FORMAT_VERSION_V4)
            .build();
    TrackedFile reference =
        new TrackedFileStruct(
            new TrackingStruct(
                EntryStatus.MODIFIED,
                30L, // snapshotId
                3L, // dataSequenceNumber
                3L, // fileSequenceNumber
                99L, // modifiedSnapshotId
                1_000L, // firstRowId
                positions(1), // deletedPositions
                positions(2), // replacedPositions
                null), // snapshotTimestampMicros
            FileContent.DATA_MANIFEST,
            leafFile.location(),
            format,
            leafFiles.size(),
            FILE_SIZE_IN_BYTES,
            null, // spec id
            null, // partition
            null, // content stats
            false, // tight stats
            null, // sort order id
            null, // dv
            leafInfo,
            null, // key metadata
            null, // split offsets
            null); // column files

    ManifestFile root = writeManifest(format, UNPARTITIONED_TYPE, List.of(reference));
    when(root.snapshotId()).thenReturn(99L);
    when(root.firstRowId()).thenReturn(10_000L);

    TrackedFile changedReference =
        readOne(V4ManifestReader.changes(root, 99L, IO, TABLE_SCHEMA, UNPARTITIONED_SPECS));
    ManifestFile leaf = TrackedFileAdapters.asManifestFile(changedReference);
    assertThat(leaf.manifestDeletionVector().buffer())
        .as("the root read keeps the reference's cumulative manifest DV")
        .isEqualTo(leafInfo.manifestDeletionVector().buffer());

    List<TrackedFile> expected =
        List.of(
            dataFile(
                new TrackingStruct(
                    EntryStatus.DELETED,
                    99L,
                    3L,
                    3L,
                    null,
                    1_100L,
                    null,
                    null,
                    MANIFEST_SNAPSHOT_TS),
                "s3://bucket/deleted.parquet"),
            dataFile(
                new TrackingStruct(
                    EntryStatus.REPLACED,
                    99L,
                    3L,
                    3L,
                    40L,
                    1_200L,
                    null,
                    null,
                    MANIFEST_SNAPSHOT_TS),
                "s3://bucket/replaced.parquet"));

    assertThat(read(V4ManifestReader.changes(leaf, 99L, IO, TABLE_SCHEMA, UNPARTITIONED_SPECS)))
        .as("only the changes the root reference records for the snapshot are emitted")
        .usingComparatorForType(FILE_AND_TRACKING_COMPARATOR, TrackedFile.class)
        .containsExactly(expected.get(0), expected.get(1));
  }

  @ParameterizedTest
  @FieldSource("MANIFEST_FORMATS")
  public void changesEmitsLiveEntriesOfDeletedReference(FileFormat format) throws IOException {
    long deletionSnapshotId = 99L;
    List<TrackedFile> files =
        List.of(
            // position 0: live and not removed by the manifest DV, so deleted with the manifest
            dataFile(
                new TrackingStruct(EntryStatus.ADDED, 42L, 5L, 5L, null, 5_000L, null, null, null),
                "s3://bucket/live-a.parquet"),
            // position 1: live but removed earlier by the cumulative manifest DV, so not a change
            dataFile(
                new TrackingStruct(
                    EntryStatus.EXISTING, 40L, 2L, 2L, null, 1_000L, null, null, null),
                "s3://bucket/removed-by-mdv.parquet"),
            // position 2: already deleted in an earlier snapshot, so not a change
            dataFile(
                new TrackingStruct(
                    EntryStatus.DELETED, 40L, 3L, 3L, null, 2_000L, null, null, null),
                "s3://bucket/deleted-earlier.parquet"),
            // position 3: live and not removed by the manifest DV, so deleted with the manifest
            dataFile(
                new TrackingStruct(EntryStatus.ADDED, 42L, 7L, 7L, null, 7_000L, null, null, null),
                "s3://bucket/live-b.parquet"),
            // position 4: a modified file with a row-level DV, live and not removed, so deleted
            // with the manifest while keeping its modification snapshot and deletion vector
            dataFileWithDV(
                new TrackingStruct(
                    EntryStatus.MODIFIED, 42L, 8L, 8L, 41L, 8_000L, null, null, null),
                "s3://bucket/modified-with-dv.parquet",
                DV));

    ManifestFile manifest = writeManifest(format, UNPARTITIONED_TYPE, files);
    when(manifest.firstRowId()).thenReturn(10_000L);
    when(manifest.snapshotId()).thenReturn(deletionSnapshotId);
    when(manifest.tracking())
        .thenReturn(
            new TrackingStruct(
                EntryStatus.DELETED,
                deletionSnapshotId,
                MANIFEST_SEQ,
                MANIFEST_SEQ,
                null,
                null,
                null, // deleted positions
                positions(4), // replaced positions
                null)); // snapshot timestamp
    when(manifest.manifestDeletionVector())
        .thenReturn(MumblingTestUtil.bitmap(MumblingTestUtil.sparse(1)));

    List<TrackedFile> expected =
        List.of(
            dataFile(
                new TrackingStruct(
                    EntryStatus.DELETED,
                    deletionSnapshotId,
                    5L,
                    5L,
                    null,
                    5_000L,
                    null,
                    null,
                    MANIFEST_SNAPSHOT_TS),
                "s3://bucket/live-a.parquet"),
            dataFile(
                new TrackingStruct(
                    EntryStatus.DELETED,
                    deletionSnapshotId,
                    7L,
                    7L,
                    null,
                    7_000L,
                    null,
                    null,
                    MANIFEST_SNAPSHOT_TS),
                "s3://bucket/live-b.parquet"),
            dataFileWithDV(
                new TrackingStruct(
                    EntryStatus.DELETED,
                    deletionSnapshotId,
                    8L,
                    8L,
                    41L,
                    8_000L,
                    null,
                    null,
                    MANIFEST_SNAPSHOT_TS),
                "s3://bucket/modified-with-dv.parquet",
                DV));

    V4ManifestReader.Builder builder =
        V4ManifestReader.changes(
            manifest, deletionSnapshotId, IO, TABLE_SCHEMA, UNPARTITIONED_SPECS);

    assertThat(read(builder))
        .as("every surviving entry is deleted, ignoring stale change bitmaps")
        .usingComparatorForType(FILE_AND_TRACKING_COMPARATOR, TrackedFile.class)
        .containsExactly(expected.get(0), expected.get(1), expected.get(2));
  }

  @ParameterizedTest
  @FieldSource("MANIFEST_FORMATS")
  public void changesEmitsAllLiveEntriesWithoutManifestDV(FileFormat format) throws IOException {
    long deletionSnapshotId = 77L;
    List<TrackedFile> files =
        List.of(
            dataFile(
                new TrackingStruct(EntryStatus.ADDED, 42L, 5L, 5L, null, 5_000L, null, null, null),
                "s3://bucket/live.parquet"),
            dataFile(
                new TrackingStruct(
                    EntryStatus.DELETED, 40L, 3L, 3L, null, 2_000L, null, null, null),
                "s3://bucket/deleted-earlier.parquet"));

    ManifestFile manifest = writeManifest(format, UNPARTITIONED_TYPE, files);
    when(manifest.firstRowId()).thenReturn(10_000L);
    when(manifest.snapshotId()).thenReturn(deletionSnapshotId);
    when(manifest.tracking())
        .thenReturn(
            new TrackingStruct(
                EntryStatus.DELETED,
                deletionSnapshotId,
                MANIFEST_SEQ,
                MANIFEST_SEQ,
                null,
                null,
                null,
                null,
                null));

    TrackedFile expected =
        dataFile(
            new TrackingStruct(
                EntryStatus.DELETED,
                deletionSnapshotId,
                5L,
                5L,
                null,
                5_000L,
                null,
                null,
                MANIFEST_SNAPSHOT_TS),
            "s3://bucket/live.parquet");

    V4ManifestReader.Builder builder =
        V4ManifestReader.changes(
            manifest, deletionSnapshotId, IO, TABLE_SCHEMA, UNPARTITIONED_SPECS);

    assertThat(read(builder))
        .as("every live entry is deleted when there is no manifest DV")
        .usingComparatorForType(FILE_AND_TRACKING_COMPARATOR, TrackedFile.class)
        .containsExactly(expected);
  }

  @ParameterizedTest
  @FieldSource("MANIFEST_FORMATS")
  public void changesFiltersDataFilesByStats(FileFormat format) throws IOException {
    // FILE_C has stats {id in [0, 99]}, FILE_D has no stats; both are added in the read snapshot
    ManifestFile manifest =
        writeManifest(format, UNPARTITIONED_TYPE, ImmutableList.of(FILE_C, FILE_D));

    V4ManifestReader.Builder builder =
        V4ManifestReader.changes(manifest, SNAPSHOT_ID, IO, TABLE_SCHEMA, UNPARTITIONED_SPECS)
            .filter(Expressions.equal("id", 105));

    assertThat(read(builder))
        .usingComparatorForType(FILE_COMPARATOR, TrackedFile.class)
        .containsExactly(FILE_D);
  }

  @ParameterizedTest
  @FieldSource("MANIFEST_FORMATS")
  public void changesKeepsManifestReferencesDespiteStatsFilter(FileFormat format)
      throws IOException {
    // DATA_MANIFEST_WITH_STATS_REF has aggregate stats {id in [0, 99]} that exclude id = 105
    ManifestFile manifest =
        writeManifest(
            format,
            UNPARTITIONED_TYPE,
            ImmutableList.of(DATA_MANIFEST_REF, DATA_MANIFEST_WITH_STATS_REF));

    V4ManifestReader.Builder builder =
        V4ManifestReader.changes(manifest, SNAPSHOT_ID, IO, TABLE_SCHEMA, UNPARTITIONED_SPECS)
            .filter(Expressions.equal("id", 105));

    assertThat(read(builder))
        .as("manifest references are not pruned by their live-only aggregate stats")
        .extracting(TrackedFile::location)
        .containsExactly(DATA_MANIFEST_REF.location(), DATA_MANIFEST_WITH_STATS_REF.location());
  }

  @ParameterizedTest
  @FieldSource("MANIFEST_FORMATS")
  public void changesFiltersDataFilesByPartition(FileFormat format) throws IOException {
    // FILE_A is in partition id=1, FILE_B in partition id=2; both are added in the read snapshot
    ManifestFile manifest =
        writeManifest(format, ID_PARTITIONED_TYPE, ImmutableList.of(FILE_A, FILE_B));

    V4ManifestReader.Builder builder =
        V4ManifestReader.changes(manifest, SNAPSHOT_ID, IO, TABLE_SCHEMA, ID_PARTITIONING_SPECS)
            .filter(Expressions.equal("id", 1));

    assertThat(read(builder))
        .usingComparatorForType(FILE_COMPARATOR, TrackedFile.class)
        .containsExactly(FILE_A);
  }

  @ParameterizedTest
  @FieldSource("MANIFEST_FORMATS")
  public void changesIgnoresBitmapsFromOtherSnapshot(FileFormat format) throws IOException {
    // positions 0 and 1 changed in snapshot 98, and the root of snapshot 99 still carries the
    // bitmaps that record those changes
    ManifestFile manifest =
        writeManifest(
            format,
            UNPARTITIONED_TYPE,
            List.of(
                dataFile(
                    new TrackingStruct(
                        EntryStatus.EXISTING, 37L, 2L, 2L, null, 2_000L, null, null, null),
                    "s3://bucket/deleted-earlier.parquet"),
                dataFile(
                    new TrackingStruct(
                        EntryStatus.EXISTING, 38L, 4L, 4L, null, 3_000L, null, null, null),
                    "s3://bucket/replaced-earlier.parquet")));
    when(manifest.firstRowId()).thenReturn(10_000L);
    when(manifest.tracking())
        .thenReturn(
            new TrackingStruct(
                EntryStatus.EXISTING,
                SNAPSHOT_ID,
                MANIFEST_SEQ, // dataSequenceNumber
                MANIFEST_SEQ, // fileSequenceNumber
                98L, // modifiedSnapshotId
                null, // firstRowId
                positions(0), // deletedPositions
                positions(1), // replacedPositions
                null)); // snapshotTimestampMicros
    when(manifest.manifestDeletionVector()).thenReturn(positions(0, 1));

    V4ManifestReader.Builder builder =
        V4ManifestReader.changes(manifest, 99L, IO, TABLE_SCHEMA, UNPARTITIONED_SPECS);

    assertThat(read(builder))
        .as("bitmaps written in an earlier snapshot record no changes in this snapshot")
        .isEmpty();
  }

  @ParameterizedTest
  @FieldSource("MANIFEST_FORMATS")
  public void changesIgnoresReferenceDeletedInOtherSnapshot(FileFormat format) throws IOException {
    ManifestFile manifest =
        writeManifest(
            format,
            UNPARTITIONED_TYPE,
            List.of(
                dataFile(
                    new TrackingStruct(
                        EntryStatus.ADDED, 42L, 5L, 5L, null, 5_000L, null, null, null),
                    "s3://bucket/live.parquet")));
    when(manifest.firstRowId()).thenReturn(10_000L);
    when(manifest.snapshotId()).thenReturn(98L);
    when(manifest.tracking())
        .thenReturn(
            new TrackingStruct(
                EntryStatus.DELETED,
                98L,
                MANIFEST_SEQ,
                MANIFEST_SEQ,
                null,
                null,
                null,
                null,
                null));

    V4ManifestReader.Builder builder =
        V4ManifestReader.changes(manifest, 99L, IO, TABLE_SCHEMA, UNPARTITIONED_SPECS);

    assertThat(read(builder))
        .as("a reference deleted in an earlier snapshot records no changes in this snapshot")
        .isEmpty();
  }

  @Test
  public void changesRejectsModifiedReferenceWithoutModificationSnapshot() {
    ManifestFile manifest = v4Manifest(FileFormat.PARQUET.addExtension("s3://bucket/leaf"));
    when(manifest.tracking())
        .thenReturn(
            new TrackingStruct(EntryStatus.MODIFIED, 10L, 1L, 1L, null, 1_000L, null, null, null));

    assertThatThrownBy(
            () ->
                V4ManifestReader.changes(manifest, 11L, IO, TABLE_SCHEMA, UNPARTITIONED_SPECS)
                    .build())
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage(
            "Cannot read changes from a modified manifest without modified_snapshot_id: %s",
            manifest.path());
  }

  @Test
  public void changesRejectsReplacedReference() {
    ManifestFile manifest = v4Manifest(FileFormat.PARQUET.addExtension("s3://bucket/leaf"));
    when(manifest.tracking())
        .thenReturn(
            new TrackingStruct(EntryStatus.REPLACED, 11L, 1L, 1L, 10L, 1_000L, null, null, null));

    assertThatThrownBy(
            () ->
                V4ManifestReader.changes(manifest, 11L, IO, TABLE_SCHEMA, UNPARTITIONED_SPECS)
                    .build())
        .isInstanceOf(UnsupportedOperationException.class)
        .hasMessage("Cannot read changes from a replaced manifest: %s", manifest.path());
  }

  @ParameterizedTest
  @FieldSource("MANIFEST_FORMATS")
  public void changesRejectsModifiedEntryWithoutModificationSnapshot(FileFormat format)
      throws IOException {
    // a physical MODIFIED leaf entry with a null modified_snapshot_id is malformed; the reader
    // rejects it while classifying changes, not during construction
    ManifestFile manifest =
        writeManifest(
            format,
            UNPARTITIONED_TYPE,
            List.of(
                dataFile(
                    new TrackingStruct(
                        EntryStatus.MODIFIED, 40L, 5L, 5L, null, 5_000L, null, null, null),
                    "s3://bucket/modified-no-snapshot.parquet")));
    when(manifest.firstRowId()).thenReturn(10_000L);
    // a valid MODIFIED reference with no diff bitmaps: the entry is not bitmap-marked, so it
    // reaches the status switch during iteration
    when(manifest.tracking())
        .thenReturn(
            new TrackingStruct(
                EntryStatus.MODIFIED,
                SNAPSHOT_ID,
                MANIFEST_SEQ,
                MANIFEST_SEQ,
                99L,
                null,
                null,
                null,
                null));

    V4ManifestReader.Builder builder =
        V4ManifestReader.changes(manifest, 99L, IO, TABLE_SCHEMA, UNPARTITIONED_SPECS);

    assertThatThrownBy(() -> read(builder))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage(
            "Invalid modified entry s3://bucket/modified-no-snapshot.parquet: "
                + "modified_snapshot_id is null");
  }

  @Test
  public void changesRejectsScanPlanning() {
    assertThatThrownBy(
            () ->
                V4ManifestReader.changes(
                        UNREAD_MANIFEST_FILE, SNAPSHOT_ID, IO, TABLE_SCHEMA, ID_PARTITIONING_SPECS)
                    .forScanPlanning())
        .isInstanceOf(IllegalStateException.class)
        .hasMessage("Cannot use forScanPlanning() with changes()");
  }

  @Test
  public void changesRejectsSelectAndProject() {
    assertThatThrownBy(
            () ->
                V4ManifestReader.changes(
                        UNREAD_MANIFEST_FILE, SNAPSHOT_ID, IO, TABLE_SCHEMA, ID_PARTITIONING_SPECS)
                    .select("location"))
        .isInstanceOf(IllegalStateException.class)
        .hasMessage("Cannot use select(Iterable<String>) with changes()");

    assertThatThrownBy(
            () ->
                V4ManifestReader.changes(
                        UNREAD_MANIFEST_FILE, SNAPSHOT_ID, IO, TABLE_SCHEMA, ID_PARTITIONING_SPECS)
                    .project(LOCATION_ONLY_SCHEMA))
        .isInstanceOf(IllegalStateException.class)
        .hasMessage("Cannot use project(Schema) with changes()");
  }

  @ParameterizedTest
  @FieldSource("MANIFEST_FORMATS")
  public void inheritanceUncommittedOnlyInheritsSnapshotId(FileFormat format) throws IOException {
    TrackedFile withSnapshotId =
        dataFile(
            new TrackingStruct(
                EntryStatus.ADDED, 1234567L, null, null, null, null, null, null, null),
            "s3://bucket/table/file-b.parquet");
    TrackedFile withoutSnapshotId =
        dataFile(
            new TrackingStruct(EntryStatus.ADDED, null, null, null, null, null, null, null, null),
            "s3://bucket/table/file-a.parquet");

    ManifestFile manifest =
        writeManifest(
            format, UNPARTITIONED_TYPE, ImmutableList.of(withSnapshotId, withoutSnapshotId));

    // inheritable values can be set but only snapshot ID is inherited
    when(manifest.firstRowId()).thenReturn(10_000L);
    when(manifest.snapshotId()).thenReturn(34L);
    when(manifest.sequenceNumber()).thenReturn(5L);

    assertThat(manifest.sequenceNumber())
        .as("Manifest metadata has a sequence number that will not be inherited")
        .isNotNull();

    V4ManifestReader.Builder builder =
        V4ManifestReader.uncommitted(manifest, IO, TABLE_SCHEMA, ID_PARTITIONING_SPECS)
            .metricsConfig(METRICS_CONFIG);
    List<TrackedFile> actual = read(builder);

    List<TrackedFile> expected =
        List.of(
            dataFile(
                new TrackingStruct(
                    EntryStatus.ADDED, 1234567L, null, null, null, null, null, null, null),
                "s3://bucket/table/file-b.parquet"),
            // inherits only snapshot ID
            dataFile(
                new TrackingStruct(
                    EntryStatus.ADDED, 34L, null, null, null, null, null, null, null),
                "s3://bucket/table/file-a.parquet"));

    assertThat(actual)
        .usingComparatorForType(FILE_AND_TRACKING_COMPARATOR, TrackedFile.class)
        .isEqualTo(expected);
  }

  @ParameterizedTest
  @FieldSource("MANIFEST_FORMATS")
  public void inheritanceSnapshotId(FileFormat format) throws IOException {
    TrackedFile withSnapshotId =
        dataFile(
            new TrackingStruct(
                EntryStatus.ADDED, 1234567L, 5L, 5L, null, 5_000L, null, null, SNAPSHOT_TS),
            "s3://bucket/table/file-b.parquet");
    TrackedFile withoutSnapshotId =
        dataFile(
            new TrackingStruct(
                EntryStatus.ADDED, null, 5L, 5L, null, 5_100L, null, null, SNAPSHOT_TS),
            "s3://bucket/table/file-a.parquet");

    ManifestFile manifest =
        writeManifest(
            format, UNPARTITIONED_TYPE, ImmutableList.of(withSnapshotId, withoutSnapshotId));

    when(manifest.firstRowId()).thenReturn(10_000L);
    when(manifest.snapshotId()).thenReturn(34L);

    V4ManifestReader.Builder builder =
        V4ManifestReader.builder(manifest, IO, TABLE_SCHEMA, ID_PARTITIONING_SPECS)
            .metricsConfig(METRICS_CONFIG);
    List<TrackedFile> actual = read(builder);

    List<TrackedFile> expected =
        List.of(
            dataFile(
                new TrackingStruct(
                    EntryStatus.ADDED, 1234567L, 5L, 5L, null, 5_000L, null, null, SNAPSHOT_TS),
                "s3://bucket/table/file-b.parquet"),
            // inherits only snapshot ID
            dataFile(
                new TrackingStruct(
                    EntryStatus.ADDED, 34L, 5L, 5L, null, 5_100L, null, null, SNAPSHOT_TS),
                "s3://bucket/table/file-a.parquet"));

    assertThat(actual)
        .usingComparatorForType(FILE_AND_TRACKING_COMPARATOR, TrackedFile.class)
        .isEqualTo(expected);
  }

  @ParameterizedTest
  @FieldSource("MANIFEST_FORMATS")
  public void inheritanceModifiedSnapshotIdNotInherited(FileFormat format) throws IOException {
    TrackedFile withModifiedSnapshotId =
        dataFile(
            new TrackingStruct(
                EntryStatus.ADDED, SNAPSHOT_ID, 5L, 5L, 1234567L, 5_000L, null, null, SNAPSHOT_TS),
            "s3://bucket/table/file-b.parquet");
    TrackedFile withoutModifiedSnapshotId =
        dataFile(
            new TrackingStruct(
                EntryStatus.ADDED, SNAPSHOT_ID, 5L, 5L, null, 5_100L, null, null, SNAPSHOT_TS),
            "s3://bucket/table/file-a.parquet");

    ManifestFile manifest =
        writeManifest(
            format,
            UNPARTITIONED_TYPE,
            ImmutableList.of(withModifiedSnapshotId, withoutModifiedSnapshotId));

    when(manifest.firstRowId()).thenReturn(10_000L);
    when(manifest.snapshotId()).thenReturn(34L);

    V4ManifestReader.Builder builder =
        V4ManifestReader.builder(manifest, IO, TABLE_SCHEMA, ID_PARTITIONING_SPECS)
            .metricsConfig(METRICS_CONFIG);
    List<TrackedFile> actual = read(builder);

    List<TrackedFile> expected =
        List.of(
            dataFile(
                new TrackingStruct(
                    EntryStatus.ADDED,
                    SNAPSHOT_ID,
                    5L,
                    5L,
                    1234567L,
                    5_000L,
                    null,
                    null,
                    SNAPSHOT_TS),
                "s3://bucket/table/file-b.parquet"),
            // inherits only snapshot ID
            dataFile(
                new TrackingStruct(
                    EntryStatus.ADDED, SNAPSHOT_ID, 5L, 5L, null, 5_100L, null, null, SNAPSHOT_TS),
                "s3://bucket/table/file-a.parquet"));

    assertThat(actual)
        .usingComparatorForType(FILE_AND_TRACKING_COMPARATOR, TrackedFile.class)
        .isEqualTo(expected);
  }

  @ParameterizedTest
  @FieldSource("MANIFEST_FORMATS")
  public void inheritanceAddedSequenceNumbers(FileFormat format) throws IOException {
    TrackedFile withoutSeq =
        dataFile(
            new TrackingStruct(
                EntryStatus.ADDED, SNAPSHOT_ID, null, null, null, 5_000L, null, null, null),
            "s3://bucket/table/file-a.parquet");
    TrackedFile withDataSeq =
        dataFile(
            new TrackingStruct(
                EntryStatus.ADDED, SNAPSHOT_ID, 500L, 500L, null, 5_100L, null, null, SNAPSHOT_TS),
            "s3://bucket/table/file-b.parquet");

    ManifestFile manifest =
        writeManifest(format, UNPARTITIONED_TYPE, ImmutableList.of(withoutSeq, withDataSeq));

    when(manifest.firstRowId()).thenReturn(10_000L);
    when(manifest.snapshotId()).thenReturn(34L);
    when(manifest.sequenceNumber()).thenReturn(5L);

    V4ManifestReader.Builder builder =
        V4ManifestReader.builder(manifest, IO, TABLE_SCHEMA, ID_PARTITIONING_SPECS)
            .metricsConfig(METRICS_CONFIG);
    List<TrackedFile> actual = read(builder);

    List<TrackedFile> expected =
        List.of(
            // inherits sequence numbers
            dataFile(
                new TrackingStruct(
                    EntryStatus.ADDED,
                    SNAPSHOT_ID,
                    5L, // dataSequenceNumber
                    5L, // fileSequenceNumber
                    null, // modifiedSnapshotId
                    5_000L, // firstRowId
                    null, // deletedPositions
                    null, // replacedPositions
                    MANIFEST_SNAPSHOT_TS),
                "s3://bucket/table/file-a.parquet"),
            // does not inherit sequence numbers
            dataFile(
                new TrackingStruct(
                    EntryStatus.ADDED,
                    SNAPSHOT_ID,
                    500L,
                    500L,
                    null,
                    5_100L,
                    null,
                    null,
                    SNAPSHOT_TS),
                "s3://bucket/table/file-b.parquet"));

    assertThat(actual)
        .usingComparatorForType(FILE_AND_TRACKING_COMPARATOR, TrackedFile.class)
        .isEqualTo(expected);
  }

  @ParameterizedTest
  @FieldSource("MANIFEST_FORMATS")
  public void inheritanceModifiedDataSequenceNumber(FileFormat format) throws IOException {
    TrackedFile withoutDataSeq =
        dataFileWithColumnFiles(
            new TrackingStruct(
                EntryStatus.MODIFIED, SNAPSHOT_ID, null, 3L, 34L, 5_000L, null, null, null),
            "s3://bucket/table/file-a.parquet",
            COLUMN_FILES);

    ManifestFile manifest =
        writeManifest(format, UNPARTITIONED_TYPE, ImmutableList.of(withoutDataSeq));

    when(manifest.firstRowId()).thenReturn(10_000L);
    when(manifest.snapshotId()).thenReturn(34L);
    when(manifest.sequenceNumber()).thenReturn(5L);

    V4ManifestReader.Builder builder =
        V4ManifestReader.builder(manifest, IO, TABLE_SCHEMA, ID_PARTITIONING_SPECS)
            .metricsConfig(METRICS_CONFIG);
    List<TrackedFile> actual = read(builder);

    // inherits data sequence number
    List<TrackedFile> expected =
        List.of(
            dataFileWithColumnFiles(
                new TrackingStruct(
                    EntryStatus.MODIFIED,
                    SNAPSHOT_ID,
                    5L, // dataSequenceNumber
                    3L, // fileSequenceNumber
                    34L, // modifiedSnapshotId
                    5_000L, // firstRowId
                    null, // deletedPositions
                    null, // replacedPositions
                    MANIFEST_SNAPSHOT_TS),
                "s3://bucket/table/file-a.parquet",
                COLUMN_FILES));

    assertThat(actual)
        .usingComparatorForType(FILE_AND_TRACKING_COMPARATOR, TrackedFile.class)
        .isEqualTo(expected);
  }

  @ParameterizedTest
  @FieldSource("MANIFEST_FORMATS")
  void inheritanceMissingSnapshotTimestampFailure(FileFormat format) throws IOException {
    ManifestFile manifest = writeManifest(format, UNPARTITIONED_TYPE, UNPARTITIONED_FILE);
    when(manifest.snapshotTimestampMicros()).thenReturn(null);

    V4ManifestReader.Builder builder =
        V4ManifestReader.builder(manifest, IO, TABLE_SCHEMA, UNPARTITIONED_SPECS)
            .metricsConfig(METRICS_CONFIG);

    assertThatThrownBy(() -> read(builder))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Invalid snapshot timestamp for committed manifest %s: null", manifest.path());
  }

  @ParameterizedTest
  @FieldSource("MANIFEST_FORMATS")
  public void inheritanceFirstRowId(FileFormat format) throws IOException {
    TrackedFile withoutFirstRowId =
        dataFile(
            new TrackingStruct(
                EntryStatus.ADDED, SNAPSHOT_ID, 5L, 5L, null, null, null, null, SNAPSHOT_TS),
            "s3://bucket/table/file-a.parquet");
    TrackedFile withFirstRowId =
        dataFile(
            new TrackingStruct(
                EntryStatus.EXISTING, SNAPSHOT_ID, 5L, 5L, null, 5_000L, null, null, SNAPSHOT_TS),
            "s3://bucket/table/file-c.parquet");

    ManifestFile manifest =
        writeManifest(
            format, UNPARTITIONED_TYPE, ImmutableList.of(withoutFirstRowId, withFirstRowId));

    when(manifest.firstRowId()).thenReturn(10_000L);

    V4ManifestReader.Builder builder =
        V4ManifestReader.builder(manifest, IO, TABLE_SCHEMA, ID_PARTITIONING_SPECS)
            .metricsConfig(METRICS_CONFIG);
    List<TrackedFile> actual = read(builder);

    List<TrackedFile> expected =
        List.of(
            // assigns a new first row ID
            dataFile(
                new TrackingStruct(
                    EntryStatus.ADDED, SNAPSHOT_ID, 5L, 5L, null, 10_000L, null, null, SNAPSHOT_TS),
                "s3://bucket/table/file-a.parquet"),
            // does not modify first row ID
            dataFile(
                new TrackingStruct(
                    EntryStatus.EXISTING,
                    SNAPSHOT_ID,
                    5L,
                    5L,
                    null,
                    5_000L,
                    null,
                    null,
                    SNAPSHOT_TS),
                "s3://bucket/table/file-c.parquet"));

    assertThat(actual)
        .usingComparatorForType(FILE_AND_TRACKING_COMPARATOR, TrackedFile.class)
        .isEqualTo(expected);
  }

  @ParameterizedTest
  @FieldSource("MANIFEST_FORMATS")
  public void inheritanceFirstRowIdIncrementsByRecordCount(FileFormat format) throws IOException {
    Tracking trackingWithoutFirstRowId =
        new TrackingStruct(
            EntryStatus.ADDED, SNAPSHOT_ID, null, null, null, null, null, null, null);
    Tracking trackingWithFirstRowId =
        new TrackingStruct(
            EntryStatus.EXISTING, SNAPSHOT_ID, 2L, 2L, null, 5_000L, null, null, SNAPSHOT_TS);

    TrackedFile fileA = dataFile(trackingWithoutFirstRowId, "s3://bucket/table/file-a.parquet");
    TrackedFile fileB = dataFile(trackingWithoutFirstRowId, "s3://bucket/table/file-b.parquet");
    TrackedFile fileC = dataFile(trackingWithoutFirstRowId, "s3://bucket/table/file-c.parquet");
    TrackedFile fileD = dataFile(trackingWithFirstRowId, "s3://bucket/table/file-d.parquet");
    TrackedFile fileE = dataFile(trackingWithoutFirstRowId, "s3://bucket/table/file-e.parquet");

    ManifestFile manifest =
        writeManifest(
            format, UNPARTITIONED_TYPE, ImmutableList.of(fileA, fileB, fileC, fileD, fileE));

    when(manifest.firstRowId()).thenReturn(10_000L);
    when(manifest.snapshotId()).thenReturn(34L);
    when(manifest.sequenceNumber()).thenReturn(5L);

    V4ManifestReader.Builder builder =
        V4ManifestReader.builder(manifest, IO, TABLE_SCHEMA, ID_PARTITIONING_SPECS)
            .metricsConfig(METRICS_CONFIG);
    List<TrackedFile> actual = read(builder);

    List<TrackedFile> expected =
        List.of(
            dataFile(
                new TrackingStruct(
                    EntryStatus.ADDED,
                    SNAPSHOT_ID,
                    5L, // dataSequenceNumber
                    5L, // fileSequenceNumber
                    null, // modifiedSnapshotId
                    10_000L, // firstRowId
                    null, // deletedPositions
                    null, // replacedPositions
                    MANIFEST_SNAPSHOT_TS),
                "s3://bucket/table/file-a.parquet"),
            dataFile(
                new TrackingStruct(
                    EntryStatus.ADDED,
                    SNAPSHOT_ID,
                    5L, // dataSequenceNumber
                    5L, // fileSequenceNumber
                    null, // modifiedSnapshotId
                    10_100L, // firstRowId
                    null, // deletedPositions
                    null, // replacedPositions
                    MANIFEST_SNAPSHOT_TS),
                "s3://bucket/table/file-b.parquet"),
            dataFile(
                new TrackingStruct(
                    EntryStatus.ADDED,
                    SNAPSHOT_ID,
                    5L, // dataSequenceNumber
                    5L, // fileSequenceNumber
                    null, // modifiedSnapshotId
                    10_200L, // firstRowId
                    null, // deletedPositions
                    null, // replacedPositions
                    MANIFEST_SNAPSHOT_TS),
                "s3://bucket/table/file-c.parquet"),
            dataFile(
                new TrackingStruct(
                    EntryStatus.EXISTING,
                    SNAPSHOT_ID,
                    2L,
                    2L,
                    null,
                    5_000L,
                    null,
                    null,
                    SNAPSHOT_TS),
                "s3://bucket/table/file-d.parquet"),
            dataFile(
                new TrackingStruct(
                    EntryStatus.ADDED,
                    SNAPSHOT_ID,
                    5L, // dataSequenceNumber
                    5L, // fileSequenceNumber
                    null, // modifiedSnapshotId
                    10_300L, // firstRowId
                    null, // deletedPositions
                    null, // replacedPositions
                    MANIFEST_SNAPSHOT_TS),
                "s3://bucket/table/file-e.parquet"));

    assertThat(actual)
        .usingComparatorForType(FILE_AND_TRACKING_COMPARATOR, TrackedFile.class)
        .isEqualTo(expected);
  }

  @ParameterizedTest
  @FieldSource("MANIFEST_FORMATS")
  void inheritanceFirstRowIdIsIndependentBetweenIterators(FileFormat format) throws IOException {
    TrackedFile fileA = dataFile(ADDED_TRACKING, "s3://bucket/table/file-a.parquet");
    TrackedFile fileB = dataFile(ADDED_TRACKING, "s3://bucket/table/file-b.parquet");

    ManifestFile manifest =
        writeManifest(format, UNPARTITIONED_TYPE, ImmutableList.of(fileA, fileB));
    when(manifest.firstRowId()).thenReturn(10_000L);

    V4ManifestReader.Builder builder =
        V4ManifestReader.builder(manifest, IO, TABLE_SCHEMA, ID_PARTITIONING_SPECS)
            .metricsConfig(METRICS_CONFIG);

    try (V4ManifestReader reader = builder.build();
        CloseableIterator<TrackedFile> first = reader.iterator();
        CloseableIterator<TrackedFile> second = reader.iterator()) {
      assertThat(first.next().tracking().firstRowId()).isEqualTo(10_000L);
      assertThat(second.next().tracking().firstRowId())
          .as("a second iterator assigns from the manifest's first row ID, not the first's counter")
          .isEqualTo(10_000L);
      assertThat(first.next().tracking().firstRowId()).isEqualTo(10_000L + RECORD_COUNT);
      assertThat(second.next().tracking().firstRowId()).isEqualTo(10_000L + RECORD_COUNT);
    }
  }

  @ParameterizedTest
  @FieldSource("MANIFEST_FORMATS")
  public void inheritanceUncommittedSkipsFirstRowId(FileFormat format) throws IOException {
    Tracking trackingWithoutFirstRowId =
        new TrackingStruct(
            EntryStatus.ADDED, SNAPSHOT_ID, null, null, null, null, null, null, null);
    TrackedFile withoutFirstRowId =
        dataFile(trackingWithoutFirstRowId, "s3://bucket/table/file-a.parquet");
    Tracking trackingWithFirstRowId =
        new TrackingStruct(
            EntryStatus.EXISTING, SNAPSHOT_ID, null, null, null, 5_000L, null, null, null);
    TrackedFile withFirstRowId =
        dataFile(trackingWithFirstRowId, "s3://bucket/table/file-c.parquet");

    ManifestFile manifest =
        writeManifest(
            format, UNPARTITIONED_TYPE, ImmutableList.of(withoutFirstRowId, withFirstRowId));
    when(manifest.firstRowId()).thenReturn(10_000L);
    when(manifest.snapshotTimestampMicros()).thenReturn(null);

    V4ManifestReader.Builder builder =
        V4ManifestReader.uncommitted(manifest, IO, TABLE_SCHEMA, ID_PARTITIONING_SPECS)
            .metricsConfig(METRICS_CONFIG);
    List<TrackedFile> actual = read(builder);

    assertThat(actual)
        .extracting(file -> file.tracking().firstRowId())
        .containsExactly(null, 5_000L);
  }

  @ParameterizedTest
  @FieldSource("MANIFEST_FORMATS")
  public void inheritanceFirstRowIdNullFromUpgradedTable(FileFormat format) throws IOException {
    Tracking trackingWithoutFirstRowId =
        new TrackingStruct(
            EntryStatus.ADDED, SNAPSHOT_ID, null, null, null, null, null, null, null);
    TrackedFile withoutFirstRowId =
        dataFile(trackingWithoutFirstRowId, "s3://bucket/table/file-a.parquet");
    Tracking trackingWithFirstRowId =
        new TrackingStruct(
            EntryStatus.EXISTING, SNAPSHOT_ID, null, null, null, 5_000L, null, null, null);
    TrackedFile withFirstRowId =
        dataFile(trackingWithFirstRowId, "s3://bucket/table/file-c.parquet");

    ManifestFile manifest =
        writeManifest(
            format, UNPARTITIONED_TYPE, ImmutableList.of(withoutFirstRowId, withFirstRowId));
    // first row ID is null in upgraded tables, which is propagated to all files
    when(manifest.firstRowId()).thenReturn(null);

    V4ManifestReader.Builder builder =
        V4ManifestReader.builder(manifest, IO, TABLE_SCHEMA, ID_PARTITIONING_SPECS)
            .metricsConfig(METRICS_CONFIG);
    List<TrackedFile> actual = read(builder);

    assertThat(actual).extracting(file -> file.tracking().firstRowId()).containsOnlyNulls();
  }

  @ParameterizedTest
  @FieldSource("MANIFEST_FORMATS")
  public void inheritanceFirstRowIdSkipsManifests(FileFormat format) throws IOException {
    Tracking trackingWithoutFirstRowId =
        new TrackingStruct(
            EntryStatus.ADDED, SNAPSHOT_ID, null, null, null, null, null, null, null);
    TrackedFile dataFile = dataFile(trackingWithoutFirstRowId, "s3://bucket/table/file-a.parquet");
    TrackedFile dataManifest =
        V4TestHelpers.manifestRefWithTracking(
            trackingWithoutFirstRowId,
            FileContent.DATA_MANIFEST,
            "s3://bucket/table/manifest.parquet");
    TrackedFile deleteManifest =
        V4TestHelpers.manifestRefWithTracking(
            trackingWithoutFirstRowId,
            FileContent.DELETE_MANIFEST,
            "s3://bucket/table/delete-manifest.parquet");

    ManifestFile manifest =
        writeManifest(
            format, UNPARTITIONED_TYPE, ImmutableList.of(dataFile, dataManifest, deleteManifest));
    when(manifest.firstRowId()).thenReturn(1_000L);

    V4ManifestReader.Builder builder =
        V4ManifestReader.builder(manifest, IO, TABLE_SCHEMA, ID_PARTITIONING_SPECS)
            .metricsConfig(METRICS_CONFIG);
    List<TrackedFile> actual = read(builder);

    assertThat(actual)
        .extracting(file -> file.tracking().firstRowId())
        .containsExactly(1_000L, null, null);
  }

  @ParameterizedTest
  @FieldSource("MANIFEST_FORMATS")
  public void inheritanceManifestLocationAndPosition(FileFormat format) throws IOException {
    List<TrackedFile> files =
        ImmutableList.of(FILE_A, FILE_B, DATA_MANIFEST_REF, DELETE_MANIFEST_REF);

    ManifestFile manifest = writeManifest(format, UNPARTITIONED_TYPE, files);
    String location = manifest.path();

    V4ManifestReader.Builder builder =
        V4ManifestReader.builder(manifest, IO, TABLE_SCHEMA, ID_PARTITIONING_SPECS)
            .metricsConfig(METRICS_CONFIG);
    List<TrackedFile> read = read(builder);

    assertThat(read)
        .hasSize(4)
        .extracting(file -> file.tracking().manifestLocation())
        .containsOnly(location);
    assertThat(read)
        .extracting(file -> file.tracking().manifestPos())
        .containsExactly(0L, 1L, 2L, 3L);
  }

  @Test
  public void projectionFullByDefault() {
    Types.StructType readSchema =
        V4ManifestReader.builder(UNREAD_MANIFEST_FILE, IO, TABLE_SCHEMA, ID_PARTITIONING_SPECS)
            .metricsConfig(METRICS_CONFIG)
            .filter(Expressions.equal("id", 5)) // does not cause stats to be filtered
            .build()
            .readSchema()
            .asStruct();

    Types.StructType expected =
        TypeUtil.replaceFieldTypes(
                TrackedFile.schema(ID_PARTITIONED_TYPE, STATS_TYPE),
                ImmutableMap.of(TrackedFile.TRACKING.fieldId(), TrackingStruct.BASE_TYPE))
            .asStruct();

    assertThat(readSchema)
        .as("No projection configuration should project the full table manifest schema")
        .isEqualTo(expected);
  }

  @Test
  public void projectionDependsOnMetricsConfig() {
    MetricsConfig metricsWithoutID =
        MetricsTestUtil.from(
            ImmutableMap.of(TableProperties.METRICS_MODE_COLUMN_CONF_PREFIX + "id", "none"),
            TABLE_SCHEMA);

    Types.StructType readSchema =
        V4ManifestReader.builder(UNREAD_MANIFEST_FILE, IO, TABLE_SCHEMA, ID_PARTITIONING_SPECS)
            .metricsConfig(metricsWithoutID)
            .build()
            .readSchema()
            .asStruct();

    Types.StructType expected =
        TypeUtil.replaceFieldTypes(
                TrackedFile.schema(ID_PARTITIONED_TYPE, DATA_ONLY_STATS_TYPE),
                ImmutableMap.of(TrackedFile.TRACKING.fieldId(), TrackingStruct.BASE_TYPE))
            .asStruct();

    assertThat(readSchema)
        .as("Scan planning configuration should automatically prune tracking and stats")
        .isEqualTo(expected);
  }

  @Test
  public void projectionForScanPlanning() {
    Types.StructType readSchema =
        V4ManifestReader.builder(UNREAD_MANIFEST_FILE, IO, TABLE_SCHEMA, ID_PARTITIONING_SPECS)
            .forScanPlanning()
            .filter(Expressions.equal("id", 5))
            .metricsConfig(METRICS_CONFIG)
            .build()
            .readSchema()
            .asStruct();

    Types.StructType expected =
        TypeUtil.replaceFieldTypes(
                TrackedFile.schema(ID_PARTITIONED_TYPE, ID_ONLY_STATS_TYPE),
                ImmutableMap.of(TrackedFile.TRACKING.fieldId(), TrackingStruct.SCAN_TYPE))
            .asStruct();

    assertThat(readSchema)
        .as("Scan planning configuration should automatically prune tracking and stats")
        .isEqualTo(expected);
  }

  @Test
  public void projectionForScanPlanningOverridesMetricsConfig() {
    MetricsConfig metricsWithoutID =
        MetricsTestUtil.from(
            ImmutableMap.of(TableProperties.METRICS_MODE_COLUMN_CONF_PREFIX + "id", "none"),
            TABLE_SCHEMA);

    Types.StructType readSchema =
        V4ManifestReader.builder(UNREAD_MANIFEST_FILE, IO, TABLE_SCHEMA, ID_PARTITIONING_SPECS)
            .forScanPlanning()
            .filter(Expressions.equal("id", 5))
            .metricsConfig(metricsWithoutID)
            .build()
            .readSchema()
            .asStruct();

    Types.StructType expected =
        TypeUtil.replaceFieldTypes(
                TrackedFile.schema(ID_PARTITIONED_TYPE, ID_ONLY_STATS_TYPE),
                ImmutableMap.of(TrackedFile.TRACKING.fieldId(), TrackingStruct.SCAN_TYPE))
            .asStruct();

    assertThat(readSchema)
        .as("Scan planning configuration should automatically prune tracking and stats")
        .isEqualTo(expected);
  }

  @Test
  public void projectionForScanPlanningIncludesRequestedStatsMetricsConfig() {
    MetricsConfig metricsWithoutID =
        MetricsTestUtil.from(
            ImmutableMap.of(TableProperties.METRICS_MODE_COLUMN_CONF_PREFIX + "id", "none"),
            TABLE_SCHEMA);

    Types.StructType readSchema =
        V4ManifestReader.builder(UNREAD_MANIFEST_FILE, IO, TABLE_SCHEMA, ID_PARTITIONING_SPECS)
            .forScanPlanning()
            .filter(Expressions.equal("id", 5))
            .projectStats(TABLE_SCHEMA.findField("data").fieldId())
            .metricsConfig(metricsWithoutID)
            .build()
            .readSchema()
            .asStruct();

    Types.StructType expected =
        TypeUtil.replaceFieldTypes(
                TrackedFile.schema(ID_PARTITIONED_TYPE, STATS_TYPE),
                ImmutableMap.of(TrackedFile.TRACKING.fieldId(), TrackingStruct.SCAN_TYPE))
            .asStruct();

    assertThat(readSchema)
        .as("Scan planning configuration should automatically prune tracking and stats")
        .isEqualTo(expected);
  }

  private static final List<Named<Consumer<V4ManifestReader.Builder>>> PROJECTION_CASES =
      ImmutableList.of(
          Named.of("select", builder -> builder.select("location")),
          Named.of(
              "case-insensitive select",
              builder -> builder.select("LOCATION").caseSensitive(false)),
          Named.of("project", builder -> builder.project(LOCATION_ONLY_SCHEMA)));

  @ParameterizedTest
  @FieldSource("PROJECTION_CASES")
  public void projectionCustomization(Consumer<V4ManifestReader.Builder> config) {
    V4ManifestReader.Builder builder =
        V4ManifestReader.builder(UNREAD_MANIFEST_FILE, IO, TABLE_SCHEMA, ID_PARTITIONING_SPECS)
            .metricsConfig(METRICS_CONFIG);

    config.accept(builder);

    Types.StructType readSchema = builder.build().readSchema().asStruct();

    assertThat(readSchema.field(TrackedFile.LOCATION.fieldId()))
        .as("Projected field 'location' should be present")
        .isEqualTo(TrackedFile.LOCATION);

    assertThat(readSchema.field(TrackedFile.KEY_METADATA.fieldId()))
        .as("Unselected, non-required field should be omitted")
        .isNull();

    assertThat(readSchema.field(TrackedFile.RECORD_COUNT.fieldId()))
        .as("Required field 'record_count' should be present")
        .isEqualTo(TrackedFile.RECORD_COUNT);

    assertThat(readSchema.field(TrackedFile.PARTITION_ID))
        .as("Partition is not automatically projected")
        .isNull();

    assertThat(readSchema.field(TrackedFile.CONTENT_STATS_ID))
        .as("Content stats are not automatically projected")
        .isNull();

    assertThat(readSchema.field(TrackedFile.TIGHT_STATS.fieldId()))
        .as("Tight stats are not projected without content stats")
        .isNull();
  }

  @ParameterizedTest
  @FieldSource("PROJECTION_CASES")
  public void projectionCustomizationWithFilter(Consumer<V4ManifestReader.Builder> config) {
    V4ManifestReader.Builder builder =
        V4ManifestReader.builder(UNREAD_MANIFEST_FILE, IO, TABLE_SCHEMA, ID_PARTITIONING_SPECS)
            .filter(Expressions.equal("id", 5))
            .metricsConfig(METRICS_CONFIG);

    config.accept(builder);

    Types.StructType readSchema = builder.build().readSchema().asStruct();

    assertThat(readSchema.field(TrackedFile.LOCATION.fieldId()))
        .as("Projected field 'location' should be present")
        .isEqualTo(TrackedFile.LOCATION);

    assertThat(readSchema.field(TrackedFile.KEY_METADATA.fieldId()))
        .as("Unselected, non-required field should be omitted")
        .isNull();

    assertThat(readSchema.field(TrackedFile.RECORD_COUNT.fieldId()))
        .as("Required field 'record_count' should be present")
        .isEqualTo(TrackedFile.RECORD_COUNT);

    assertThat(readSchema.field(TrackedFile.PARTITION_ID).type())
        .as("Partition is projected for filtering")
        .isEqualTo(ID_PARTITIONED_TYPE);

    assertThat(readSchema.field(TrackedFile.CONTENT_STATS_ID).type())
        .as("Content stats are projected for filtering")
        .isEqualTo(ID_ONLY_STATS_TYPE);

    assertThat(readSchema.field(TrackedFile.TIGHT_STATS.fieldId()))
        .as("Tight stats are projected with content stats")
        .isEqualTo(TrackedFile.TIGHT_STATS);
  }

  @Test
  public void projectionModesAreMutuallyExclusive() {
    assertThatThrownBy(
            () ->
                V4ManifestReader.builder(
                        UNREAD_MANIFEST_FILE, IO, TABLE_SCHEMA, UNPARTITIONED_SPECS)
                    .select("location")
                    .project(LOCATION_ONLY_SCHEMA))
        .isInstanceOf(IllegalStateException.class)
        .hasMessage("Cannot use project(Schema) with select(Iterable<String>)");

    assertThatThrownBy(
            () ->
                V4ManifestReader.builder(
                        UNREAD_MANIFEST_FILE, IO, TABLE_SCHEMA, UNPARTITIONED_SPECS)
                    .project(LOCATION_ONLY_SCHEMA)
                    .select("location"))
        .isInstanceOf(IllegalStateException.class)
        .hasMessage("Cannot use select(Iterable<String>) with project(Schema)");

    assertThatThrownBy(
            () ->
                V4ManifestReader.builder(
                        UNREAD_MANIFEST_FILE, IO, TABLE_SCHEMA, UNPARTITIONED_SPECS)
                    .forScanPlanning()
                    .select("location"))
        .isInstanceOf(IllegalStateException.class)
        .hasMessage("Cannot use select(Iterable<String>) with forScanPlanning()");

    assertThatThrownBy(
            () ->
                V4ManifestReader.builder(
                        UNREAD_MANIFEST_FILE, IO, TABLE_SCHEMA, UNPARTITIONED_SPECS)
                    .select("location")
                    .forScanPlanning())
        .isInstanceOf(IllegalStateException.class)
        .hasMessage(
            "Cannot use forScanPlanning() with select(Iterable<String>) or project(Schema)");

    assertThatThrownBy(
            () ->
                V4ManifestReader.builder(
                        UNREAD_MANIFEST_FILE, IO, TABLE_SCHEMA, UNPARTITIONED_SPECS)
                    .forScanPlanning()
                    .project(LOCATION_ONLY_SCHEMA))
        .isInstanceOf(IllegalStateException.class)
        .hasMessage("Cannot use project(Schema) with forScanPlanning()");

    assertThatThrownBy(
            () ->
                V4ManifestReader.builder(
                        UNREAD_MANIFEST_FILE, IO, TABLE_SCHEMA, UNPARTITIONED_SPECS)
                    .project(LOCATION_ONLY_SCHEMA)
                    .forScanPlanning())
        .isInstanceOf(IllegalStateException.class)
        .hasMessage(
            "Cannot use forScanPlanning() with select(Iterable<String>) or project(Schema)");
  }

  @Test
  public void projectionProjectNullFailure() {
    assertThatThrownBy(
            () ->
                V4ManifestReader.builder(
                        UNREAD_MANIFEST_FILE, IO, TABLE_SCHEMA, UNPARTITIONED_SPECS)
                    .project(null))
        .hasMessage("Invalid projection: null")
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  public void projectionSelectNullFailure() {
    assertThatThrownBy(
            () ->
                V4ManifestReader.builder(
                        UNREAD_MANIFEST_FILE, IO, TABLE_SCHEMA, UNPARTITIONED_SPECS)
                    .select((String[]) null))
        .hasMessage("Invalid columns: null")
        .isInstanceOf(IllegalArgumentException.class);

    assertThatThrownBy(
            () ->
                V4ManifestReader.builder(
                        UNREAD_MANIFEST_FILE, IO, TABLE_SCHEMA, UNPARTITIONED_SPECS)
                    .select((Collection<String>) null))
        .hasMessage("Invalid columns: null")
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  public void projectionStatsProjectionNullFailure() {
    assertThatThrownBy(
            () ->
                V4ManifestReader.builder(
                        UNREAD_MANIFEST_FILE, IO, TABLE_SCHEMA, UNPARTITIONED_SPECS)
                    .projectStats((int[]) null))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Invalid field IDs: null");

    assertThatThrownBy(
            () ->
                V4ManifestReader.builder(
                        UNREAD_MANIFEST_FILE, IO, TABLE_SCHEMA, UNPARTITIONED_SPECS)
                    .projectStats((Iterable<Integer>) null))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Invalid field IDs: null");
  }

  @ParameterizedTest
  @FieldSource("MANIFEST_FORMATS")
  public void projectionUnpartitionedFile(FileFormat format) throws IOException {
    ManifestFile manifest = writeManifest(format, UNPARTITIONED_TYPE, UNPARTITIONED_FILE);

    TrackedFile actual =
        readOne(
            V4ManifestReader.builder(manifest, IO, TABLE_SCHEMA, UNPARTITIONED_SPECS)
                .metricsConfig(METRICS_CONFIG));

    assertThat(actual).usingComparator(UNPARTITIONED_FILE_COMPARATOR).isEqualTo(UNPARTITIONED_FILE);

    assertThat(actual.specId()).isNull();
    assertThat(actual.partition()).isNull();
  }

  @ParameterizedTest
  @FieldSource("MANIFEST_FORMATS")
  public void projectionUnpartitionedWithPartitionedRead(FileFormat format) throws IOException {
    ManifestFile manifest = writeManifest(format, UNPARTITIONED_TYPE, UNPARTITIONED_FILE);

    TrackedFile actual =
        readOne(
            V4ManifestReader.builder(manifest, IO, TABLE_SCHEMA, ID_PARTITIONING_SPECS)
                .metricsConfig(METRICS_CONFIG));

    assertThat(actual).usingComparator(FILE_COMPARATOR).isEqualTo(UNPARTITIONED_FILE);

    assertThat(actual.specId()).isNull();
    assertThat(actual.partition()).isNull();
  }

  @ParameterizedTest
  @FieldSource("MANIFEST_FORMATS")
  public void projectionUnpartitionedInPartitionedManifest(FileFormat format) throws IOException {
    ManifestFile manifest =
        writeManifest(format, ID_PARTITIONED_TYPE, ImmutableList.of(UNPARTITIONED_FILE, FILE_A));

    List<TrackedFile> actualFiles =
        read(
            V4ManifestReader.builder(manifest, IO, TABLE_SCHEMA, ID_PARTITIONING_SPECS)
                .metricsConfig(METRICS_CONFIG));

    TrackedFile actualUnpartitioned = actualFiles.get(0);
    TrackedFile actualPartitioned = actualFiles.get(1);

    assertThat(actualUnpartitioned).usingComparator(FILE_COMPARATOR).isEqualTo(UNPARTITIONED_FILE);
    assertThat(actualPartitioned).usingComparator(FILE_COMPARATOR).isEqualTo(FILE_A);

    assertThat(actualUnpartitioned.specId()).isNull();
    assertThat(actualUnpartitioned.partition()).isNull();
  }

  @Test
  public void statsFilterMissingColumnFailure() {
    // stats for the filter's columns are resolved against the table schema
    V4ManifestReader.Builder builder =
        V4ManifestReader.builder(UNREAD_MANIFEST_FILE, IO, TABLE_SCHEMA, UNPARTITIONED_SPECS)
            .forScanPlanning()
            .filter(Expressions.equal("missing", 34))
            .metricsConfig(METRICS_CONFIG);

    assertThatThrownBy(() -> read(builder))
        .isInstanceOf(ValidationException.class)
        .hasMessageContaining("Cannot find field 'missing' in struct: %s", TABLE_SCHEMA.asStruct());
  }

  @ParameterizedTest
  @FieldSource("MANIFEST_FORMATS")
  public void statsFilterRecordCountFiltering(FileFormat format) throws IOException {
    TrackedFile emptyTrackedFile =
        new TrackedFileStruct(
            ADDED_TRACKING,
            FileContent.DATA,
            "s3://bucket/table/empty-file.parquet",
            FileFormat.PARQUET,
            0, // file contains no records
            100L,
            null,
            null,
            null,
            false,
            SortOrder.unsorted().orderId(),
            null,
            null,
            null,
            List.of(4L),
            null); // column files

    ManifestFile manifest =
        writeManifest(format, UNPARTITIONED_TYPE, ImmutableList.of(emptyTrackedFile, FILE_D));

    V4ManifestReader.Builder builder =
        V4ManifestReader.builder(manifest, IO, TABLE_SCHEMA, UNPARTITIONED_SPECS)
            .metricsConfig(METRICS_CONFIG);

    List<TrackedFile> actualFiles = read(builder);

    assertThat(actualFiles)
        .usingComparatorForType(FILE_COMPARATOR, TrackedFile.class)
        .containsExactly(FILE_D);
  }

  @ParameterizedTest
  @FieldSource("MANIFEST_FORMATS")
  public void statsFilterInvalidRecordCountNotFiltered(FileFormat format) throws IOException {
    // A bug in old writers produced Avro files with record_count=-1 (unknown)
    TrackedFile invalidRecordCountFile =
        new TrackedFileStruct(
            ADDED_TRACKING,
            FileContent.DATA,
            "s3://bucket/table/very-old.avro",
            FileFormat.AVRO,
            -1, // mimic invalid record count in old Avro metadata
            100L,
            null,
            null,
            null,
            false,
            SortOrder.unsorted().orderId(),
            null,
            null,
            null,
            List.of(4L),
            null); // column files

    ManifestFile manifest =
        writeManifest(format, UNPARTITIONED_TYPE, ImmutableList.of(invalidRecordCountFile, FILE_D));

    V4ManifestReader.Builder builder =
        V4ManifestReader.builder(manifest, IO, TABLE_SCHEMA, UNPARTITIONED_SPECS)
            .metricsConfig(METRICS_CONFIG);

    List<TrackedFile> actualFiles = read(builder);

    assertThat(actualFiles)
        .usingComparatorForType(FILE_COMPARATOR, TrackedFile.class)
        .containsExactly(invalidRecordCountFile, FILE_D);
  }

  @ParameterizedTest
  @FieldSource("MANIFEST_FORMATS")
  public void statsFilterDataFileBoundsFiltering(FileFormat format) throws IOException {
    // FILE_C has stats {id in [0, 99], data in [a, z]}, FILE_D has no stats
    ManifestFile manifest =
        writeManifest(format, UNPARTITIONED_TYPE, ImmutableList.of(FILE_C, FILE_D));

    V4ManifestReader.Builder builder =
        V4ManifestReader.builder(manifest, IO, TABLE_SCHEMA, UNPARTITIONED_SPECS)
            .filter(Expressions.equal("id", 105)) // eliminates FILE_C
            .metricsConfig(METRICS_CONFIG);

    List<TrackedFile> actualFiles = read(builder);

    assertThat(actualFiles)
        .usingComparatorForType(FILE_COMPARATOR, TrackedFile.class)
        .containsExactly(FILE_D);
  }

  @ParameterizedTest
  @FieldSource("MANIFEST_FORMATS")
  public void statsFilterManifestBoundsFiltering(FileFormat format) throws IOException {
    // DATA_MANIFEST_WITH_STATS_REF has stats {id in [0, 99], data in [a, z]}
    ManifestFile manifest =
        writeManifest(
            format,
            UNPARTITIONED_TYPE,
            ImmutableList.of(DATA_MANIFEST_REF, DATA_MANIFEST_WITH_STATS_REF));

    V4ManifestReader.Builder builder =
        V4ManifestReader.builder(manifest, IO, TABLE_SCHEMA, UNPARTITIONED_SPECS)
            .filter(Expressions.equal("id", 105)) // eliminates the manifest with stats
            .metricsConfig(METRICS_CONFIG);

    List<TrackedFile> actualFiles = read(builder);

    assertThat(actualFiles)
        .usingComparatorForType(FILE_COMPARATOR, TrackedFile.class)
        .containsExactly(DATA_MANIFEST_REF);
  }

  @ParameterizedTest
  @FieldSource("MANIFEST_FORMATS")
  public void statsFilterBoundsFilteringWithForScanPlanning(FileFormat format) throws IOException {
    // FILE_C has stats {id in [0, 99], data in [a, z]}, FILE_D has no stats
    ManifestFile manifest =
        writeManifest(format, UNPARTITIONED_TYPE, ImmutableList.of(FILE_C, FILE_D));

    V4ManifestReader.Builder builder =
        V4ManifestReader.builder(manifest, IO, TABLE_SCHEMA, UNPARTITIONED_SPECS)
            .forScanPlanning() // does not project unused stats
            .filter(Expressions.equal("id", 105)) // eliminates FILE_C
            .metricsConfig(METRICS_CONFIG);

    List<TrackedFile> actualFiles = read(builder);

    assertThat(actualFiles)
        .usingComparatorForType(FILE_COMPARATOR, TrackedFile.class)
        .containsExactly(FILE_D);
  }

  @ParameterizedTest
  @FieldSource("PROJECTION_CASES")
  public void statsFilterBoundsFilteringWithProjection(Consumer<V4ManifestReader.Builder> config)
      throws IOException {
    // FILE_C has stats {id in [0, 99], data in [a, z]}, FILE_D has no stats
    // config projects just the file location, but stats are automatically projected for the filter
    ManifestFile manifest =
        writeManifest(FileFormat.PARQUET, UNPARTITIONED_TYPE, ImmutableList.of(FILE_C, FILE_D));

    V4ManifestReader.Builder builder =
        V4ManifestReader.builder(manifest, IO, TABLE_SCHEMA, UNPARTITIONED_SPECS)
            .filter(Expressions.equal("id", 105)) // eliminates FILE_C
            .metricsConfig(METRICS_CONFIG);

    config.accept(builder);

    List<TrackedFile> actualFiles = read(builder);

    assertThat(actualFiles).extracting(TrackedFile::location).containsExactly(FILE_D.location());
  }

  @ParameterizedTest
  @FieldSource("MANIFEST_FORMATS")
  public void statsFilterWithColumnFilesProjection(FileFormat format) throws IOException {
    // FILE_C has stats {id in [0, 99], data in [a, z]}, the file with column files has no stats
    TrackedFile fileWithColumnFiles =
        dataFileWithColumnFiles("s3://bucket/table/file-e.parquet", COLUMN_FILES);
    ManifestFile manifest =
        writeManifest(format, UNPARTITIONED_TYPE, ImmutableList.of(FILE_C, fileWithColumnFiles));

    V4ManifestReader.Builder builder =
        V4ManifestReader.builder(manifest, IO, TABLE_SCHEMA, UNPARTITIONED_SPECS)
            .filter(Expressions.equal("id", 105)) // eliminates FILE_C
            .metricsConfig(METRICS_CONFIG)
            .select("location", "column_files.field_ids");

    TrackedFile actual = readOne(builder);

    assertThat(actual.location()).isEqualTo(fileWithColumnFiles.location());
    assertThat(actual.columnFiles())
        .extracting(ColumnFile::fieldIds)
        .containsExactly(COLUMN_FILE_1.fieldIds(), COLUMN_FILE_2.fieldIds());
    assertThat(actual.columnFiles())
        .as("Unselected column file fields should not be projected")
        .extracting(ColumnFile::location, ColumnFile::fileFormat, ColumnFile::keyMetadata)
        .containsOnly(tuple(null, null, null));
  }

  @ParameterizedTest
  @FieldSource("MANIFEST_FORMATS")
  public void statsFilterCaseSensitivity(FileFormat format) throws IOException {
    // FILE_C has stats {id in [0, 99], data in [a, z]}, FILE_D has no stats
    ManifestFile manifest =
        writeManifest(format, UNPARTITIONED_TYPE, ImmutableList.of(FILE_C, FILE_D));

    V4ManifestReader.Builder builder =
        V4ManifestReader.builder(manifest, IO, TABLE_SCHEMA, UNPARTITIONED_SPECS)
            .filter(Expressions.equal("ID", 105)) // eliminates FILE_C
            .metricsConfig(METRICS_CONFIG);

    assertThatThrownBy(() -> read(builder))
        .isInstanceOf(ValidationException.class)
        .hasMessageContaining("Cannot find field 'ID' in struct");

    List<TrackedFile> actualFiles = read(builder.caseSensitive(false));

    assertThat(actualFiles)
        .usingComparatorForType(FILE_COMPARATOR, TrackedFile.class)
        .containsExactly(FILE_D);
  }

  @ParameterizedTest
  @FieldSource("MANIFEST_FORMATS")
  public void statsFilterBoundsFilteringUpdatesMetricsSkipCounts(FileFormat format)
      throws IOException {
    ManifestFile manifest =
        writeManifest(
            format,
            UNPARTITIONED_TYPE,
            ImmutableList.of(DATA_MANIFEST_REF, DATA_MANIFEST_WITH_STATS_REF, FILE_C, FILE_D));

    ScanMetrics metrics = ScanMetrics.of(new DefaultMetricsContext());

    V4ManifestReader.Builder builder =
        V4ManifestReader.builder(manifest, IO, TABLE_SCHEMA, UNPARTITIONED_SPECS)
            .scanMetrics(metrics)
            .filter(Expressions.equal("id", 105)) // eliminates manifest with stats and FILE_C
            .metricsConfig(METRICS_CONFIG);

    List<TrackedFile> actualFiles = read(builder);

    assertThat(actualFiles)
        .usingComparatorForType(FILE_COMPARATOR, TrackedFile.class)
        .containsExactly(DATA_MANIFEST_REF, FILE_D);

    assertThat(metrics.skippedDataFiles().value()).as("FILE_C should be pruned").isEqualTo(1L);
    assertThat(metrics.skippedDeleteFiles().value()).as("No deletes are present").isEqualTo(0L);
    assertThat(metrics.skippedDataManifests().value())
        .as("Manifest with stats should be pruned")
        .isEqualTo(1L);
    assertThat(metrics.skippedDeleteManifests().value())
        .as("No delete manifests are present")
        .isEqualTo(0L);
    assertThat(metrics.scannedDataManifests().value())
        .as("The root manifest was scanned")
        .isEqualTo(1L);
  }

  @ParameterizedTest
  @FieldSource("MANIFEST_FORMATS")
  public void partitionFilterBucketPartitionID(FileFormat format) throws IOException {
    PartitionSpec bucketSpec =
        PartitionSpec.builderFor(TABLE_SCHEMA).withSpecId(2).bucket("id", 100).build();

    Map<Integer, PartitionSpec> bucketSpecs = ImmutableMap.of(bucketSpec.specId(), bucketSpec);

    int fileBucketNum = 7;

    TrackedFile bucketPartitionedFile =
        new TrackedFileStruct(
            ADDED_TRACKING,
            FileContent.DATA,
            "s3://bucket/table/bucket=7/data-file.parquet",
            FileFormat.AVRO,
            10,
            100L,
            bucketSpec.specId(),
            partition(bucketSpec, fileBucketNum),
            CONTENT_STATS,
            false, // tight stats
            SortOrder.unsorted().orderId(),
            null, // dv
            null, // manifest info
            null, // key metadata
            List.of(4L),
            null); // column files

    ManifestFile manifest =
        writeManifest(
            format, bucketSpec.partitionType(), ImmutableList.of(bucketPartitionedFile, FILE_D));

    int queryId = 34; // in the content stats range for id: [0, 99]

    Transform<Integer, Integer> bucket100 = Transforms.bucket(100);
    int queryBucketNum = bucket100.bind(Types.IntegerType.get()).apply(queryId);
    assertThat(queryBucketNum)
        .as("Query filter ID should NOT be in the data file bucket")
        .isNotEqualTo(fileBucketNum);

    V4ManifestReader.Builder builder =
        V4ManifestReader.builder(manifest, IO, TABLE_SCHEMA, bucketSpecs)
            .filter(Expressions.equal("id", queryId))
            .metricsConfig(METRICS_CONFIG);

    List<TrackedFile> actualFiles = read(builder);

    assertThat(actualFiles)
        .usingComparatorForType(FILE_COMPARATOR, TrackedFile.class)
        .containsExactly(FILE_D);
  }

  @ParameterizedTest
  @FieldSource("MANIFEST_FORMATS")
  public void partitionFilterUpdatesScanMetricsSkipCounts(FileFormat format) throws IOException {
    ManifestFile manifest =
        writeManifest(
            format,
            ID_PARTITIONED_TYPE,
            ImmutableList.of(FILE_A, FILE_B, DATA_MANIFEST_REF, DELETE_MANIFEST_REF));

    ScanMetrics metrics = ScanMetrics.of(new DefaultMetricsContext());
    V4ManifestReader.Builder builder =
        V4ManifestReader.builder(manifest, IO, TABLE_SCHEMA, ID_PARTITIONING_SPECS)
            .filter(Expressions.equal("id", 1))
            .metricsConfig(METRICS_CONFIG)
            .scanMetrics(metrics);

    assertThat(read(builder))
        .usingComparatorForType(FILE_COMPARATOR, TrackedFile.class)
        .containsExactly(FILE_A, DATA_MANIFEST_REF, DELETE_MANIFEST_REF);

    assertThat(metrics.skippedDataFiles().value())
        .as("one data file is pruned by the partition filter")
        .isEqualTo(1L);
    assertThat(metrics.skippedDeleteFiles().value())
        .as("no delete files are present")
        .isEqualTo(0L);
    assertThat(metrics.skippedDataManifests().value())
        .as("manifests have no partition and are not pruned")
        .isEqualTo(0L);
    assertThat(metrics.skippedDeleteManifests().value())
        .as("manifests have no partition and are not pruned")
        .isEqualTo(0L);
    assertThat(metrics.scannedDataManifests().value()).as("one manifest is scanned").isEqualTo(1L);
  }

  @ParameterizedTest
  @FieldSource("MANIFEST_FORMATS")
  public void partitionFilterCaseSensitivity(FileFormat format) throws IOException {
    ManifestFile manifest =
        writeManifest(format, ID_PARTITIONED_TYPE, ImmutableList.of(FILE_A, FILE_B));

    Expression filter = Expressions.equal("ID", 1);

    V4ManifestReader.Builder builder =
        V4ManifestReader.builder(manifest, IO, TABLE_SCHEMA, ID_PARTITIONING_SPECS)
            .filter(filter)
            .metricsConfig(METRICS_CONFIG);

    assertThatThrownBy(() -> read(builder))
        .isInstanceOf(ValidationException.class)
        .hasMessageContaining("Cannot find field 'ID'");

    assertThat(readOne(builder.caseSensitive(false)))
        .usingComparator(FILE_COMPARATOR)
        .isEqualTo(FILE_A);
  }

  @ParameterizedTest
  @FieldSource("MANIFEST_FORMATS")
  public void partitionFilterWithMultipleSpecs(FileFormat format) throws IOException {
    PartitionSpec idSpec =
        PartitionSpec.builderFor(TABLE_SCHEMA)
            .withSpecId(1)
            .add(1, 1000, "id", Transforms.identity())
            .build();
    PartitionSpec dataSpec =
        PartitionSpec.builderFor(TABLE_SCHEMA)
            .withSpecId(2)
            .add(2, 1001, "data", Transforms.identity())
            .build();
    Map<Integer, PartitionSpec> specsById =
        ImmutableMap.of(idSpec.specId(), idSpec, dataSpec.specId(), dataSpec);
    Types.StructType unionType = Partitioning.unionPartitionTypes(specsById.values());
    int idPos = unionType.fields().indexOf(unionType.field("id"));
    int dataPos = unionType.fields().indexOf(unionType.field("data"));

    // a mixed-spec manifest stores every file's partition in the union type
    PartitionData idOne = new PartitionData(unionType);
    idOne.set(idPos, 1);
    PartitionData idTwo = new PartitionData(unionType);
    idTwo.set(idPos, 2);
    PartitionData dataX = new PartitionData(unionType);
    dataX.set(dataPos, "x");

    TrackedFile idFileKept =
        dataFile("s3://bucket/table/id=1/file-a.parquet", idSpec.specId(), idOne);
    TrackedFile idFilePruned =
        dataFile("s3://bucket/table/id=2/file-b.parquet", idSpec.specId(), idTwo);
    TrackedFile dataPartitionedFile =
        dataFile("s3://bucket/table/data=x/file-c.parquet", dataSpec.specId(), dataX);

    ManifestFile manifest =
        writeManifest(
            format, unionType, ImmutableList.of(idFileKept, idFilePruned, dataPartitionedFile));

    V4ManifestReader.Builder builder =
        V4ManifestReader.builder(manifest, IO, TABLE_SCHEMA, specsById)
            .filter(Expressions.equal("id", 1))
            .metricsConfig(METRICS_CONFIG);

    assertThat(read(builder))
        .extracting(TrackedFile::location)
        .containsExactlyInAnyOrder(idFileKept.location(), dataPartitionedFile.location());
  }

  @ParameterizedTest
  @FieldSource("MANIFEST_FORMATS")
  public void narrowPartitionProjectionReadsFullUnionTuple(FileFormat format) throws IOException {
    PartitionSpec idSpec =
        PartitionSpec.builderFor(TABLE_SCHEMA)
            .withSpecId(1)
            .add(1, 1000, "id", Transforms.identity())
            .build();
    PartitionSpec dataSpec =
        PartitionSpec.builderFor(TABLE_SCHEMA)
            .withSpecId(2)
            .add(2, 1001, "data", Transforms.identity())
            .build();
    Map<Integer, PartitionSpec> specsById =
        ImmutableMap.of(idSpec.specId(), idSpec, dataSpec.specId(), dataSpec);
    Types.StructType unionType = Partitioning.unionPartitionTypes(specsById.values());

    PartitionData unionPartition = new PartitionData(unionType);
    unionPartition.set(unionType.fields().indexOf(unionType.field("data")), "x");
    TrackedFile file =
        dataFile("s3://bucket/table/data=x/file.parquet", dataSpec.specId(), unionPartition);
    ManifestFile manifest = writeManifest(format, unionType, ImmutableList.of(file));

    TrackedFile actual =
        readOne(
            V4ManifestReader.builder(manifest, IO, TABLE_SCHEMA, specsById)
                .metricsConfig(METRICS_CONFIG)
                .select("partition.id"));
    assertThat(actual.partition().get(0, CharSequence.class)).hasToString("x");
  }

  @ParameterizedTest
  @FieldSource("MANIFEST_FORMATS")
  public void unknownSpecPartitionFails(FileFormat format) throws IOException {
    PartitionSpec idSpec =
        PartitionSpec.builderFor(TABLE_SCHEMA)
            .withSpecId(1)
            .add(1, 1000, "id", Transforms.identity())
            .build();
    PartitionSpec dataSpec =
        PartitionSpec.builderFor(TABLE_SCHEMA)
            .withSpecId(2)
            .add(2, 1001, "data", Transforms.identity())
            .build();
    Map<Integer, PartitionSpec> specsById =
        ImmutableMap.of(idSpec.specId(), idSpec, dataSpec.specId(), dataSpec);
    Types.StructType unionType = Partitioning.unionPartitionTypes(specsById.values());
    int dataPos = unionType.fields().indexOf(unionType.field("data"));

    PartitionData knownPartition = new PartitionData(unionType);
    knownPartition.set(unionType.fields().indexOf(unionType.field("id")), 7);
    TrackedFile known =
        dataFile("s3://bucket/table/known.parquet", idSpec.specId(), knownPartition);

    // spec id 5 is not in specsById; it follows a known-spec file in the same (reused) reader
    PartitionData unknownPartition = new PartitionData(unionType);
    unknownPartition.set(dataPos, "x");
    TrackedFile unknown = dataFile("s3://bucket/table/unknown.parquet", 5, unknownPartition);

    ManifestFile manifest = writeManifest(format, unionType, ImmutableList.of(known, unknown));

    List<TrackedFile> files =
        read(
            V4ManifestReader.builder(manifest, IO, TABLE_SCHEMA, specsById)
                .metricsConfig(METRICS_CONFIG));

    TrackedFile knownActual =
        files.stream().filter(f -> Integer.valueOf(1).equals(f.specId())).findFirst().orElseThrow();
    assertThat(knownActual.partition().get(0, Integer.class))
        .as("known spec's partition is projected to its output type")
        .isEqualTo(7);

    TrackedFile unknownActual =
        files.stream().filter(f -> Integer.valueOf(5).equals(f.specId())).findFirst().orElseThrow();
    assertThatThrownBy(unknownActual::partition)
        .as("partition cannot be projected to an unknown spec's output type")
        .isInstanceOf(ValidationException.class)
        .hasMessage("Missing partition for spec 5");
  }

  @ParameterizedTest
  @FieldSource("MANIFEST_FORMATS")
  public void partitionFilterKeepsFileWithUnknownSpec(FileFormat format) throws IOException {
    int missingSpecId = 5;
    TrackedFile file = dataFile("s3://bucket/table/orphan.parquet", missingSpecId, idPartition(1));

    assertThat(ID_PARTITIONING_SPECS).doesNotContainKey(missingSpecId);
    ManifestFile manifest = writeManifest(format, ID_PARTITIONED_TYPE, file);

    V4ManifestReader.Builder builder =
        V4ManifestReader.builder(manifest, IO, TABLE_SCHEMA, ID_PARTITIONING_SPECS)
            .filter(Expressions.equal("id", 2))
            .metricsConfig(METRICS_CONFIG);

    TrackedFile actual = readOne(builder);

    assertThat(actual.location()).isEqualTo(file.location());
    assertThatThrownBy(actual::partition)
        .as("unknown spec's partition cannot be projected to its output type")
        .isInstanceOf(ValidationException.class)
        .hasMessage("Missing partition for spec 5");
  }

  @ParameterizedTest
  @FieldSource("MANIFEST_FORMATS")
  public void partitionFilterKeepsUnpartitionedFile(FileFormat format) throws IOException {
    ManifestFile manifest = writeManifest(format, ID_PARTITIONED_TYPE, UNPARTITIONED_FILE);

    V4ManifestReader.Builder builder =
        V4ManifestReader.builder(manifest, IO, TABLE_SCHEMA, ID_PARTITIONING_SPECS)
            .filter(Expressions.equal("id", 2))
            .metricsConfig(METRICS_CONFIG);
    TrackedFile actual = readOne(builder);

    assertThat(actual).usingComparator(FILE_COMPARATOR).isEqualTo(UNPARTITIONED_FILE);
  }

  @Test
  public void validationUnknownManifestFormatFailure() {
    ManifestFile fileWithoutFormat = Mockito.mock(ManifestFile.class);
    Mockito.when(fileWithoutFormat.path()).thenReturn("manifest");
    Mockito.when(fileWithoutFormat.formatVersion()).thenReturn(4);
    Mockito.when(fileWithoutFormat.content()).thenReturn(ManifestContent.DATA);

    // create the file
    IO.addFile("manifest", new byte[0]);

    assertThatThrownBy(
            () ->
                V4ManifestReader.builder(fileWithoutFormat, IO, TABLE_SCHEMA, UNPARTITIONED_SPECS))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("Cannot determine format of manifest");
  }

  @Test
  public void validationUnknownFormatVersionFailure() {
    ManifestFile v3File = Mockito.mock(ManifestFile.class);
    Mockito.when(v3File.path()).thenReturn(FileFormat.PARQUET.addExtension("manifest"));
    Mockito.when(v3File.formatVersion()).thenReturn(3);
    Mockito.when(v3File.content()).thenReturn(ManifestContent.DATA);

    assertThatThrownBy(
            () -> V4ManifestReader.builder(v3File, IO, TABLE_SCHEMA, UNPARTITIONED_SPECS))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Cannot read manifest with format version 3: only 4 is supported");
  }

  @Test
  public void validationDeleteManifestFailure() {
    ManifestFile v3File = Mockito.mock(ManifestFile.class);
    Mockito.when(v3File.path()).thenReturn(FileFormat.PARQUET.addExtension("manifest"));
    Mockito.when(v3File.formatVersion()).thenReturn(4);
    Mockito.when(v3File.content()).thenReturn(ManifestContent.DELETES);

    assertThatThrownBy(
            () -> V4ManifestReader.builder(v3File, IO, TABLE_SCHEMA, UNPARTITIONED_SPECS))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("Cannot read manifest with content DELETES");
  }

  @Test
  public void validationChecksBuilderArguments() {
    assertThatThrownBy(
            () ->
                V4ManifestReader.builder(
                        UNREAD_MANIFEST_FILE, IO, TABLE_SCHEMA, UNPARTITIONED_SPECS)
                    .filter(null))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Invalid filter: null");

    assertThatThrownBy(
            () ->
                V4ManifestReader.builder(
                        UNREAD_MANIFEST_FILE, IO, TABLE_SCHEMA, UNPARTITIONED_SPECS)
                    .scanMetrics(null))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Invalid scan metrics: null");

    assertThatThrownBy(
            () ->
                V4ManifestReader.builder(
                        UNREAD_MANIFEST_FILE, IO, TABLE_SCHEMA, UNPARTITIONED_SPECS)
                    .tableLocation(null))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Invalid table location: null");

    assertThatThrownBy(
            () -> V4ManifestReader.builder(UNREAD_MANIFEST_FILE, IO, null, UNPARTITIONED_SPECS))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Invalid table schema: null");
  }

  @ParameterizedTest
  @FieldSource("MANIFEST_FORMATS")
  public void resolutionMissingTableLocationFailure(FileFormat format) throws IOException {
    ManifestFile manifest =
        writeManifest(
            format,
            UNPARTITIONED_TYPE,
            unpartitionedFileWithoutStats("data/unpartitioned.parquet"));

    V4ManifestReader.Builder builder =
        V4ManifestReader.builder(manifest, IO, TABLE_SCHEMA, UNPARTITIONED_SPECS)
            .metricsConfig(METRICS_CONFIG);

    assertThatThrownBy(() -> read(builder))
        .isInstanceOf(NullPointerException.class)
        .hasMessageContaining("\"tableLocation\" is null");
  }

  @ParameterizedTest
  @FieldSource("MANIFEST_FORMATS")
  public void resolutionRelativeDataFileLocation(FileFormat format) throws IOException {
    ManifestFile manifest =
        writeManifest(
            format,
            UNPARTITIONED_TYPE,
            unpartitionedFileWithoutStats("data/unpartitioned.parquet"));

    V4ManifestReader.Builder builder =
        V4ManifestReader.builder(manifest, IO, TABLE_SCHEMA, UNPARTITIONED_SPECS)
            .tableLocation("s3://bucket/db/table")
            .metricsConfig(METRICS_CONFIG);

    assertThat(readOne(builder))
        .usingComparator(FILE_COMPARATOR)
        .isEqualTo(
            unpartitionedFileWithoutStats("s3://bucket/db/table/data/unpartitioned.parquet"));
  }

  @ParameterizedTest
  @FieldSource("MANIFEST_FORMATS")
  public void resolutionRelativeLeafManifestLocation(FileFormat format) throws IOException {
    ManifestFile manifest =
        writeManifest(
            format,
            UNPARTITIONED_TYPE,
            manifestRefWithoutStats(FileContent.DATA_MANIFEST, "metadata/leaf.avro"));

    V4ManifestReader.Builder builder =
        V4ManifestReader.builder(manifest, IO, TABLE_SCHEMA, UNPARTITIONED_SPECS)
            .tableLocation("s3://bucket/db/table")
            .metricsConfig(METRICS_CONFIG);

    assertThat(readOne(builder))
        .usingComparator(FILE_COMPARATOR)
        .isEqualTo(
            manifestRefWithoutStats(
                FileContent.DATA_MANIFEST, "s3://bucket/db/table/metadata/leaf.avro"));
  }

  @ParameterizedTest
  @FieldSource("MANIFEST_FORMATS")
  public void resolutionRelativeDVLocation(FileFormat format) throws IOException {
    ManifestFile manifest =
        writeManifest(
            format,
            UNPARTITIONED_TYPE,
            unpartitionedDataFileWithDV("s3://other/abs.parquet", "data/dv.puffin"));

    V4ManifestReader.Builder builder =
        V4ManifestReader.builder(manifest, IO, TABLE_SCHEMA, UNPARTITIONED_SPECS)
            .tableLocation("s3://bucket/db/table")
            .metricsConfig(METRICS_CONFIG);

    assertThat(readOne(builder))
        .usingComparator(FILE_COMPARATOR)
        .isEqualTo(
            unpartitionedDataFileWithDV(
                "s3://other/abs.parquet", "s3://bucket/db/table/data/dv.puffin"));
  }

  @ParameterizedTest
  @FieldSource("MANIFEST_FORMATS")
  public void resolutionRelativeColumnFileLocation(FileFormat format) throws IOException {
    ManifestFile manifest =
        writeManifest(
            format,
            UNPARTITIONED_TYPE,
            ImmutableList.of(
                dataFileWithColumnFiles(
                    "s3://other/abs.parquet",
                    List.of(columnFile("data/column.parquet", Set.of(1)), COLUMN_FILE_2)),
                manifestRefWithColumnFiles(
                    FileContent.DATA_MANIFEST,
                    "s3://other/leaf.avro",
                    MANIFEST_INFO,
                    List.of(columnFile("metadata/leaf-column.parquet", Set.of(1))))));

    V4ManifestReader.Builder builder =
        V4ManifestReader.builder(manifest, IO, TABLE_SCHEMA, UNPARTITIONED_SPECS)
            .tableLocation("s3://bucket/db/table")
            .metricsConfig(METRICS_CONFIG);

    assertThat(read(builder))
        .usingComparatorForType(FILE_COMPARATOR, TrackedFile.class)
        .containsExactly(
            dataFileWithColumnFiles(
                "s3://other/abs.parquet",
                List.of(
                    columnFile("s3://bucket/db/table/data/column.parquet", Set.of(1)),
                    COLUMN_FILE_2)),
            manifestRefWithColumnFiles(
                FileContent.DATA_MANIFEST,
                "s3://other/leaf.avro",
                MANIFEST_INFO,
                List.of(
                    columnFile("s3://bucket/db/table/metadata/leaf-column.parquet", Set.of(1)))));
  }

  @ParameterizedTest
  @FieldSource("MANIFEST_FORMATS")
  public void resolutionResolvesOnlyRelativePaths(FileFormat format) throws IOException {
    ManifestFile manifest =
        writeManifest(
            format,
            UNPARTITIONED_TYPE,
            ImmutableList.of(
                unpartitionedDataFileWithDV("s3://other/abs.parquet", "data/dv.puffin"),
                unpartitionedDataFileWithDV("data/rel.parquet", "s3://other/abs-dv.puffin")));

    V4ManifestReader.Builder builder =
        V4ManifestReader.builder(manifest, IO, TABLE_SCHEMA, UNPARTITIONED_SPECS)
            .tableLocation("s3://bucket/db/table")
            .metricsConfig(METRICS_CONFIG);

    assertThat(read(builder))
        .usingComparatorForType(FILE_COMPARATOR, TrackedFile.class)
        .containsExactly(
            unpartitionedDataFileWithDV(
                "s3://other/abs.parquet", "s3://bucket/db/table/data/dv.puffin"),
            unpartitionedDataFileWithDV(
                "s3://bucket/db/table/data/rel.parquet", "s3://other/abs-dv.puffin"));
  }

  @ParameterizedTest
  @FieldSource("MANIFEST_FORMATS")
  public void readManifestLocations(FileFormat format) throws IOException {
    TrackedFile dataFile =
        dataFile(
            new TrackingStruct(
                EntryStatus.ADDED, SNAPSHOT_ID, null, null, null, null, null, null, null),
            "s3://bucket/table/data-file.parquet");
    TrackedFile deletedDataManifest =
        V4TestHelpers.manifestRefWithTracking(
            new TrackingStruct(
                EntryStatus.DELETED, SNAPSHOT_ID, null, null, null, null, null, null, null),
            FileContent.DATA_MANIFEST,
            "s3://bucket/table/deleted-data-manifest.parquet");
    TrackedFile dataManifest =
        V4TestHelpers.manifestRefWithTracking(
            new TrackingStruct(
                EntryStatus.ADDED, SNAPSHOT_ID, null, null, null, null, null, null, null),
            FileContent.DATA_MANIFEST,
            "s3://bucket/table/data-manifest.parquet");
    TrackedFile deletedDeleteManifest =
        V4TestHelpers.manifestRefWithTracking(
            new TrackingStruct(
                EntryStatus.DELETED, SNAPSHOT_ID, null, null, null, null, null, null, null),
            FileContent.DELETE_MANIFEST,
            "s3://bucket/table/deleted-delete-manifest.parquet");
    TrackedFile deleteManifest =
        V4TestHelpers.manifestRefWithTracking(
            new TrackingStruct(
                EntryStatus.EXISTING, SNAPSHOT_ID, null, null, null, null, null, null, null),
            FileContent.DELETE_MANIFEST,
            "s3://bucket/table/delete-manifest.parquet");

    ManifestFile manifest =
        writeManifest(
            format,
            UNPARTITIONED_TYPE,
            ImmutableList.of(
                dataFile,
                deletedDataManifest,
                dataManifest,
                deletedDeleteManifest,
                deleteManifest));
    when(manifest.firstRowId()).thenReturn(1_000L);

    List<String> locations = V4ManifestReader.readManifestLocations(manifest, IO);

    assertThat(locations).containsExactly(dataManifest.location(), deleteManifest.location());
  }

  private static ManifestBitmap positions(int... positions) {
    return MumblingTestUtil.bitmap(MumblingTestUtil.sparse(positions));
  }

  private static TrackedFile unpartitionedFileWithoutStats(String location) {
    Tracking tracking =
        new TrackingStruct(
            EntryStatus.ADDED,
            SNAPSHOT_ID,
            3L, // data sequence number
            3L, // file sequence number
            null, // modified snapshot id
            null, // first row id
            null, // deleted positions
            null, // replaced positions
            SNAPSHOT_TS); // snapshot timestamp micros
    return dataFile(tracking, location);
  }

  private static TrackedFile idPartitionedDataFileWithoutStats(
      String location, PartitionData partition) {
    return dataFile(location, ID_PARTITIONED.specId(), partition);
  }

  private static TrackedFile unpartitionedDataFileWithDV(String location, String dvLocation) {
    return dataFileWithDV(location, deletionVector(dvLocation));
  }

  private static TrackedFile manifestRefWithoutStats(FileContent content, String location) {
    return manifestRef(content, location, MANIFEST_INFO);
  }

  private static PartitionData idPartition(int id) {
    return partition(ID_PARTITIONED, id);
  }

  private ManifestFile writeManifest(
      FileFormat format, Types.StructType partitionType, TrackedFile file) throws IOException {
    return writeManifest(format, partitionType, ImmutableList.of(file));
  }

  private ManifestFile writeManifest(
      FileFormat format, Types.StructType partitionType, List<TrackedFile> files)
      throws IOException {
    OutputFile out = writeTrackedFiles(IO, format, partitionType, STATS_TYPE, files);
    return v4Manifest(out.location());
  }

  private static ManifestFile v4Manifest(String path) {
    ManifestFile manifest = mock(ManifestFile.class);
    when(manifest.path()).thenReturn(path);
    when(manifest.formatVersion()).thenReturn(FORMAT_VERSION_V4);
    when(manifest.content()).thenReturn(ManifestContent.DATA);
    when(manifest.snapshotId()).thenReturn(SNAPSHOT_ID);
    when(manifest.sequenceNumber()).thenReturn(MANIFEST_SEQ);
    when(manifest.snapshotTimestampMicros()).thenReturn(MANIFEST_SNAPSHOT_TS);
    return manifest;
  }

  private TrackedFile readOne(V4ManifestReader.Builder builder) throws IOException {
    return Iterables.getOnlyElement(read(builder));
  }

  private List<TrackedFile> read(V4ManifestReader.Builder builder) throws IOException {
    try (V4ManifestReader reader = builder.build()) {
      return Lists.newArrayList(reader);
    }
  }
}
