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
import static org.assertj.core.api.Assumptions.assumeThat;

import java.io.IOException;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import org.apache.iceberg.ManifestEntry.Status;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.CloseableIterator;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.io.SeekableInputStream;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableList;
import org.apache.iceberg.relocated.com.google.common.collect.Iterables;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.collect.Streams;
import org.apache.iceberg.types.Types;
import org.assertj.core.api.recursive.comparison.RecursiveComparisonConfiguration;
import org.junit.jupiter.api.Test;

public class TestManifestReader extends TestBase {

  private static final RecursiveComparisonConfiguration FILE_COMPARISON_CONFIG =
      RecursiveComparisonConfiguration.builder()
          .withIgnoredFields(
              "dataSequenceNumber",
              "fileOrdinal",
              "fileSequenceNumber",
              "fromProjectionPos",
              "manifestLocation",
              "partitionData.partitionType.fieldsById")
          .build();

  @Test
  public void testManifestReaderWithEmptyInheritableMetadata() throws IOException {
    ManifestFile manifest = writeManifest(1000L, manifestEntry(Status.EXISTING, 1000L, FILE_A));
    try (ManifestReader<DataFile> reader = ManifestFiles.read(manifest, FILE_IO, table.specs())) {
      ManifestEntry<DataFile> entry = Iterables.getOnlyElement(reader.entries());
      assertThat(entry.status()).isEqualTo(Status.EXISTING);
      assertThat(entry.file().location()).isEqualTo(FILE_A.location());
      assertThat(entry.snapshotId()).isEqualTo(1000L);
    }
  }

  @Test
  public void testReaderWithFilterWithoutSelect() throws IOException {
    ManifestFile manifest = writeManifest(1000L, FILE_A, FILE_B, FILE_C);
    try (ManifestReader<DataFile> reader =
        ManifestFiles.read(manifest, FILE_IO, table.specs())
            .filterRows(Expressions.equal("id", 0))) {
      List<DataFile> files = Streams.stream(reader).collect(Collectors.toList());

      // note that all files are returned because the reader returns data files that may match, and
      // the partition is
      // bucketing by data, which doesn't help filter files
      assertThat(files)
          .usingRecursiveComparison(FILE_COMPARISON_CONFIG)
          .isEqualTo(Lists.newArrayList(FILE_A, FILE_B, FILE_C));
    }
  }

  @Test
  public void testInvalidUsage() throws IOException {
    ManifestFile manifest = writeManifest(FILE_A, FILE_B);
    assertThatThrownBy(() -> ManifestFiles.read(manifest, FILE_IO, table.specs()))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Cannot read from ManifestFile with null (unassigned) snapshot ID");
  }

  @Test
  public void testReadPathsFromDataManifest() throws IOException {
    ManifestFile manifest = writeManifest(1000L, FILE_A, FILE_B);
    try (CloseableIterable<String> paths =
        ManifestFiles.readPaths(manifest, FILE_IO, table.specs())) {
      assertThat(paths).containsExactlyInAnyOrder(FILE_A.location(), FILE_B.location());
    }
  }

  @Test
  public void testReadPathsFromDeleteManifest() throws IOException {
    assumeThat(formatVersion)
        .as("Delete files are only supported in V2 and later")
        .isGreaterThanOrEqualTo(2);

    DeleteFile deletes = fileADeletes();
    ManifestFile manifest = writeDeleteManifest(formatVersion, 1000L, deletes);
    assertThat(manifest.content()).isEqualTo(ManifestContent.DELETES);

    try (CloseableIterable<String> paths =
        ManifestFiles.readPaths(manifest, FILE_IO, table.specs())) {
      assertThat(paths).containsExactly(deletes.location());
    }
  }

  @Test
  public void testManifestReaderWithPartitionMetadata() throws IOException {
    ManifestFile manifest = writeManifest(1000L, manifestEntry(Status.EXISTING, 123L, FILE_A));
    try (ManifestReader<DataFile> reader = ManifestFiles.read(manifest, FILE_IO, table.specs())) {
      ManifestEntry<DataFile> entry = Iterables.getOnlyElement(reader.entries());
      assertThat(entry.snapshotId()).isEqualTo(123L);

      List<Types.NestedField> fields =
          ((PartitionData) entry.file().partition()).getPartitionType().fields();
      assertThat(fields).hasSize(1);
      assertThat(fields.get(0).fieldId()).isEqualTo(1000);
      assertThat(fields.get(0).name()).isEqualTo("data_bucket");
      assertThat(fields.get(0).type()).isEqualTo(Types.IntegerType.get());
    }
  }

  @Test
  public void testManifestReaderWithUpdatedPartitionMetadataForV1Table() throws IOException {
    PartitionSpec spec =
        PartitionSpec.builderFor(table.schema()).bucket("id", 8).bucket("data", 16).build();
    table.ops().commit(table.ops().current(), table.ops().current().updatePartitionSpec(spec));

    ManifestFile manifest = writeManifest(1000L, manifestEntry(Status.EXISTING, 123L, FILE_A));
    try (ManifestReader<DataFile> reader = ManifestFiles.read(manifest, FILE_IO, table.specs())) {
      ManifestEntry<DataFile> entry = Iterables.getOnlyElement(reader.entries());
      assertThat(entry.snapshotId()).isEqualTo(123L);

      List<Types.NestedField> fields =
          ((PartitionData) entry.file().partition()).getPartitionType().fields();
      assertThat(fields).hasSize(2);
      assertThat(fields.get(0).fieldId()).isEqualTo(1000);
      assertThat(fields.get(0).name()).isEqualTo("id_bucket");
      assertThat(fields.get(0).type()).isEqualTo(Types.IntegerType.get());

      assertThat(fields.get(1).fieldId()).isEqualTo(1001);
      assertThat(fields.get(1).name()).isEqualTo("data_bucket");
      assertThat(fields.get(1).type()).isEqualTo(Types.IntegerType.get());
    }
  }

  @Test
  public void testDataFilePositions() throws IOException {
    ManifestFile manifest = writeManifest(1000L, FILE_A, FILE_B, FILE_C);
    try (ManifestReader<DataFile> reader = ManifestFiles.read(manifest, FILE_IO, table.specs())) {
      long expectedPos = 0L;
      for (DataFile file : reader) {
        assertThat(file.pos()).as("Position should match").isEqualTo(expectedPos);
        expectedPos += 1;
      }
    }
  }

  @Test
  public void testDataFileManifestPaths() throws IOException {
    ManifestFile manifest = writeManifest(1000L, FILE_A, FILE_B, FILE_C);
    try (ManifestReader<DataFile> reader = ManifestFiles.read(manifest, FILE_IO, table.specs())) {
      for (DataFile file : reader) {
        assertThat(file.manifestLocation()).isEqualTo(manifest.path());
      }
    }
  }

  @Test
  void readEntriesWithoutSnapshotTimestamp() throws IOException {
    ManifestFile manifest = writeManifest(1000L, FILE_A, FILE_B, FILE_C);
    try (ManifestReader<DataFile> reader = ManifestFiles.read(manifest, FILE_IO, table.specs())) {
      for (ManifestEntry<DataFile> entry : reader.entries()) {
        assertThat(entry.file().lastUpdatedTimestampMicros()).isNull();
      }
    }
  }

  @Test
  public void testDeleteFilePositions() throws IOException {
    assumeThat(formatVersion).as("Delete files only work for format version 2").isEqualTo(2);
    ManifestFile manifest =
        writeDeleteManifest(formatVersion, 1000L, FILE_A_DELETES, FILE_B_DELETES);
    try (ManifestReader<DeleteFile> reader =
        ManifestFiles.readDeleteManifest(manifest, FILE_IO, table.specs())) {
      long expectedPos = 0L;
      for (DeleteFile file : reader) {
        assertThat(file.pos()).as("Position should match").isEqualTo(expectedPos);
        expectedPos += 1;
      }
    }
  }

  @Test
  public void testDeleteFileManifestPaths() throws IOException {
    assumeThat(formatVersion)
        .as("Delete files only work for format version 2 or higher")
        .isGreaterThanOrEqualTo(2);
    ManifestFile manifest =
        writeDeleteManifest(formatVersion, 1000L, FILE_A_DELETES, FILE_B_DELETES);
    try (ManifestReader<DeleteFile> reader =
        ManifestFiles.readDeleteManifest(manifest, FILE_IO, table.specs())) {
      for (DeleteFile file : reader) {
        assertThat(file.manifestLocation()).isEqualTo(manifest.path());
      }
    }
  }

  @Test
  public void testDeleteFilesWithReferences() throws IOException {
    assumeThat(formatVersion).isGreaterThanOrEqualTo(2);
    DeleteFile deleteFile1 = newDeleteFileWithRef(FILE_A);
    DeleteFile deleteFile2 = newDeleteFileWithRef(FILE_B);
    ManifestFile manifest = writeDeleteManifest(formatVersion, 1000L, deleteFile1, deleteFile2);
    try (ManifestReader<DeleteFile> reader =
        ManifestFiles.readDeleteManifest(manifest, FILE_IO, table.specs())) {
      for (DeleteFile deleteFile : reader) {
        if (deleteFile.location().equals(deleteFile1.location())) {
          assertThat(deleteFile.referencedDataFile()).isEqualTo(FILE_A.location());
        } else {
          assertThat(deleteFile.referencedDataFile()).isEqualTo(FILE_B.location());
        }
      }
    }
  }

  @Test
  public void testDVs() throws IOException {
    assumeThat(formatVersion).isGreaterThanOrEqualTo(3);
    DeleteFile dv1 = newDV(FILE_A);
    DeleteFile dv2 = newDV(FILE_B);
    ManifestFile manifest = writeDeleteManifest(formatVersion, 1000L, dv1, dv2);
    try (ManifestReader<DeleteFile> reader =
        ManifestFiles.readDeleteManifest(manifest, FILE_IO, table.specs())) {
      for (DeleteFile dv : reader) {
        if (dv.location().equals(dv1.location())) {
          assertThat(dv.location()).isEqualTo(dv1.location());
          assertThat(dv.referencedDataFile()).isEqualTo(FILE_A.location());
          assertThat(dv.contentOffset()).isEqualTo(dv1.contentOffset());
          assertThat(dv.contentSizeInBytes()).isEqualTo(dv1.contentSizeInBytes());
        } else {
          assertThat(dv.location()).isEqualTo(dv2.location());
          assertThat(dv.referencedDataFile()).isEqualTo(FILE_B.location());
          assertThat(dv.contentOffset()).isEqualTo(dv2.contentOffset());
          assertThat(dv.contentSizeInBytes()).isEqualTo(dv2.contentSizeInBytes());
        }
      }
    }
  }

  @Test
  public void testReadCommitedManifestNullifiesEntryRowId() throws IOException {
    long firstRowId = 42L;
    DataFile fileWithRowId =
        DataFiles.builder(SPEC).copy(FILE_A).withFirstRowId(firstRowId).build();
    // the manifest has no manifest-level first_row_id (the v3+ entry still carries one)
    ManifestFile manifest =
        writeManifest(1000L, manifestEntry(Status.EXISTING, 123L, fileWithRowId));
    assertThat(manifest.firstRowId()).isNull();

    try (ManifestReader<DataFile> reader = ManifestFiles.read(manifest, FILE_IO, table.specs())) {
      assertThat(Iterables.getOnlyElement(reader).firstRowId()).isNull();
    }
  }

  @Test
  public void testReadUncommittedManifestPreservesEntryRowId() throws IOException {
    assumeThat(formatVersion)
        .as("first_row_id is only written in v3+ manifests")
        .isGreaterThanOrEqualTo(3);

    long firstRowId = 42L;
    DataFile fileWithRowId =
        DataFiles.builder(SPEC).copy(FILE_A).withFirstRowId(firstRowId).build();
    // the manifest has no manifest-level first_row_id, but the entry has one
    ManifestFile manifest =
        writeManifest(1000L, manifestEntry(Status.EXISTING, 123L, fileWithRowId));
    assertThat(manifest.firstRowId()).isNull();
    assertThat(fileWithRowId.firstRowId()).isEqualTo(firstRowId);

    try (ManifestReader<DataFile> reader =
        ManifestFiles.read(manifest, FILE_IO, table.specs(), false /* isCommitted */)) {
      assertThat(Iterables.getOnlyElement(reader).firstRowId()).isEqualTo(firstRowId);
    }
  }

  @Test
  public void testDataFileSplitOffsetsNullWhenInvalid() throws IOException {
    DataFile invalidOffset =
        DataFiles.builder(SPEC)
            .withPath("/path/to/invalid-offsets.parquet")
            .withFileSizeInBytes(10)
            .withRecordCount(1)
            .withSplitOffsets(ImmutableList.of(2L, 1000L)) // Offset 1000 is out of bounds
            .build();
    ManifestFile manifest = writeManifest(1000L, invalidOffset);
    try (ManifestReader<DataFile> reader = ManifestFiles.read(manifest, FILE_IO, table.specs())) {
      DataFile file = Iterables.getOnlyElement(reader);
      assertThat(file.splitOffsets()).isNull();
    }
  }

  @Test
  public void readWithoutSpecsById() throws IOException {
    assumeThat(formatVersion)
        .as("Deprecated read without specsById requires Avro metadata; V4 uses Parquet")
        .isLessThan(TableMetadata.MIN_FORMAT_VERSION_PARQUET_MANIFESTS);

    ManifestFile manifest = writeManifest(1000L, manifestEntry(Status.EXISTING, 1000L, FILE_A));
    try (ManifestReader<DataFile> reader = ManifestFiles.read(manifest, FILE_IO, null)) {
      ManifestEntry<DataFile> entry = Iterables.getOnlyElement(reader.entries());
      assertThat(entry.status()).isEqualTo(Status.EXISTING);
      assertThat(entry.file().location()).isEqualTo(FILE_A.location());
    }
  }

  @TestTemplate
  void addedAndDeletedDataFiles() throws IOException {
    DataFile addedWithStats =
        DataFiles.builder(SPEC).copy(FILE_WITH_STATS).withPartitionPath("data_bucket=0").build();
    long seq = formatVersion == 1 ? 0L : 1L;
    ManifestFile manifest =
        writeManifest(
            1000L,
            manifestEntry(Status.ADDED, 800L, seq, seq, addedWithStats),
            manifestEntry(Status.EXISTING, 900L, seq, seq, FILE_B),
            manifestEntry(Status.DELETED, 1000L, seq, seq, FILE_C),
            manifestEntry(Status.ADDED, 1000L, seq, seq, FILE_D));

    List<DataFile> added;
    try (CloseableIterable<DataFile> files =
        ManifestFiles.read(manifest, FILE_IO, table.specs())
            .select(ImmutableList.of("partition"))
            .addedFiles()) {
      added = Lists.newArrayList(files);
    }

    assertThat(added).hasSize(2);
    assertThat(added.get(0).location()).isNull();
    assertThat(added.get(0).columnSizes()).isNull();
    assertThat(added.get(0).lowerBounds()).isNull();
    assertThat(added.get(0).partition().get(0, Integer.class)).isEqualTo(0);
    assertThat(added.get(1).partition().get(0, Integer.class)).isEqualTo(3);
    assertThat(added.get(0).specId()).isEqualTo(table.spec().specId());
    assertThat(added.get(0).recordCount()).isEqualTo(FILE_WITH_STATS.recordCount());

    List<DataFile> deleted;
    try (CloseableIterable<DataFile> files =
        ManifestFiles.read(manifest, FILE_IO, table.specs()).deletedFiles()) {
      deleted = Lists.newArrayList(files);
    }

    assertThat(deleted).extracting(DataFile::location).containsExactly(FILE_C.location());
  }

  @TestTemplate
  void addedAndDeletedDeleteFiles() throws IOException {
    assumeThat(formatVersion).isGreaterThanOrEqualTo(2);

    ManifestFile manifest =
        writeManifest(
            1000L,
            manifestEntry(Status.ADDED, 1000L, FILE_A_DELETES),
            manifestEntry(Status.EXISTING, 900L, FILE_B_DELETES),
            manifestEntry(Status.DELETED, 1000L, FILE_A2_DELETES));

    List<DeleteFile> added;
    try (CloseableIterable<DeleteFile> files =
        ManifestFiles.readDeleteManifest(manifest, FILE_IO, table.specs()).addedFiles()) {
      added = Lists.newArrayList(files);
    }

    assertThat(added).extracting(DeleteFile::location).containsExactly(FILE_A_DELETES.location());

    List<DeleteFile> deleted;
    try (CloseableIterable<DeleteFile> files =
        ManifestFiles.readDeleteManifest(manifest, FILE_IO, table.specs()).deletedFiles()) {
      deleted = Lists.newArrayList(files);
    }

    assertThat(deleted)
        .extracting(DeleteFile::location)
        .containsExactly(FILE_A2_DELETES.location());
  }

  @TestTemplate
  void addedFilesStreamLifecycle() throws IOException {
    ManifestFile m1 =
        writeManifest(
            1000L, manifestFormat().addExtension("m1"), manifestEntry(Status.ADDED, 1000L, FILE_A));
    ManifestFile m2 =
        writeManifest(
            1000L, manifestFormat().addExtension("m2"), manifestEntry(Status.ADDED, 1000L, FILE_B));

    AtomicInteger openStreams = new AtomicInteger();
    AtomicInteger maxOpen = new AtomicInteger();
    Set<String> openedPaths = ConcurrentHashMap.newKeySet();
    FileIO trackingIO = trackingFileIO(FILE_IO, openStreams, maxOpen, openedPaths);

    try (CloseableIterable<DataFile> files =
        CloseableIterable.concat(
            Iterables.transform(
                ImmutableList.of(m1, m2),
                m -> ManifestFiles.read(m, trackingIO, table.specs()).addedFiles()))) {
      for (DataFile file : files) {
        assertThat(file.location()).isEqualTo(FILE_A.location());
        break;
      }
    }

    assertThat(openStreams.get()).isEqualTo(0);
    assertThat(openedPaths).containsExactly(m1.path());

    openedPaths.clear();
    try (CloseableIterable<DataFile> files =
        CloseableIterable.concat(
            Iterables.transform(
                ImmutableList.of(m1, m2),
                m -> ManifestFiles.read(m, trackingIO, table.specs()).addedFiles()))) {
      assertThat(Lists.newArrayList(files))
          .extracting(DataFile::location)
          .containsExactly(FILE_A.location(), FILE_B.location());
    }

    assertThat(openStreams.get()).isEqualTo(0);
    assertThat(maxOpen.get()).isEqualTo(1);
    assertThat(openedPaths).containsExactlyInAnyOrder(m1.path(), m2.path());
  }

  @TestTemplate
  void closingStatusIterableDoesNotCloseSiblingIterable() throws IOException {
    long seq = formatVersion == 1 ? 0L : 1L;
    ManifestFile manifest =
        writeManifest(
            1000L,
            manifestEntry(Status.ADDED, 1000L, seq, seq, FILE_A),
            manifestEntry(Status.ADDED, 1000L, seq, seq, FILE_B),
            manifestEntry(Status.DELETED, 1000L, seq, seq, FILE_C),
            manifestEntry(Status.DELETED, 1000L, seq, seq, FILE_D));

    AtomicInteger openStreams = new AtomicInteger();
    FileIO trackingIO =
        trackingFileIO(FILE_IO, openStreams, new AtomicInteger(), ConcurrentHashMap.newKeySet());

    try (ManifestReader<DataFile> reader =
        ManifestFiles.read(manifest, trackingIO, table.specs())) {
      CloseableIterable<DataFile> added = reader.addedFiles();
      CloseableIterable<DataFile> deleted = reader.deletedFiles();

      CloseableIterator<DataFile> addedIter = added.iterator();
      CloseableIterator<DataFile> deletedIter = deleted.iterator();

      assertThat(addedIter.next().location()).isEqualTo(FILE_A.location());
      assertThat(deletedIter.next().location()).isEqualTo(FILE_C.location());

      added.close();
      if (formatVersion < TableMetadata.MIN_FORMAT_VERSION_PARQUET_MANIFESTS) {
        assertThat(openStreams.get()).isEqualTo(1);
      }

      assertThat(deletedIter.next().location()).isEqualTo(FILE_D.location());
      deleted.close();
      assertThat(openStreams.get()).isEqualTo(0);
    }
  }

  @TestTemplate
  void repeatedAddedFilesIterationPreservesFirstRowId() throws IOException {
    assumeThat(formatVersion).isGreaterThanOrEqualTo(3);

    table.newFastAppend().appendFile(FILE_A).appendFile(FILE_B).commit();
    ManifestFile committedManifest = table.currentSnapshot().dataManifests(FILE_IO).get(0);
    assertThat(committedManifest.firstRowId()).isEqualTo(0L);

    try (CloseableIterable<DataFile> added =
        ManifestFiles.read(committedManifest, FILE_IO, table.specs()).addedFiles()) {
      assertThat(Lists.newArrayList(added))
          .extracting(DataFile::firstRowId)
          .containsExactly(0L, 1L);
      assertThat(Lists.newArrayList(added))
          .extracting(DataFile::firstRowId)
          .containsExactly(0L, 1L);
    }
  }

  private static FileIO trackingFileIO(
      FileIO delegate, AtomicInteger openStreams, AtomicInteger maxOpen, Set<String> openedPaths) {
    return new FileIO() {
      @Override
      public InputFile newInputFile(String path) {
        InputFile inner = delegate.newInputFile(path);
        return new InputFile() {
          @Override
          public long getLength() {
            return inner.getLength();
          }

          @Override
          public SeekableInputStream newStream() {
            SeekableInputStream stream = inner.newStream();
            openedPaths.add(path);
            maxOpen.accumulateAndGet(openStreams.incrementAndGet(), Math::max);
            AtomicBoolean closed = new AtomicBoolean(false);
            return new SeekableInputStream() {
              @Override
              public long getPos() throws IOException {
                return stream.getPos();
              }

              @Override
              public void seek(long newPos) throws IOException {
                stream.seek(newPos);
              }

              @Override
              public int read() throws IOException {
                return stream.read();
              }

              @Override
              public int read(byte[] b, int off, int len) throws IOException {
                return stream.read(b, off, len);
              }

              @Override
              public void close() throws IOException {
                try {
                  stream.close();
                } finally {
                  if (closed.compareAndSet(false, true)) {
                    openStreams.decrementAndGet();
                  }
                }
              }
            };
          }

          @Override
          public String location() {
            return inner.location();
          }

          @Override
          public boolean exists() {
            return inner.exists();
          }
        };
      }

      @Override
      public OutputFile newOutputFile(String path) {
        return delegate.newOutputFile(path);
      }

      @Override
      public void deleteFile(String path) {
        delegate.deleteFile(path);
      }
    };
  }
}
