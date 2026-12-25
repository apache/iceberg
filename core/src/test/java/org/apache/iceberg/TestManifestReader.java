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
import java.util.function.Function;
import java.util.stream.Collectors;
import org.apache.iceberg.ManifestEntry.Status;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.expressions.InclusiveMetricsEvaluator;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableList;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.relocated.com.google.common.collect.Iterables;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.collect.Streams;
import org.apache.iceberg.transforms.Transforms;
import org.apache.iceberg.types.Conversions;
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
  public void testReaderUsesBucketSpecificMetricsForFileFiltering() throws IOException {
    assertReaderUsesBucketSpecificMetricsForFileFiltering(1);
  }

  @Test
  public void testReaderUsesBucketSpecificMetricsForLargeInPredicate() throws IOException {
    assertReaderUsesBucketSpecificMetricsForFileFiltering(249);
  }

  @Test
  public void testReaderKeepsMatchingFileWhenSelectOmitsPartition() throws IOException {
    assertReaderKeepsMatchingFileWithSelect(ImmutableList.of("file_path"));
  }

  @Test
  public void testReaderKeepsMatchingFileWhenSelectProjectsPartialPartition() throws IOException {
    assumeThat(formatVersion)
        .as("Only format version 1 keeps the removed data_bucket field as a void transform")
        .isEqualTo(1);
    assertReaderKeepsMatchingFileWithSelect(ImmutableList.of("file_path", "partition.data_bucket"));
  }

  private void assertReaderKeepsMatchingFileWithSelect(List<String> columns) throws IOException {
    BucketInCase bucketCase = bucketInCase(1);
    PartitionSpec spec = evolveSpecToIdBucket();
    int idFieldId = spec.schema().findField("id").fieldId();
    int dataFieldId = spec.schema().findField("data").fieldId();
    int own = bucketCase.ownValueOutsideBounds();
    DataFile actualMatch =
        DataFiles.builder(spec)
            .withPath("/path/to/actual-match.parquet")
            .withFileSizeInBytes(10)
            .withPartition(partitionWithIdBucket(spec, bucketCase.partition()))
            .withMetrics(
                new Metrics(
                    5L,
                    null,
                    ImmutableMap.of(idFieldId, 5L, dataFieldId, 5L),
                    ImmutableMap.of(idFieldId, 0L, dataFieldId, 0L),
                    null,
                    ImmutableMap.of(
                        idFieldId,
                        Conversions.toByteBuffer(Types.IntegerType.get(), own),
                        dataFieldId,
                        Conversions.toByteBuffer(Types.StringType.get(), "a")),
                    ImmutableMap.of(
                        idFieldId,
                        Conversions.toByteBuffer(Types.IntegerType.get(), own),
                        dataFieldId,
                        Conversions.toByteBuffer(Types.StringType.get(), "b"))))
            .build();
    ManifestFile manifest = writeManifest(1000L, actualMatch);
    // data is not partitioned, so the partition filter is always true and only metrics decide.
    Expression filter =
        Expressions.or(
            Expressions.in("id", bucketCase.queryValues()), Expressions.equal("data", "z"));

    try (ManifestReader<DataFile> reader =
        ManifestFiles.read(manifest, FILE_IO, table.specs()).filterRows(filter)) {
      assertThat(Streams.stream(reader).map(DataFile::location))
          .containsExactly(actualMatch.location());
    }

    try (ManifestReader<DataFile> reader =
        ManifestFiles.read(manifest, FILE_IO, table.specs()).select(columns).filterRows(filter)) {
      assertThat(Streams.stream(reader).map(DataFile::location))
          .containsExactly(actualMatch.location());
    }
  }

  @Test
  public void testDeleteReaderUsesBucketSpecificMetricsForFileFiltering() throws IOException {
    assumeThat(formatVersion)
        .as("Delete files only work for format version 2 or higher")
        .isGreaterThanOrEqualTo(2);
    BucketInCase bucketCase = bucketInCase(1);
    PartitionSpec spec = evolveSpecToIdBucket();

    DeleteFile impossibleMatch =
        equalityDeletesWithIdBounds(
            spec,
            "/path/to/impossible-match-deletes.parquet",
            bucketCase.partition(),
            bucketCase.lower(),
            bucketCase.upper());
    DeleteFile actualMatch =
        equalityDeletesWithIdBounds(
            spec,
            "/path/to/actual-match-deletes.parquet",
            bucketCase.partition(),
            bucketCase.ownValueOutsideBounds(),
            bucketCase.ownValueOutsideBounds());
    DeleteFile withoutStats =
        FileMetadata.deleteFileBuilder(spec)
            .ofEqualityDeletes(spec.schema().findField("id").fieldId())
            .withPath("/path/to/no-stats-deletes.parquet")
            .withFileSizeInBytes(10)
            .withPartition(partitionWithIdBucket(spec, bucketCase.partition()))
            .withRecordCount(1)
            .build();
    // writeDeleteManifest always uses the original spec, so write with the evolved table spec.
    ManifestFile manifest =
        writeManifest(
            1000L,
            manifestEntry(Status.ADDED, 1000L, impossibleMatch),
            manifestEntry(Status.ADDED, 1000L, actualMatch),
            manifestEntry(Status.ADDED, 1000L, withoutStats));
    assertThat(manifest.partitionSpecId()).isEqualTo(spec.specId());
    Expression filter = Expressions.in("id", bucketCase.queryValues());

    // A schema-only evaluator retains the delete file because a foreign-bucket literal falls
    // inside its bounds.
    assertThat(new InclusiveMetricsEvaluator(table.schema(), filter).eval(impossibleMatch))
        .isTrue();

    try (ManifestReader<DeleteFile> reader =
        ManifestFiles.readDeleteManifest(manifest, FILE_IO, table.specs()).filterRows(filter)) {
      assertThat(Streams.stream(reader).map(DeleteFile::location))
          .containsExactlyInAnyOrder(actualMatch.location(), withoutStats.location());
    }
  }

  @Test
  public void testReaderUsesEachManifestSpecAfterPartitionEvolution() throws IOException {
    BucketInCase bucketCase = bucketInCase(1);
    PartitionSpec originalSpec = table.spec();
    DataFile originalImpossibleMatch =
        fileWithIdBounds(
            originalSpec,
            "/path/to/original-impossible-match.parquet",
            bucketCase.partition(),
            bucketCase.lower(),
            bucketCase.upper());
    ManifestFile originalManifest =
        writeManifest(
            1000L,
            manifestFormat().addExtension("original"),
            manifestEntry(Status.ADDED, 1000L, originalImpossibleMatch));

    PartitionSpec evolvedSpec = evolveSpecToIdBucket();
    DataFile evolvedImpossibleMatch =
        fileWithIdBounds(
            evolvedSpec,
            "/path/to/evolved-impossible-match.parquet",
            bucketCase.partition(),
            bucketCase.lower(),
            bucketCase.upper());
    DataFile evolvedActualMatch =
        fileWithIdBounds(
            evolvedSpec,
            "/path/to/evolved-actual-match.parquet",
            bucketCase.partition(),
            bucketCase.ownValueOutsideBounds(),
            bucketCase.ownValueOutsideBounds());
    ManifestFile evolvedManifest =
        writeManifest(
            1001L,
            manifestFormat().addExtension("evolved"),
            manifestEntry(Status.ADDED, 1001L, evolvedImpossibleMatch),
            manifestEntry(Status.ADDED, 1001L, evolvedActualMatch));
    assertThat(originalManifest.partitionSpecId()).isEqualTo(originalSpec.specId());
    assertThat(evolvedManifest.partitionSpecId()).isEqualTo(evolvedSpec.specId());
    Expression filter = Expressions.in("id", bucketCase.queryValues());

    // The original spec does not partition by id, so its files are compared against every literal.
    try (ManifestReader<DataFile> reader =
        ManifestFiles.read(originalManifest, FILE_IO, table.specs()).filterRows(filter)) {
      assertThat(Streams.stream(reader).map(DataFile::location))
          .containsExactly(originalImpossibleMatch.location());
    }

    try (ManifestReader<DataFile> reader =
        ManifestFiles.read(evolvedManifest, FILE_IO, table.specs()).filterRows(filter)) {
      assertThat(Streams.stream(reader).map(DataFile::location))
          .containsExactly(evolvedActualMatch.location());
    }
  }

  private void assertReaderUsesBucketSpecificMetricsForFileFiltering(int foreignValueCount)
      throws IOException {
    BucketInCase bucketCase = bucketInCase(foreignValueCount);
    PartitionSpec spec = evolveSpecToIdBucket();

    DataFile impossibleMatch =
        fileWithIdBounds(
            spec,
            "/path/to/impossible-match.parquet",
            bucketCase.partition(),
            bucketCase.lower(),
            bucketCase.upper());
    DataFile actualMatch =
        fileWithIdBounds(
            spec,
            "/path/to/actual-match.parquet",
            bucketCase.partition(),
            bucketCase.ownValueOutsideBounds(),
            bucketCase.ownValueOutsideBounds());
    ManifestFile manifest = writeManifest(1000L, impossibleMatch, actualMatch);
    Expression filter = Expressions.in("id", bucketCase.queryValues());

    // A schema-only evaluator retains the file because a foreign-bucket literal falls inside its
    // bounds. A large IN also exceeds the metrics evaluator's 200-value limit.
    assertThat(new InclusiveMetricsEvaluator(table.schema(), filter).eval(impossibleMatch))
        .isTrue();

    InclusiveMetricsEvaluator partitionAwareEvaluator =
        InclusiveMetricsEvaluator.forRowFilter(filter, spec, true);
    assertThat(partitionAwareEvaluator.eval(actualMatch)).isTrue();
    assertThat(partitionAwareEvaluator.eval(impossibleMatch)).isFalse();

    try (ManifestReader<DataFile> reader =
        ManifestFiles.read(manifest, FILE_IO, table.specs()).filterRows(filter)) {
      assertThat(Streams.stream(reader).map(DataFile::location))
          .containsExactly(actualMatch.location());
    }
  }

  /**
   * A file partition with lower and upper id bounds drawn from one bucket, a matching value outside
   * those bounds, and an IN list that adds foreign-bucket values inside the bounds.
   */
  private record BucketInCase(
      int partition, int lower, int upper, int ownValueOutsideBounds, List<Integer> queryValues) {}

  private PartitionSpec evolveSpecToIdBucket() {
    table.updateSpec().removeField("data_bucket").addField(Expressions.bucket("id", 16)).commit();
    return table.spec();
  }

  private static BucketInCase bucketInCase(int foreignValueCount) {
    Function<Integer, Integer> bucket =
        Transforms.<Integer>bucket(16).bind(Types.IntegerType.get());

    int partition = bucket.apply(100);
    List<Integer> valuesInPartition = Lists.newArrayList();
    for (int value = 0; valuesInPartition.size() < 302; value += 1) {
      if (bucket.apply(value) == partition) {
        valuesInPartition.add(value);
      }
    }

    int lower = valuesInPartition.get(0);
    int upper = valuesInPartition.get(300);
    int ownValueOutsideBounds = valuesInPartition.get(301);
    List<Integer> queryValues = Lists.newArrayList();
    queryValues.add(ownValueOutsideBounds);
    for (int value = lower + 1;
        value < upper && queryValues.size() <= foreignValueCount;
        value += 1) {
      if (bucket.apply(value) != partition) {
        queryValues.add(value);
      }
    }
    assertThat(queryValues).hasSize(foreignValueCount + 1);

    return new BucketInCase(partition, lower, upper, ownValueOutsideBounds, queryValues);
  }

  private static PartitionData partitionWithIdBucket(PartitionSpec spec, int partition) {
    PartitionData partitionData = new PartitionData(spec.partitionType());
    for (int pos = 0; pos < spec.fields().size(); pos += 1) {
      if ("id".equals(spec.schema().findColumnName(spec.fields().get(pos).sourceId()))) {
        partitionData.set(pos, partition);
      }
    }
    return partitionData;
  }

  private static Metrics idBoundsMetrics(PartitionSpec spec, int lower, int upper) {
    int idFieldId = spec.schema().findField("id").fieldId();
    return new Metrics(
        5L,
        null,
        ImmutableMap.of(idFieldId, 5L),
        ImmutableMap.of(idFieldId, 0L),
        null,
        ImmutableMap.of(idFieldId, Conversions.toByteBuffer(Types.IntegerType.get(), lower)),
        ImmutableMap.of(idFieldId, Conversions.toByteBuffer(Types.IntegerType.get(), upper)));
  }

  private static DeleteFile equalityDeletesWithIdBounds(
      PartitionSpec spec, String path, int partition, int lower, int upper) {
    return FileMetadata.deleteFileBuilder(spec)
        .ofEqualityDeletes(spec.schema().findField("id").fieldId())
        .withPath(path)
        .withFileSizeInBytes(10)
        .withPartition(partitionWithIdBucket(spec, partition))
        .withMetrics(idBoundsMetrics(spec, lower, upper))
        .build();
  }

  private static DataFile fileWithIdBounds(
      PartitionSpec spec, String path, int partition, int lower, int upper) {
    return DataFiles.builder(spec)
        .withPath(path)
        .withFileSizeInBytes(10)
        .withPartition(partitionWithIdBucket(spec, partition))
        .withMetrics(idBoundsMetrics(spec, lower, upper))
        .build();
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
}
