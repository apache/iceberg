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

import static org.apache.iceberg.util.SnapshotUtil.latestSnapshot;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assumptions.assumeThat;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.apache.iceberg.ManifestEntry.Status;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.SeekableInputStream;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.relocated.com.google.common.collect.Iterables;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.StructLikeWrapper;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.Parameter;
import org.junit.jupiter.params.ParameterizedClass;
import org.mockito.Mockito;

@ParameterizedClass(name = "formatVersion = {0}, branch = {1}")
public class TestDeleteFiles extends TestBase {

  private static final DataFile DATA_FILE_BUCKET_0_IDS_0_2 =
      DataFiles.builder(SPEC)
          .withPath("/path/to/data-1.parquet")
          .withFileSizeInBytes(10)
          .withPartitionPath("data_bucket=0")
          .withMetrics(
              new Metrics(
                  5L,
                  null, // no column sizes
                  ImmutableMap.of(1, 5L, 2, 5L), // value count
                  ImmutableMap.of(1, 0L, 2, 0L), // null count
                  null, // no nan value counts
                  ImmutableMap.of(1, longToBuffer(0L)), // lower bounds
                  ImmutableMap.of(1, longToBuffer(2L)) // upper bounds
                  ))
          .build();

  private static final DataFile DATA_FILE_BUCKET_0_IDS_8_10 =
      DataFiles.builder(SPEC)
          .withPath("/path/to/data-2.parquet")
          .withFileSizeInBytes(10)
          .withPartitionPath("data_bucket=0")
          .withMetrics(
              new Metrics(
                  5L,
                  null, // no column sizes
                  ImmutableMap.of(1, 5L, 2, 5L), // value count
                  ImmutableMap.of(1, 0L, 2, 0L), // null count
                  null, // no nan value counts
                  ImmutableMap.of(1, longToBuffer(8L)), // lower bounds
                  ImmutableMap.of(1, longToBuffer(10L)) // upper bounds
                  ))
          .build();

  @Parameter(1)
  private String branch;

  protected static List<Object> parameters() {
    return TestHelpers.V3_AND_BELOW.stream()
        .flatMap(
            v ->
                Stream.of(
                    new Object[] {v, SnapshotRef.MAIN_BRANCH}, new Object[] {v, "testBranch"}))
        .collect(Collectors.toList());
  }

  @Test
  public void testMultipleDeletes() {
    commit(
        table, table.newAppend().appendFile(FILE_A).appendFile(FILE_B).appendFile(FILE_C), branch);
    Snapshot append = latestSnapshot(readMetadata(), branch);
    assertThat(version()).isEqualTo(1);
    assertThat(append.summary())
        .containsEntry(SnapshotSummary.CREATED_MANIFESTS_COUNT, "1")
        .containsEntry(SnapshotSummary.KEPT_MANIFESTS_COUNT, "0")
        .containsEntry(SnapshotSummary.REPLACED_MANIFESTS_COUNT, "0");
    validateSnapshot(null, append, FILE_A, FILE_B, FILE_C);

    commit(table, table.newDelete().deleteFile(FILE_A), branch);
    Snapshot delete1 = latestSnapshot(readMetadata(), branch);

    assertThat(version()).isEqualTo(2);
    assertThat(delete1.allManifests(FILE_IO)).hasSize(1);
    // delete rewrites manifest: 1 created, 0 kept, 1 replaced
    assertThat(delete1.summary())
        .containsEntry(SnapshotSummary.CREATED_MANIFESTS_COUNT, "1")
        .containsEntry(SnapshotSummary.KEPT_MANIFESTS_COUNT, "0")
        .containsEntry(SnapshotSummary.REPLACED_MANIFESTS_COUNT, "1");
    validateManifestEntries(
        delete1.allManifests(table.io()).get(0),
        ids(delete1.snapshotId(), append.snapshotId(), append.snapshotId()),
        files(FILE_A, FILE_B, FILE_C),
        statuses(Status.DELETED, Status.EXISTING, Status.EXISTING));

    Snapshot delete2 = commit(table, table.newDelete().deleteFile(FILE_B), branch);
    assertThat(version()).isEqualTo(3);
    assertThat(delete2.allManifests(FILE_IO)).hasSize(1);
    // second delete rewrites manifest: 1 created, 0 kept, 1 replaced
    assertThat(delete2.summary())
        .containsEntry(SnapshotSummary.CREATED_MANIFESTS_COUNT, "1")
        .containsEntry(SnapshotSummary.KEPT_MANIFESTS_COUNT, "0")
        .containsEntry(SnapshotSummary.REPLACED_MANIFESTS_COUNT, "1");
    validateManifestEntries(
        delete2.allManifests(FILE_IO).get(0),
        ids(delete2.snapshotId(), append.snapshotId()),
        files(FILE_B, FILE_C),
        statuses(Status.DELETED, Status.EXISTING));
  }

  @Test
  public void testAlreadyDeletedFilesAreIgnoredDuringDeletesByRowFilter() {
    PartitionSpec spec = table.spec();

    DataFile firstDataFile =
        DataFiles.builder(spec)
            .withPath("/path/to/data-2.parquet")
            .withFileSizeInBytes(10)
            .withPartitionPath("data_bucket=0")
            .withMetrics(
                new Metrics(
                    5L,
                    null, // no column sizes
                    ImmutableMap.of(1, 5L, 2, 5L), // value count
                    ImmutableMap.of(1, 0L, 2, 0L), // null count
                    null, // no nan value counts
                    ImmutableMap.of(1, longToBuffer(0L)), // lower bounds
                    ImmutableMap.of(1, longToBuffer(10L)) // upper bounds
                    ))
            .build();

    DataFile secondDataFile =
        DataFiles.builder(spec)
            .withPath("/path/to/data-1.parquet")
            .withFileSizeInBytes(10)
            .withPartitionPath("data_bucket=0")
            .withMetrics(
                new Metrics(
                    5L,
                    null, // no column sizes
                    ImmutableMap.of(1, 5L, 2, 5L), // value count
                    ImmutableMap.of(1, 0L, 2, 0L), // null count
                    null, // no nan value counts
                    ImmutableMap.of(1, longToBuffer(0L)), // lower bounds
                    ImmutableMap.of(1, longToBuffer(4L)) // upper bounds
                    ))
            .build();

    // add both data files
    Snapshot initialSnapshot =
        commit(
            table,
            table.newFastAppend().appendFile(firstDataFile).appendFile(secondDataFile),
            branch);

    assertThat(initialSnapshot.allManifests(FILE_IO)).hasSize(1);
    assertThat(initialSnapshot.summary())
        .containsEntry(SnapshotSummary.CREATED_MANIFESTS_COUNT, "1")
        .containsEntry(SnapshotSummary.KEPT_MANIFESTS_COUNT, "0")
        .containsEntry(SnapshotSummary.REPLACED_MANIFESTS_COUNT, "0");
    validateManifestEntries(
        initialSnapshot.allManifests(FILE_IO).get(0),
        ids(initialSnapshot.snapshotId(), initialSnapshot.snapshotId()),
        files(firstDataFile, secondDataFile),
        statuses(Status.ADDED, Status.ADDED));

    // delete the first data file
    Snapshot deleteSnapshot = commit(table, table.newDelete().deleteFile(firstDataFile), branch);
    assertThat(deleteSnapshot.allManifests(FILE_IO)).hasSize(1);
    assertThat(deleteSnapshot.summary())
        .containsEntry(SnapshotSummary.CREATED_MANIFESTS_COUNT, "1")
        .containsEntry(SnapshotSummary.KEPT_MANIFESTS_COUNT, "0")
        .containsEntry(SnapshotSummary.REPLACED_MANIFESTS_COUNT, "1");
    validateManifestEntries(
        deleteSnapshot.allManifests(FILE_IO).get(0),
        ids(deleteSnapshot.snapshotId(), initialSnapshot.snapshotId()),
        files(firstDataFile, secondDataFile),
        statuses(Status.DELETED, Status.EXISTING));

    // delete the second data file using a row filter
    // the commit should succeed as there is only one live data file
    Snapshot finalSnapshot =
        commit(table, table.newDelete().deleteFromRowFilter(Expressions.lessThan("id", 7)), branch);

    assertThat(finalSnapshot.allManifests(FILE_IO)).hasSize(1);
    assertThat(finalSnapshot.summary())
        .containsEntry(SnapshotSummary.CREATED_MANIFESTS_COUNT, "1")
        .containsEntry(SnapshotSummary.KEPT_MANIFESTS_COUNT, "0")
        .containsEntry(SnapshotSummary.REPLACED_MANIFESTS_COUNT, "1");
    validateManifestEntries(
        finalSnapshot.allManifests(FILE_IO).get(0),
        ids(finalSnapshot.snapshotId()),
        files(secondDataFile),
        statuses(Status.DELETED));
  }

  @Test
  public void testDeleteSomeFilesByRowFilterWithoutPartitionPredicates() {
    // add both data files
    Snapshot initialSnapshot =
        commit(
            table,
            table
                .newFastAppend()
                .appendFile(DATA_FILE_BUCKET_0_IDS_0_2)
                .appendFile(DATA_FILE_BUCKET_0_IDS_8_10),
            branch);

    assertThat(initialSnapshot.allManifests(FILE_IO)).hasSize(1);
    assertThat(initialSnapshot.summary())
        .containsEntry(SnapshotSummary.CREATED_MANIFESTS_COUNT, "1")
        .containsEntry(SnapshotSummary.KEPT_MANIFESTS_COUNT, "0")
        .containsEntry(SnapshotSummary.REPLACED_MANIFESTS_COUNT, "0");
    validateManifestEntries(
        initialSnapshot.allManifests(FILE_IO).get(0),
        ids(initialSnapshot.snapshotId(), initialSnapshot.snapshotId()),
        files(DATA_FILE_BUCKET_0_IDS_0_2, DATA_FILE_BUCKET_0_IDS_8_10),
        statuses(Status.ADDED, Status.ADDED));

    // delete the second one using a metrics filter (no partition filter)
    Snapshot deleteSnapshot =
        commit(
            table, table.newDelete().deleteFromRowFilter(Expressions.greaterThan("id", 5)), branch);

    assertThat(deleteSnapshot.allManifests(FILE_IO)).hasSize(1);
    assertThat(deleteSnapshot.summary())
        .containsEntry(SnapshotSummary.CREATED_MANIFESTS_COUNT, "1")
        .containsEntry(SnapshotSummary.KEPT_MANIFESTS_COUNT, "0")
        .containsEntry(SnapshotSummary.REPLACED_MANIFESTS_COUNT, "1");
    validateManifestEntries(
        deleteSnapshot.allManifests(FILE_IO).get(0),
        ids(initialSnapshot.snapshotId(), deleteSnapshot.snapshotId()),
        files(DATA_FILE_BUCKET_0_IDS_0_2, DATA_FILE_BUCKET_0_IDS_8_10),
        statuses(Status.EXISTING, Status.DELETED));
  }

  @Test
  public void testDeleteSomeFilesByRowFilterWithCombinedPredicates() {
    // add both data files
    Snapshot initialSnapshot =
        commit(
            table,
            table
                .newFastAppend()
                .appendFile(DATA_FILE_BUCKET_0_IDS_0_2)
                .appendFile(DATA_FILE_BUCKET_0_IDS_8_10),
            branch);

    assertThat(initialSnapshot.allManifests(FILE_IO)).hasSize(1);
    assertThat(initialSnapshot.summary())
        .containsEntry(SnapshotSummary.CREATED_MANIFESTS_COUNT, "1")
        .containsEntry(SnapshotSummary.KEPT_MANIFESTS_COUNT, "0")
        .containsEntry(SnapshotSummary.REPLACED_MANIFESTS_COUNT, "0");
    validateManifestEntries(
        initialSnapshot.allManifests(FILE_IO).get(0),
        ids(initialSnapshot.snapshotId(), initialSnapshot.snapshotId()),
        files(DATA_FILE_BUCKET_0_IDS_0_2, DATA_FILE_BUCKET_0_IDS_8_10),
        statuses(Status.ADDED, Status.ADDED));

    // delete the second one using a filter that relies on metrics and partition data
    Expression partPredicate = Expressions.equal(Expressions.bucket("data", 16), 0);
    Expression rowPredicate = Expressions.greaterThan("id", 5);
    Expression predicate = Expressions.and(partPredicate, rowPredicate);
    Snapshot deleteSnapshot =
        commit(table, table.newDelete().deleteFromRowFilter(predicate), branch);
    assertThat(deleteSnapshot.allManifests(FILE_IO)).hasSize(1);
    assertThat(deleteSnapshot.summary())
        .containsEntry(SnapshotSummary.CREATED_MANIFESTS_COUNT, "1")
        .containsEntry(SnapshotSummary.KEPT_MANIFESTS_COUNT, "0")
        .containsEntry(SnapshotSummary.REPLACED_MANIFESTS_COUNT, "1");
    validateManifestEntries(
        deleteSnapshot.allManifests(FILE_IO).get(0),
        ids(initialSnapshot.snapshotId(), deleteSnapshot.snapshotId()),
        files(DATA_FILE_BUCKET_0_IDS_0_2, DATA_FILE_BUCKET_0_IDS_8_10),
        statuses(Status.EXISTING, Status.DELETED));
  }

  @Test
  public void testCannotDeleteFileWhereNotAllRowsMatchPartitionFilter() {
    assumeThat(formatVersion).isEqualTo(2);

    table
        .updateSpec()
        .removeField(Expressions.bucket("data", 16))
        .addField(Expressions.truncate("data", 2))
        .commit();

    PartitionSpec spec = table.spec();

    DataFile dataFile =
        DataFiles.builder(spec)
            .withPath("/path/to/data-1.parquet")
            .withRecordCount(10)
            .withFileSizeInBytes(10)
            .withPartitionPath("data_trunc_2=aa")
            .build();

    commit(table, table.newFastAppend().appendFile(dataFile), branch);

    assertThatThrownBy(
            () ->
                commit(
                    table,
                    table.newDelete().deleteFromRowFilter(Expressions.equal("data", "aa")),
                    branch))
        .isInstanceOf(ValidationException.class)
        .hasMessageStartingWith("Cannot delete file where some, but not all, rows match filter");
  }

  @Test
  public void testDeleteCaseSensitivity() {
    Snapshot append =
        commit(table, table.newFastAppend().appendFile(DATA_FILE_BUCKET_0_IDS_0_2), branch);
    assertThat(append.summary())
        .containsEntry(SnapshotSummary.CREATED_MANIFESTS_COUNT, "1")
        .containsEntry(SnapshotSummary.KEPT_MANIFESTS_COUNT, "0")
        .containsEntry(SnapshotSummary.REPLACED_MANIFESTS_COUNT, "0");

    Expression rowFilter = Expressions.lessThan("iD", 5);

    assertThatThrownBy(
            () -> commit(table, table.newDelete().deleteFromRowFilter(rowFilter), branch))
        .isInstanceOf(ValidationException.class)
        .hasMessageStartingWith("Cannot find field 'iD'");

    assertThatThrownBy(
            () ->
                commit(
                    table,
                    table.newDelete().deleteFromRowFilter(rowFilter).caseSensitive(true),
                    branch))
        .isInstanceOf(ValidationException.class)
        .hasMessageStartingWith("Cannot find field 'iD'");

    Snapshot deleteSnapshot =
        commit(
            table, table.newDelete().deleteFromRowFilter(rowFilter).caseSensitive(false), branch);

    assertThat(deleteSnapshot.allManifests(FILE_IO)).hasSize(1);
    assertThat(deleteSnapshot.summary())
        .containsEntry(SnapshotSummary.CREATED_MANIFESTS_COUNT, "1")
        .containsEntry(SnapshotSummary.KEPT_MANIFESTS_COUNT, "0")
        .containsEntry(SnapshotSummary.REPLACED_MANIFESTS_COUNT, "1");
    validateManifestEntries(
        deleteSnapshot.allManifests(FILE_IO).get(0),
        ids(deleteSnapshot.snapshotId()),
        files(DATA_FILE_BUCKET_0_IDS_0_2),
        statuses(Status.DELETED));
  }

  @Test
  public void testDeleteFilesOnIndependentBranches() {
    String testBranch = "testBranch";
    table.newAppend().appendFile(FILE_A).appendFile(FILE_B).appendFile(FILE_C).commit();
    Snapshot initialSnapshot = table.currentSnapshot();
    assertThat(initialSnapshot.summary())
        .containsEntry(SnapshotSummary.CREATED_MANIFESTS_COUNT, "1")
        .containsEntry(SnapshotSummary.KEPT_MANIFESTS_COUNT, "0")
        .containsEntry(SnapshotSummary.REPLACED_MANIFESTS_COUNT, "0");

    // Delete A on test branch
    table.newDelete().deleteFile(FILE_A).toBranch(testBranch).commit();
    Snapshot testBranchTip = table.snapshot(testBranch);
    assertThat(testBranchTip.summary())
        .containsEntry(SnapshotSummary.CREATED_MANIFESTS_COUNT, "1")
        .containsEntry(SnapshotSummary.KEPT_MANIFESTS_COUNT, "0")
        .containsEntry(SnapshotSummary.REPLACED_MANIFESTS_COUNT, "1");

    // Delete B and C on main
    table.newDelete().deleteFile(FILE_B).deleteFile(FILE_C).commit();
    Snapshot delete2 = table.currentSnapshot();
    assertThat(delete2.summary())
        .containsEntry(SnapshotSummary.CREATED_MANIFESTS_COUNT, "1")
        .containsEntry(SnapshotSummary.KEPT_MANIFESTS_COUNT, "0")
        .containsEntry(SnapshotSummary.REPLACED_MANIFESTS_COUNT, "1");

    // Verify B and C on testBranch
    validateManifestEntries(
        Iterables.getOnlyElement(testBranchTip.allManifests(FILE_IO)),
        ids(testBranchTip.snapshotId(), initialSnapshot.snapshotId(), initialSnapshot.snapshotId()),
        files(FILE_A, FILE_B, FILE_C),
        statuses(Status.DELETED, Status.EXISTING, Status.EXISTING));

    // Verify A on main
    validateManifestEntries(
        Iterables.getOnlyElement(delete2.allManifests(FILE_IO)),
        ids(initialSnapshot.snapshotId(), delete2.snapshotId(), delete2.snapshotId()),
        files(FILE_A, FILE_B, FILE_C),
        statuses(Status.EXISTING, Status.DELETED, Status.DELETED));
  }

  @Test
  public void testDeleteWithCollision() {
    Schema schema = new Schema(Types.NestedField.required(0, "x", Types.StringType.get()));
    PartitionSpec spec = PartitionSpec.builderFor(schema).identity("x").build();
    Table collisionTable =
        TestTables.create(tableDir, "hashcollision", schema, spec, formatVersion);

    PartitionData partitionOne = new PartitionData(spec.partitionType());
    partitionOne.set(0, "Aa");
    PartitionData partitionTwo = new PartitionData(spec.partitionType());
    partitionTwo.set(0, "BB");

    assertThat(StructLikeWrapper.forType(spec.partitionType()).set(partitionTwo).hashCode())
        .isEqualTo(StructLikeWrapper.forType(spec.partitionType()).set(partitionOne).hashCode());

    DataFile testFileOne =
        DataFiles.builder(spec)
            .withPartition(partitionOne)
            .withPath("/g1.parquet")
            .withFileSizeInBytes(100)
            .withRecordCount(1)
            .build();

    DataFile testFileTwo =
        DataFiles.builder(spec)
            .withPartition(partitionTwo)
            .withRecordCount(1)
            .withFileSizeInBytes(100)
            .withPath("/g2.parquet")
            .build();

    collisionTable.newFastAppend().appendFile(testFileOne).appendFile(testFileTwo).commit();

    List<StructLike> beforeDeletePartitions =
        Lists.newArrayList(collisionTable.newScan().planFiles().iterator()).stream()
            .map(s -> ((PartitionData) s.partition()).copy())
            .collect(Collectors.toList());

    assertThat(beforeDeletePartitions).containsExactly(partitionOne, partitionTwo);

    collisionTable.newDelete().deleteFromRowFilter(Expressions.equal("x", "BB")).commit();

    List<StructLike> afterDeletePartitions =
        Lists.newArrayList(collisionTable.newScan().planFiles().iterator()).stream()
            .map(s -> ((PartitionData) s.partition()).copy())
            .collect(Collectors.toList());

    assertThat(afterDeletePartitions).containsExactly(partitionOne);
  }

  @Test
  public void testDeleteValidateFileExistence() {
    Snapshot append = commit(table, table.newFastAppend().appendFile(FILE_B), branch);
    assertThat(append.summary())
        .containsEntry(SnapshotSummary.CREATED_MANIFESTS_COUNT, "1")
        .containsEntry(SnapshotSummary.KEPT_MANIFESTS_COUNT, "0")
        .containsEntry(SnapshotSummary.REPLACED_MANIFESTS_COUNT, "0");

    Snapshot delete =
        commit(table, table.newDelete().deleteFile(FILE_B).validateFilesExist(), branch);
    assertThat(delete.summary())
        .containsEntry(SnapshotSummary.CREATED_MANIFESTS_COUNT, "1")
        .containsEntry(SnapshotSummary.KEPT_MANIFESTS_COUNT, "0")
        .containsEntry(SnapshotSummary.REPLACED_MANIFESTS_COUNT, "1");
    validateManifestEntries(
        Iterables.getOnlyElement(delete.allManifests(FILE_IO)),
        ids(delete.snapshotId()),
        files(FILE_B),
        statuses(Status.DELETED));

    assertThatThrownBy(
            () -> commit(table, table.newDelete().deleteFile(FILE_B).validateFilesExist(), branch))
        .isInstanceOf(ValidationException.class)
        .hasMessageContaining("Missing required files to delete")
        .hasMessageContaining("/path/to/data-b.parquet");

    assertThatThrownBy(
            () ->
                commit(
                    table,
                    table
                        .newDelete()
                        .deleteFile("/path/to/non-existing.parquet")
                        .validateFilesExist(),
                    branch))
        .isInstanceOf(ValidationException.class)
        .hasMessageContaining("Missing required files to delete")
        .hasMessageContaining("/path/to/non-existing.parquet");
  }

  @Test
  public void testDeleteFilesNoValidation() {
    Snapshot append = commit(table, table.newFastAppend().appendFile(FILE_B), branch);
    assertThat(append.summary())
        .containsEntry(SnapshotSummary.CREATED_MANIFESTS_COUNT, "1")
        .containsEntry(SnapshotSummary.KEPT_MANIFESTS_COUNT, "0")
        .containsEntry(SnapshotSummary.REPLACED_MANIFESTS_COUNT, "0");

    Snapshot delete1 = commit(table, table.newDelete().deleteFile(FILE_B), branch);
    assertThat(delete1.summary())
        .containsEntry(SnapshotSummary.CREATED_MANIFESTS_COUNT, "1")
        .containsEntry(SnapshotSummary.KEPT_MANIFESTS_COUNT, "0")
        .containsEntry(SnapshotSummary.REPLACED_MANIFESTS_COUNT, "1");
    validateManifestEntries(
        Iterables.getOnlyElement(delete1.allManifests(FILE_IO)),
        ids(delete1.snapshotId()),
        files(FILE_B),
        statuses(Status.DELETED));

    // deleting already deleted file results in no manifest changes
    Snapshot delete2 = commit(table, table.newDelete().deleteFile(FILE_B), branch);
    assertThat(delete2.summary())
        .containsEntry(SnapshotSummary.CREATED_MANIFESTS_COUNT, "0")
        .containsEntry(SnapshotSummary.KEPT_MANIFESTS_COUNT, "0")
        .containsEntry(SnapshotSummary.REPLACED_MANIFESTS_COUNT, "0");
    assertThat(delete2.allManifests(FILE_IO)).isEmpty();
    assertThat(SnapshotChanges.builderFor(table).snapshot(delete2).build().removedDataFiles())
        .isEmpty();
  }

  @Test
  public void testRequiredFieldsForDV() {
    assumeThat(formatVersion).as("Deletion vectors require V3").isEqualTo(3);
    assumeThat(branch)
        .as("DV field validation does not depend on the branch")
        .isEqualTo(SnapshotRef.MAIN_BRANCH);

    FileMetadata.Builder builder =
        FileMetadata.deleteFileBuilder(PartitionSpec.unpartitioned())
            .ofPositionDeletes()
            .withFormat(FileFormat.PUFFIN)
            .withPath("/path/to/data-d-deletes.puffin")
            .withFileSizeInBytes(4)
            .withRecordCount(4);

    assertThatThrownBy(builder::build)
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Content offset is required for DV");

    builder.withContentOffset(1);
    assertThatThrownBy(builder::build)
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Content size is required for DV");

    builder.withContentSizeInBytes(10);
    assertThatThrownBy(builder::build)
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Referenced data file is required for DV");
  }

  @Test
  public void removingDataFileByExpressionAlsoRemovesDV() {
    assumeThat(formatVersion).isGreaterThanOrEqualTo(3);
    DeleteFile dv1 =
        FileMetadata.deleteFileBuilder(SPEC)
            .ofPositionDeletes()
            .withPath("/path/to/data-1-deletes.puffin")
            .withFileSizeInBytes(10)
            .withPartitionPath("data_bucket=0")
            .withRecordCount(5)
            .withReferencedDataFile(DATA_FILE_BUCKET_0_IDS_0_2.location())
            .withContentOffset(4)
            .withContentSizeInBytes(6)
            .build();

    DeleteFile dv2 =
        FileMetadata.deleteFileBuilder(SPEC)
            .ofPositionDeletes()
            .withPath("/path/to/data-2-deletes.puffin")
            .withFileSizeInBytes(10)
            .withPartitionPath("data_bucket=0")
            .withRecordCount(5)
            .withReferencedDataFile(DATA_FILE_BUCKET_0_IDS_8_10.location())
            .withContentOffset(4)
            .withContentSizeInBytes(6)
            .build();

    commit(
        table,
        table
            .newRowDelta()
            .addRows(DATA_FILE_BUCKET_0_IDS_0_2)
            .addRows(DATA_FILE_BUCKET_0_IDS_8_10)
            .addDeletes(dv1)
            .addDeletes(dv2),
        branch);

    Snapshot snapshot = latestSnapshot(table, branch);
    assertThat(snapshot.sequenceNumber()).isEqualTo(1);
    assertThat(table.ops().current().lastSequenceNumber()).isEqualTo(1);
    assertThat(snapshot.summary())
        .containsEntry(SnapshotSummary.CREATED_MANIFESTS_COUNT, "2")
        .containsEntry(SnapshotSummary.KEPT_MANIFESTS_COUNT, "0")
        .containsEntry(SnapshotSummary.REPLACED_MANIFESTS_COUNT, "0");

    // deleting by row filter should also remove the orphaned dv1 from delete manifests
    commit(table, table.newDelete().deleteFromRowFilter(Expressions.lessThan("id", 5)), branch);

    Snapshot deleteSnap = latestSnapshot(table, branch);
    assertThat(deleteSnap.sequenceNumber()).isEqualTo(2);
    assertThat(table.ops().current().lastSequenceNumber()).isEqualTo(2);
    assertThat(deleteSnap.summary())
        .containsEntry(SnapshotSummary.CREATED_MANIFESTS_COUNT, "2")
        .containsEntry(SnapshotSummary.KEPT_MANIFESTS_COUNT, "0")
        .containsEntry(SnapshotSummary.REPLACED_MANIFESTS_COUNT, "2");

    assertThat(deleteSnap.deleteManifests(table.io())).hasSize(1);
    assertThat(deleteSnap.summary())
        .containsEntry(SnapshotSummary.REMOVED_DVS_PROP, "1")
        .containsEntry(SnapshotSummary.REMOVED_DELETE_FILES_PROP, "1");

    validateDeleteManifest(
        deleteSnap.deleteManifests(table.io()).get(0),
        dataSeqs(1L, 1L),
        fileSeqs(1L, 1L),
        ids(deleteSnap.snapshotId(), snapshot.snapshotId()),
        files(dv1, dv2),
        statuses(ManifestEntry.Status.DELETED, Status.EXISTING));
  }

  @Test
  public void removingDataFileByPathAlsoRemovesDV() {
    assumeThat(formatVersion).isGreaterThanOrEqualTo(3);
    commit(
        table,
        table
            .newRowDelta()
            .addRows(FILE_A)
            .addRows(FILE_B)
            .addDeletes(fileADeletes())
            .addDeletes(fileBDeletes()),
        branch);

    Snapshot snapshot = latestSnapshot(table, branch);
    assertThat(snapshot.sequenceNumber()).isEqualTo(1);
    assertThat(table.ops().current().lastSequenceNumber()).isEqualTo(1);
    assertThat(snapshot.summary())
        .containsEntry(SnapshotSummary.CREATED_MANIFESTS_COUNT, "2")
        .containsEntry(SnapshotSummary.KEPT_MANIFESTS_COUNT, "0")
        .containsEntry(SnapshotSummary.REPLACED_MANIFESTS_COUNT, "0");

    // deleting by path should also remove the orphaned DV for fileA from delete manifests
    commit(table, table.newDelete().deleteFile(FILE_A.location()), branch);

    Snapshot deleteSnap = latestSnapshot(table, branch);
    assertThat(deleteSnap.sequenceNumber()).isEqualTo(2);
    assertThat(table.ops().current().lastSequenceNumber()).isEqualTo(2);
    // delete rewrites both data and delete manifests
    assertThat(deleteSnap.summary())
        .containsEntry(SnapshotSummary.CREATED_MANIFESTS_COUNT, "2")
        .containsEntry(SnapshotSummary.KEPT_MANIFESTS_COUNT, "0")
        .containsEntry(SnapshotSummary.REPLACED_MANIFESTS_COUNT, "2");

    assertThat(deleteSnap.deleteManifests(table.io())).hasSize(1);
    assertThat(deleteSnap.summary())
        .containsEntry(SnapshotSummary.REMOVED_DVS_PROP, "1")
        .containsEntry(SnapshotSummary.REMOVED_DELETE_FILES_PROP, "1");

    validateDeleteManifest(
        deleteSnap.deleteManifests(table.io()).get(0),
        dataSeqs(1L, 1L),
        fileSeqs(1L, 1L),
        ids(deleteSnap.snapshotId(), snapshot.snapshotId()),
        files(fileADeletes(), fileBDeletes()),
        statuses(ManifestEntry.Status.DELETED, ManifestEntry.Status.EXISTING));
  }

  @Test
  public void removingDataFilesWhenTruncatingAlsoRemovesDVs() {
    assumeThat(formatVersion).isGreaterThanOrEqualTo(3);
    DeleteFile dv1 =
        FileMetadata.deleteFileBuilder(SPEC)
            .ofPositionDeletes()
            .withPath("/path/to/data-1-deletes.puffin")
            .withFileSizeInBytes(10)
            .withPartitionPath("data_bucket=0")
            .withRecordCount(5)
            .withReferencedDataFile(DATA_FILE_BUCKET_0_IDS_0_2.location())
            .withContentOffset(4)
            .withContentSizeInBytes(6)
            .build();

    DeleteFile dv2 =
        FileMetadata.deleteFileBuilder(SPEC)
            .ofPositionDeletes()
            .withPath("/path/to/data-2-deletes.puffin")
            .withFileSizeInBytes(10)
            .withPartitionPath("data_bucket=0")
            .withRecordCount(5)
            .withReferencedDataFile(DATA_FILE_BUCKET_0_IDS_8_10.location())
            .withContentOffset(4)
            .withContentSizeInBytes(6)
            .build();

    commit(
        table,
        table
            .newRowDelta()
            .addRows(DATA_FILE_BUCKET_0_IDS_0_2)
            .addRows(DATA_FILE_BUCKET_0_IDS_8_10)
            .addDeletes(dv1)
            .addDeletes(dv2),
        branch);

    Snapshot snapshot = latestSnapshot(table, branch);
    assertThat(snapshot.sequenceNumber()).isEqualTo(1);
    assertThat(table.ops().current().lastSequenceNumber()).isEqualTo(1);

    // deleting by row filter should also remove the orphaned dv1 from delete manifests. When a
    // table is truncated via TRUNCATE, the row filter is sent as Expressions.alwaysTrue()
    commit(table, table.newDelete().deleteFromRowFilter(Expressions.alwaysTrue()), branch);

    Snapshot deleteSnap = latestSnapshot(table, branch);
    assertThat(deleteSnap.sequenceNumber()).isEqualTo(2);
    assertThat(table.ops().current().lastSequenceNumber()).isEqualTo(2);

    assertThat(deleteSnap.deleteManifests(table.io())).hasSize(1);
    assertThat(deleteSnap.summary())
        .containsEntry(SnapshotSummary.REMOVED_DVS_PROP, "2")
        .containsEntry(SnapshotSummary.REMOVED_DELETE_FILES_PROP, "2");

    validateDeleteManifest(
        deleteSnap.deleteManifests(table.io()).get(0),
        dataSeqs(1L, 1L),
        fileSeqs(1L, 1L),
        ids(deleteSnap.snapshotId(), deleteSnap.snapshotId()),
        files(dv1, dv2),
        statuses(Status.DELETED, Status.DELETED));
  }

  @Test
  public void filterManifestsWithLimitedIOPool() {
    AtomicInteger peakOpenStreams = new AtomicInteger(0);
    TestTables.TestTableOperations ops =
        new TestTables.TestTableOperations("limited-test", tableDir, trackingIO(peakOpenStreams));
    Table testTable =
        TestTables.create(
            tableDir, "limited-test", SCHEMA, SPEC, SortOrder.unsorted(), formatVersion, ops);
    commit(testTable, testTable.newFastAppend().appendFile(FILE_A), branch);
    Snapshot deleteSnap = commit(testTable, testTable.newDelete().deleteFile(FILE_A), branch);
    assertThat(deleteSnap.summary()).containsEntry(SnapshotSummary.DELETED_FILES_PROP, "1");
    assertThat(peakOpenStreams.get()).isEqualTo(1);
  }

  private static ByteBuffer longToBuffer(long value) {
    return ByteBuffer.allocate(8).order(ByteOrder.LITTLE_ENDIAN).putLong(0, value);
  }

  /** Returns a {@link FileIO} that records the peak number of concurrently open input streams. */
  private static FileIO trackingIO(AtomicInteger peakOpenStreams) {
    AtomicInteger openStreams = new AtomicInteger(0);
    FileIO io = Mockito.spy(new TestTables.LocalFileIO());

    Mockito.doAnswer(
            newInputFile -> {
              InputFile file = Mockito.spy((InputFile) newInputFile.callRealMethod());
              Mockito.doAnswer(
                      newStream -> {
                        peakOpenStreams.accumulateAndGet(openStreams.incrementAndGet(), Math::max);
                        SeekableInputStream stream =
                            Mockito.spy((SeekableInputStream) newStream.callRealMethod());
                        Mockito.doAnswer(
                                close -> {
                                  openStreams.decrementAndGet();
                                  return close.callRealMethod();
                                })
                            .when(stream)
                            .close();
                        return stream;
                      })
                  .when(file)
                  .newStream();
              return file;
            })
        .when(io)
        .newInputFile(Mockito.anyString());

    return io;
  }

  @Test
  public void testDeleteByRowFilterAfterConcurrentSpecEvolution() {
    commit(table, table.newAppend().appendFile(DATA_FILE_BUCKET_0_IDS_0_2), branch);

    // Prepare DeleteFiles before spec evolution captures initial specsById in ManifestListProducer
    DeleteFiles delete = table.newDelete().deleteFromRowFilter(Expressions.equal("id", 5));

    // Evolve partition spec and append a file using the new spec
    table.updateSpec().addField("id").commit();
    PartitionSpec newSpec = table.spec();
    DataFile fileInNewSpec =
        DataFiles.builder(newSpec)
            .withPath("/path/to/data-evolved-spec.parquet")
            .withFileSizeInBytes(10)
            .withPartitionPath("data_bucket=0/id=5")
            .withMetrics(
                new Metrics(
                    5L,
                    null,
                    ImmutableMap.of(1, 5L, 2, 5L),
                    ImmutableMap.of(1, 0L, 2, 0L),
                    null,
                    ImmutableMap.of(1, longToBuffer(5L)),
                    ImmutableMap.of(1, longToBuffer(5L))))
            .build();
    commit(table, table.newAppend().appendFile(fileInNewSpec), branch);

    commit(table, delete, branch);

    Snapshot afterDelete = latestSnapshot(readMetadata(), branch);
    assertThat(afterDelete.removedDataFiles(FILE_IO))
        .extracting(ContentFile::location)
        .containsExactly(fileInNewSpec.location());
    assertThat(table.newScan().useSnapshot(afterDelete.snapshotId()).planFiles())
        .extracting(task -> task.file().location())
        .containsExactly(DATA_FILE_BUCKET_0_IDS_0_2.location());
  }

  @Test
  public void testDeleteByPathAfterConcurrentSpecEvolution() {
    commit(table, table.newAppend().appendFile(FILE_A), branch);

    // Prepare DeleteFiles before spec evolution captures initial specsById in ManifestListProducer
    String targetPath = "/path/to/data-evolved-path-delete.parquet";
    DeleteFiles delete = table.newDelete().deleteFile(targetPath);

    // Evolve partition spec and append the file using the new spec
    table.updateSpec().addField("id").commit();
    PartitionSpec newSpec = table.spec();
    DataFile fileInNewSpec =
        DataFiles.builder(newSpec)
            .withPath(targetPath)
            .withFileSizeInBytes(10)
            .withPartitionPath("data_bucket=0/id=5")
            .withRecordCount(1)
            .build();
    commit(table, table.newAppend().appendFile(fileInNewSpec), branch);

    commit(table, delete, branch);

    Snapshot afterDelete = latestSnapshot(readMetadata(), branch);
    assertThat(afterDelete.removedDataFiles(FILE_IO))
        .extracting(ContentFile::location)
        .containsExactly(targetPath);
  }

  @Test
  public void testDeleteDataFileAfterConcurrentSpecEvolution() {
    commit(table, table.newAppend().appendFile(FILE_A), branch);

    // Delete FILE_A (spec 0) prepared before concurrent spec evolution; commit must still inspect
    // manifests written with spec 1 without NPE in canContainDroppedFiles.
    DeleteFiles delete = table.newDelete().deleteFile(FILE_A);

    table.updateSpec().addField("id").commit();
    PartitionSpec newSpec = table.spec();
    DataFile fileInNewSpec =
        DataFiles.builder(newSpec)
            .withPath("/path/to/data-evolved-spec-kept.parquet")
            .withFileSizeInBytes(10)
            .withPartitionPath("data_bucket=0/id=5")
            .withRecordCount(1)
            .build();
    commit(table, table.newAppend().appendFile(fileInNewSpec), branch);

    commit(table, delete, branch);

    Snapshot afterDelete = latestSnapshot(readMetadata(), branch);
    assertThat(afterDelete.removedDataFiles(FILE_IO))
        .extracting(ContentFile::location)
        .containsExactly(FILE_A.location());
    assertThat(table.newScan().useSnapshot(afterDelete.snapshotId()).planFiles())
        .extracting(task -> task.file().location())
        .containsExactly(fileInNewSpec.location());
  }

  @Test
  public void testDeleteFilesWithEqualityDeleteAfterConcurrentSpecEvolution() {
    assumeThat(formatVersion).isGreaterThanOrEqualTo(2);
    commit(table, table.newAppend().appendFile(DATA_FILE_BUCKET_0_IDS_0_2), branch);

    // Prepare DeleteFiles (creates DeleteFileFilterManager with initial specsById)
    DeleteFiles delete = table.newDelete().deleteFromRowFilter(Expressions.equal("id", 5));

    // Evolve partition spec and add both a data file and an equality delete file under spec 1
    table.updateSpec().addField("id").commit();
    PartitionSpec newSpec = table.spec();
    DataFile fileInNewSpec =
        DataFiles.builder(newSpec)
            .withPath("/path/to/data-evolved-eq-delete.parquet")
            .withFileSizeInBytes(10)
            .withPartitionPath("data_bucket=0/id=5")
            .withMetrics(
                new Metrics(
                    5L,
                    null,
                    ImmutableMap.of(1, 5L, 2, 5L),
                    ImmutableMap.of(1, 0L, 2, 0L),
                    null,
                    ImmutableMap.of(1, longToBuffer(5L)),
                    ImmutableMap.of(1, longToBuffer(5L))))
            .build();
    DeleteFile eqDeleteInNewSpec =
        FileMetadata.deleteFileBuilder(newSpec)
            .ofEqualityDeletes(1)
            .withPath("/path/to/eq-delete-evolved-spec.parquet")
            .withFileSizeInBytes(10)
            .withPartitionPath("data_bucket=0/id=5")
            .withMetrics(
                new Metrics(
                    1L,
                    null,
                    ImmutableMap.of(1, 1L),
                    ImmutableMap.of(1, 0L),
                    null,
                    ImmutableMap.of(1, longToBuffer(5L)),
                    ImmutableMap.of(1, longToBuffer(5L))))
            .build();
    commit(table, table.newRowDelta().addRows(fileInNewSpec).addDeletes(eqDeleteInNewSpec), branch);

    commit(table, delete, branch);

    Snapshot afterDelete = latestSnapshot(readMetadata(), branch);
    assertThat(afterDelete.removedDataFiles(FILE_IO))
        .extracting(ContentFile::location)
        .containsExactly(fileInNewSpec.location());
    assertThat(afterDelete.removedDeleteFiles(FILE_IO))
        .extracting(ContentFile::location)
        .containsExactly(eqDeleteInNewSpec.location());
    assertThat(table.newScan().useSnapshot(afterDelete.snapshotId()).planFiles())
        .extracting(task -> task.file().location())
        .containsExactly(DATA_FILE_BUCKET_0_IDS_0_2.location());
  }

  @Test
  public void testDeleteDataFileInEvolvedSpecAfterPrepareAndReplacePartitions() {
    commit(table, table.newAppend().appendFile(FILE_A), branch);

    // Construct DeleteFiles and ReplacePartitions before spec evolution captures specsById
    DeleteFiles delete = table.newDelete();
    ReplacePartitions replace = table.newReplacePartitions();

    table.updateSpec().addField("id").commit();
    PartitionSpec newSpec = table.spec();
    DataFile fileInNewSpec =
        DataFiles.builder(newSpec)
            .withPath("/path/to/data-evolved-spec-direct-delete.parquet")
            .withFileSizeInBytes(10)
            .withPartitionPath("data_bucket=0/id=5")
            .withRecordCount(1)
            .build();
    commit(table, table.newAppend().appendFile(fileInNewSpec), branch);

    // Exercises SpecAwarePartitionSet refresh in ManifestFilterManager.delete(file)
    delete.deleteFile(fileInNewSpec);
    commit(table, delete, branch);

    Snapshot afterDelete = latestSnapshot(readMetadata(), branch);
    assertThat(afterDelete.removedDataFiles(FILE_IO))
        .extracting(ContentFile::location)
        .containsExactly(fileInNewSpec.location());

    // Exercises SpecAwarePartitionSet refresh in BaseReplacePartitions.addFile & dropPartition
    DataFile replacement =
        DataFiles.builder(newSpec)
            .withPath("/path/to/data-evolved-spec-replacement.parquet")
            .withFileSizeInBytes(10)
            .withPartitionPath("data_bucket=0/id=6")
            .withRecordCount(1)
            .build();
    replace.addFile(replacement);
    commit(table, replace, branch);

    Snapshot afterReplace = latestSnapshot(readMetadata(), branch);
    assertThat(afterReplace.addedDataFiles(FILE_IO))
        .extracting(ContentFile::location)
        .containsExactly(replacement.location());
  }
}
