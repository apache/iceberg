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

import java.io.IOException;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.apache.iceberg.ManifestEntry.Status;
import org.apache.iceberg.exceptions.ValidationException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.Parameter;
import org.junit.jupiter.params.ParameterizedClass;

@ParameterizedClass(name = "formatVersion = {0}, branch = {1}")
public class TestReplacePartitions extends TestBase {

  static final DataFile FILE_E =
      DataFiles.builder(SPEC)
          .withPath("/path/to/data-e.parquet")
          .withFileSizeInBytes(0)
          .withPartitionPath("data_bucket=0") // same partition as FILE_A
          .withRecordCount(0)
          .build();

  static final DataFile FILE_F =
      DataFiles.builder(SPEC)
          .withPath("/path/to/data-f.parquet")
          .withFileSizeInBytes(0)
          .withPartitionPath("data_bucket=1") // same partition as FILE_B
          .withRecordCount(0)
          .build();

  static final DataFile FILE_G =
      DataFiles.builder(SPEC)
          .withPath("/path/to/data-g.parquet")
          .withFileSizeInBytes(0)
          .withPartitionPath("data_bucket=10") // no other partition
          .withRecordCount(0)
          .build();

  static final DataFile FILE_UNPARTITIONED_A =
      DataFiles.builder(PartitionSpec.unpartitioned())
          .withPath("/path/to/data-unpartitioned-a.parquet")
          .withFileSizeInBytes(10)
          .withRecordCount(1)
          .build();

  static final DataFile FILE_NULL_PARTITION =
      DataFiles.builder(SPEC)
          .withPath("/path/to/data-null-partition.parquet")
          .withFileSizeInBytes(0)
          .withPartitionPath("data_bucket=__HIVE_DEFAULT_PARTITION__")
          .withRecordCount(0)
          .build();

  // Partition spec with VOID partition transform ("alwaysNull" in Java code.)
  static final PartitionSpec SPEC_VOID =
      PartitionSpec.builderFor(SCHEMA).alwaysNull("id").bucket("data", BUCKETS_NUMBER).build();

  static final DataFile FILE_A_VOID_PARTITION =
      DataFiles.builder(SPEC_VOID)
          .withPath("/path/to/data-a-void-partition.parquet")
          .withFileSizeInBytes(10)
          .withPartitionPath("id_null=__HIVE_DEFAULT_PARTITION__/data_bucket=0")
          .withRecordCount(1)
          .build();

  static final DataFile FILE_B_VOID_PARTITION =
      DataFiles.builder(SPEC_VOID)
          .withPath("/path/to/data-b-void-partition.parquet")
          .withFileSizeInBytes(10)
          .withPartitionPath("id_null=__HIVE_DEFAULT_PARTITION__/data_bucket=1")
          .withRecordCount(10)
          .build();

  static final DeleteFile FILE_UNPARTITIONED_A_DELETES =
      FileMetadata.deleteFileBuilder(PartitionSpec.unpartitioned())
          .ofPositionDeletes()
          .withPath("/path/to/data-unpartitioned-a-deletes.parquet")
          .withFileSizeInBytes(10)
          .withRecordCount(1)
          .build();

  static final PartitionSpec SPEC_ALL_VOID =
      PartitionSpec.builderFor(SCHEMA).alwaysNull("id").alwaysNull("data").build();

  static final DataFile FILE_ALL_VOID_UNPARTITIONED_A =
      DataFiles.builder(SPEC_ALL_VOID)
          .withPath("/path/to/data-all-void-unpartitioned-a.parquet")
          .withFileSizeInBytes(10)
          .withRecordCount(1)
          .build();

  static final DataFile FILE_ALL_VOID_UNPARTITIONED_B =
      DataFiles.builder(SPEC_ALL_VOID)
          .withPath("/path/to/data-all-void-unpartitioned-b.parquet")
          .withFileSizeInBytes(10)
          .withRecordCount(1)
          .build();

  @Parameter(1)
  private String branch;

  protected static List<Object> parameters() {
    return TestHelpers.V3_AND_BELOW.stream()
        .flatMap(
            v -> Stream.of(new Object[] {v, SnapshotRef.MAIN_BRANCH}, new Object[] {v, "branch"}))
        .collect(Collectors.toList());
  }

  @Test
  public void testReplaceOnePartition() {
    commit(table, table.newFastAppend().appendFile(FILE_A).appendFile(FILE_B), branch);

    TableMetadata base = readMetadata();
    long baseId = latestSnapshot(base, branch).snapshotId();

    commit(table, table.newReplacePartitions().addFile(FILE_E), branch);

    long replaceId = latestSnapshot(readMetadata(), branch).snapshotId();
    assertThat(replaceId).isNotEqualTo(baseId);
    assertThat(latestSnapshot(table, branch).allManifests(table.io())).hasSize(2);

    // manifest is not merged because it is less than the minimum
    validateManifestEntries(
        latestSnapshot(table, branch).allManifests(table.io()).get(0),
        ids(replaceId),
        files(FILE_E),
        statuses(Status.ADDED));

    validateManifestEntries(
        latestSnapshot(table, branch).allManifests(table.io()).get(1),
        ids(replaceId, baseId),
        files(FILE_A, FILE_B),
        statuses(Status.DELETED, Status.EXISTING));
  }

  @TestTemplate
  public void testReplacePartitionAfterRename() {
    commit(table, table.newFastAppend().appendFile(FILE_A).appendFile(FILE_B), branch);

    int originalSpecId = table.spec().specId();
    long baseId = latestSnapshot(table, branch).snapshotId();

    table.updateSpec().renameField("data_bucket", "renamed_bucket").commit();
    table.refresh();

    assertThat(table.spec().specId()).isNotEqualTo(originalSpecId);

    DataFile replacement =
        DataFiles.builder(table.spec())
            .withPath("/path/to/renamed-replacement.parquet")
            .withFileSizeInBytes(10)
            .withPartitionPath("renamed_bucket=0")
            .withRecordCount(1)
            .build();

    commit(table, table.newReplacePartitions().addFile(replacement), branch);

    Snapshot snapshot = latestSnapshot(table, branch);
    assertThat(snapshot.snapshotId()).isNotEqualTo(baseId);

    assertThat(snapshot.removedDataFiles(table.io()))
        .extracting(file -> file.location().toString())
        .containsExactly(FILE_A.location().toString());

    assertThat(snapshot.addedDataFiles(table.io()))
        .extracting(file -> file.location().toString())
        .containsExactly(replacement.location().toString());
  }

  @TestTemplate
  public void testConcurrentAppendConflictAfterPartitionRename() {
    commit(table, table.newFastAppend().appendFile(FILE_B), branch);

    long baseId = latestSnapshot(table, branch).snapshotId();

    table.updateSpec().renameField("data_bucket", "renamed_bucket").commit();
    table.refresh();

    DataFile replacement =
        DataFiles.builder(table.spec())
            .withPath("/path/to/renamed-replacement.parquet")
            .withFileSizeInBytes(10)
            .withPartitionPath("renamed_bucket=0")
            .withRecordCount(1)
            .build();

    commit(table, table.newFastAppend().appendFile(FILE_A), branch);

    assertThatThrownBy(
            () ->
                commit(
                    table,
                    table
                        .newReplacePartitions()
                        .validateFromSnapshot(baseId)
                        .validateNoConflictingData()
                        .addFile(replacement),
                    branch))
        .isInstanceOf(ValidationException.class)
        .hasMessageContaining("Found conflicting files");
  }

  @TestTemplate
  public void testReplaceAndMergeOnePartition() {
    // ensure the overwrite results in a merge
    table.updateProperties().set(TableProperties.MANIFEST_MIN_MERGE_COUNT, "1").commit();

    commit(table, table.newFastAppend().appendFile(FILE_A).appendFile(FILE_B), branch);

    TableMetadata base = readMetadata();
    long baseId = latestSnapshot(base, branch).snapshotId();

    commit(table, table.newReplacePartitions().addFile(FILE_E), branch);

    long replaceId = latestSnapshot(table, branch).snapshotId();
    assertThat(replaceId).isNotEqualTo(baseId);
    assertThat(latestSnapshot(table, branch).allManifests(table.io())).hasSize(1);

    validateManifestEntries(
        latestSnapshot(table, branch).allManifests(table.io()).get(0),
        ids(replaceId, replaceId, baseId),
        files(FILE_E, FILE_A, FILE_B),
        statuses(Status.ADDED, Status.DELETED, Status.EXISTING));
  }

  @Test
  public void testReplaceWithUnpartitionedTable() throws IOException {
    Table unpartitioned =
        TestTables.create(
            tableDir, "unpartitioned", SCHEMA, PartitionSpec.unpartitioned(), formatVersion);

    assertThat(TestTables.metadataVersion("unpartitioned")).isEqualTo(0);

    commit(unpartitioned, unpartitioned.newAppend().appendFile(FILE_A), branch);
    // make sure the data was successfully added
    assertThat(TestTables.metadataVersion("unpartitioned")).isEqualTo(1);
    validateSnapshot(
        unpartitioned,
        null,
        latestSnapshot(TestTables.readMetadata("unpartitioned"), branch),
        FILE_A);

    ReplacePartitions replacePartitions = unpartitioned.newReplacePartitions().addFile(FILE_B);
    commit(unpartitioned, replacePartitions, branch);

    assertThat(TestTables.metadataVersion("unpartitioned")).isEqualTo(2);
    TableMetadata replaceMetadata = TestTables.readMetadata("unpartitioned");
    long replaceId = latestSnapshot(replaceMetadata, branch).snapshotId();

    assertThat(latestSnapshot(replaceMetadata, branch).allManifests(unpartitioned.io())).hasSize(2);

    validateManifestEntries(
        unpartitioned,
        latestSnapshot(replaceMetadata, branch).allManifests(unpartitioned.io()).get(0),
        ids(replaceId),
        files(FILE_B),
        statuses(Status.ADDED));

    validateManifestEntries(
        unpartitioned,
        latestSnapshot(replaceMetadata, branch).allManifests(unpartitioned.io()).get(1),
        ids(replaceId),
        files(FILE_A),
        statuses(Status.DELETED));
  }

  @Test
  public void testReplaceAllVoidUnpartitionedTable() {
    Table tableVoid =
        TestTables.create(tableDir, "allvoidUnpartitioned", SCHEMA, SPEC_ALL_VOID, formatVersion);

    commit(tableVoid, tableVoid.newAppend().appendFile(FILE_ALL_VOID_UNPARTITIONED_A), branch);
    validateSnapshot(
        tableVoid,
        null,
        latestSnapshot(TestTables.readMetadata("allvoidUnpartitioned"), branch),
        FILE_ALL_VOID_UNPARTITIONED_A);

    ReplacePartitions replacePartitions =
        tableVoid.newReplacePartitions().addFile(FILE_ALL_VOID_UNPARTITIONED_B);
    commit(tableVoid, replacePartitions, branch);

    assertThat(TestTables.metadataVersion("allvoidUnpartitioned")).isEqualTo(2);
    TableMetadata replaceMetadata = TestTables.readMetadata("allvoidUnpartitioned");
    long replaceId = latestSnapshot(replaceMetadata, branch).snapshotId();
    List<ManifestFile> manifestFiles =
        latestSnapshot(replaceMetadata, branch).allManifests(tableVoid.io());

    assertThat(manifestFiles).hasSize(2);

    validateManifestEntries(
        tableVoid,
        manifestFiles.get(0),
        ids(replaceId),
        files(FILE_ALL_VOID_UNPARTITIONED_B),
        statuses(Status.ADDED));

    validateManifestEntries(
        tableVoid,
        manifestFiles.get(1),
        ids(replaceId),
        files(FILE_ALL_VOID_UNPARTITIONED_A),
        statuses(Status.DELETED));
  }

  @Test
  public void testReplaceAndMergeWithUnpartitionedTable() throws IOException {
    Table unpartitioned =
        TestTables.create(
            tableDir, "unpartitioned", SCHEMA, PartitionSpec.unpartitioned(), formatVersion);

    // ensure the overwrite results in a merge
    unpartitioned.updateProperties().set(TableProperties.MANIFEST_MIN_MERGE_COUNT, "1").commit();

    assertThat(TestTables.metadataVersion("unpartitioned")).isEqualTo(1);

    AppendFiles appendFiles = unpartitioned.newAppend().appendFile(FILE_A);
    commit(unpartitioned, appendFiles, branch);

    // make sure the data was successfully added
    assertThat(TestTables.metadataVersion("unpartitioned")).isEqualTo(2);
    validateSnapshot(
        unpartitioned,
        null,
        latestSnapshot(TestTables.readMetadata("unpartitioned"), branch),
        FILE_A);

    ReplacePartitions replacePartitions = unpartitioned.newReplacePartitions().addFile(FILE_B);
    commit(unpartitioned, replacePartitions, branch);

    assertThat(TestTables.metadataVersion("unpartitioned")).isEqualTo(3);
    TableMetadata replaceMetadata = TestTables.readMetadata("unpartitioned");
    long replaceId = latestSnapshot(replaceMetadata, branch).snapshotId();

    assertThat(latestSnapshot(replaceMetadata, branch).allManifests(unpartitioned.io())).hasSize(1);

    validateManifestEntries(
        unpartitioned,
        latestSnapshot(replaceMetadata, branch).allManifests(unpartitioned.io()).get(0),
        ids(replaceId, replaceId),
        files(FILE_B, FILE_A),
        statuses(Status.ADDED, Status.DELETED));
  }

  @Test
  public void testValidationFailure() {
    commit(table, table.newFastAppend().appendFile(FILE_A).appendFile(FILE_B), branch);

    TableMetadata base = readMetadata();
    long baseId = latestSnapshot(base, branch).snapshotId();

    ReplacePartitions replace =
        table.newReplacePartitions().addFile(FILE_F).addFile(FILE_G).validateAppendOnly();

    assertThatThrownBy(() -> commit(table, replace, branch))
        .isInstanceOf(ValidationException.class)
        .hasMessageStartingWith("Cannot commit file that conflicts with existing partition");

    assertThat(latestSnapshot(readMetadata(), branch).snapshotId()).isEqualTo(baseId);
  }

  @Test
  public void testValidationSuccess() {
    commit(table, table.newFastAppend().appendFile(FILE_A).appendFile(FILE_B), branch);

    TableMetadata base = readMetadata();
    long baseId = latestSnapshot(base, branch).snapshotId();

    commit(table, table.newReplacePartitions().addFile(FILE_G).validateAppendOnly(), branch);

    long replaceId = latestSnapshot(readMetadata(), branch).snapshotId();
    assertThat(replaceId).isNotEqualTo(baseId);
    assertThat(latestSnapshot(table, branch).allManifests(table.io())).hasSize(2);

    // manifest is not merged because it is less than the minimum
    validateManifestEntries(
        latestSnapshot(table, branch).allManifests(table.io()).get(0),
        ids(replaceId),
        files(FILE_G),
        statuses(Status.ADDED));

    validateManifestEntries(
        latestSnapshot(table, branch).allManifests(table.io()).get(1),
        ids(baseId, baseId),
        files(FILE_A, FILE_B),
        statuses(Status.ADDED, Status.ADDED));
  }

  @Test
  public void testValidationNotInvoked() {
    commit(table, table.newFastAppend().appendFile(FILE_A), branch);

    TableMetadata base = readMetadata();

    // Two concurrent ReplacePartitions with No Validation Enabled
    commit(
        table,
        table
            .newReplacePartitions()
            .addFile(FILE_E)
            .validateFromSnapshot(latestSnapshot(base, branch).snapshotId()),
        branch);
    commit(
        table,
        table
            .newReplacePartitions()
            .addFile(FILE_A) // Replaces FILE_E which becomes Deleted
            .addFile(FILE_B)
            .validateFromSnapshot(latestSnapshot(base, branch).snapshotId()),
        branch);

    long replaceId = latestSnapshot(readMetadata(), branch).snapshotId();
    assertThat(latestSnapshot(table, branch).allManifests(table.io())).hasSize(2);
    validateManifestEntries(
        latestSnapshot(table, branch).allManifests(table.io()).get(0),
        ids(replaceId, replaceId),
        files(FILE_A, FILE_B),
        statuses(Status.ADDED, Status.ADDED));
    validateManifestEntries(
        latestSnapshot(table, branch).allManifests(table.io()).get(1),
        ids(replaceId),
        files(FILE_E),
        statuses(Status.DELETED));
  }

  @Test
  public void testValidateWithDefaultSnapshotId() {
    commit(table, table.newReplacePartitions().addFile(FILE_A), branch);

    // Concurrent Replace Partitions should fail with ValidationException
    ReplacePartitions replace = table.newReplacePartitions();
    assertThatThrownBy(
            () ->
                commit(
                    table,
                    replace
                        .addFile(FILE_A)
                        .addFile(FILE_B)
                        .validateNoConflictingData()
                        .validateNoConflictingDeletes(),
                    branch))
        .isInstanceOf(ValidationException.class)
        .hasMessage(
            "Found conflicting files that can contain records matching partitions "
                + "[{data_bucket=0}, {data_bucket=1}]: [/path/to/data-a.parquet]");
  }

  @Test
  public void testValidateWithNullPartition() {
    commit(table, table.newReplacePartitions().addFile(FILE_NULL_PARTITION), branch);

    // Concurrent Replace Partitions should fail with ValidationException
    ReplacePartitions replace = table.newReplacePartitions();
    assertThatThrownBy(
            () ->
                commit(
                    table,
                    replace
                        .addFile(FILE_NULL_PARTITION)
                        .addFile(FILE_B)
                        .validateNoConflictingData()
                        .validateNoConflictingDeletes(),
                    branch))
        .isInstanceOf(ValidationException.class)
        .hasMessage(
            "Found conflicting files that can contain records matching partitions "
                + "[{data_bucket=null}, {data_bucket=1}]: [/path/to/data-null-partition.parquet]");
  }

  @Test
  public void testValidateWithVoidTransform() throws IOException {
    Table tableVoid = TestTables.create(tableDir, "tablevoid", SCHEMA, SPEC_VOID, formatVersion);
    commit(tableVoid, tableVoid.newReplacePartitions().addFile(FILE_A_VOID_PARTITION), branch);

    // Concurrent Replace Partitions should fail with ValidationException
    ReplacePartitions replace = tableVoid.newReplacePartitions();
    assertThatThrownBy(
            () ->
                commit(
                    tableVoid,
                    replace
                        .addFile(FILE_A_VOID_PARTITION)
                        .addFile(FILE_B_VOID_PARTITION)
                        .validateNoConflictingData()
                        .validateNoConflictingDeletes(),
                    branch))
        .isInstanceOf(ValidationException.class)
        .hasMessage(
            "Found conflicting files that can contain records matching partitions "
                + "[{id_null=null, data_bucket=1}, {id_null=null, data_bucket=0}]: "
                + "[/path/to/data-a-void-partition.parquet]");
  }

  @Test
  public void testConcurrentReplaceConflict() {
    commit(table, table.newFastAppend().appendFile(FILE_A).appendFile(FILE_B), branch);

    TableMetadata base = readMetadata();
    long baseId = latestSnapshot(base, branch).snapshotId();

    // Concurrent Replace Partitions should fail with ValidationException
    commit(table, table.newReplacePartitions().addFile(FILE_A), branch);

    assertThatThrownBy(
            () ->
                commit(
                    table,
                    table
                        .newReplacePartitions()
                        .validateFromSnapshot(baseId)
                        .addFile(FILE_A)
                        .addFile(FILE_B)
                        .validateNoConflictingData()
                        .validateNoConflictingDeletes(),
                    branch))
        .isInstanceOf(ValidationException.class)
        .hasMessage(
            "Found conflicting files that can contain records matching partitions "
                + "[{data_bucket=0}, {data_bucket=1}]: [/path/to/data-a.parquet]");
  }

  @Test
  public void testConcurrentReplaceNoConflict() {
    commit(table, table.newFastAppend().appendFile(FILE_A), branch);

    TableMetadata base = readMetadata();
    long id1 = latestSnapshot(base, branch).snapshotId();

    // Concurrent Replace Partitions should not fail if concerning different partitions
    commit(table, table.newReplacePartitions().addFile(FILE_A), branch);
    long id2 = latestSnapshot(readMetadata(), branch).snapshotId();

    commit(
        table,
        table
            .newReplacePartitions()
            .validateFromSnapshot(id1)
            .validateNoConflictingData()
            .validateNoConflictingDeletes()
            .addFile(FILE_B),
        branch);

    long id3 = latestSnapshot(readMetadata(), branch).snapshotId();
    assertThat(latestSnapshot(table, branch).allManifests(table.io())).hasSize(2);
    validateManifestEntries(
        latestSnapshot(table, branch).allManifests(table.io()).get(0),
        ids(id3),
        files(FILE_B),
        statuses(Status.ADDED));
    validateManifestEntries(
        latestSnapshot(table, branch).allManifests(table.io()).get(1),
        ids(id2),
        files(FILE_A),
        statuses(Status.ADDED));
  }

  @Test
  public void testConcurrentReplaceConflictNonPartitioned() {
    Table unpartitioned =
        TestTables.create(
            tableDir, "unpartitioned", SCHEMA, PartitionSpec.unpartitioned(), formatVersion);
    commit(table, unpartitioned.newAppend().appendFile(FILE_UNPARTITIONED_A), branch);

    TableMetadata replaceMetadata = TestTables.readMetadata("unpartitioned");
    long replaceBaseId = latestSnapshot(replaceMetadata, branch).snapshotId();

    // Concurrent ReplacePartitions should fail with ValidationException
    commit(table, unpartitioned.newReplacePartitions().addFile(FILE_UNPARTITIONED_A), branch);

    assertThatThrownBy(
            () ->
                commit(
                    table,
                    unpartitioned
                        .newReplacePartitions()
                        .validateFromSnapshot(replaceBaseId)
                        .validateNoConflictingData()
                        .validateNoConflictingDeletes()
                        .addFile(FILE_UNPARTITIONED_A),
                    branch))
        .isInstanceOf(ValidationException.class)
        .hasMessage(
            "Found conflicting files that can contain records matching true: "
                + "[/path/to/data-unpartitioned-a.parquet]");
  }

  @Test
  public void testAppendReplaceConflict() {
    commit(table, table.newFastAppend().appendFile(FILE_A), branch);

    TableMetadata base = readMetadata();
    long baseId = latestSnapshot(base, branch).snapshotId();

    // Concurrent Append and ReplacePartition should fail with ValidationException
    commit(table, table.newFastAppend().appendFile(FILE_B), branch);

    assertThatThrownBy(
            () ->
                commit(
                    table,
                    table
                        .newReplacePartitions()
                        .validateFromSnapshot(baseId)
                        .validateNoConflictingData()
                        .validateNoConflictingDeletes()
                        .addFile(FILE_A)
                        .addFile(FILE_B),
                    branch))
        .isInstanceOf(ValidationException.class)
        .hasMessage(
            "Found conflicting files that can contain records matching partitions "
                + "[{data_bucket=0}, {data_bucket=1}]: [/path/to/data-b.parquet]");
  }

  @Test
  public void testAppendReplaceNoConflict() {
    commit(table, table.newFastAppend().appendFile(FILE_A), branch);

    TableMetadata base = readMetadata();
    long id1 = latestSnapshot(base, branch).snapshotId();

    // Concurrent Append and ReplacePartition should not conflict if concerning different partitions
    commit(table, table.newFastAppend().appendFile(FILE_B), branch);

    long id2 = latestSnapshot(readMetadata(), branch).snapshotId();

    commit(
        table,
        table
            .newReplacePartitions()
            .validateFromSnapshot(id1)
            .validateNoConflictingData()
            .validateNoConflictingDeletes()
            .addFile(FILE_A),
        branch);

    long id3 = latestSnapshot(readMetadata(), branch).snapshotId();
    assertThat(latestSnapshot(table, branch).allManifests(table.io())).hasSize(3);
    validateManifestEntries(
        latestSnapshot(table, branch).allManifests(table.io()).get(0),
        ids(id3),
        files(FILE_A),
        statuses(Status.ADDED));
    validateManifestEntries(
        latestSnapshot(table, branch).allManifests(table.io()).get(1),
        ids(id2),
        files(FILE_B),
        statuses(Status.ADDED));
    validateManifestEntries(
        latestSnapshot(table, branch).allManifests(table.io()).get(2),
        ids(id3),
        files(FILE_A),
        statuses(Status.DELETED));
  }

  @Test
  public void testAppendReplaceConflictNonPartitioned() {
    Table unpartitioned =
        TestTables.create(
            tableDir, "unpartitioned", SCHEMA, PartitionSpec.unpartitioned(), formatVersion);
    commit(table, unpartitioned.newAppend().appendFile(FILE_UNPARTITIONED_A), branch);

    TableMetadata replaceMetadata = TestTables.readMetadata("unpartitioned");
    long replaceBaseId = latestSnapshot(replaceMetadata, branch).snapshotId();

    // Concurrent Append and ReplacePartitions should fail with ValidationException
    commit(table, unpartitioned.newAppend().appendFile(FILE_UNPARTITIONED_A), branch);

    assertThatThrownBy(
            () ->
                commit(
                    table,
                    unpartitioned
                        .newReplacePartitions()
                        .validateFromSnapshot(replaceBaseId)
                        .validateNoConflictingData()
                        .validateNoConflictingDeletes()
                        .addFile(FILE_UNPARTITIONED_A),
                    branch))
        .isInstanceOf(ValidationException.class)
        .hasMessage(
            "Found conflicting files that can contain records matching true: "
                + "[/path/to/data-unpartitioned-a.parquet]");
  }

  @Test
  public void testDeleteReplaceConflict() {
    assumeThat(formatVersion).isEqualTo(2);
    commit(table, table.newFastAppend().appendFile(FILE_A), branch);

    TableMetadata base = readMetadata();
    long baseId = latestSnapshot(base, branch).snapshotId();

    // Concurrent Delete and ReplacePartition should fail with ValidationException
    commit(
        table, table.newRowDelta().addDeletes(FILE_A_DELETES).validateFromSnapshot(baseId), branch);

    assertThatThrownBy(
            () ->
                commit(
                    table,
                    table
                        .newReplacePartitions()
                        .validateFromSnapshot(baseId)
                        .validateNoConflictingData()
                        .validateNoConflictingDeletes()
                        .addFile(FILE_A),
                    branch))
        .isInstanceOf(ValidationException.class)
        .hasMessage(
            "Found new conflicting delete files that can apply to records matching "
                + "[{data_bucket=0}]: [/path/to/data-a-deletes.parquet]");
  }

  @Test
  public void testConcurrentSuccessiveDVsReplaceConflict() {
    assumeThat(formatVersion).isGreaterThanOrEqualTo(3);

    commit(table, table.newFastAppend().appendFile(FILE_A), branch);

    TableMetadata base = readMetadata();
    long baseId = latestSnapshot(base, branch).snapshotId();

    DeleteFile dv1 = newDV(FILE_A);
    commit(table, table.newRowDelta().addDeletes(dv1).validateFromSnapshot(baseId), branch);

    long dvSnapshotId = latestSnapshot(readMetadata(), branch).snapshotId();

    DeleteFile dv2 = newDV(FILE_A);
    commit(
        table,
        table.newRowDelta().removeDeletes(dv1).addDeletes(dv2).validateFromSnapshot(dvSnapshotId),
        branch);

    assertThatThrownBy(
            () ->
                commit(
                    table,
                    table
                        .newReplacePartitions()
                        .validateFromSnapshot(baseId)
                        .validateNoConflictingDeletes()
                        .addFile(FILE_A),
                    branch))
        .isInstanceOf(ValidationException.class)
        .hasMessage(
            "Found new conflicting delete files that can apply to records matching "
                + "[{data_bucket=0}]: ["
                + dv2.location()
                + ", "
                + dv1.location()
                + "]");
  }

  @Test
  public void testDeleteReplaceConflictNonPartitioned() {
    assumeThat(formatVersion).isEqualTo(2);

    Table unpartitioned =
        TestTables.create(
            tableDir, "unpartitioned", SCHEMA, PartitionSpec.unpartitioned(), formatVersion);
    commit(table, unpartitioned.newAppend().appendFile(FILE_A), branch);

    TableMetadata replaceMetadata = TestTables.readMetadata("unpartitioned");
    long replaceBaseId = latestSnapshot(replaceMetadata, branch).snapshotId();

    // Concurrent Delete and ReplacePartitions should fail with ValidationException
    commit(table, unpartitioned.newRowDelta().addDeletes(FILE_UNPARTITIONED_A_DELETES), branch);

    assertThatThrownBy(
            () ->
                commit(
                    table,
                    unpartitioned
                        .newReplacePartitions()
                        .validateFromSnapshot(replaceBaseId)
                        .validateNoConflictingData()
                        .validateNoConflictingDeletes()
                        .addFile(FILE_UNPARTITIONED_A),
                    branch))
        .isInstanceOf(ValidationException.class)
        .hasMessage(
            "Found new conflicting delete files that can apply to records matching true: "
                + "[/path/to/data-unpartitioned-a-deletes.parquet]");
  }

  @Test
  public void testDeleteReplaceNoConflict() {
    assumeThat(formatVersion).isEqualTo(2);
    commit(table, table.newFastAppend().appendFile(FILE_A), branch);
    long id1 = latestSnapshot(readMetadata(), branch).snapshotId();

    // Concurrent Delta and ReplacePartition should not conflict if concerning different partitions
    commit(
        table,
        table
            .newRowDelta()
            .addDeletes(FILE_A_DELETES)
            .validateFromSnapshot(id1)
            .validateNoConflictingDataFiles()
            .validateNoConflictingDeleteFiles()
            .validateFromSnapshot(id1),
        branch);

    long id2 = latestSnapshot(readMetadata(), branch).snapshotId();

    commit(
        table,
        table
            .newReplacePartitions()
            .validateNoConflictingData()
            .validateNoConflictingDeletes()
            .validateFromSnapshot(id1)
            .addFile(FILE_B),
        branch);

    long id3 = latestSnapshot(readMetadata(), branch).snapshotId();

    assertThat(latestSnapshot(table, branch).allManifests(table.io())).hasSize(3);
    validateManifestEntries(
        latestSnapshot(table, branch).allManifests(table.io()).get(0),
        ids(id3),
        files(FILE_B),
        statuses(Status.ADDED));
    validateManifestEntries(
        latestSnapshot(table, branch).allManifests(table.io()).get(1),
        ids(id1),
        files(FILE_A),
        statuses(Status.ADDED));
    validateDeleteManifest(
        latestSnapshot(table, branch).allManifests(table.io()).get(2),
        dataSeqs(2L),
        fileSeqs(2L),
        ids(id2),
        files(FILE_A_DELETES),
        statuses(Status.ADDED));
  }

  @Test
  public void testOverwriteReplaceConflict() {
    assumeThat(formatVersion).isEqualTo(2);
    commit(table, table.newFastAppend().appendFile(FILE_A), branch);

    TableMetadata base = readMetadata();
    long baseId = latestSnapshot(base, branch).snapshotId();

    // Concurrent Overwrite and ReplacePartition should fail with ValidationException
    commit(table, table.newOverwrite().deleteFile(FILE_A), branch);

    assertThatThrownBy(
            () ->
                commit(
                    table,
                    table
                        .newReplacePartitions()
                        .validateFromSnapshot(baseId)
                        .validateNoConflictingData()
                        .validateNoConflictingDeletes()
                        .addFile(FILE_A),
                    branch))
        .isInstanceOf(ValidationException.class)
        .hasMessage(
            "Found conflicting deleted files that can apply to records matching "
                + "[{data_bucket=0}]: [/path/to/data-a.parquet]");
  }

  @Test
  public void testOverwriteReplaceNoConflict() {
    assumeThat(formatVersion).isEqualTo(2);
    commit(table, table.newFastAppend().appendFile(FILE_A).appendFile(FILE_B), branch);

    TableMetadata base = readMetadata();
    long baseId = latestSnapshot(base, branch).snapshotId();

    // Concurrent Overwrite and ReplacePartition should not fail with if concerning different
    // partitions
    commit(table, table.newOverwrite().deleteFile(FILE_A), branch);

    commit(
        table,
        table
            .newReplacePartitions()
            .validateNoConflictingData()
            .validateNoConflictingDeletes()
            .validateFromSnapshot(baseId)
            .addFile(FILE_B),
        branch);

    long finalId = latestSnapshot(readMetadata(), branch).snapshotId();

    assertThat(latestSnapshot(table, branch).allManifests(table.io())).hasSize(2);
    validateManifestEntries(
        latestSnapshot(table, branch).allManifests(table.io()).get(0),
        ids(finalId),
        files(FILE_B),
        statuses(Status.ADDED));
    validateManifestEntries(
        latestSnapshot(table, branch).allManifests(table.io()).get(1),
        ids(finalId),
        files(FILE_B),
        statuses(Status.DELETED));
  }

  @Test
  public void testOverwriteReplaceConflictNonPartitioned() {
    assumeThat(formatVersion).isEqualTo(2);

    Table unpartitioned =
        TestTables.create(
            tableDir, "unpartitioned", SCHEMA, PartitionSpec.unpartitioned(), formatVersion);

    commit(table, unpartitioned.newAppend().appendFile(FILE_UNPARTITIONED_A), branch);

    TableMetadata replaceMetadata = TestTables.readMetadata("unpartitioned");
    long replaceBaseId = latestSnapshot(replaceMetadata, branch).snapshotId();

    // Concurrent Overwrite and ReplacePartitions should fail with ValidationException
    commit(table, unpartitioned.newOverwrite().deleteFile(FILE_UNPARTITIONED_A), branch);

    assertThatThrownBy(
            () ->
                commit(
                    table,
                    unpartitioned
                        .newReplacePartitions()
                        .validateFromSnapshot(replaceBaseId)
                        .validateNoConflictingData()
                        .validateNoConflictingDeletes()
                        .addFile(FILE_UNPARTITIONED_A),
                    branch))
        .isInstanceOf(ValidationException.class)
        .hasMessage(
            "Found conflicting deleted files that can contain records matching true: "
                + "[/path/to/data-unpartitioned-a.parquet]");
  }

  @Test
  public void testValidateOnlyDeletes() {
    commit(table, table.newAppend().appendFile(FILE_A), branch);
    long baseId = latestSnapshot(readMetadata(), branch).snapshotId();

    // Snapshot Isolation mode: appends do not conflict with replace
    commit(table, table.newAppend().appendFile(FILE_B), branch);

    commit(
        table,
        table
            .newReplacePartitions()
            .validateFromSnapshot(baseId)
            .validateNoConflictingDeletes()
            .addFile(FILE_B),
        branch);
    long finalId = latestSnapshot(readMetadata(), branch).snapshotId();

    assertThat(latestSnapshot(table, branch).allManifests(table.io())).hasSize(3);
    validateManifestEntries(
        latestSnapshot(table, branch).allManifests(table.io()).get(0),
        ids(finalId),
        files(FILE_B),
        statuses(Status.ADDED));
    validateManifestEntries(
        latestSnapshot(table, branch).allManifests(table.io()).get(1),
        ids(finalId),
        files(FILE_B),
        statuses(Status.DELETED));
    validateManifestEntries(
        latestSnapshot(table, branch).allManifests(table.io()).get(2),
        ids(baseId),
        files(FILE_A),
        statuses(Status.ADDED));
  }

  @Test
  public void testEmptyPartitionPathWithUnpartitionedTable() {
    DataFiles.builder(PartitionSpec.unpartitioned()).withPartitionPath("");
  }

  @Test
  public void replacingAndMergingOnePartitionAlsoRemovesDV() {
    assumeThat(formatVersion).isGreaterThanOrEqualTo(3);
    // ensure the overwrite results in a merge
    table.updateProperties().set(TableProperties.MANIFEST_MIN_MERGE_COUNT, "1").commit();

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

    // FILE_E has the same partition as FILE_A. The dv for FILE_A will be removed from the delete
    // manifest
    commit(table, table.newReplacePartitions().addFile(FILE_E), branch);

    Snapshot replaceSnapshot = latestSnapshot(table, branch);
    assertThat(replaceSnapshot.dataManifests(table.io())).hasSize(1);
    assertThat(replaceSnapshot.deleteManifests(table.io())).hasSize(1);

    validateManifestEntries(
        replaceSnapshot.dataManifests(table.io()).get(0),
        ids(replaceSnapshot.snapshotId(), replaceSnapshot.snapshotId(), snapshot.snapshotId()),
        files(FILE_E, FILE_A, FILE_B),
        statuses(Status.ADDED, Status.DELETED, Status.EXISTING));

    validateDeleteManifest(
        replaceSnapshot.deleteManifests(table.io()).get(0),
        dataSeqs(1L, 1L),
        fileSeqs(1L, 1L),
        ids(replaceSnapshot.snapshotId(), snapshot.snapshotId()),
        files(fileADeletes(), fileBDeletes()),
        statuses(Status.DELETED, Status.EXISTING));
  }
}
