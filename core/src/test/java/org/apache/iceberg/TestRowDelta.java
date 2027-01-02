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

import static org.apache.iceberg.SnapshotSummary.ADDED_DELETE_FILES_PROP;
import static org.apache.iceberg.SnapshotSummary.ADDED_FILES_PROP;
import static org.apache.iceberg.SnapshotSummary.ADDED_POS_DELETES_PROP;
import static org.apache.iceberg.SnapshotSummary.CHANGED_PARTITION_COUNT_PROP;
import static org.apache.iceberg.SnapshotSummary.CHANGED_PARTITION_PREFIX;
import static org.apache.iceberg.SnapshotSummary.TOTAL_DATA_FILES_PROP;
import static org.apache.iceberg.SnapshotSummary.TOTAL_DELETE_FILES_PROP;
import static org.apache.iceberg.SnapshotSummary.TOTAL_POS_DELETES_PROP;
import static org.apache.iceberg.util.SnapshotUtil.latestSnapshot;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assumptions.assumeThat;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.LongStream;
import java.util.stream.Stream;
import org.apache.iceberg.ManifestEntry.Status;
import org.apache.iceberg.deletes.BaseDVFileWriter;
import org.apache.iceberg.deletes.DVFileWriter;
import org.apache.iceberg.deletes.PositionDelete;
import org.apache.iceberg.deletes.PositionDeleteIndex;
import org.apache.iceberg.encryption.EncryptingFileIO;
import org.apache.iceberg.encryption.EncryptionManager;
import org.apache.iceberg.encryption.EncryptionTestHelpers;
import org.apache.iceberg.exceptions.CommitFailedException;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.expressions.ManifestEvaluator;
import org.apache.iceberg.expressions.Projections;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.OutputFileFactory;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableList;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableSet;
import org.apache.iceberg.relocated.com.google.common.collect.Iterables;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.collect.Sets;
import org.apache.iceberg.util.ContentFileUtil;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.Parameter;
import org.junit.jupiter.params.ParameterizedClass;

@ParameterizedClass(name = "formatVersion = {0}, branch = {1}")
public class TestRowDelta extends TestBase {

  @Parameter(1)
  private String branch;

  protected static List<Object> parameters() {
    return TestHelpers.V2_AND_V3.stream()
        .flatMap(
            v ->
                Stream.of(
                    new Object[] {v, SnapshotRef.MAIN_BRANCH}, new Object[] {v, "testBranch"}))
        .collect(Collectors.toList());
  }

  @Test
  public void addOnlyDeleteFilesProducesDeleteOperation() {
    SnapshotUpdate<?> rowDelta =
        table.newRowDelta().addDeletes(fileADeletes()).addDeletes(fileBDeletes());

    commit(table, rowDelta, branch);
    Snapshot snap = latestSnapshot(table, branch);
    assertThat(snap.sequenceNumber()).isEqualTo(1);
    assertThat(snap.operation()).isEqualTo(DataOperations.DELETE);
    assertThat(snap.deleteManifests(table.io())).hasSize(1);
    assertThat(snap.summary())
        .containsEntry(SnapshotSummary.CREATED_MANIFESTS_COUNT, "1")
        .containsEntry(SnapshotSummary.KEPT_MANIFESTS_COUNT, "0")
        .containsEntry(SnapshotSummary.REPLACED_MANIFESTS_COUNT, "0");
  }

  @Test
  public void addOnlyDataFilesProducesAppendOperation() {
    SnapshotUpdate<?> rowDelta = table.newRowDelta().addRows(FILE_A).addRows(FILE_B);

    commit(table, rowDelta, branch);
    Snapshot snap = latestSnapshot(table, branch);
    assertThat(snap.sequenceNumber()).isEqualTo(1);
    assertThat(snap.operation()).isEqualTo(DataOperations.APPEND);
    assertThat(snap.dataManifests(table.io())).hasSize(1);
    assertThat(snap.summary())
        .containsEntry(SnapshotSummary.CREATED_MANIFESTS_COUNT, "1")
        .containsEntry(SnapshotSummary.KEPT_MANIFESTS_COUNT, "0")
        .containsEntry(SnapshotSummary.REPLACED_MANIFESTS_COUNT, "0");

    validateManifest(
        snap.dataManifests(table.io()).get(0),
        dataSeqs(1L, 1L),
        fileSeqs(1L, 1L),
        ids(snap.snapshotId(), snap.snapshotId()),
        files(FILE_A, FILE_B),
        statuses(Status.ADDED, Status.ADDED));
  }

  @Test
  public void testAddRemoveRows() {
    SnapshotUpdate<?> rowDelta =
        table.newRowDelta().addRows(FILE_A).addDeletes(fileADeletes()).addDeletes(fileBDeletes());

    commit(table, rowDelta, branch);
    Snapshot snap = latestSnapshot(table, branch);
    assertThat(snap.sequenceNumber()).isEqualTo(1);
    assertThat(table.ops().current().lastSequenceNumber()).isEqualTo(1);
    assertThat(snap.operation())
        .as("Delta commit should use operation 'overwrite'")
        .isEqualTo(DataOperations.OVERWRITE);
    assertThat(snap.dataManifests(table.io())).hasSize(1);
    assertThat(snap.summary())
        .containsEntry(SnapshotSummary.CREATED_MANIFESTS_COUNT, "2")
        .containsEntry(SnapshotSummary.KEPT_MANIFESTS_COUNT, "0")
        .containsEntry(SnapshotSummary.REPLACED_MANIFESTS_COUNT, "0");

    validateManifest(
        snap.dataManifests(table.io()).get(0),
        dataSeqs(1L),
        fileSeqs(1L),
        ids(snap.snapshotId()),
        files(FILE_A),
        statuses(Status.ADDED));

    assertThat(snap.deleteManifests(table.io())).hasSize(1);
    validateDeleteManifest(
        snap.deleteManifests(table.io()).get(0),
        dataSeqs(1L, 1L),
        fileSeqs(1L, 1L),
        ids(snap.snapshotId(), snap.snapshotId()),
        files(fileADeletes(), fileBDeletes()),
        statuses(Status.ADDED, Status.ADDED));
  }

  @Test
  public void testAddRowsRemoveDataFile() {
    Snapshot firstSnap = commit(table, table.newRowDelta().addRows(FILE_A), branch);
    assertThat(firstSnap.summary())
        .containsEntry(SnapshotSummary.CREATED_MANIFESTS_COUNT, "1")
        .containsEntry(SnapshotSummary.KEPT_MANIFESTS_COUNT, "0")
        .containsEntry(SnapshotSummary.REPLACED_MANIFESTS_COUNT, "0");

    SnapshotUpdate<?> rowDelta = table.newRowDelta().addRows(FILE_B).removeRows(FILE_A);

    commit(table, rowDelta, branch);
    Snapshot snap = latestSnapshot(table, branch);
    assertThat(snap.sequenceNumber()).isEqualTo(2);
    assertThat(table.ops().current().lastSequenceNumber()).isEqualTo(2);
    assertThat(snap.operation())
        .as("Delta commit should use operation 'overwrite'")
        .isEqualTo(DataOperations.OVERWRITE);
    assertThat(snap.dataManifests(table.io())).hasSize(2);
    assertThat(snap.summary())
        .containsEntry(SnapshotSummary.CREATED_MANIFESTS_COUNT, "2")
        .containsEntry(SnapshotSummary.KEPT_MANIFESTS_COUNT, "0")
        .containsEntry(SnapshotSummary.REPLACED_MANIFESTS_COUNT, "1");

    validateManifest(
        snap.dataManifests(table.io()).get(0),
        dataSeqs(2L),
        fileSeqs(2L),
        ids(snap.snapshotId()),
        files(FILE_B),
        statuses(Status.ADDED));
  }

  @Test
  public void testValidateDataFilesExistDefaults() {
    SnapshotUpdate<?> rowDelta1 = table.newAppend().appendFile(FILE_A).appendFile(FILE_B);

    commit(table, rowDelta1, branch);

    // test changes to the table back to the snapshot where FILE_A and FILE_B existed
    long validateFromSnapshotId = latestSnapshot(table, branch).snapshotId();

    // overwrite FILE_A
    SnapshotUpdate<?> rowDelta2 = table.newOverwrite().deleteFile(FILE_A).addFile(FILE_A2);

    commit(table, rowDelta2, branch);

    // delete FILE_B
    SnapshotUpdate<?> rowDelta3 = table.newDelete().deleteFile(FILE_B);

    commit(table, rowDelta3, branch);

    long deleteSnapshotId = latestSnapshot(table, branch).snapshotId();

    assertThatThrownBy(
            () ->
                commit(
                    table,
                    table
                        .newRowDelta()
                        .addDeletes(fileADeletes())
                        .validateFromSnapshot(validateFromSnapshotId)
                        .validateDataFilesExist(ImmutableList.of(FILE_A.location())),
                    branch))
        .isInstanceOf(ValidationException.class)
        .hasMessageStartingWith("Cannot commit, missing data files");

    assertThat(latestSnapshot(table, branch).snapshotId())
        .as("Table state should not be modified by failed RowDelta operation")
        .isEqualTo(deleteSnapshotId);

    assertThat(latestSnapshot(table, branch).deleteManifests(table.io())).isEmpty();

    commit(
        table,
        table
            .newRowDelta()
            .addDeletes(fileBDeletes())
            .validateDataFilesExist(ImmutableList.of(FILE_B.location()))
            .validateFromSnapshot(validateFromSnapshotId),
        branch);

    assertThat(latestSnapshot(table, branch).deleteManifests(table.io())).hasSize(1);
    ManifestFile deletes = latestSnapshot(table, branch).deleteManifests(table.io()).get(0);
    validateDeleteManifest(
        deletes,
        dataSeqs(4L),
        fileSeqs(4L),
        ids(latestSnapshot(table, branch).snapshotId()),
        files(fileBDeletes()),
        statuses(Status.ADDED));
  }

  @Test
  public void testValidateDataFilesExistOverwrite() {
    commit(table, table.newAppend().appendFile(FILE_A).appendFile(FILE_B), branch);

    // test changes to the table back to the snapshot where FILE_A and FILE_B existed
    long validateFromSnapshotId = latestSnapshot(table, branch).snapshotId();

    // overwrite FILE_A
    commit(table, table.newOverwrite().deleteFile(FILE_A).addFile(FILE_A2), branch);

    long deleteSnapshotId = latestSnapshot(table, branch).snapshotId();

    assertThatThrownBy(
            () ->
                commit(
                    table,
                    table
                        .newRowDelta()
                        .addDeletes(fileADeletes())
                        .validateFromSnapshot(validateFromSnapshotId)
                        .validateDataFilesExist(ImmutableList.of(FILE_A.location())),
                    branch))
        .isInstanceOf(ValidationException.class)
        .hasMessageStartingWith("Cannot commit, missing data files");

    assertThat(latestSnapshot(table, branch).snapshotId())
        .as("Table state should not be modified by failed RowDelta operation")
        .isEqualTo(deleteSnapshotId);

    assertThat(latestSnapshot(table, branch).deleteManifests(table.io())).isEmpty();
  }

  @Test
  public void testValidateDataFilesExistReplacePartitions() {
    commit(table, table.newAppend().appendFile(FILE_A).appendFile(FILE_B), branch);

    // test changes to the table back to the snapshot where FILE_A and FILE_B existed
    long validateFromSnapshotId = latestSnapshot(table, branch).snapshotId();

    // overwrite FILE_A's partition
    commit(table, table.newReplacePartitions().addFile(FILE_A2), branch);

    long deleteSnapshotId = latestSnapshot(table, branch).snapshotId();

    assertThatThrownBy(
            () ->
                commit(
                    table,
                    table
                        .newRowDelta()
                        .addDeletes(fileADeletes())
                        .validateFromSnapshot(validateFromSnapshotId)
                        .validateDataFilesExist(ImmutableList.of(FILE_A.location())),
                    branch))
        .isInstanceOf(ValidationException.class)
        .hasMessageStartingWith("Cannot commit, missing data files");

    assertThat(latestSnapshot(table, branch).snapshotId())
        .as("Table state should not be modified by failed RowDelta operation")
        .isEqualTo(deleteSnapshotId);

    assertThat(latestSnapshot(table, branch).deleteManifests(table.io())).isEmpty();
  }

  @Test
  public void testValidateDataFilesExistFromSnapshot() {
    commit(table, table.newAppend().appendFile(FILE_A).appendFile(FILE_B), branch);

    long appendSnapshotId = latestSnapshot(table, branch).snapshotId();

    // overwrite FILE_A's partition
    commit(table, table.newReplacePartitions().addFile(FILE_A2), branch);

    // test changes to the table back to the snapshot where FILE_A was overwritten
    long validateFromSnapshotId = latestSnapshot(table, branch).snapshotId();
    long replaceSnapshotId = latestSnapshot(table, branch).snapshotId();

    // even though FILE_A was deleted, it happened before the "from" snapshot, so the validation
    // allows it
    commit(
        table,
        table
            .newRowDelta()
            .addDeletes(fileADeletes())
            .validateFromSnapshot(validateFromSnapshotId)
            .validateDataFilesExist(ImmutableList.of(FILE_A.location())),
        branch);

    Snapshot snap = latestSnapshot(table, branch);
    assertThat(snap.sequenceNumber()).isEqualTo(3);
    assertThat(table.ops().current().lastSequenceNumber()).isEqualTo(3);

    assertThat(snap.dataManifests(table.io())).hasSize(2);
    // manifest with FILE_A2 added
    validateManifest(
        snap.dataManifests(table.io()).get(0),
        dataSeqs(2L),
        fileSeqs(2L),
        ids(replaceSnapshotId),
        files(FILE_A2),
        statuses(Status.ADDED));

    // manifest with FILE_A deleted
    validateManifest(
        snap.dataManifests(table.io()).get(1),
        dataSeqs(1L, 1L),
        fileSeqs(1L, 1L),
        ids(replaceSnapshotId, appendSnapshotId),
        files(FILE_A, FILE_B),
        statuses(Status.DELETED, Status.EXISTING));

    assertThat(snap.deleteManifests(table.io())).hasSize(1);
    validateDeleteManifest(
        snap.deleteManifests(table.io()).get(0),
        dataSeqs(3L),
        fileSeqs(3L),
        ids(snap.snapshotId()),
        files(fileADeletes()),
        statuses(Status.ADDED));
  }

  @Test
  public void testFileDeleteAndRowDelete() {
    commit(table, table.newAppend().appendFile(FILE_A).appendFile(FILE_B), branch);
    long initialCommit = latestSnapshot(table, branch).snapshotId();

    commit(
        table,
        table
            .newRowDelta()
            .addDeletes(fileADeletes())
            .addRows(FILE_A2)
            .removeRows(FILE_B)
            .validateFromSnapshot(initialCommit)
            .validateDataFilesExist(ImmutableList.of(FILE_A.location())),
        branch);

    Snapshot snap = latestSnapshot(table, branch);
    assertThat(snap.sequenceNumber()).isEqualTo(2);
    assertThat(table.ops().current().lastSequenceNumber()).isEqualTo(2);

    assertThat(snap.dataManifests(table.io())).hasSize(2);
    // manifest with FILE_A2 added
    validateManifest(
        snap.dataManifests(table.io()).get(0),
        dataSeqs(2L),
        fileSeqs(2L),
        ids(snap.snapshotId()),
        files(FILE_A2),
        statuses(Status.ADDED));

    // manifest with FILE_A deleted
    validateManifest(
        snap.dataManifests(table.io()).get(1),
        dataSeqs(1L, 1L),
        fileSeqs(1L, 1L),
        ids(initialCommit, snap.snapshotId()),
        files(FILE_A, FILE_B),
        statuses(Status.EXISTING, Status.DELETED));

    assertThat(snap.deleteManifests(table.io())).hasSize(1);
    validateDeleteManifest(
        snap.deleteManifests(table.io()).get(0),
        dataSeqs(2L),
        fileSeqs(2L),
        ids(snap.snapshotId()),
        files(fileADeletes()),
        statuses(Status.ADDED));
  }

  @Test
  public void testValidateFileDeleteAndRowDelete() {
    commit(table, table.newAppend().appendFile(FILE_A).appendFile(FILE_B), branch);
    long initialCommit = latestSnapshot(table, branch).snapshotId();

    commit(
        table,
        table
            .newRowDelta()
            .addDeletes(fileBDeletes())
            .validateFromSnapshot(initialCommit)
            .validateDataFilesExist(ImmutableList.of(FILE_A.location())),
        branch);

    assertThatThrownBy(
            () -> {
              commit(
                  table,
                  table
                      .newRowDelta()
                      .addDeletes(fileADeletes())
                      .addRows(FILE_A2)
                      .removeRows(FILE_B)
                      .validateFromSnapshot(initialCommit)
                      .validateNoConflictingDeleteFiles()
                      .validateDataFilesExist(ImmutableList.of(FILE_A.location())),
                  branch);
            })
        .isInstanceOf(ValidationException.class)
        .hasMessageContaining("found new delete for replaced data file: " + FILE_B);
  }

  @Test
  public void testValidateFileDeleteAndRowDeleteSameFile() {
    commit(table, table.newAppend().appendFile(FILE_A), branch);
    long initialCommit = latestSnapshot(table, branch).snapshotId();

    // test adding a delete vector to a deleted file
    assertThatThrownBy(
            () -> {
              commit(
                  table,
                  table
                      .newRowDelta()
                      .addDeletes(fileADeletes())
                      .removeRows(FILE_A)
                      .validateFromSnapshot(initialCommit)
                      .validateDeletedFiles()
                      .validateDataFilesExist(ImmutableList.of(FILE_A.location())),
                  branch);
            })
        .isInstanceOf(ValidationException.class)
        .hasMessageContaining("Cannot delete data files")
        .hasMessageContaining(FILE_A.location());
  }

  @Test
  public void testValidateRemoveRows() {
    commit(table, table.newAppend().appendFile(FILE_B), branch);
    long initialCommit = latestSnapshot(table, branch).snapshotId();

    // Remove a file which does not exist
    assertThatThrownBy(
            () -> {
              commit(
                  table,
                  table
                      .newRowDelta()
                      .removeRows(FILE_A)
                      .validateFromSnapshot(initialCommit)
                      .validateDeletedFiles(),
                  branch);
            })
        .isInstanceOf(ValidationException.class)
        .hasMessageContaining("Missing required files to delete:")
        .hasMessageContaining(FILE_A.location());

    // Should succeed if validation is ignored
    commit(
        table, table.newRowDelta().removeRows(FILE_A).validateFromSnapshot(initialCommit), branch);

    // Commit should be a no-op
    Snapshot snap = latestSnapshot(table, branch);
    validateManifest(
        snap.dataManifests(table.io()).get(0),
        dataSeqs(1L),
        fileSeqs(1L),
        ids(initialCommit),
        files(FILE_B),
        statuses(Status.ADDED));
  }

  @Test
  public void testValidateDataFilesExistRewrite() {
    commit(table, table.newAppend().appendFile(FILE_A).appendFile(FILE_B), branch);

    // test changes to the table back to the snapshot where FILE_A and FILE_B existed
    long validateFromSnapshotId = latestSnapshot(table, branch).snapshotId();

    // rewrite FILE_A
    commit(
        table,
        table.newRewrite().rewriteFiles(Sets.newHashSet(FILE_A), Sets.newHashSet(FILE_A2)),
        branch);

    long deleteSnapshotId = latestSnapshot(table, branch).snapshotId();

    assertThatThrownBy(
            () ->
                commit(
                    table,
                    table
                        .newRowDelta()
                        .addDeletes(fileADeletes())
                        .validateFromSnapshot(validateFromSnapshotId)
                        .validateDataFilesExist(ImmutableList.of(FILE_A.location())),
                    branch))
        .isInstanceOf(ValidationException.class)
        .hasMessageStartingWith("Cannot commit, missing data files");

    assertThat(latestSnapshot(table, branch).snapshotId())
        .as("Table state should not be modified by failed RowDelta operation")
        .isEqualTo(deleteSnapshotId);

    assertThat(latestSnapshot(table, branch).deleteManifests(table.io())).isEmpty();
  }

  @Test
  public void testValidateDataFilesExistValidateDeletes() {
    commit(table, table.newAppend().appendFile(FILE_A).appendFile(FILE_B), branch);

    // test changes to the table back to the snapshot where FILE_A and FILE_B existed
    long validateFromSnapshotId = latestSnapshot(table, branch).snapshotId();

    // delete FILE_A
    commit(table, table.newDelete().deleteFile(FILE_A), branch);

    long deleteSnapshotId = latestSnapshot(table, branch).snapshotId();

    assertThatThrownBy(
            () ->
                commit(
                    table,
                    table
                        .newRowDelta()
                        .addDeletes(fileADeletes())
                        .validateDeletedFiles()
                        .validateFromSnapshot(validateFromSnapshotId)
                        .validateDataFilesExist(ImmutableList.of(FILE_A.location())),
                    branch))
        .isInstanceOf(ValidationException.class)
        .hasMessageStartingWith("Cannot commit, missing data files");

    assertThat(latestSnapshot(table, branch).snapshotId())
        .as("Table state should not be modified by failed RowDelta operation")
        .isEqualTo(deleteSnapshotId);

    assertThat(latestSnapshot(table, branch).deleteManifests(table.io())).isEmpty();
  }

  @Test
  public void testValidateNoConflicts() {
    commit(table, table.newAppend().appendFile(FILE_A), branch);

    // test changes to the table back to the snapshot where FILE_A and FILE_B existed
    long validateFromSnapshotId = latestSnapshot(table, branch).snapshotId();

    // delete FILE_A
    commit(table, table.newAppend().appendFile(FILE_A2), branch);

    long appendSnapshotId = latestSnapshot(table, branch).snapshotId();

    assertThatThrownBy(
            () ->
                commit(
                    table,
                    table
                        .newRowDelta()
                        .addDeletes(fileADeletes())
                        .validateFromSnapshot(validateFromSnapshotId)
                        .conflictDetectionFilter(
                            Expressions.equal("data", "u")) // bucket16("u") -> 0
                        .validateNoConflictingDataFiles(),
                    branch))
        .isInstanceOf(ValidationException.class)
        .hasMessageStartingWith("Found conflicting files");

    assertThat(latestSnapshot(table, branch).snapshotId())
        .as("Table state should not be modified by failed RowDelta operation")
        .isEqualTo(appendSnapshotId);

    assertThat(latestSnapshot(table, branch).deleteManifests(table.io())).isEmpty();
  }

  @Test
  public void testValidateNoConflictsFromSnapshot() {
    commit(table, table.newAppend().appendFile(FILE_A), branch);

    long appendSnapshotId = latestSnapshot(table, branch).snapshotId();

    // delete FILE_A
    commit(table, table.newAppend().appendFile(FILE_A2), branch);

    // even though FILE_A2 was added, it happened before the "from" snapshot, so the validation
    // allows it
    long validateFromSnapshotId = latestSnapshot(table, branch).snapshotId();

    commit(
        table,
        table
            .newRowDelta()
            .addDeletes(fileADeletes())
            .validateDeletedFiles()
            .validateFromSnapshot(validateFromSnapshotId)
            .validateDataFilesExist(ImmutableList.of(FILE_A.location()))
            .conflictDetectionFilter(Expressions.equal("data", "u")) // bucket16("u") -> 0
            .validateNoConflictingDataFiles(),
        branch);

    Snapshot snap = latestSnapshot(table, branch);
    assertThat(snap.sequenceNumber()).isEqualTo(3);
    assertThat(table.ops().current().lastSequenceNumber()).isEqualTo(3);

    assertThat(snap.dataManifests(table.io())).hasSize(2);
    // manifest with FILE_A2 added
    validateManifest(
        snap.dataManifests(table.io()).get(0),
        dataSeqs(2L),
        fileSeqs(2L),
        ids(validateFromSnapshotId),
        files(FILE_A2),
        statuses(Status.ADDED));

    // manifest with FILE_A added
    validateManifest(
        snap.dataManifests(table.io()).get(1),
        dataSeqs(1L),
        fileSeqs(1L),
        ids(appendSnapshotId),
        files(FILE_A),
        statuses(Status.ADDED));

    assertThat(snap.deleteManifests(table.io())).hasSize(1);
    validateDeleteManifest(
        snap.deleteManifests(table.io()).get(0),
        dataSeqs(3L),
        fileSeqs(3L),
        ids(snap.snapshotId()),
        files(fileADeletes()),
        statuses(Status.ADDED));
  }

  @Test
  public void testOverwriteWithRemoveRows() {
    commit(
        table,
        table.newRowDelta().addRows(FILE_A).addDeletes(fileADeletes()).addDeletes(fileBDeletes()),
        branch);

    long deltaSnapshotId = latestSnapshot(table, branch).snapshotId();
    assertThat(latestSnapshot(table, branch).sequenceNumber()).isEqualTo(1);
    assertThat(latestSnapshot(table, branch).operation()).isEqualTo(DataOperations.OVERWRITE);
    assertThat(table.ops().current().lastSequenceNumber()).isEqualTo(1);

    // overwriting by a filter will also remove delete files that match because all matching data
    // files are removed.
    commit(
        table,
        table
            .newOverwrite()
            .overwriteByRowFilter(Expressions.equal(Expressions.bucket("data", 16), 0)),
        branch);

    Snapshot snap = latestSnapshot(table, branch);
    assertThat(snap.sequenceNumber()).isEqualTo(2);
    assertThat(table.ops().current().lastSequenceNumber()).isEqualTo(2);

    assertThat(snap.dataManifests(table.io())).hasSize(1);
    validateManifest(
        snap.dataManifests(table.io()).get(0),
        dataSeqs(1L),
        fileSeqs(1L),
        ids(snap.snapshotId()),
        files(FILE_A),
        statuses(Status.DELETED));

    assertThat(snap.deleteManifests(table.io())).hasSize(1);
    validateDeleteManifest(
        snap.deleteManifests(table.io()).get(0),
        dataSeqs(1L, 1L),
        fileSeqs(1L, 1L),
        ids(snap.snapshotId(), deltaSnapshotId),
        files(fileADeletes(), fileBDeletes()),
        statuses(Status.DELETED, Status.EXISTING));
  }

  @Test
  public void testReplacePartitionsWithRemoveRows() {
    commit(
        table,
        table.newRowDelta().addRows(FILE_A).addDeletes(fileADeletes()).addDeletes(fileBDeletes()),
        branch);

    long deltaSnapshotId = latestSnapshot(table, branch).snapshotId();
    assertThat(latestSnapshot(table, branch).sequenceNumber()).isEqualTo(1);
    assertThat(latestSnapshot(table, branch).operation()).isEqualTo(DataOperations.OVERWRITE);
    assertThat(table.ops().current().lastSequenceNumber()).isEqualTo(1);

    // overwriting the partition will also remove delete files that match because all matching data
    // files are removed.
    commit(table, table.newReplacePartitions().addFile(FILE_A2), branch);

    Snapshot snap = latestSnapshot(table, branch);
    assertThat(snap.sequenceNumber()).isEqualTo(2);
    assertThat(table.ops().current().lastSequenceNumber()).isEqualTo(2);

    assertThat(snap.dataManifests(table.io())).hasSize(2);
    int deleteManifestPos = snap.dataManifests(table.io()).get(0).deletedFilesCount() > 0 ? 0 : 1;
    validateManifest(
        snap.dataManifests(table.io()).get(deleteManifestPos),
        dataSeqs(1L),
        fileSeqs(1L),
        ids(snap.snapshotId()),
        files(FILE_A),
        statuses(Status.DELETED));
    int appendManifestPos = deleteManifestPos == 0 ? 1 : 0;
    validateManifest(
        snap.dataManifests(table.io()).get(appendManifestPos),
        dataSeqs(2L),
        fileSeqs(2L),
        ids(snap.snapshotId()),
        files(FILE_A2),
        statuses(Status.ADDED));

    assertThat(snap.deleteManifests(table.io())).hasSize(1);
    validateDeleteManifest(
        snap.deleteManifests(table.io()).get(0),
        dataSeqs(1L, 1L),
        fileSeqs(1L, 1L),
        ids(snap.snapshotId(), deltaSnapshotId),
        files(fileADeletes(), fileBDeletes()),
        statuses(Status.DELETED, Status.EXISTING));
  }

  @Test
  public void testDeleteByExpressionWithRemoveRows() {
    commit(
        table,
        table.newRowDelta().addRows(FILE_A).addDeletes(fileADeletes()).addDeletes(fileBDeletes()),
        branch);

    assertThat(latestSnapshot(table, branch).sequenceNumber()).isEqualTo(1);
    assertThat(latestSnapshot(table, branch).operation()).isEqualTo(DataOperations.OVERWRITE);
    assertThat(table.ops().current().lastSequenceNumber()).isEqualTo(1);

    // deleting with a filter will also remove delete files that match because all matching data
    // files are removed.
    commit(table, table.newDelete().deleteFromRowFilter(Expressions.alwaysTrue()), branch);

    Snapshot snap = latestSnapshot(table, branch);
    assertThat(snap.sequenceNumber()).isEqualTo(2);
    assertThat(table.ops().current().lastSequenceNumber()).isEqualTo(2);

    assertThat(snap.deleteManifests(table.io())).hasSize(1);
    validateManifest(
        snap.dataManifests(table.io()).get(0),
        dataSeqs(1L),
        fileSeqs(1L),
        ids(snap.snapshotId()),
        files(FILE_A),
        statuses(Status.DELETED));

    assertThat(snap.deleteManifests(table.io())).hasSize(1);
    validateDeleteManifest(
        snap.deleteManifests(table.io()).get(0),
        dataSeqs(1L, 1L),
        fileSeqs(1L, 1L),
        ids(snap.snapshotId(), snap.snapshotId()),
        files(fileADeletes(), fileBDeletes()),
        statuses(Status.DELETED, Status.DELETED));
  }

  @Test
  public void testDeleteDataFileWithRemoveRows() {
    commit(
        table,
        table.newRowDelta().addRows(FILE_A).addDeletes(fileADeletes()).addDeletes(fileBDeletes()),
        branch);

    long deltaSnapshotId = latestSnapshot(table, branch).snapshotId();
    assertThat(latestSnapshot(table, branch).sequenceNumber()).isEqualTo(1);
    assertThat(latestSnapshot(table, branch).operation()).isEqualTo(DataOperations.OVERWRITE);
    assertThat(table.ops().current().lastSequenceNumber()).isEqualTo(1);

    // deleting a specific data file will not affect a delete file in v2 or less
    commit(table, table.newDelete().deleteFile(FILE_A), branch);

    Snapshot deleteSnap = latestSnapshot(table, branch);
    assertThat(deleteSnap.sequenceNumber()).isEqualTo(2);
    assertThat(table.ops().current().lastSequenceNumber()).isEqualTo(2);

    assertThat(deleteSnap.deleteManifests(table.io())).hasSize(1);
    validateManifest(
        deleteSnap.dataManifests(table.io()).get(0),
        dataSeqs(1L),
        fileSeqs(1L),
        ids(deleteSnap.snapshotId()),
        files(FILE_A),
        statuses(Status.DELETED));

    Iterator<Long> ids =
        formatVersion >= 3
            ? ids(deleteSnap.snapshotId(), deltaSnapshotId)
            : ids(deltaSnapshotId, deltaSnapshotId);
    Iterator<Status> statuses =
        formatVersion >= 3
            ? statuses(Status.DELETED, Status.EXISTING)
            : statuses(Status.ADDED, Status.ADDED);
    validateDeleteManifest(
        deleteSnap.deleteManifests(table.io()).get(0),
        dataSeqs(1L, 1L),
        fileSeqs(1L, 1L),
        ids,
        files(fileADeletes(), fileBDeletes()),
        statuses);

    // the manifest that removed FILE_A will be dropped next commit, causing the min sequence number
    // of all data files to be 2, the largest known sequence number. This will cause FILE_A_DELETES
    // to be removed because it is too old to apply to any data files.
    commit(table, table.newRowDelta().removeDeletes(fileBDeletes()), branch);

    Snapshot nextSnap = latestSnapshot(table, branch);
    assertThat(nextSnap.sequenceNumber()).isEqualTo(3);
    assertThat(table.ops().current().lastSequenceNumber()).isEqualTo(3);

    assertThat(nextSnap.dataManifests(table.io())).isEmpty();
    assertThat(nextSnap.deleteManifests(table.io())).hasSize(1);
    validateDeleteManifest(
        nextSnap.deleteManifests(table.io()).get(0),
        dataSeqs(1L, 1L),
        fileSeqs(1L, 1L),
        ids(nextSnap.snapshotId(), nextSnap.snapshotId()),
        formatVersion >= 3 ? files(fileBDeletes()) : files(fileADeletes(), fileBDeletes()),
        statuses(Status.DELETED, Status.DELETED));
  }

  @Test
  public void testFastAppendDoesNotRemoveStaleDeleteFiles() {
    commit(table, table.newRowDelta().addRows(FILE_A).addDeletes(fileADeletes()), branch);

    long deltaSnapshotId = latestSnapshot(table, branch).snapshotId();
    assertThat(latestSnapshot(table, branch).sequenceNumber()).isEqualTo(1);
    assertThat(latestSnapshot(table, branch).operation()).isEqualTo(DataOperations.OVERWRITE);
    assertThat(table.ops().current().lastSequenceNumber()).isEqualTo(1);

    // deleting a specific data file will not affect a delete file
    commit(table, table.newDelete().deleteFile(FILE_A), branch);

    Snapshot deleteSnap = latestSnapshot(table, branch);
    assertThat(deleteSnap.sequenceNumber()).isEqualTo(2);
    assertThat(table.ops().current().lastSequenceNumber()).isEqualTo(2);

    assertThat(deleteSnap.deleteManifests(table.io())).hasSize(1);
    validateManifest(
        deleteSnap.dataManifests(table.io()).get(0),
        dataSeqs(1L),
        fileSeqs(1L),
        ids(deleteSnap.snapshotId()),
        files(FILE_A),
        statuses(Status.DELETED));

    assertThat(deleteSnap.deleteManifests(table.io())).hasSize(1);
    validateDeleteManifest(
        deleteSnap.deleteManifests(table.io()).get(0),
        dataSeqs(1L),
        fileSeqs(1L),
        ids(formatVersion >= 3 ? deleteSnap.snapshotId() : deltaSnapshotId),
        files(fileADeletes()),
        statuses(formatVersion >= 3 ? Status.DELETED : Status.ADDED));

    // the manifest that removed FILE_A will be dropped next merging commit, but FastAppend will not
    // remove it
    commit(table, table.newFastAppend().appendFile(FILE_B), branch);

    Snapshot nextSnap = latestSnapshot(table, branch);
    assertThat(nextSnap.sequenceNumber()).isEqualTo(3);
    assertThat(table.ops().current().lastSequenceNumber()).isEqualTo(3);

    assertThat(nextSnap.dataManifests(table.io())).hasSize(2);
    int deleteManifestPos =
        nextSnap.dataManifests(table.io()).get(0).deletedFilesCount() > 0 ? 0 : 1;
    validateManifest(
        nextSnap.dataManifests(table.io()).get(deleteManifestPos),
        dataSeqs(1L),
        fileSeqs(1L),
        ids(deleteSnap.snapshotId()),
        files(FILE_A),
        statuses(Status.DELETED));
    int appendManifestPos = deleteManifestPos == 0 ? 1 : 0;
    validateManifest(
        nextSnap.dataManifests(table.io()).get(appendManifestPos),
        dataSeqs(3L),
        fileSeqs(3L),
        ids(nextSnap.snapshotId()),
        files(FILE_B),
        statuses(Status.ADDED));

    assertThat(nextSnap.deleteManifests(table.io())).hasSize(1);
    validateDeleteManifest(
        nextSnap.deleteManifests(table.io()).get(0),
        dataSeqs(1L),
        fileSeqs(1L),
        ids(formatVersion >= 3 ? deleteSnap.snapshotId() : deltaSnapshotId),
        files(fileADeletes()),
        statuses(formatVersion >= 3 ? Status.DELETED : Status.ADDED));
  }

  @Test
  public void testValidateDataFilesExistWithConflictDetectionFilter() {
    // change the spec to be partitioned by data
    table
        .updateSpec()
        .removeField(Expressions.bucket("data", 16))
        .addField(Expressions.ref("data"))
        .commit();

    // add a data file to partition A
    DataFile dataFile1 =
        DataFiles.builder(table.spec())
            .withPath("/path/to/data-a.parquet")
            .withFileSizeInBytes(10)
            .withPartitionPath("data=a")
            .withRecordCount(1)
            .build();

    commit(table, table.newAppend().appendFile(dataFile1), branch);

    // add a data file to partition B
    DataFile dataFile2 =
        DataFiles.builder(table.spec())
            .withPath("/path/to/data-b.parquet")
            .withFileSizeInBytes(10)
            .withPartitionPath("data=b")
            .withRecordCount(1)
            .build();

    commit(table, table.newAppend().appendFile(dataFile2), branch);

    // use this snapshot as the starting snapshot in rowDelta
    Snapshot baseSnapshot = latestSnapshot(table, branch);

    // add a delete file for partition A
    DeleteFile deleteFile = newDeletes(dataFile1);

    Expression conflictDetectionFilter = Expressions.equal("data", "a");
    RowDelta rowDelta =
        table
            .newRowDelta()
            .addDeletes(deleteFile)
            .validateDataFilesExist(ImmutableList.of(dataFile1.location()))
            .validateDeletedFiles()
            .validateFromSnapshot(baseSnapshot.snapshotId())
            .conflictDetectionFilter(conflictDetectionFilter)
            .validateNoConflictingDataFiles();

    // concurrently delete the file for partition B
    commit(table, table.newDelete().deleteFile(dataFile2), branch);

    // commit the delta for partition A
    commit(table, rowDelta, branch);

    assertThat(latestSnapshot(table, branch).deleteManifests(table.io())).hasSize(1);
    ManifestFile deletes = latestSnapshot(table, branch).deleteManifests(table.io()).get(0);
    validateDeleteManifest(
        deletes,
        dataSeqs(4L),
        fileSeqs(4L),
        ids(latestSnapshot(table, branch).snapshotId()),
        files(deleteFile),
        statuses(Status.ADDED));
  }

  @Test
  public void testValidateDataFilesDoNotExistWithConflictDetectionFilter() {
    // change the spec to be partitioned by data
    table
        .updateSpec()
        .removeField(Expressions.bucket("data", 16))
        .addField(Expressions.ref("data"))
        .commit();

    // add a data file to partition A
    DataFile dataFile1 =
        DataFiles.builder(table.spec())
            .withPath("/path/to/data-a.parquet")
            .withFileSizeInBytes(10)
            .withPartitionPath("data=a")
            .withRecordCount(1)
            .build();

    commit(table, table.newAppend().appendFile(dataFile1), branch);

    // use this snapshot as the starting snapshot in rowDelta
    Snapshot baseSnapshot = latestSnapshot(table, branch);

    // add a delete file for partition A
    DeleteFile deleteFile = newDeletes(dataFile1);

    Expression conflictDetectionFilter = Expressions.equal("data", "a");
    RowDelta rowDelta =
        table
            .newRowDelta()
            .addDeletes(deleteFile)
            .validateDataFilesExist(ImmutableList.of(dataFile1.location()))
            .validateDeletedFiles()
            .validateFromSnapshot(baseSnapshot.snapshotId())
            .conflictDetectionFilter(conflictDetectionFilter)
            .validateNoConflictingDataFiles();

    // concurrently delete the file for partition A
    commit(table, table.newDelete().deleteFile(dataFile1), branch);

    assertThatThrownBy(() -> commit(table, rowDelta, branch))
        .isInstanceOf(ValidationException.class)
        .hasMessageStartingWith("Cannot commit, missing data files");
  }

  @Test
  public void testAddDeleteFilesMultipleSpecs() {
    // enable partition summaries
    table.updateProperties().set(TableProperties.WRITE_PARTITION_SUMMARY_LIMIT, "10").commit();

    // append a partitioned data file
    DataFile firstSnapshotDataFile = newDataFile("data_bucket=0");
    commit(table, table.newAppend().appendFile(firstSnapshotDataFile), branch);

    // remove the only partition field to make the spec unpartitioned
    table.updateSpec().removeField(Expressions.bucket("data", 16)).commit();

    assertThat(table.spec().isUnpartitioned()).isTrue();

    // append an unpartitioned data file
    DataFile secondSnapshotDataFile = newDataFile("");
    commit(table, table.newAppend().appendFile(secondSnapshotDataFile), branch);

    // evolve the spec and add a new partition field
    table.updateSpec().addField("data").commit();

    // append a data file with the new spec
    DataFile thirdSnapshotDataFile = newDataFile("data=abc");
    commit(table, table.newAppend().appendFile(thirdSnapshotDataFile), branch);

    assertThat(table.specs()).hasSize(3);

    // commit a row delta with 1 data file and 3 delete files where delete files have different
    // specs
    DataFile dataFile = newDataFile("data=xyz");
    DeleteFile firstDeleteFile = newDeletes(firstSnapshotDataFile);
    DeleteFile secondDeleteFile = newDeletes(secondSnapshotDataFile);
    DeleteFile thirdDeleteFile = newDeletes(thirdSnapshotDataFile);

    commit(
        table,
        table
            .newRowDelta()
            .addRows(dataFile)
            .addDeletes(firstDeleteFile)
            .addDeletes(secondDeleteFile)
            .addDeletes(thirdDeleteFile),
        branch);

    Snapshot snapshot = latestSnapshot(table, branch);
    assertThat(snapshot.sequenceNumber()).isEqualTo(4);
    assertThat(table.ops().current().lastSequenceNumber()).isEqualTo(4);
    assertThat(snapshot.operation()).isEqualTo(DataOperations.OVERWRITE);

    Map<String, String> summary = snapshot.summary();
    long posDeletesCount = recordCount(firstDeleteFile, secondDeleteFile, thirdDeleteFile);

    assertThat(summary)
        .containsEntry(CHANGED_PARTITION_COUNT_PROP, "4")
        .containsEntry(ADDED_FILES_PROP, "1")
        .containsEntry(TOTAL_DATA_FILES_PROP, "4")
        .containsEntry(ADDED_DELETE_FILES_PROP, "3")
        .containsEntry(TOTAL_DELETE_FILES_PROP, "3")
        .containsEntry(ADDED_POS_DELETES_PROP, String.valueOf(posDeletesCount))
        .containsEntry(TOTAL_POS_DELETES_PROP, String.valueOf(posDeletesCount))
        // 4 created (1 data + 3 delete), 3 kept (prior data manifests)
        .containsEntry(SnapshotSummary.CREATED_MANIFESTS_COUNT, "4")
        .containsEntry(SnapshotSummary.REPLACED_MANIFESTS_COUNT, "0")
        .containsEntry(SnapshotSummary.KEPT_MANIFESTS_COUNT, "3")
        .hasEntrySatisfying(
            CHANGED_PARTITION_PREFIX + "data_bucket=0",
            v -> assertThat(v).contains(ADDED_DELETE_FILES_PROP + "=1"))
        .hasEntrySatisfying(
            CHANGED_PARTITION_PREFIX + "data=abc",
            v -> assertThat(v).contains(ADDED_DELETE_FILES_PROP + "=1"))
        .hasEntrySatisfying(
            CHANGED_PARTITION_PREFIX + "data=xyz",
            v -> assertThat(v).contains(ADDED_FILES_PROP + "=1"));

    // 3 appends + 1 row delta
    assertThat(snapshot.dataManifests(table.io())).hasSize(4);
    validateManifest(
        snapshot.dataManifests(table.io()).get(0),
        dataSeqs(4L),
        fileSeqs(4L),
        ids(snapshot.snapshotId()),
        files(dataFile),
        statuses(Status.ADDED));

    // each delete file goes into a separate manifest as the specs are different
    assertThat(snapshot.deleteManifests(table.io())).hasSize(3);

    ManifestFile firstDeleteManifest = snapshot.deleteManifests(table.io()).get(2);
    assertThat(firstDeleteManifest.partitionSpecId()).isEqualTo(firstSnapshotDataFile.specId());
    validateDeleteManifest(
        firstDeleteManifest,
        dataSeqs(4L),
        fileSeqs(4L),
        ids(snapshot.snapshotId()),
        files(firstDeleteFile),
        statuses(Status.ADDED));

    ManifestFile secondDeleteManifest = snapshot.deleteManifests(table.io()).get(1);
    assertThat(secondDeleteManifest.partitionSpecId()).isEqualTo(secondSnapshotDataFile.specId());
    validateDeleteManifest(
        secondDeleteManifest,
        dataSeqs(4L),
        fileSeqs(4L),
        ids(snapshot.snapshotId()),
        files(secondDeleteFile),
        statuses(Status.ADDED));

    ManifestFile thirdDeleteManifest = snapshot.deleteManifests(table.io()).get(0);
    assertThat(thirdDeleteManifest.partitionSpecId()).isEqualTo(thirdSnapshotDataFile.specId());
    validateDeleteManifest(
        thirdDeleteManifest,
        dataSeqs(4L),
        fileSeqs(4L),
        ids(snapshot.snapshotId()),
        files(thirdDeleteFile),
        statuses(Status.ADDED));
  }

  @Test
  public void testManifestMergingMultipleSpecs() {
    // make sure we enable manifest merging
    table
        .updateProperties()
        .set(TableProperties.MANIFEST_MERGE_ENABLED, "true")
        .set(TableProperties.MANIFEST_MIN_MERGE_COUNT, "2")
        .commit();

    // append a partitioned data file
    DataFile firstSnapshotDataFile = newDataFile("data_bucket=0");
    commit(table, table.newAppend().appendFile(firstSnapshotDataFile), branch);

    // remove the only partition field to make the spec unpartitioned
    table.updateSpec().removeField(Expressions.bucket("data", 16)).commit();

    assertThat(table.spec().isUnpartitioned()).isTrue();

    // append an unpartitioned data file
    DataFile secondSnapshotDataFile = newDataFile("");
    commit(table, table.newAppend().appendFile(secondSnapshotDataFile), branch);

    // commit two delete files to two specs in a single operation
    DeleteFile firstDeleteFile = newDeletes(firstSnapshotDataFile);
    DeleteFile secondDeleteFile = newDeletes(secondSnapshotDataFile);

    commit(
        table,
        table.newRowDelta().addDeletes(firstDeleteFile).addDeletes(secondDeleteFile),
        branch);

    Snapshot thirdSnapshot = latestSnapshot(table, branch);

    // 2 appends and 1 row delta where delete files belong to different specs
    assertThat(thirdSnapshot.dataManifests(table.io())).hasSize(2);
    assertThat(thirdSnapshot.deleteManifests(table.io())).hasSize(2);
    assertThat(thirdSnapshot.summary())
        .containsEntry(SnapshotSummary.CREATED_MANIFESTS_COUNT, "2")
        .containsEntry(SnapshotSummary.KEPT_MANIFESTS_COUNT, "2")
        .containsEntry(SnapshotSummary.REPLACED_MANIFESTS_COUNT, "0");

    // commit two more delete files to the same specs to trigger merging
    DeleteFile thirdDeleteFile = newDeletes(firstSnapshotDataFile);
    DeleteFile fourthDeleteFile = newDeletes(secondSnapshotDataFile);

    commit(
        table,
        table
            .newRowDelta()
            .removeDeletes(firstDeleteFile)
            .addDeletes(thirdDeleteFile)
            .removeDeletes(secondDeleteFile)
            .addDeletes(fourthDeleteFile)
            .validateFromSnapshot(thirdSnapshot.snapshotId()),
        branch);

    Snapshot fourthSnapshot = latestSnapshot(table, branch);

    // make sure merging respects spec boundaries
    assertThat(fourthSnapshot.dataManifests(table.io())).hasSize(2);
    assertThat(fourthSnapshot.deleteManifests(table.io())).hasSize(2);

    ManifestFile firstDeleteManifest = fourthSnapshot.deleteManifests(table.io()).get(1);
    assertThat(firstDeleteManifest.partitionSpecId()).isEqualTo(firstSnapshotDataFile.specId());
    validateDeleteManifest(
        firstDeleteManifest,
        dataSeqs(4L, 3L),
        fileSeqs(4L, 3L),
        ids(fourthSnapshot.snapshotId(), fourthSnapshot.snapshotId()),
        files(thirdDeleteFile, firstDeleteFile),
        statuses(Status.ADDED, Status.DELETED));

    ManifestFile secondDeleteManifest = fourthSnapshot.deleteManifests(table.io()).get(0);
    assertThat(secondDeleteManifest.partitionSpecId()).isEqualTo(secondSnapshotDataFile.specId());
    validateDeleteManifest(
        secondDeleteManifest,
        dataSeqs(4L, 3L),
        fileSeqs(4L, 3L),
        ids(fourthSnapshot.snapshotId(), fourthSnapshot.snapshotId()),
        files(fourthDeleteFile, secondDeleteFile),
        statuses(Status.ADDED, Status.DELETED));
  }

  @Test
  public void testAbortMultipleSpecs() {
    // append a partitioned data file
    DataFile firstSnapshotDataFile = newDataFile("data_bucket=0");
    commit(table, table.newAppend().appendFile(firstSnapshotDataFile), branch);

    // remove the only partition field to make the spec unpartitioned
    table.updateSpec().removeField(Expressions.bucket("data", 16)).commit();

    assertThat(table.spec().isUnpartitioned()).isTrue();

    // append an unpartitioned data file
    DataFile secondSnapshotDataFile = newDataFile("");
    commit(table, table.newAppend().appendFile(secondSnapshotDataFile), branch);

    // prepare two delete files that belong to different specs
    DeleteFile firstDeleteFile = newDeletes(firstSnapshotDataFile);
    DeleteFile secondDeleteFile = newDeletes(secondSnapshotDataFile);

    // capture all deletes
    Set<String> deletedFiles = Sets.newHashSet();

    RowDelta rowDelta =
        table
            .newRowDelta()
            .toBranch(branch)
            .addDeletes(firstDeleteFile)
            .addDeletes(secondDeleteFile)
            .deleteWith(deletedFiles::add)
            .validateDeletedFiles()
            .validateDataFilesExist(ImmutableList.of(firstSnapshotDataFile.location()));

    rowDelta.apply();

    // perform a conflicting concurrent operation
    commit(table, table.newDelete().deleteFile(firstSnapshotDataFile), branch);

    assertThatThrownBy(() -> commit(table, rowDelta, branch))
        .isInstanceOf(ValidationException.class)
        .hasMessageStartingWith("Cannot commit, missing data files");

    // we should clean up 1 manifest list and 2 delete manifests
    assertThat(deletedFiles).hasSize(3);
  }

  @Test
  public void testConcurrentConflictingRowDelta() {
    commit(table, table.newAppend().appendFile(FILE_A), branch);

    Snapshot firstSnapshot = latestSnapshot(table, branch);

    Expression conflictDetectionFilter = Expressions.alwaysTrue();

    // mock a MERGE operation with serializable isolation
    RowDelta rowDelta =
        table
            .newRowDelta()
            .toBranch(branch)
            .addRows(FILE_B)
            .addDeletes(fileADeletes())
            .validateFromSnapshot(firstSnapshot.snapshotId())
            .conflictDetectionFilter(conflictDetectionFilter)
            .validateNoConflictingDataFiles()
            .validateNoConflictingDeleteFiles();

    table
        .newRowDelta()
        .toBranch(branch)
        .addDeletes(fileADeletes())
        .validateFromSnapshot(firstSnapshot.snapshotId())
        .conflictDetectionFilter(conflictDetectionFilter)
        .validateNoConflictingDataFiles()
        .commit();

    assertThatThrownBy(() -> commit(table, rowDelta, branch))
        .isInstanceOf(ValidationException.class)
        .hasMessageStartingWith("Found new conflicting delete files");
  }

  @Test
  public void testConcurrentSuccessiveDVsReportedAsConflictNotCorruption() {
    assumeThat(formatVersion).isGreaterThanOrEqualTo(3);

    commit(table, table.newAppend().appendFile(FILE_A).appendFile(FILE_B), branch);

    Snapshot firstSnapshot = latestSnapshot(table, branch);

    Expression conflictDetectionFilter = Expressions.alwaysTrue();

    RowDelta rowDelta =
        table
            .newRowDelta()
            .toBranch(branch)
            .addDeletes(newDV(FILE_B))
            .validateFromSnapshot(firstSnapshot.snapshotId())
            .conflictDetectionFilter(conflictDetectionFilter)
            .validateNoConflictingDeleteFiles();

    DeleteFile dv1 = newDV(FILE_A);
    commit(table, table.newRowDelta().addDeletes(dv1), branch);

    Snapshot dvSnapshot = latestSnapshot(table, branch);

    DeleteFile dv2 = newDV(FILE_A);
    commit(
        table,
        table
            .newRowDelta()
            .removeDeletes(dv1)
            .addDeletes(dv2)
            .validateFromSnapshot(dvSnapshot.snapshotId()),
        branch);

    assertThatThrownBy(() -> commit(table, rowDelta, branch))
        .isInstanceOf(ValidationException.class)
        .hasMessage(
            "Found new conflicting delete files that can apply to records matching true: ["
                + dv2.location()
                + ", "
                + dv1.location()
                + "]");
  }

  @Test
  public void testConcurrentConflictingRowDeltaWithoutAppendValidation() {
    commit(table, table.newAppend().appendFile(FILE_A), branch);

    Snapshot firstSnapshot = latestSnapshot(table, branch);

    Expression conflictDetectionFilter = Expressions.alwaysTrue();

    // mock a MERGE operation with snapshot isolation (i.e. no append validation)
    RowDelta rowDelta =
        table
            .newRowDelta()
            .addDeletes(fileADeletes())
            .validateFromSnapshot(firstSnapshot.snapshotId())
            .conflictDetectionFilter(conflictDetectionFilter)
            .validateNoConflictingDeleteFiles();

    table
        .newRowDelta()
        .toBranch(branch)
        .addDeletes(fileADeletes())
        .validateFromSnapshot(firstSnapshot.snapshotId())
        .conflictDetectionFilter(conflictDetectionFilter)
        .validateNoConflictingDataFiles()
        .commit();

    assertThatThrownBy(() -> commit(table, rowDelta, branch))
        .isInstanceOf(ValidationException.class)
        .hasMessageStartingWith("Found new conflicting delete files");
  }

  @Test
  public void testConcurrentNonConflictingRowDelta() {
    // change the spec to be partitioned by data
    table
        .updateSpec()
        .removeField(Expressions.bucket("data", 16))
        .addField(Expressions.ref("data"))
        .commit();

    // add a data file to partition A
    DataFile dataFile1 =
        DataFiles.builder(table.spec())
            .withPath("/path/to/data-a.parquet")
            .withFileSizeInBytes(10)
            .withPartitionPath("data=a")
            .withRecordCount(1)
            .build();

    commit(table, table.newAppend().appendFile(dataFile1), branch);

    // add a data file to partition B
    DataFile dataFile2 =
        DataFiles.builder(table.spec())
            .withPath("/path/to/data-b.parquet")
            .withFileSizeInBytes(10)
            .withPartitionPath("data=b")
            .withRecordCount(1)
            .build();

    commit(table, table.newAppend().appendFile(dataFile2), branch);

    Snapshot baseSnapshot = latestSnapshot(table, branch);

    Expression conflictDetectionFilter = Expressions.equal("data", "a");

    // add a delete file for partition A
    DeleteFile deleteFile1 = newDeletes(dataFile1);

    // mock a DELETE operation with serializable isolation
    RowDelta rowDelta =
        table
            .newRowDelta()
            .toBranch(branch)
            .addDeletes(deleteFile1)
            .validateFromSnapshot(baseSnapshot.snapshotId())
            .conflictDetectionFilter(conflictDetectionFilter)
            .validateNoConflictingDataFiles()
            .validateNoConflictingDeleteFiles();

    // add a delete file for partition B
    DeleteFile deleteFile2 = newDeletes(dataFile2);

    table
        .newRowDelta()
        .toBranch(branch)
        .addDeletes(deleteFile2)
        .validateFromSnapshot(baseSnapshot.snapshotId())
        .commit();

    commit(table, rowDelta, branch);

    validateBranchDeleteFiles(table, branch, deleteFile1, deleteFile2);
  }

  @Test
  public void testConcurrentNonConflictingRowDeltaAndRewriteFilesWithSequenceNumber() {
    // change the spec to be partitioned by data
    table
        .updateSpec()
        .removeField(Expressions.bucket("data", 16))
        .addField(Expressions.ref("data"))
        .commit();

    // add a data file to partition A
    DataFile dataFile1 = newDataFile("data=a");

    commit(table, table.newAppend().appendFile(dataFile1), branch);

    Snapshot baseSnapshot = latestSnapshot(table, branch);

    // add an equality delete file
    DeleteFile deleteFile1 =
        newEqualityDeleteFile(
            table.spec().specId(), "data=a", table.schema().asStruct().fields().get(0).fieldId());

    // mock a DELETE operation with serializable isolation
    RowDelta rowDelta =
        table
            .newRowDelta()
            .toBranch(branch)
            .addDeletes(deleteFile1)
            .validateFromSnapshot(baseSnapshot.snapshotId())
            .validateNoConflictingDataFiles()
            .validateNoConflictingDeleteFiles();

    // mock a REWRITE operation with serializable isolation
    DataFile dataFile2 = newDataFile("data=a");

    RewriteFiles rewriteFiles =
        table
            .newRewrite()
            .rewriteFiles(
                ImmutableSet.of(dataFile1),
                ImmutableSet.of(dataFile2),
                baseSnapshot.sequenceNumber())
            .validateFromSnapshot(baseSnapshot.snapshotId());

    commit(table, rowDelta, branch);
    commit(table, rewriteFiles, branch);

    validateBranchDeleteFiles(table, branch, deleteFile1);
    validateBranchFiles(table, branch, dataFile2);
  }

  @Test
  public void testRowDeltaAndRewriteFilesMergeManifestsWithSequenceNumber() {
    table.updateProperties().set(TableProperties.MANIFEST_MIN_MERGE_COUNT, "1").commit();
    // change the spec to be partitioned by data
    table
        .updateSpec()
        .removeField(Expressions.bucket("data", 16))
        .addField(Expressions.ref("data"))
        .commit();

    // add a data file to partition A
    DataFile dataFile1 = newDataFile("data=a");

    commit(table, table.newAppend().appendFile(dataFile1), branch);

    Snapshot baseSnapshot = latestSnapshot(table, branch);

    // add an equality delete file
    DeleteFile deleteFile1 =
        newEqualityDeleteFile(
            table.spec().specId(), "data=a", table.schema().asStruct().fields().get(0).fieldId());

    // mock a DELETE operation with serializable isolation
    RowDelta rowDelta =
        table
            .newRowDelta()
            .addDeletes(deleteFile1)
            .validateFromSnapshot(baseSnapshot.snapshotId())
            .validateNoConflictingDataFiles()
            .validateNoConflictingDeleteFiles();

    // mock a REWRITE operation with serializable isolation
    DataFile dataFile2 = newDataFile("data=a");

    RewriteFiles rewriteFiles =
        table
            .newRewrite()
            .rewriteFiles(
                ImmutableSet.of(dataFile1),
                ImmutableSet.of(dataFile2),
                baseSnapshot.sequenceNumber())
            .validateFromSnapshot(baseSnapshot.snapshotId());

    commit(table, rowDelta, branch);
    commit(table, rewriteFiles, branch);

    table.refresh();
    List<ManifestFile> dataManifests = latestSnapshot(table, branch).dataManifests(table.io());
    assertThat(dataManifests).hasSize(1);
    ManifestFile mergedDataManifest = dataManifests.get(0);
    assertThat(mergedDataManifest.sequenceNumber()).isEqualTo(3);

    long currentSnapshotId = latestSnapshot(table, branch).snapshotId();

    validateManifest(
        mergedDataManifest,
        dataSeqs(1L, 1L),
        fileSeqs(3L, 1L),
        ids(currentSnapshotId, currentSnapshotId),
        files(dataFile2, dataFile1),
        statuses(Status.ADDED, Status.DELETED));
  }

  @Test
  public void testConcurrentConflictingRowDeltaAndRewriteFilesWithSequenceNumber() {
    // change the spec to be partitioned by data
    table
        .updateSpec()
        .removeField(Expressions.bucket("data", 16))
        .addField(Expressions.ref("data"))
        .commit();

    // add a data file to partition A
    DataFile dataFile1 = newDataFile("data=a");

    commit(table, table.newAppend().appendFile(dataFile1), branch);

    Snapshot baseSnapshot = latestSnapshot(table, branch);

    // add position deletes
    DeleteFile deleteFile1 = newDeletes(dataFile1);

    // mock a DELETE operation with serializable isolation
    RowDelta rowDelta =
        table
            .newRowDelta()
            .addDeletes(deleteFile1)
            .validateFromSnapshot(baseSnapshot.snapshotId())
            .validateNoConflictingDataFiles()
            .validateNoConflictingDeleteFiles();

    // mock a REWRITE operation with serializable isolation
    DataFile dataFile2 = newDataFile("data=a");

    RewriteFiles rewriteFiles =
        table
            .newRewrite()
            .rewriteFiles(
                ImmutableSet.of(dataFile1),
                ImmutableSet.of(dataFile2),
                baseSnapshot.sequenceNumber())
            .validateFromSnapshot(baseSnapshot.snapshotId());

    commit(table, rowDelta, branch);

    assertThatThrownBy(() -> commit(table, rewriteFiles, branch))
        .isInstanceOf(ValidationException.class)
        .hasMessageStartingWith("Cannot commit, found new position delete for replaced data file");
  }

  @Test
  public void testRowDeltaCaseSensitivity() {
    commit(table, table.newAppend().appendFile(FILE_A).appendFile(FILE_A2), branch);

    Snapshot firstSnapshot = latestSnapshot(table, branch);

    commit(table, table.newRowDelta().addDeletes(fileADeletes()), branch);

    Expression conflictDetectionFilter = Expressions.equal(Expressions.bucket("dAtA", 16), 0);

    assertThatThrownBy(
            () ->
                table
                    .newRowDelta()
                    .toBranch(branch)
                    .addRows(FILE_B)
                    .addDeletes(FILE_A2_DELETES)
                    .validateFromSnapshot(firstSnapshot.snapshotId())
                    .conflictDetectionFilter(conflictDetectionFilter)
                    .validateNoConflictingDataFiles()
                    .validateNoConflictingDeleteFiles()
                    .commit())
        .isInstanceOf(ValidationException.class)
        .hasMessageStartingWith("Cannot find field 'dAtA'");

    assertThatThrownBy(
            () ->
                table
                    .newRowDelta()
                    .toBranch(branch)
                    .caseSensitive(true)
                    .addRows(FILE_B)
                    .addDeletes(FILE_A2_DELETES)
                    .validateFromSnapshot(firstSnapshot.snapshotId())
                    .conflictDetectionFilter(conflictDetectionFilter)
                    .validateNoConflictingDataFiles()
                    .validateNoConflictingDeleteFiles()
                    .commit())
        .isInstanceOf(ValidationException.class)
        .hasMessageStartingWith("Cannot find field 'dAtA'");

    // binding should succeed and trigger the validation
    assertThatThrownBy(
            () ->
                table
                    .newRowDelta()
                    .toBranch(branch)
                    .caseSensitive(false)
                    .addRows(FILE_B)
                    .addDeletes(FILE_A2_DELETES)
                    .validateFromSnapshot(firstSnapshot.snapshotId())
                    .conflictDetectionFilter(conflictDetectionFilter)
                    .validateNoConflictingDataFiles()
                    .validateNoConflictingDeleteFiles()
                    .commit())
        .isInstanceOf(ValidationException.class)
        .hasMessageStartingWith("Found new conflicting delete files");
  }

  @Test
  public void testRewrittenDeleteFiles() {
    DataFile dataFile = newDataFile("data_bucket=0");
    DeleteFile deleteFile = newDeletes(dataFile);
    RowDelta baseRowDelta = table.newRowDelta().addRows(dataFile).addDeletes(deleteFile);
    Snapshot baseSnapshot = commit(table, baseRowDelta, branch);
    assertThat(baseSnapshot.operation()).isEqualTo(DataOperations.OVERWRITE);
    assertThat(baseSnapshot.summary())
        .containsEntry(SnapshotSummary.CREATED_MANIFESTS_COUNT, "2")
        .containsEntry(SnapshotSummary.KEPT_MANIFESTS_COUNT, "0")
        .containsEntry(SnapshotSummary.REPLACED_MANIFESTS_COUNT, "0");

    DeleteFile newDeleteFile = newDeletes(dataFile);
    RowDelta rowDelta =
        table
            .newRowDelta()
            .removeDeletes(deleteFile)
            .addDeletes(newDeleteFile)
            .validateFromSnapshot(baseSnapshot.snapshotId());
    Snapshot snapshot = commit(table, rowDelta, branch);
    assertThat(snapshot.operation()).isEqualTo(DataOperations.DELETE);
    assertThat(snapshot.summary())
        .containsEntry(SnapshotSummary.CREATED_MANIFESTS_COUNT, "2")
        .containsEntry(SnapshotSummary.KEPT_MANIFESTS_COUNT, "1")
        .containsEntry(SnapshotSummary.REPLACED_MANIFESTS_COUNT, "1");

    List<ManifestFile> dataManifests = snapshot.dataManifests(table.io());
    assertThat(dataManifests).hasSize(1);
    validateManifest(
        dataManifests.get(0),
        dataSeqs(1L),
        fileSeqs(1L),
        ids(baseSnapshot.snapshotId()),
        files(dataFile),
        statuses(Status.ADDED));

    List<ManifestFile> deleteManifests = snapshot.deleteManifests(table.io());
    assertThat(deleteManifests).hasSize(2);
    validateDeleteManifest(
        deleteManifests.get(0),
        dataSeqs(2L),
        fileSeqs(2L),
        ids(snapshot.snapshotId()),
        files(newDeleteFile),
        statuses(Status.ADDED));
    validateDeleteManifest(
        deleteManifests.get(1),
        dataSeqs(1L),
        fileSeqs(1L),
        ids(snapshot.snapshotId()),
        files(deleteFile),
        statuses(Status.DELETED));
  }

  @Test
  public void testRewrittenDeleteFilesReadFromManifest() throws IOException {
    assumeThat(formatVersion).isEqualTo(2);
    DataFile dataFile = newDataFile("data_bucket=0");
    DeleteFile deleteFile = newDeleteFile(dataFile.specId(), "data_bucket=0");
    RowDelta baseRowDelta = table.newRowDelta().addRows(dataFile).addDeletes(deleteFile);
    Snapshot baseSnapshot = commit(table, baseRowDelta, branch);
    assertThat(baseSnapshot.operation()).isEqualTo(DataOperations.OVERWRITE);
    List<ManifestFile> deleteManifests = baseSnapshot.deleteManifests(table.io());
    try (ManifestReader<DeleteFile> deleteReader =
        ManifestFiles.readDeleteManifest(deleteManifests.get(0), table.io(), table.specs())) {
      deleteFile = deleteReader.iterator().next();
    }

    assertThat(deleteFile.manifestLocation()).isEqualTo(deleteManifests.get(0).path());
    DeleteFile newDeleteFile = newDeleteFile(dataFile.specId(), "data_bucket=0");
    RowDelta rowDelta =
        table
            .newRowDelta()
            .removeDeletes(deleteFile)
            .addDeletes(newDeleteFile)
            .validateFromSnapshot(baseSnapshot.snapshotId());
    Snapshot snapshot = commit(table, rowDelta, branch);
    assertThat(snapshot.operation()).isEqualTo(DataOperations.DELETE);

    List<ManifestFile> dataManifests = snapshot.dataManifests(table.io());
    assertThat(dataManifests).hasSize(1);
    validateManifest(
        dataManifests.get(0),
        dataSeqs(1L),
        fileSeqs(1L),
        ids(baseSnapshot.snapshotId()),
        files(dataFile),
        statuses(Status.ADDED));

    deleteManifests = snapshot.deleteManifests(table.io());
    assertThat(deleteManifests).hasSize(2);
    validateDeleteManifest(
        deleteManifests.get(0),
        dataSeqs(2L),
        fileSeqs(2L),
        ids(snapshot.snapshotId()),
        files(newDeleteFile),
        statuses(Status.ADDED));
    validateDeleteManifest(
        deleteManifests.get(1),
        dataSeqs(1L),
        fileSeqs(1L),
        ids(snapshot.snapshotId()),
        files(deleteFile),
        statuses(Status.DELETED));
  }

  @Test
  public void testConcurrentDeletesRewriteSameRemoveRows() {
    assumeThat(formatVersion).isEqualTo(2);

    DataFile dataFile = newDataFile("data_bucket=0");
    DeleteFile deleteFile = newDeletes(dataFile);
    RowDelta baseRowDelta = table.newRowDelta().addRows(dataFile).addDeletes(deleteFile);
    Snapshot baseSnapshot = commit(table, baseRowDelta, branch);
    assertThat(baseSnapshot.operation()).isEqualTo(DataOperations.OVERWRITE);

    // commit the first DELETE operation that replaces `deleteFile`
    DeleteFile newDeleteFile1 = newDeletes(dataFile);
    RowDelta delete1 =
        table
            .newRowDelta()
            .addDeletes(newDeleteFile1)
            .removeDeletes(deleteFile)
            .validateFromSnapshot(baseSnapshot.snapshotId())
            .validateNoConflictingDataFiles();
    Snapshot snapshot1 = commit(table, delete1, branch);
    assertThat(snapshot1.operation()).isEqualTo(DataOperations.DELETE);
    assertThat(snapshot1.sequenceNumber()).isEqualTo(2L);

    // commit the second DELETE operation that replaces `deleteFile`
    DeleteFile newDeleteFile2 = newDeletes(dataFile);
    RowDelta delete2 =
        table
            .newRowDelta()
            .addDeletes(newDeleteFile2)
            .removeDeletes(deleteFile)
            .validateFromSnapshot(baseSnapshot.snapshotId())
            .validateNoConflictingDataFiles();
    Snapshot snapshot2 = commit(table, delete2, branch);
    assertThat(snapshot2.operation()).isEqualTo(DataOperations.DELETE);
    assertThat(snapshot2.sequenceNumber()).isEqualTo(3L);

    List<ManifestFile> dataManifests = snapshot2.dataManifests(table.io());
    assertThat(dataManifests).hasSize(1);
    validateManifest(
        dataManifests.get(0),
        dataSeqs(1L),
        fileSeqs(1L),
        ids(baseSnapshot.snapshotId()),
        files(dataFile),
        statuses(Status.ADDED));

    // verify both new delete files have been added
    List<ManifestFile> deleteManifests = snapshot2.deleteManifests(table.io());
    assertThat(deleteManifests).hasSize(2);
    validateDeleteManifest(
        deleteManifests.get(0),
        dataSeqs(3L),
        fileSeqs(3L),
        ids(snapshot2.snapshotId()),
        files(newDeleteFile2),
        statuses(Status.ADDED));
    validateDeleteManifest(
        deleteManifests.get(1),
        dataSeqs(2L),
        fileSeqs(2L),
        ids(snapshot1.snapshotId()),
        files(newDeleteFile1),
        statuses(Status.ADDED));
  }

  @Test
  public void testConcurrentManifestRewriteWithRemoveRowsRemoval() throws IOException {
    assumeThat(formatVersion).isEqualTo(2);
    // Manifest rewrite isn't supported on branches currently
    assumeThat(branch).isEqualTo(SnapshotRef.MAIN_BRANCH);

    DataFile dataFile = newDataFile("data_bucket=0");
    DeleteFile deleteFile = newDeleteFile(dataFile.specId(), "data_bucket=0");
    RowDelta rowDelta = table.newRowDelta().addRows(dataFile).addDeletes(deleteFile);
    Snapshot first = commit(table, rowDelta, branch);

    DeleteFile secondDeleteFile = newDeleteFile(dataFile.specId(), "data_bucket=0");
    Snapshot secondRowDelta =
        commit(table, table.newRowDelta().addRows(dataFile).addDeletes(secondDeleteFile), branch);
    List<ManifestFile> secondRowDeltaDeleteManifests = secondRowDelta.deleteManifests(table.io());
    assertThat(secondRowDeltaDeleteManifests).hasSize(2);

    // Read the manifest entries before the manifest rewrite is committed
    List<ManifestEntry<DeleteFile>> readEntries = Lists.newArrayList();
    for (ManifestFile manifest : secondRowDeltaDeleteManifests) {
      try (ManifestReader<DeleteFile> deleteManifestReader =
          ManifestFiles.readDeleteManifest(manifest, table.io(), table.specs())) {
        deleteManifestReader.entries().forEach(readEntries::add);
      }
    }

    RowDelta removeDeletes =
        table
            .newRowDelta()
            .removeDeletes(readEntries.get(0).file())
            .removeDeletes(readEntries.get(1).file())
            .validateFromSnapshot(secondRowDelta.snapshotId());

    RewriteManifests rewriteManifests =
        table
            .rewriteManifests()
            .addManifest(
                writeManifest(
                    "new_delete_manifest.avro",
                    // Specify data sequence number so that the delete files don't get aged out
                    // first
                    manifestEntry(
                        ManifestEntry.Status.EXISTING, first.snapshotId(), 3L, 0L, deleteFile),
                    manifestEntry(
                        ManifestEntry.Status.EXISTING,
                        secondRowDelta.snapshotId(),
                        3L,
                        0L,
                        secondDeleteFile)))
            .deleteManifest(secondRowDeltaDeleteManifests.get(0))
            .deleteManifest(secondRowDeltaDeleteManifests.get(1));
    commit(table, rewriteManifests, branch);

    Snapshot remove = commit(table, removeDeletes, branch);
    List<ManifestFile> deleteManifests = remove.deleteManifests(table.io());
    validateDeleteManifest(
        deleteManifests.get(0),
        dataSeqs(3L, 3L),
        fileSeqs(0L, 0L),
        ids(remove.snapshotId(), remove.snapshotId()),
        files(deleteFile, secondDeleteFile),
        statuses(Status.DELETED, Status.DELETED));
  }

  @Test
  public void testConcurrentMergeRewriteSameRemoveRows() {
    DataFile dataFile = newDataFile("data_bucket=0");
    DeleteFile deleteFile = newDeletes(dataFile);
    RowDelta baseRowDelta = table.newRowDelta().addRows(dataFile).addDeletes(deleteFile);
    Snapshot baseSnapshot = commit(table, baseRowDelta, branch);
    assertThat(baseSnapshot.operation()).isEqualTo(DataOperations.OVERWRITE);

    // commit a DELETE operation that replaces `deleteFile`
    DeleteFile newDeleteFile1 = newDeletes(dataFile);
    RowDelta delete =
        table
            .newRowDelta()
            .addDeletes(newDeleteFile1)
            .removeDeletes(deleteFile)
            .validateFromSnapshot(baseSnapshot.snapshotId())
            .validateNoConflictingDataFiles();
    commit(table, delete, branch);

    // attempt to commit a MERGE operation that replaces `deleteFile`
    DataFile newDataFile2 = newDataFile("data_bucket=0");
    DeleteFile newDeleteFile2 = newDeletes(dataFile);
    RowDelta merge =
        table
            .newRowDelta()
            .addRows(newDataFile2)
            .addDeletes(newDeleteFile2)
            .removeDeletes(deleteFile)
            .validateFromSnapshot(baseSnapshot.snapshotId())
            .validateNoConflictingDataFiles()
            .validateNoConflictingDeleteFiles();

    // MERGE must fail as DELETE could have deleted more positions
    assertThatThrownBy(() -> commit(table, merge, branch))
        .isInstanceOf(ValidationException.class)
        .hasMessageStartingWith("Found new conflicting delete files that can apply");
  }

  @Test
  public void testConcurrentDVsForSameDataFile() throws IOException {
    assumeThat(formatVersion).isGreaterThanOrEqualTo(3);

    DataFile dataFile = newDataFile("data_bucket=0");
    commit(table, table.newRowDelta().addRows(dataFile), branch);

    Snapshot base = latestSnapshot(table, branch);

    OutputFileFactory fileFactory =
        OutputFileFactory.builderFor(table, 1, 1).format(FileFormat.PUFFIN).build();

    DeleteFile deleteFile1 = dvWithPositions(dataFile, fileFactory, 0, 2);
    RowDelta rowDelta1 = table.newRowDelta().addDeletes(deleteFile1);

    DeleteFile deleteFile2 = dvWithPositions(dataFile, fileFactory, 2, 4);
    RowDelta rowDelta2 =
        table.newRowDelta().addDeletes(deleteFile2).validateFromSnapshot(base.snapshotId());

    commit(table, rowDelta1, branch);
    commit(table, rowDelta2, branch);

    SnapshotChanges changes =
        SnapshotChanges.builderFor(table).snapshot(latestSnapshot(table, branch)).build();

    // the concurrent DV must be replaced with a DV that merges both sets of positions
    DeleteFile mergedDV = Iterables.getOnlyElement(changes.addedDeleteFiles());
    assertDVHasDeletedPositions(mergedDV, LongStream.range(0, 4).boxed()::iterator);
    assertThat(changes.removedDeleteFiles())
        .extracting(ContentFile::location)
        .containsExactly(deleteFile1.location());
  }

  @Test
  void concurrentDVsMergedWhenReplacingExistingDV() throws IOException {
    assumeThat(formatVersion).isGreaterThanOrEqualTo(3);

    DataFile dataFile = newDataFile("data_bucket=0");
    commit(table, table.newRowDelta().addRows(dataFile), branch);

    OutputFileFactory fileFactory =
        OutputFileFactory.builderFor(table, 1, 1).format(FileFormat.PUFFIN).build();

    DeleteFile existingDV = dvWithPositions(dataFile, fileFactory, 0, 2);
    commit(table, table.newRowDelta().addDeletes(existingDV), branch);

    Snapshot base = latestSnapshot(table, branch);

    // both writers merge the existing DV into their new DV and replace it
    DeleteFile deleteFile1 = dvWithPositions(dataFile, fileFactory, 0, 4);
    RowDelta rowDelta1 =
        table
            .newRowDelta()
            .addDeletes(deleteFile1)
            .removeDeletes(existingDV)
            .validateFromSnapshot(base.snapshotId())
            .validateDataFilesExist(ImmutableList.of(dataFile.location()))
            .validateDeletedFiles();

    List<PositionDelete<?>> deletes = Lists.newArrayList();
    for (long pos : new long[] {0, 1, 4, 5}) {
      deletes.add(PositionDelete.create().set(dataFile.location(), pos));
    }
    DeleteFile deleteFile2 =
        writeDV(table, deletes, dataFile.specId(), dataFile.partition(), fileFactory);
    RowDelta rowDelta2 =
        table
            .newRowDelta()
            .addDeletes(deleteFile2)
            .removeDeletes(existingDV)
            .validateFromSnapshot(base.snapshotId())
            .validateDataFilesExist(ImmutableList.of(dataFile.location()))
            .validateDeletedFiles();

    commit(table, rowDelta1, branch);
    commit(table, rowDelta2, branch);

    SnapshotChanges changes =
        SnapshotChanges.builderFor(table).snapshot(latestSnapshot(table, branch)).build();

    // the stale removal of the existing DV must be dropped and the concurrent DV replaced
    DeleteFile mergedDV = Iterables.getOnlyElement(changes.addedDeleteFiles());
    assertDVHasDeletedPositions(mergedDV, LongStream.range(0, 6).boxed()::iterator);
    assertThat(changes.removedDeleteFiles())
        .extracting(ContentFile::location)
        .containsExactly(deleteFile1.location());
  }

  @Test
  void concurrentDVMergeWithCommitRetry() throws IOException {
    assumeThat(formatVersion).isGreaterThanOrEqualTo(3);

    DataFile dataFile = newDataFile("data_bucket=0");
    commit(table, table.newRowDelta().addRows(dataFile), branch);

    Snapshot base = latestSnapshot(table, branch);

    OutputFileFactory fileFactory =
        OutputFileFactory.builderFor(table, 1, 1).format(FileFormat.PUFFIN).build();

    DeleteFile deleteFile1 = dvWithPositions(dataFile, fileFactory, 0, 2);
    RowDelta rowDelta1 = table.newRowDelta().addDeletes(deleteFile1);

    DeleteFile deleteFile2 = dvWithPositions(dataFile, fileFactory, 2, 4);
    RowDelta rowDelta2 =
        table.newRowDelta().addDeletes(deleteFile2).validateFromSnapshot(base.snapshotId());

    commit(table, rowDelta1, branch);

    // the merge must be idempotent across commit attempts
    table.ops().failCommits(1);
    commit(table, rowDelta2, branch);

    SnapshotChanges changes =
        SnapshotChanges.builderFor(table).snapshot(latestSnapshot(table, branch)).build();

    DeleteFile mergedDV = Iterables.getOnlyElement(changes.addedDeleteFiles());
    assertDVHasDeletedPositions(mergedDV, LongStream.range(0, 4).boxed()::iterator);
    assertThat(changes.removedDeleteFiles())
        .extracting(ContentFile::location)
        .containsExactly(deleteFile1.location());
  }

  @Test
  void concurrentDVsForMultipleDataFilesAreMerged() throws IOException {
    assumeThat(formatVersion).isGreaterThanOrEqualTo(3);

    DataFile dataFileA = newDataFile("data_bucket=0");
    DataFile dataFileB = newDataFile("data_bucket=1");
    commit(table, table.newRowDelta().addRows(dataFileA).addRows(dataFileB), branch);

    Snapshot base = latestSnapshot(table, branch);

    OutputFileFactory fileFactory =
        OutputFileFactory.builderFor(table, 1, 1).format(FileFormat.PUFFIN).build();

    DeleteFile dvA1 = dvWithPositions(dataFileA, fileFactory, 0, 2);
    DeleteFile dvB1 = dvWithPositions(dataFileB, fileFactory, 0, 3);
    RowDelta rowDelta1 = table.newRowDelta().addDeletes(dvA1).addDeletes(dvB1);

    DeleteFile dvA2 = dvWithPositions(dataFileA, fileFactory, 2, 4);
    DeleteFile dvB2 = dvWithPositions(dataFileB, fileFactory, 3, 6);
    RowDelta rowDelta2 =
        table
            .newRowDelta()
            .addDeletes(dvA2)
            .addDeletes(dvB2)
            .validateFromSnapshot(base.snapshotId());

    commit(table, rowDelta1, branch);
    commit(table, rowDelta2, branch);

    SnapshotChanges changes =
        SnapshotChanges.builderFor(table).snapshot(latestSnapshot(table, branch)).build();

    assertThat(changes.addedDeleteFiles()).hasSize(2);
    for (DeleteFile mergedDV : changes.addedDeleteFiles()) {
      if (mergedDV.referencedDataFile().equals(dataFileA.location())) {
        assertDVHasDeletedPositions(mergedDV, LongStream.range(0, 4).boxed()::iterator);
      } else {
        assertThat(mergedDV.referencedDataFile()).isEqualTo(dataFileB.location());
        assertDVHasDeletedPositions(mergedDV, LongStream.range(0, 6).boxed()::iterator);
      }
    }

    assertThat(changes.removedDeleteFiles())
        .extracting(ContentFile::location)
        .containsExactlyInAnyOrder(dvA1.location(), dvB1.location());
  }

  @Test
  void concurrentDVReplacedBetweenCommitAttempts() throws IOException {
    assumeThat(formatVersion).isGreaterThanOrEqualTo(3);

    DataFile dataFile = newDataFile("data_bucket=0");
    commit(table, table.newRowDelta().addRows(dataFile), branch);

    Snapshot base = latestSnapshot(table, branch);

    OutputFileFactory fileFactory =
        OutputFileFactory.builderFor(table, 1, 1).format(FileFormat.PUFFIN).build();

    DeleteFile deleteFile1 = dvWithPositions(dataFile, fileFactory, 0, 2);
    commit(table, table.newRowDelta().addDeletes(deleteFile1), branch);

    DeleteFile deleteFile2 = dvWithPositions(dataFile, fileFactory, 2, 4);
    RowDelta rowDelta =
        table.newRowDelta().addDeletes(deleteFile2).validateFromSnapshot(base.snapshotId());

    // the first attempt merges the first concurrent DV
    apply(rowDelta, branch);

    // a newer concurrent commit replaces the first DV before the next attempt
    DeleteFile deleteFile3 = dvWithPositions(dataFile, fileFactory, 0, 3);
    commit(
        table,
        table
            .newRowDelta()
            .addDeletes(deleteFile3)
            .removeDeletes(deleteFile1)
            .validateFromSnapshot(latestSnapshot(table, branch).snapshotId()),
        branch);

    Snapshot finalSnapshot = commit(table, rowDelta, branch);

    SnapshotChanges changes = SnapshotChanges.builderFor(table).snapshot(finalSnapshot).build();
    DeleteFile mergedDV = Iterables.getOnlyElement(changes.addedDeleteFiles());
    assertDVHasDeletedPositions(mergedDV, LongStream.range(0, 4).boxed()::iterator);
    assertThat(changes.removedDeleteFiles())
        .extracting(ContentFile::location)
        .containsExactly(deleteFile3.location());

    // the merged DV file written by the first attempt must be deleted
    List<String> mergedDVFiles = mergedDVFileNames();
    assertThat(mergedDVFiles).hasSize(1);
    assertThat(mergedDV.location()).endsWith(Iterables.getOnlyElement(mergedDVFiles));
  }

  @Test
  void concurrentDVRolledBackBetweenCommitAttempts() throws IOException {
    assumeThat(formatVersion).isGreaterThanOrEqualTo(3);

    DataFile dataFile = newDataFile("data_bucket=0");
    commit(table, table.newRowDelta().addRows(dataFile), branch);

    long snapshotBeforeConcurrentDV = latestSnapshot(table, branch).snapshotId();

    OutputFileFactory fileFactory =
        OutputFileFactory.builderFor(table, 1, 1).format(FileFormat.PUFFIN).build();

    DeleteFile deleteFile1 = dvWithPositions(dataFile, fileFactory, 0, 2);
    commit(table, table.newRowDelta().addDeletes(deleteFile1), branch);

    DeleteFile deleteFile2 = dvWithPositions(dataFile, fileFactory, 2, 4);
    RowDelta rowDelta =
        table
            .newRowDelta()
            .addDeletes(deleteFile2)
            .validateFromSnapshot(snapshotBeforeConcurrentDV);

    // the first attempt merges the concurrent DV
    apply(rowDelta, branch);

    // the concurrent DV is rolled back before the next attempt
    table.manageSnapshots().replaceBranch(branch, snapshotBeforeConcurrentDV).commit();

    Snapshot finalSnapshot = commit(table, rowDelta, branch);

    SnapshotChanges changes = SnapshotChanges.builderFor(table).snapshot(finalSnapshot).build();
    DeleteFile dv = Iterables.getOnlyElement(changes.addedDeleteFiles());
    PositionDeleteIndex index = DVUtil.readDV(dv, table.io());
    assertThat(index.isDeleted(0L)).as("position 0 was rolled back").isFalse();
    assertThat(index.isDeleted(1L)).as("position 1 was rolled back").isFalse();
    assertThat(index.isDeleted(2L)).isTrue();
    assertThat(index.isDeleted(3L)).isTrue();
  }

  @Test
  void concurrentDVRolledBackRestoresPendingDVRemoval() throws IOException {
    assumeThat(formatVersion).isGreaterThanOrEqualTo(3);

    DataFile dataFile = newDataFile("data_bucket=0");
    commit(table, table.newRowDelta().addRows(dataFile), branch);

    OutputFileFactory fileFactory =
        OutputFileFactory.builderFor(table, 1, 1).format(FileFormat.PUFFIN).build();

    DeleteFile existingDV = dvWithPositions(dataFile, fileFactory, 0, 2);
    commit(table, table.newRowDelta().addDeletes(existingDV), branch);

    long snapshotBeforeConcurrentDV = latestSnapshot(table, branch).snapshotId();

    DeleteFile newDV = dvWithPositions(dataFile, fileFactory, 0, 4);
    RowDelta rowDelta =
        table
            .newRowDelta()
            .addDeletes(newDV)
            .removeDeletes(existingDV)
            .validateDeletedFiles()
            .validateFromSnapshot(snapshotBeforeConcurrentDV);

    DeleteFile concurrentDV = dvWithPositions(dataFile, fileFactory, 0, 6);
    commit(
        table,
        table
            .newRowDelta()
            .addDeletes(concurrentDV)
            .removeDeletes(existingDV)
            .validateFromSnapshot(snapshotBeforeConcurrentDV),
        branch);

    // the first attempt merges the concurrent DV and drops the removal it already performed
    apply(rowDelta, branch);

    // the concurrent DV is rolled back before the next attempt, restoring the existing DV
    table.manageSnapshots().replaceBranch(branch, snapshotBeforeConcurrentDV).commit();

    Snapshot finalSnapshot = commit(table, rowDelta, branch);

    SnapshotChanges changes = SnapshotChanges.builderFor(table).snapshot(finalSnapshot).build();
    DeleteFile dv = Iterables.getOnlyElement(changes.addedDeleteFiles());
    PositionDeleteIndex index = DVUtil.readDV(dv, table.io());
    assertDVHasDeletedPositions(dv, LongStream.range(0, 4).boxed()::iterator);
    assertThat(index.isDeleted(4L)).as("position 4 was rolled back").isFalse();
    assertThat(index.isDeleted(5L)).as("position 5 was rolled back").isFalse();
    assertThat(changes.removedDeleteFiles())
        .extracting(ContentFile::location)
        .containsExactly(existingDV.location());
  }

  @Test
  void concurrentDVMergeUndoneWhenBranchRemoved() throws IOException {
    assumeThat(formatVersion).isGreaterThanOrEqualTo(3);
    assumeThat(branch).isNotEqualTo(SnapshotRef.MAIN_BRANCH);

    DataFile dataFile = newDataFile("data_bucket=0");
    commit(table, table.newRowDelta().addRows(dataFile), branch);

    Snapshot base = latestSnapshot(table, branch);

    OutputFileFactory fileFactory =
        OutputFileFactory.builderFor(table, 1, 1).format(FileFormat.PUFFIN).build();

    DeleteFile deleteFile1 = dvWithPositions(dataFile, fileFactory, 0, 2);
    commit(table, table.newRowDelta().addDeletes(deleteFile1), branch);

    DeleteFile deleteFile2 = dvWithPositions(dataFile, fileFactory, 2, 4);
    RowDelta rowDelta =
        table.newRowDelta().addDeletes(deleteFile2).validateFromSnapshot(base.snapshotId());

    // the first attempt merges the concurrent DV
    apply(rowDelta, branch);

    table.manageSnapshots().removeBranch(branch).commit();

    Snapshot finalSnapshot = commit(table, rowDelta, branch);

    SnapshotChanges changes = SnapshotChanges.builderFor(table).snapshot(finalSnapshot).build();
    DeleteFile dv = Iterables.getOnlyElement(changes.addedDeleteFiles());
    PositionDeleteIndex index = DVUtil.readDV(dv, table.io());
    assertThat(index.isDeleted(0L)).as("position 0 is no longer in the table").isFalse();
    assertThat(index.isDeleted(1L)).as("position 1 is no longer in the table").isFalse();
    assertThat(index.isDeleted(2L)).isTrue();
    assertThat(index.isDeleted(3L)).isTrue();
  }

  @Test
  void concurrentDVMergeCleanupOnCommitFailure() throws IOException {
    assumeThat(formatVersion).isGreaterThanOrEqualTo(3);

    DataFile dataFile = newDataFile("data_bucket=0");
    commit(table, table.newRowDelta().addRows(dataFile), branch);

    Snapshot base = latestSnapshot(table, branch);

    OutputFileFactory fileFactory =
        OutputFileFactory.builderFor(table, 1, 1).format(FileFormat.PUFFIN).build();

    DeleteFile deleteFile1 = dvWithPositions(dataFile, fileFactory, 0, 2);
    commit(table, table.newRowDelta().addDeletes(deleteFile1), branch);

    DeleteFile deleteFile2 = dvWithPositions(dataFile, fileFactory, 2, 4);
    RowDelta rowDelta =
        table.newRowDelta().addDeletes(deleteFile2).validateFromSnapshot(base.snapshotId());

    table.ops().failCommits(5);
    assertThatThrownBy(() -> commit(table, rowDelta, branch))
        .isInstanceOf(CommitFailedException.class)
        .hasMessage("Injected failure");

    assertThat(mergedDVFileNames()).isEmpty();
  }

  @Test
  void concurrentDVMergeCleanupOnTransactionRetry() throws IOException {
    assumeThat(formatVersion).isGreaterThanOrEqualTo(3);

    table.updateProperties().set(TableProperties.MANIFEST_MIN_MERGE_COUNT, "2").commit();

    DataFile dataFile1 = newDataFile("data_bucket=0");
    DataFile dataFile2 = newDataFile("data_bucket=1");
    commit(table, table.newRowDelta().addRows(dataFile1).addRows(dataFile2), branch);

    OutputFileFactory fileFactory =
        OutputFileFactory.builderFor(table, 1, 1).format(FileFormat.PUFFIN).build();

    commit(
        table,
        table.newRowDelta().addDeletes(dvWithPositions(dataFile2, fileFactory, 0, 2)),
        branch);

    Snapshot base = latestSnapshot(table, branch);

    commit(
        table,
        table.newRowDelta().addDeletes(dvWithPositions(dataFile1, fileFactory, 0, 2)),
        branch);

    Transaction transaction = table.newTransaction();
    transaction
        .newRowDelta()
        .addDeletes(dvWithPositions(dataFile1, fileFactory, 2, 4))
        .validateFromSnapshot(base.snapshotId())
        .toBranch(branch)
        .commit();

    table.updateProperties().set("unrelated", "value").commit();
    transaction.commitTransaction();

    SnapshotChanges changes =
        SnapshotChanges.builderFor(table).snapshot(latestSnapshot(table, branch)).build();
    DeleteFile mergedDV = Iterables.getOnlyElement(changes.addedDeleteFiles());
    List<String> mergedDVFiles = mergedDVFileNames();
    assertThat(mergedDVFiles).hasSize(1);
    assertThat(mergedDV.location()).endsWith(Iterables.getOnlyElement(mergedDVFiles));
  }

  private List<String> mergedDVFileNames() throws IOException {
    try (Stream<Path> files = Files.walk(tableDir.toPath())) {
      return files
          .map(file -> file.getFileName().toString())
          .filter(name -> name.startsWith("merged-dvs-"))
          .collect(Collectors.toList());
    }
  }

  @Test
  void concurrentDVNotMergedWhenAddingDataFiles() {
    assumeThat(formatVersion).isGreaterThanOrEqualTo(3);

    DataFile dataFile = newDataFile("data_bucket=0");
    commit(table, table.newRowDelta().addRows(dataFile), branch);

    Snapshot base = latestSnapshot(table, branch);

    DeleteFile deleteFile1 = newDeletes(dataFile);
    RowDelta rowDelta1 = table.newRowDelta().addDeletes(deleteFile1);

    DeleteFile deleteFile2 = newDeletes(dataFile);
    DataFile dataFile2 = newDataFile("data_bucket=0");
    RowDelta rowDelta2 =
        table
            .newRowDelta()
            .addDeletes(deleteFile2)
            .addRows(dataFile2)
            .addDeletes(newDeletes(dataFile2))
            .validateFromSnapshot(base.snapshotId());

    commit(table, rowDelta1, branch);

    assertThatThrownBy(() -> commit(table, rowDelta2, branch))
        .isInstanceOf(ValidationException.class)
        .hasMessageContaining("Found concurrently added DV for %s", dataFile.location());
  }

  @Test
  void concurrentDVNotMergedWhenRemovingDataFiles() {
    assumeThat(formatVersion).isGreaterThanOrEqualTo(3);

    DataFile dataFileA = newDataFile("data_bucket=0");
    DataFile dataFileB = newDataFile("data_bucket=1");
    commit(table, table.newRowDelta().addRows(dataFileA).addRows(dataFileB), branch);

    Snapshot base = latestSnapshot(table, branch);

    DeleteFile deleteFile1 = newDeletes(dataFileA);
    RowDelta rowDelta1 = table.newRowDelta().addDeletes(deleteFile1);

    DeleteFile deleteFile2 = newDeletes(dataFileA);
    RowDelta rowDelta2 =
        table
            .newRowDelta()
            .removeRows(dataFileB)
            .addDeletes(deleteFile2)
            .validateFromSnapshot(base.snapshotId());

    commit(table, rowDelta1, branch);

    assertThatThrownBy(() -> commit(table, rowDelta2, branch))
        .isInstanceOf(ValidationException.class)
        .hasMessageContaining("Found concurrently added DV for %s", dataFileA.location());
  }

  @Test
  void concurrentDVNotMergedWhenAddedByOverwrite() {
    assumeThat(formatVersion).isGreaterThanOrEqualTo(3);

    DataFile dataFile = newDataFile("data_bucket=0");
    commit(table, table.newRowDelta().addRows(dataFile), branch);

    Snapshot base = latestSnapshot(table, branch);

    DeleteFile deleteFile1 = newDeletes(dataFile);
    RowDelta rowDelta1 =
        table.newRowDelta().addRows(newDataFile("data_bucket=1")).addDeletes(deleteFile1);

    DeleteFile deleteFile2 = newDeletes(dataFile);
    RowDelta rowDelta2 =
        table.newRowDelta().addDeletes(deleteFile2).validateFromSnapshot(base.snapshotId());

    commit(table, rowDelta1, branch);

    assertThatThrownBy(() -> commit(table, rowDelta2, branch))
        .isInstanceOf(ValidationException.class)
        .hasMessageContaining("Found concurrently added DV for %s", dataFile.location());
  }

  @Test
  public void testDvsForAddedDataFilesSkipValidation() {
    assumeThat(formatVersion).isGreaterThanOrEqualTo(3);

    commit(table, table.newRowDelta().addRows(newDataFile("data_bucket=0")), branch);
    long expiredSnapshotId = latestSnapshot(table, branch).snapshotId();
    commit(table, table.newRowDelta().addRows(newDataFile("data_bucket=0")), branch);
    // validating without a starting snapshot fails once the oldest ancestor is expired
    table.expireSnapshots().expireSnapshotId(expiredSnapshotId).commit();

    DataFile dataFile = newDataFile("data_bucket=0");
    commit(table, table.newRowDelta().addRows(dataFile).addDeletes(newDeletes(dataFile)), branch);

    assertThat(latestSnapshot(table, branch).summary())
        .containsEntry(SnapshotSummary.ADDED_DVS_PROP, "1");
  }

  @Test
  void concurrentDVNotMergedWithConflictingDeleteFileValidation() {
    assumeThat(formatVersion).isGreaterThanOrEqualTo(3);

    DataFile dataFile = newDataFile("data_bucket=0");
    commit(table, table.newRowDelta().addRows(dataFile), branch);

    Snapshot base = latestSnapshot(table, branch);

    DeleteFile deleteFile1 = newDeletes(dataFile);
    RowDelta rowDelta1 = table.newRowDelta().addDeletes(deleteFile1);

    DeleteFile deleteFile2 = newDeletes(dataFile);
    RowDelta rowDelta2 =
        table
            .newRowDelta()
            .addDeletes(deleteFile2)
            .validateFromSnapshot(base.snapshotId())
            .validateNoConflictingDeleteFiles();

    commit(table, rowDelta1, branch);

    assertThatThrownBy(() -> commit(table, rowDelta2, branch))
        .isInstanceOf(ValidationException.class)
        .hasMessageStartingWith("Found new conflicting delete files");
  }

  @Test
  void concurrentDVNotMergedWhenDataFilesAdded() {
    assumeThat(formatVersion).isGreaterThanOrEqualTo(3);

    DataFile dataFile = newDataFile("data_bucket=0");
    commit(table, table.newRowDelta().addRows(dataFile), branch);

    Snapshot base = latestSnapshot(table, branch);

    Transaction transaction = table.newTransaction();
    DataFile concurrentDataFile = newDataFile("data_bucket=0");
    transaction.newAppend().appendFile(concurrentDataFile).toBranch(branch).commit();
    transaction.newRowDelta().addDeletes(newDeletes(dataFile)).toBranch(branch).commit();

    DeleteFile deleteFile = newDeletes(dataFile);
    RowDelta rowDelta =
        table.newRowDelta().addDeletes(deleteFile).validateFromSnapshot(base.snapshotId());

    transaction.commitTransaction();

    assertThatThrownBy(() -> commit(table, rowDelta, branch))
        .isInstanceOf(ValidationException.class)
        .hasMessage(
            "Cannot merge concurrently added DV for %s: data files were added concurrently, e.g. %s",
            dataFile.location(), concurrentDataFile.location());
  }

  @Test
  void concurrentDVMergedWhenAddedDataFilesOutsideConflictFilter() throws IOException {
    assumeThat(formatVersion).isGreaterThanOrEqualTo(3);

    DataFile dataFile = newDataFile("data_bucket=0");
    commit(table, table.newRowDelta().addRows(dataFile), branch);

    Snapshot base = latestSnapshot(table, branch);

    OutputFileFactory fileFactory =
        OutputFileFactory.builderFor(table, 1, 1).format(FileFormat.PUFFIN).build();
    DeleteFile concurrentDV = dvWithPositions(dataFile, fileFactory, 0, 2);

    Transaction transaction = table.newTransaction();
    transaction.newAppend().appendFile(newDataFile("data_bucket=1")).toBranch(branch).commit();
    transaction.newRowDelta().addDeletes(concurrentDV).toBranch(branch).commit();

    RowDelta rowDelta =
        table
            .newRowDelta()
            .addDeletes(dvWithPositions(dataFile, fileFactory, 2, 4))
            .validateFromSnapshot(base.snapshotId())
            .conflictDetectionFilter(Expressions.equal("data", "u")); // bucket16("u") -> 0

    transaction.commitTransaction();
    commit(table, rowDelta, branch);

    SnapshotChanges changes =
        SnapshotChanges.builderFor(table).snapshot(latestSnapshot(table, branch)).build();
    DeleteFile mergedDV = Iterables.getOnlyElement(changes.addedDeleteFiles());
    assertDVHasDeletedPositions(mergedDV, LongStream.range(0, 4).boxed()::iterator);
    assertThat(changes.removedDeleteFiles())
        .extracting(ContentFile::location)
        .containsExactly(concurrentDV.location());
  }

  @Test
  public void testDuplicateDVsAreMerged() throws IOException {
    assumeThat(formatVersion).isGreaterThanOrEqualTo(3);

    DataFile dataFile = newDataFile("data_bucket=0");
    commit(table, table.newRowDelta().addRows(dataFile), branch);

    OutputFileFactory fileFactory =
        OutputFileFactory.builderFor(table, 1, 1).format(FileFormat.PUFFIN).build();

    DeleteFile deleteFile1 = dvWithPositions(dataFile, fileFactory, 0, 2);
    DeleteFile deleteFile2 = dvWithPositions(dataFile, fileFactory, 2, 4);
    DeleteFile deleteFile3 = dvWithPositions(dataFile, fileFactory, 4, 8);
    RowDelta rowDelta1 =
        table.newRowDelta().addDeletes(deleteFile1).addDeletes(deleteFile2).addDeletes(deleteFile3);

    commit(table, rowDelta1, branch);

    Iterable<DeleteFile> addedDeleteFiles =
        SnapshotChanges.builderFor(table)
            .snapshot(latestSnapshot(table, branch))
            .build()
            .addedDeleteFiles();
    assertThat(Iterables.size(addedDeleteFiles)).isEqualTo(1);
    DeleteFile mergedDV = Iterables.getOnlyElement(addedDeleteFiles);

    assertDVHasDeletedPositions(mergedDV, LongStream.range(0, 8).boxed()::iterator);
  }

  @Test
  public void testDuplicateDVsAreMergedWithEncryption() throws IOException {
    assumeThat(formatVersion).isGreaterThanOrEqualTo(3);

    TestTables.TestTable encryptedTable = createEncryptedTable();
    DataFile dataFile = newDataFile("data_bucket=0");
    commit(encryptedTable, encryptedTable.newRowDelta().addRows(dataFile), branch);

    OutputFileFactory fileFactory =
        OutputFileFactory.builderFor(encryptedTable, 1, 1).format(FileFormat.PUFFIN).build();

    DeleteFile deleteFile1 = dvWithPositions(encryptedTable, dataFile, fileFactory, 0, 2);
    DeleteFile deleteFile2 = dvWithPositions(encryptedTable, dataFile, fileFactory, 2, 4);
    commit(
        encryptedTable,
        encryptedTable.newRowDelta().addDeletes(deleteFile1).addDeletes(deleteFile2),
        branch);

    Iterable<DeleteFile> addedDeleteFiles =
        SnapshotChanges.builderFor(encryptedTable)
            .snapshot(latestSnapshot(encryptedTable, branch))
            .build()
            .addedDeleteFiles();
    DeleteFile mergedDV = Iterables.getOnlyElement(addedDeleteFiles);

    assertThat(mergedDV.keyMetadata()).isNotNull();
    assertDVHasDeletedPositions(encryptedTable, mergedDV, LongStream.range(0, 4).boxed()::iterator);
  }

  @Test
  public void testDuplicateDVsMergedMultipleSpecs() throws IOException {
    assumeThat(formatVersion).isGreaterThanOrEqualTo(3);

    // append a partitioned data file
    DataFile firstSnapshotDataFile = newDataFile("data_bucket=0");
    commit(table, table.newAppend().appendFile(firstSnapshotDataFile), branch);

    // remove the only partition field to make the spec unpartitioned
    table.updateSpec().removeField(Expressions.bucket("data", 16)).commit();

    // append an unpartitioned data file
    DataFile secondSnapshotDataFile = newDataFile("");
    commit(table, table.newAppend().appendFile(secondSnapshotDataFile), branch);

    // evolve the spec and add a new partition field
    table.updateSpec().addField("data").commit();

    // append a data file with the new spec
    DataFile thirdSnapshotDataFile = newDataFile("data=abc");
    commit(table, table.newAppend().appendFile(thirdSnapshotDataFile), branch);

    assertThat(table.specs()).hasSize(3);

    OutputFileFactory fileFactory =
        OutputFileFactory.builderFor(table, 1, 1).format(FileFormat.PUFFIN).build();

    DataFile dataFile = newDataFile("data=xyz");
    // For each data file, create two DVs covering positions [0,2) and [2,4)
    DeleteFile deleteFile1a = dvWithPositions(firstSnapshotDataFile, fileFactory, 0, 2);
    DeleteFile deleteFile1b = dvWithPositions(firstSnapshotDataFile, fileFactory, 2, 4);
    DeleteFile deleteFile2a = dvWithPositions(secondSnapshotDataFile, fileFactory, 0, 2);
    DeleteFile deleteFile2b = dvWithPositions(secondSnapshotDataFile, fileFactory, 2, 4);
    DeleteFile deleteFile3a = dvWithPositions(thirdSnapshotDataFile, fileFactory, 0, 2);
    DeleteFile deleteFile3b = dvWithPositions(thirdSnapshotDataFile, fileFactory, 2, 4);

    commit(
        table,
        table
            .newRowDelta()
            .addRows(dataFile)
            .addDeletes(deleteFile1a)
            .addDeletes(deleteFile1b)
            .addDeletes(deleteFile2a)
            .addDeletes(deleteFile2b)
            .addDeletes(deleteFile3a)
            .addDeletes(deleteFile3b),
        branch);

    Snapshot snapshot = latestSnapshot(table, branch);
    // Expect 3 merged DVs, one per data file
    Iterable<DeleteFile> addedDeleteFiles =
        SnapshotChanges.builderFor(table).snapshot(snapshot).build().addedDeleteFiles();
    List<DeleteFile> mergedDVs = Lists.newArrayList(addedDeleteFiles);
    assertThat(mergedDVs).hasSize(3);
    // Should be a Puffin produced per merged DV spec
    assertThat(mergedDVs.stream().map(ContentFile::location).collect(Collectors.toSet()))
        .hasSize(1);

    DeleteFile committedDVForDataFile1 =
        Iterables.getOnlyElement(
            mergedDVs.stream()
                .filter(
                    dv -> Objects.equals(dv.referencedDataFile(), firstSnapshotDataFile.location()))
                .collect(Collectors.toList()));
    assertDVHasDeletedPositions(committedDVForDataFile1, LongStream.range(0, 4).boxed()::iterator);

    DeleteFile committedDVForDataFile2 =
        Iterables.getOnlyElement(
            mergedDVs.stream()
                .filter(
                    dv ->
                        Objects.equals(dv.referencedDataFile(), secondSnapshotDataFile.location()))
                .collect(Collectors.toList()));
    assertDVHasDeletedPositions(committedDVForDataFile2, LongStream.range(0, 4).boxed()::iterator);

    DeleteFile committedDVForDataFile3 =
        Iterables.getOnlyElement(
            mergedDVs.stream()
                .filter(
                    dv -> Objects.equals(dv.referencedDataFile(), thirdSnapshotDataFile.location()))
                .collect(Collectors.toList()));
    assertDVHasDeletedPositions(committedDVForDataFile3, LongStream.range(0, 4).boxed()::iterator);
  }

  @Test
  public void testDuplicateDVsAreMergedForMultipleReferenceFiles() throws IOException {
    assumeThat(formatVersion).isGreaterThanOrEqualTo(3);

    DataFile dataFile1 = newDataFile("data_bucket=0");
    DataFile dataFile2 = newDataFile("data_bucket=0");
    commit(table, table.newRowDelta().addRows(dataFile1).addRows(dataFile2), branch);

    OutputFileFactory fileFactory =
        OutputFileFactory.builderFor(table, 1, 1).format(FileFormat.PUFFIN).build();

    // For each data file, create two DVs covering positions [0,2) and [2,4)
    DeleteFile deleteFile1a = dvWithPositions(dataFile1, fileFactory, 0, 2);
    DeleteFile deleteFile1b = dvWithPositions(dataFile1, fileFactory, 2, 4);
    DeleteFile deleteFile2a = dvWithPositions(dataFile2, fileFactory, 0, 2);
    DeleteFile deleteFile2b = dvWithPositions(dataFile2, fileFactory, 2, 4);

    // Commit all four duplicate DVs
    RowDelta rowDelta =
        table
            .newRowDelta()
            .addDeletes(deleteFile1a)
            .addDeletes(deleteFile1b)
            .addDeletes(deleteFile2a)
            .addDeletes(deleteFile2b);

    commit(table, rowDelta, branch);

    // Expect two merged DVs, one per data file
    Iterable<DeleteFile> addedDeleteFiles =
        SnapshotChanges.builderFor(table)
            .snapshot(latestSnapshot(table, branch))
            .build()
            .addedDeleteFiles();
    List<DeleteFile> mergedDVs = Lists.newArrayList(addedDeleteFiles);

    assertThat(mergedDVs).hasSize(2);
    // Should be a single Puffin produced
    assertThat(mergedDVs.stream().map(ContentFile::location).collect(Collectors.toSet()))
        .hasSize(1);

    DeleteFile committedDVForDataFile1 =
        Iterables.getOnlyElement(
            mergedDVs.stream()
                .filter(dv -> Objects.equals(dv.referencedDataFile(), dataFile1.location()))
                .collect(Collectors.toList()));
    assertDVHasDeletedPositions(committedDVForDataFile1, LongStream.range(0, 4).boxed()::iterator);

    DeleteFile committedDVForDataFile2 =
        Iterables.getOnlyElement(
            mergedDVs.stream()
                .filter(dv -> Objects.equals(dv.referencedDataFile(), dataFile2.location()))
                .collect(Collectors.toList()));
    assertDVHasDeletedPositions(committedDVForDataFile2, LongStream.range(0, 4).boxed()::iterator);
  }

  @Test
  public void testDuplicateDVsAndValidDV() throws IOException {
    assumeThat(formatVersion).isGreaterThanOrEqualTo(3);

    DataFile dataFile1 = newDataFile("data_bucket=0");
    DataFile dataFile2 = newDataFile("data_bucket=0");
    commit(table, table.newRowDelta().addRows(dataFile1).addRows(dataFile2), branch);

    OutputFileFactory fileFactory =
        OutputFileFactory.builderFor(table, 1, 1).format(FileFormat.PUFFIN).build();

    // dataFile1 has duplicate DVs that need merging
    DeleteFile deleteFile1a = dvWithPositions(dataFile1, fileFactory, 0, 2);
    DeleteFile deleteFile1b = dvWithPositions(dataFile1, fileFactory, 2, 4);

    // dataFile2 has a valid DV
    DeleteFile deleteFile2 = dvWithPositions(dataFile2, fileFactory, 0, 3);

    RowDelta rowDelta =
        table
            .newRowDelta()
            .addDeletes(deleteFile1a)
            .addDeletes(deleteFile1b)
            .addDeletes(deleteFile2);

    commit(table, rowDelta, branch);

    // Expect two DVs: one merged for dataFile1 and deleteFile2
    Iterable<DeleteFile> addedDeleteFiles =
        SnapshotChanges.builderFor(table)
            .snapshot(latestSnapshot(table, branch))
            .build()
            .addedDeleteFiles();
    List<DeleteFile> committedDVs = Lists.newArrayList(addedDeleteFiles);

    assertThat(committedDVs).hasSize(2);

    // Verify merged DV for dataFile1 has positions [0,4)
    DeleteFile committedDVForDataFile1 =
        Iterables.getOnlyElement(
            committedDVs.stream()
                .filter(dv -> Objects.equals(dv.referencedDataFile(), dataFile1.location()))
                .collect(Collectors.toList()));
    assertDVHasDeletedPositions(committedDVForDataFile1, LongStream.range(0, 4).boxed()::iterator);

    // Verify deleteFile2 state
    DeleteFile committedDVForDataFile2 =
        Iterables.getOnlyElement(
            committedDVs.stream()
                .filter(dv -> Objects.equals(dv.referencedDataFile(), dataFile2.location()))
                .collect(Collectors.toList()));
    assertDVHasDeletedPositions(committedDVForDataFile2, LongStream.range(0, 3).boxed()::iterator);
  }

  @Test
  public void testDuplicateDVsAreMergedAndEqDelete() throws IOException {
    assumeThat(formatVersion).isGreaterThanOrEqualTo(3);

    DataFile dataFile = newDataFile("data_bucket=0");
    commit(table, table.newRowDelta().addRows(dataFile), branch);

    OutputFileFactory fileFactory =
        OutputFileFactory.builderFor(table, 1, 1).format(FileFormat.PUFFIN).build();

    // Two DVs for the same data file: [0,2) and [2,4) => 4 deleted positions total
    DeleteFile dv1 = dvWithPositions(dataFile, fileFactory, 0, 2);
    DeleteFile dv2 = dvWithPositions(dataFile, fileFactory, 2, 4);

    // One equality delete file for the same partition
    DeleteFile eqDelete =
        newEqualityDeleteFile(
            table.spec().specId(),
            "data_bucket=0",
            table.schema().asStruct().fields().get(0).fieldId());

    RowDelta rowDelta = table.newRowDelta().addDeletes(eqDelete).addDeletes(dv1).addDeletes(dv2);

    commit(table, rowDelta, branch);

    Iterable<DeleteFile> addedDeleteFiles =
        SnapshotChanges.builderFor(table)
            .snapshot(latestSnapshot(table, branch))
            .build()
            .addedDeleteFiles();
    List<DeleteFile> committedDeletes = Lists.newArrayList(addedDeleteFiles);

    // 1 DV + 1 equality delete
    assertThat(committedDeletes).hasSize(2);

    DeleteFile committedDV =
        Iterables.getOnlyElement(
            committedDeletes.stream().filter(ContentFileUtil::isDV).collect(Collectors.toList()));
    assertDVHasDeletedPositions(committedDV, LongStream.range(0, 4).boxed()::iterator);

    DeleteFile committedEqDelete =
        Iterables.getOnlyElement(
            committedDeletes.stream()
                .filter(df -> df.content() == FileContent.EQUALITY_DELETES)
                .collect(Collectors.toList()));
    assertThat(committedEqDelete).isNotNull();
    assertThat(committedEqDelete.content()).isEqualTo(FileContent.EQUALITY_DELETES);
  }

  @Test
  public void testConcurrentDVsInDifferentPartitionsWithFilter() {
    assumeThat(formatVersion).isGreaterThanOrEqualTo(3);

    // bucket16("u") -> 0, bucket16("a") -> 2
    DataFile dataFileInBucket0 = newDataFile("data_bucket=0");
    DataFile dataFileInBucket2 = newDataFile("data_bucket=2");
    commit(
        table, table.newRowDelta().addRows(dataFileInBucket0).addRows(dataFileInBucket2), branch);

    Snapshot base = latestSnapshot(table, branch);

    // prepare a DV for bucket 0 with a conflict detection filter scoped to bucket 0
    DeleteFile dvBucket0 = newDeletes(dataFileInBucket0);
    RowDelta rowDelta =
        table
            .newRowDelta()
            .addDeletes(dvBucket0)
            .validateFromSnapshot(base.snapshotId())
            .conflictDetectionFilter(Expressions.equal("data", "u")); // bucket16("u") -> 0

    // concurrently commit a DV in bucket 2
    DeleteFile dvBucket2 = newDeletes(dataFileInBucket2);
    Snapshot concurrentSnapshot = commit(table, table.newRowDelta().addDeletes(dvBucket2), branch);

    // commit should succeed because the concurrent DV is in bucket 2
    // which does not overlap the conflict detection filter
    Snapshot finalSnapshot = commit(table, rowDelta, branch);

    assertThat(finalSnapshot.deleteManifests(table.io())).hasSize(2);
    validateDeleteManifest(
        finalSnapshot.deleteManifests(table.io()).get(0),
        dataSeqs(finalSnapshot.sequenceNumber()),
        fileSeqs(finalSnapshot.sequenceNumber()),
        ids(finalSnapshot.snapshotId()),
        files(dvBucket0),
        statuses(Status.ADDED));
    validateDeleteManifest(
        finalSnapshot.deleteManifests(table.io()).get(1),
        dataSeqs(concurrentSnapshot.sequenceNumber()),
        fileSeqs(concurrentSnapshot.sequenceNumber()),
        ids(concurrentSnapshot.snapshotId()),
        files(dvBucket2),
        statuses(Status.ADDED));
  }

  @Test
  public void testConcurrentDVsInSamePartitionWithFilter() throws IOException {
    assumeThat(formatVersion).isGreaterThanOrEqualTo(3);

    // bucket16("u") -> 0
    DataFile dataFile = newDataFile("data_bucket=0");
    commit(table, table.newRowDelta().addRows(dataFile), branch);

    Snapshot base = latestSnapshot(table, branch);

    OutputFileFactory fileFactory =
        OutputFileFactory.builderFor(table, 1, 1).format(FileFormat.PUFFIN).build();

    // prepare a DV for dataFile with a conflict detection filter scoped to bucket 0
    DeleteFile dv1 = dvWithPositions(dataFile, fileFactory, 0, 2);
    RowDelta rowDelta =
        table
            .newRowDelta()
            .addDeletes(dv1)
            .validateFromSnapshot(base.snapshotId())
            .conflictDetectionFilter(Expressions.equal("data", "u")); // bucket16("u") -> 0

    // concurrently commit another DV for the same data file in bucket 0
    DeleteFile dv2 = dvWithPositions(dataFile, fileFactory, 2, 4);
    commit(table, table.newRowDelta().addDeletes(dv2), branch);

    // the concurrent DV is in the same partition and must be detected and merged
    Snapshot finalSnapshot = commit(table, rowDelta, branch);

    SnapshotChanges changes = SnapshotChanges.builderFor(table).snapshot(finalSnapshot).build();
    DeleteFile mergedDV = Iterables.getOnlyElement(changes.addedDeleteFiles());
    assertDVHasDeletedPositions(mergedDV, LongStream.range(0, 4).boxed()::iterator);
    assertThat(changes.removedDeleteFiles())
        .extracting(ContentFile::location)
        .containsExactly(dv2.location());
  }

  @Test
  public void testDVValidationPartitionPruningManifestCount() {
    assumeThat(formatVersion).isGreaterThanOrEqualTo(3);

    // disable manifest merging so each commit produces a separate delete manifest
    table.updateProperties().set(TableProperties.MANIFEST_MERGE_ENABLED, "false").commit();

    // create data files and DVs across 10 different partitions (buckets 0-9)
    int numPartitions = 10;
    DataFile[] dataFiles = new DataFile[numPartitions];
    for (int bucket = 0; bucket < numPartitions; bucket++) {
      dataFiles[bucket] = newDataFile("data_bucket=" + bucket);
      commit(table, table.newRowDelta().addRows(dataFiles[bucket]), branch);
      DeleteFile dv = newDeletes(dataFiles[bucket]);
      commit(table, table.newRowDelta().addDeletes(dv), branch);
    }

    Snapshot base = latestSnapshot(table, branch);
    List<ManifestFile> deleteManifests = base.deleteManifests(table.io());

    // there should be one delete manifest per partition since we disabled merging
    assertThat(deleteManifests).hasSizeGreaterThanOrEqualTo(numPartitions);

    // count how many manifests match a filter scoped to bucket 0
    // bucket16("u") -> 0
    Expression filter = Expressions.equal("data", "u");
    int matching = 0;
    for (ManifestFile manifest : deleteManifests) {
      PartitionSpec spec = table.specs().get(manifest.partitionSpecId());
      Expression partitionFilter = Projections.inclusive(spec, true).project(filter);
      ManifestEvaluator evaluator =
          ManifestEvaluator.forPartitionFilter(partitionFilter, spec, true);
      if (evaluator.eval(manifest)) {
        matching = matching + 1;
      }
    }

    // only 1 out of N manifests should match the filter for bucket 0
    assertThat(matching).isEqualTo(1);
    assertThat(deleteManifests.size() - matching)
        .as("pruned manifests")
        .isGreaterThanOrEqualTo(numPartitions - 1);

    // verify the DV manifest pruning works: commit a new DV in bucket 0
    // while concurrent DVs exist in all other partitions
    DataFile newDataFileInBucket0 = newDataFile("data_bucket=0");
    commit(table, table.newRowDelta().addRows(newDataFileInBucket0), branch);

    Snapshot preCommit = latestSnapshot(table, branch);
    DeleteFile newDV = newDeletes(newDataFileInBucket0);
    RowDelta rowDelta =
        table
            .newRowDelta()
            .addDeletes(newDV)
            .validateFromSnapshot(preCommit.snapshotId())
            .conflictDetectionFilter(Expressions.equal("data", "u")); // bucket16("u") -> 0

    // concurrently add a DV in a different partition (bucket 5)
    // bucket16("v") -> 5
    DataFile newDataFileInBucket5 = newDataFile("data_bucket=5");
    commit(table, table.newRowDelta().addRows(newDataFileInBucket5), branch);
    DeleteFile concurrentDV = newDeletes(newDataFileInBucket5);
    Snapshot concurrentSnapshot =
        commit(table, table.newRowDelta().addDeletes(concurrentDV), branch);

    // commit should succeed: the concurrent DV is in bucket 5, pruned by the filter
    Snapshot finalSnapshot = commit(table, rowDelta, branch);

    List<ManifestFile> finalDeleteManifests = finalSnapshot.deleteManifests(table.io());
    // the new DV manifest and the concurrent DV manifest should be present
    validateDeleteManifest(
        finalDeleteManifests.get(0),
        dataSeqs(finalSnapshot.sequenceNumber()),
        fileSeqs(finalSnapshot.sequenceNumber()),
        ids(finalSnapshot.snapshotId()),
        files(newDV),
        statuses(Status.ADDED));
    validateDeleteManifest(
        finalDeleteManifests.get(1),
        dataSeqs(concurrentSnapshot.sequenceNumber()),
        fileSeqs(concurrentSnapshot.sequenceNumber()),
        ids(concurrentSnapshot.snapshotId()),
        files(concurrentDV),
        statuses(Status.ADDED));
  }

  @Test
  public void testManifestMergingAfterUpgradeToV3() {
    assumeThat(formatVersion).isEqualTo(2);

    // enable manifest merging
    table
        .updateProperties()
        .set(TableProperties.MANIFEST_MERGE_ENABLED, "true")
        .set(TableProperties.MANIFEST_MIN_MERGE_COUNT, "2")
        .commit();

    // add a data file
    DataFile dataFile = newDataFile("data_bucket=0");
    commit(table, table.newAppend().appendFile(dataFile), branch);

    // commit a delete operation using a positional delete file
    DeleteFile deleteFile = newDeleteFileWithRef(dataFile);
    assertThat(deleteFile.format()).isEqualTo(FileFormat.PARQUET);
    RowDelta rowDelta1 = table.newRowDelta().addDeletes(deleteFile);
    Snapshot deleteFileSnapshot = commit(table, rowDelta1, branch);

    // upgrade the table
    table.updateProperties().set(TableProperties.FORMAT_VERSION, "3").commit();

    // commit a DV
    DeleteFile dv = newDV(dataFile);
    assertThat(dv.format()).isEqualTo(FileFormat.PUFFIN);
    RowDelta rowDelta2 = table.newRowDelta().addDeletes(dv);
    Snapshot dvSnapshot = commit(table, rowDelta2, branch);

    // both delete files merged into one manifest
    ManifestFile deleteManifest = Iterables.getOnlyElement(dvSnapshot.deleteManifests(table.io()));
    // 1 created (merged), 1 kept (data), 1 replaced (existing delete manifest)
    assertThat(dvSnapshot.summary())
        .containsEntry(SnapshotSummary.CREATED_MANIFESTS_COUNT, "1")
        .containsEntry(SnapshotSummary.KEPT_MANIFESTS_COUNT, "1")
        .containsEntry(SnapshotSummary.REPLACED_MANIFESTS_COUNT, "1");
    validateDeleteManifest(
        deleteManifest,
        dataSeqs(3L, 2L),
        fileSeqs(3L, 2L),
        ids(dvSnapshot.snapshotId(), deleteFileSnapshot.snapshotId()),
        files(dv, deleteFile),
        statuses(Status.ADDED, Status.EXISTING));

    // only the DV must be assigned during planning
    List<ScanTask> tasks = planFiles();
    FileScanTask task = Iterables.getOnlyElement(tasks).asFileScanTask();
    assertThat(task.deletes()).hasSize(1);
    DeleteFile taskDV = Iterables.getOnlyElement(task.deletes());
    assertThat(taskDV.location()).isEqualTo(dv.location());
    assertThat(taskDV.referencedDataFile()).isEqualTo(dv.referencedDataFile());
    assertThat(taskDV.contentOffset()).isEqualTo(dv.contentOffset());
    assertThat(taskDV.contentSizeInBytes()).isEqualTo(dv.contentSizeInBytes());
  }

  @Test
  public void testCopiedEqualityDeletes() {
    commit(table, table.newRowDelta().addRows(FILE_A), branch);

    DeleteFile copy =
        FileMetadata.deleteFileBuilder(table.spec())
            .copy(FILE_A2_DELETES)
            .withPath("/path/to/data-a2-deletes-copy.parquet")
            .build();
    assertThat(copy.equalityFieldIds()).isEqualTo(FILE_A2_DELETES.equalityFieldIds());

    commit(table, table.newRowDelta().addDeletes(copy), branch);

    FileScanTask task = Iterables.getOnlyElement(planFiles()).asFileScanTask();
    DeleteFile taskDelete = Iterables.getOnlyElement(task.deletes());
    assertThat(taskDelete.location()).isEqualTo(copy.location());
    assertThat(taskDelete.equalityFieldIds()).isEqualTo(FILE_A2_DELETES.equalityFieldIds());
  }

  @Test
  public void testV2StagedPositionDeleteCannotCommitToV3() {
    assumeThat(formatVersion).isEqualTo(2);

    Snapshot initial = commit(table, table.newAppend().appendFile(FILE_A), branch);

    // Stage RowDelta at v2: position delete for FILE_A + add new data FILE_B.
    RowDelta rowDelta = table.newRowDelta().addDeletes(FILE_A_DELETES).addRows(FILE_B);

    // upgrade the table
    table.updateProperties().set(TableProperties.FORMAT_VERSION, "3").commit();

    assertThatThrownBy(rowDelta::commit)
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("Must use DVs for position deletes in V3");

    table.refresh();
    assertThat(table.operations().current().formatVersion()).isEqualTo(3);
    assertThat(table.snapshot(branch)).isEqualTo(initial);
  }

  @Test
  public void testInabilityToAddPositionDeleteFilesInTablesWithDVs() {
    assumeThat(formatVersion).isGreaterThanOrEqualTo(3);
    DeleteFile deleteFile = newDeleteFile(table.spec().specId(), "data_bucket=0");
    assertThatThrownBy(() -> table.newRowDelta().addDeletes(deleteFile))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("Must use DVs for position deletes in V%s", formatVersion);
  }

  @Test
  public void testInabilityToAddDVToV2Tables() {
    assumeThat(formatVersion).isEqualTo(2);
    DataFile dataFile = newDataFile("data_bucket=0");
    DeleteFile dv = newDV(dataFile);
    assertThatThrownBy(() -> table.newRowDelta().addDeletes(dv))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("Must not use DVs for position deletes in V2");
  }

  private List<ScanTask> planFiles() {
    try (CloseableIterable<ScanTask> tasks = table.newBatchScan().useRef(branch).planFiles()) {
      return Lists.newArrayList(tasks);
    } catch (IOException e) {
      throw new RuntimeException(e);
    }
  }

  @Test
  public void testCannotMergeDVsMismatchedSequenceNumbers() {
    assumeThat(formatVersion).isGreaterThanOrEqualTo(3);

    DataFile dataFile = newDataFile("data_bucket=0");
    commit(table, table.newRowDelta().addRows(dataFile), branch);

    DeleteFile dv1 =
        FileMetadata.deleteFileBuilder(table.spec())
            .ofPositionDeletes()
            .withFormat(FileFormat.PUFFIN)
            .withPath("/tmp/dv-1.puffin")
            .withFileSizeInBytes(10)
            .withRecordCount(1)
            .withPartition(dataFile.partition())
            .withReferencedDataFile(dataFile.location())
            .withContentOffset(0)
            .withContentSizeInBytes(10)
            .build();
    DeleteFile dv2 =
        FileMetadata.deleteFileBuilder(table.spec()).copy(dv1).withPath("/tmp/dv-2.puffin").build();

    // Use protected add(DeleteFile, long) to assign different data sequence numbers
    MergingSnapshotProducer<?> rowDelta = (MergingSnapshotProducer<?>) table.newRowDelta();
    rowDelta.add(dv1, 1L);
    rowDelta.add(dv2, 2L);

    assertThatThrownBy(() -> commit(table, rowDelta, branch))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("Cannot merge DVs, mismatched sequence numbers");
  }

  @Test
  public void testCannotMergeDVsMismatchedPartitionSpecs() {
    assumeThat(formatVersion).isGreaterThanOrEqualTo(3);

    DataFile dataFile = newDataFile("data_bucket=0");
    commit(table, table.newRowDelta().addRows(dataFile), branch);

    // Evolve the spec so we have two distinct spec IDs
    table.updateSpec().removeField(Expressions.bucket("data", 16)).commit();
    PartitionSpec originalSpec = table.specs().get(0);
    PartitionSpec evolvedSpec = table.specs().get(1);

    DeleteFile dv1 =
        FileMetadata.deleteFileBuilder(originalSpec)
            .ofPositionDeletes()
            .withFormat(FileFormat.PUFFIN)
            .withPath("/tmp/dv-1.puffin")
            .withFileSizeInBytes(10)
            .withRecordCount(1)
            .withPartition(dataFile.partition())
            .withReferencedDataFile(dataFile.location())
            .withContentOffset(0)
            .withContentSizeInBytes(10)
            .build();
    DeleteFile dv2 =
        FileMetadata.deleteFileBuilder(evolvedSpec).copy(dv1).withPath("/tmp/dv-2.puffin").build();

    assertThatThrownBy(
            () -> commit(table, table.newRowDelta().addDeletes(dv1).addDeletes(dv2), branch))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("Cannot merge DVs, mismatched partition specs");
  }

  @Test
  public void testCannotMergeDVsMismatchedPartitionTuples() {
    assumeThat(formatVersion).isGreaterThanOrEqualTo(3);

    DataFile dataFile = newDataFile("data_bucket=0");
    commit(table, table.newRowDelta().addRows(dataFile), branch);

    DeleteFile dv1 =
        FileMetadata.deleteFileBuilder(table.spec())
            .ofPositionDeletes()
            .withFormat(FileFormat.PUFFIN)
            .withPath("/tmp/dv-1.puffin")
            .withFileSizeInBytes(10)
            .withRecordCount(1)
            .withPartitionPath("data_bucket=0")
            .withReferencedDataFile(dataFile.location())
            .withContentOffset(0)
            .withContentSizeInBytes(10)
            .build();
    DeleteFile dv2 =
        FileMetadata.deleteFileBuilder(table.spec())
            .copy(dv1)
            .withPath("/tmp/dv-2.puffin")
            .withPartitionPath("data_bucket=1")
            .build();

    assertThatThrownBy(
            () -> commit(table, table.newRowDelta().addDeletes(dv1).addDeletes(dv2), branch))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("Cannot merge DVs, mismatched partition tuples");
  }

  private DeleteFile dvWithPositions(
      DataFile dataFile, OutputFileFactory fileFactory, int fromInclusive, int toExclusive)
      throws IOException {
    return dvWithPositions(table, dataFile, fileFactory, fromInclusive, toExclusive);
  }

  private DeleteFile dvWithPositions(
      Table targetTable,
      DataFile dataFile,
      OutputFileFactory fileFactory,
      int fromInclusive,
      int toExclusive)
      throws IOException {

    List<PositionDelete<?>> deletes = Lists.newArrayList();
    for (int i = fromInclusive; i < toExclusive; i++) {
      deletes.add(PositionDelete.create().set(dataFile.location(), i));
    }

    return writeDV(targetTable, deletes, dataFile.specId(), dataFile.partition(), fileFactory);
  }

  private void assertDVHasDeletedPositions(DeleteFile dv, Iterable<Long> positions) {
    assertDVHasDeletedPositions(table, dv, positions);
  }

  private void assertDVHasDeletedPositions(
      Table targetTable, DeleteFile dv, Iterable<Long> positions) {
    assertThat(dv).isNotNull();
    PositionDeleteIndex index = DVUtil.readDV(dv, targetTable.io());
    assertThat(positions)
        .allSatisfy(
            pos ->
                assertThat(index.isDeleted(pos))
                    .as("Expected position %s to be deleted", pos)
                    .isTrue());
  }

  private DeleteFile writeDV(
      Table targetTable,
      List<PositionDelete<?>> deletes,
      int specId,
      StructLike partition,
      OutputFileFactory fileFactory)
      throws IOException {

    DVFileWriter writer = new BaseDVFileWriter(fileFactory, p -> null);
    try (DVFileWriter closeableWriter = writer) {
      for (PositionDelete<?> delete : deletes) {
        closeableWriter.delete(
            delete.path().toString(), delete.pos(), targetTable.specs().get(specId), partition);
      }
    }

    return Iterables.getOnlyElement(writer.result().deleteFiles());
  }

  private TestTables.TestTable createEncryptedTable() {
    EncryptionManager encryptionManager = EncryptionTestHelpers.createEncryptionManager();
    String tableName = "encrypted-" + branch;
    java.io.File encryptedTableDir = temp.resolve(tableName).toFile();
    TestTables.TestTableOperations ops =
        new TestTables.TestTableOperations(
            tableName,
            encryptedTableDir,
            EncryptingFileIO.combine(new TestTables.LocalFileIO(), encryptionManager)) {
          @Override
          public EncryptionManager encryption() {
            return encryptionManager;
          }
        };

    return TestTables.create(
        encryptedTableDir, tableName, SCHEMA, SPEC, SortOrder.unsorted(), formatVersion, ops);
  }
}
