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

import static org.apache.iceberg.ManifestEntry.Status.ADDED;
import static org.apache.iceberg.ManifestEntry.Status.DELETED;
import static org.apache.iceberg.ManifestEntry.Status.EXISTING;
import static org.apache.iceberg.util.SnapshotUtil.latestSnapshot;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assumptions.assumeThat;

import java.io.File;
import java.util.Collections;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.apache.iceberg.exceptions.CommitFailedException;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableSet;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.Parameter;
import org.junit.jupiter.params.ParameterizedClass;
import org.mockito.internal.util.collections.Sets;

@ParameterizedClass(name = "formatVersion = {0}, branch = {1}")
public class TestRewriteFiles extends TestBase {

  @Parameter(1)
  private String branch;

  protected static List<Object> parameters() {
    return TestHelpers.V3_AND_BELOW.stream()
        .flatMap(
            v -> Stream.of(new Object[] {v, SnapshotRef.MAIN_BRANCH}, new Object[] {v, "branch"}))
        .collect(Collectors.toList());
  }

  @Test
  public void testEmptyTable() {
    assumeThat(formatVersion).isGreaterThanOrEqualTo(2);
    assertThat(listManifestFiles()).isEmpty();

    TableMetadata base = readMetadata();
    assertThat(base.ref(branch)).isNull();

    assertThatThrownBy(
            () ->
                commit(
                    table,
                    table.newRewrite().rewriteFiles(Sets.newSet(FILE_A), Sets.newSet(FILE_B)),
                    branch))
        .isInstanceOf(ValidationException.class)
        .hasMessageContaining("Missing required files to delete")
        .hasMessageContaining("/path/to/data-a.parquet");

    assertThatThrownBy(
            () ->
                commit(
                    table,
                    table
                        .newRewrite()
                        .rewriteFiles(
                            ImmutableSet.of(),
                            ImmutableSet.of(fileADeletes()),
                            ImmutableSet.of(),
                            ImmutableSet.of(fileBDeletes())),
                    branch))
        .isInstanceOf(ValidationException.class)
        .hasMessageContaining("Missing required files to delete")
        .hasMessageContaining(fileADeletes().location());
  }

  @Test
  public void testAddOnly() {
    assumeThat(formatVersion).isGreaterThanOrEqualTo(2);
    assertThat(listManifestFiles()).isEmpty();

    assertThatThrownBy(
            () ->
                apply(
                    table.newRewrite().rewriteFiles(Sets.newSet(FILE_A), Collections.emptySet()),
                    branch))
        .isInstanceOf(ValidationException.class)
        .hasMessageContaining("Missing required files to delete")
        .hasMessageContaining("/path/to/data-a.parquet");

    assertThatThrownBy(
            () ->
                apply(
                    table
                        .newRewrite()
                        .rewriteFiles(
                            ImmutableSet.of(FILE_A),
                            ImmutableSet.of(),
                            ImmutableSet.of(),
                            ImmutableSet.of(fileADeletes())),
                    branch))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage(
            "Delete files to add must be empty because there's no delete file to be rewritten");

    assertThatThrownBy(
            () ->
                apply(
                    table
                        .newRewrite()
                        .rewriteFiles(
                            ImmutableSet.of(FILE_A),
                            ImmutableSet.of(),
                            ImmutableSet.of(FILE_B),
                            ImmutableSet.of(fileBDeletes())),
                    branch))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage(
            "Delete files to add must be empty because there's no delete file to be rewritten");
  }

  @Test
  public void testDeleteOnly() {
    assumeThat(formatVersion).isGreaterThanOrEqualTo(2);
    assertThat(listManifestFiles()).isEmpty();

    assertThatThrownBy(
            () ->
                apply(
                    table.newRewrite().rewriteFiles(Collections.emptySet(), Sets.newSet(FILE_A)),
                    branch))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Files to delete cannot be empty");

    assertThatThrownBy(
            () ->
                apply(
                    table
                        .newRewrite()
                        .rewriteFiles(
                            ImmutableSet.of(),
                            ImmutableSet.of(),
                            ImmutableSet.of(),
                            ImmutableSet.of(fileADeletes())),
                    branch))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Files to delete cannot be empty");

    assertThatThrownBy(
            () ->
                apply(
                    table
                        .newRewrite()
                        .rewriteFiles(
                            ImmutableSet.of(),
                            ImmutableSet.of(),
                            ImmutableSet.of(FILE_A),
                            ImmutableSet.of(fileADeletes())),
                    branch))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Files to delete cannot be empty");
  }

  @Test
  public void testDeleteWithDuplicateEntriesInManifest() {
    assertThat(listManifestFiles()).isEmpty();

    commit(
        table, table.newAppend().appendFile(FILE_A).appendFile(FILE_A).appendFile(FILE_B), branch);

    TableMetadata base = readMetadata();
    long baseSnapshotId = latestSnapshot(base, branch).snapshotId();
    assertThat(latestSnapshot(base, branch).allManifests(table.io())).hasSize(1);
    ManifestFile initialManifest = latestSnapshot(base, branch).allManifests(table.io()).get(0);

    Snapshot pending =
        apply(table.newRewrite().rewriteFiles(Sets.newSet(FILE_A), Sets.newSet(FILE_C)), branch);

    assertThat(pending.allManifests(table.io())).hasSize(2);
    assertThat(pending.allManifests(table.io())).doesNotContain(initialManifest);

    long pendingId = pending.snapshotId();

    validateManifestEntries(
        pending.allManifests(table.io()).get(0), ids(pendingId), files(FILE_C), statuses(ADDED));

    validateManifestEntries(
        pending.allManifests(table.io()).get(1),
        ids(pendingId, baseSnapshotId),
        files(FILE_A, FILE_B),
        statuses(DELETED, EXISTING));

    // We should only get the 3 manifests that this test is expected to add.
    assertThat(listManifestFiles()).hasSize(3);
  }

  @Test
  public void testAddAndDelete() {
    assertThat(listManifestFiles()).isEmpty();

    commit(table, table.newAppend().appendFile(FILE_A).appendFile(FILE_B), branch);

    TableMetadata base = readMetadata();
    long baseSnapshotId = latestSnapshot(base, branch).snapshotId();
    assertThat(latestSnapshot(table, branch).allManifests(table.io())).hasSize(1);
    ManifestFile initialManifest = latestSnapshot(table, branch).allManifests(table.io()).get(0);

    Snapshot pending =
        apply(table.newRewrite().rewriteFiles(Sets.newSet(FILE_A), Sets.newSet(FILE_C)), branch);

    assertThat(pending.allManifests(table.io())).hasSize(2);
    assertThat(pending.allManifests(table.io())).doesNotContain(initialManifest);

    long pendingId = pending.snapshotId();

    validateManifestEntries(
        pending.allManifests(table.io()).get(0), ids(pendingId), files(FILE_C), statuses(ADDED));

    validateManifestEntries(
        pending.allManifests(table.io()).get(1),
        ids(pendingId, baseSnapshotId),
        files(FILE_A, FILE_B),
        statuses(DELETED, EXISTING));

    // We should only get the 3 manifests that this test is expected to add.
    assertThat(listManifestFiles()).hasSize(3);
  }

  @Test
  public void testRewriteDataAndDeleteFiles() {
    assumeThat(formatVersion)
        .as("Rewriting delete files is only supported in iceberg format v2 or later")
        .isGreaterThan(1);
    assertThat(listManifestFiles()).isEmpty();

    commit(
        table,
        table
            .newRowDelta()
            .addRows(FILE_A)
            .addRows(FILE_B)
            .addRows(FILE_C)
            .addDeletes(fileADeletes())
            .addDeletes(fileBDeletes()),
        branch);

    TableMetadata base = readMetadata();
    Snapshot baseSnap = latestSnapshot(base, branch);
    long baseSnapshotId = baseSnap.snapshotId();
    assertThat(baseSnap.allManifests(table.io())).hasSize(2);
    List<ManifestFile> initialManifests = baseSnap.allManifests(table.io());

    validateManifestEntries(
        initialManifests.get(0),
        ids(baseSnapshotId, baseSnapshotId, baseSnapshotId),
        files(FILE_A, FILE_B, FILE_C),
        statuses(ADDED, ADDED, ADDED));
    validateDeleteManifest(
        initialManifests.get(1),
        dataSeqs(1L, 1L),
        fileSeqs(1L, 1L),
        ids(baseSnapshotId, baseSnapshotId),
        files(fileADeletes(), fileBDeletes()),
        statuses(ADDED, ADDED));

    // Rewrite the files.
    Snapshot pending =
        apply(
            table
                .newRewrite()
                .validateFromSnapshot(latestSnapshot(table, branch).snapshotId())
                .rewriteFiles(
                    ImmutableSet.of(FILE_A),
                    ImmutableSet.of(fileADeletes()),
                    ImmutableSet.of(FILE_D),
                    ImmutableSet.of()),
            branch);

    assertThat(pending.allManifests(table.io())).hasSize(3);
    assertThat(pending.allManifests(table.io())).doesNotContainAnyElementsOf(initialManifests);

    long pendingId = pending.snapshotId();
    validateManifestEntries(
        pending.allManifests(table.io()).get(0), ids(pendingId), files(FILE_D), statuses(ADDED));

    validateManifestEntries(
        pending.allManifests(table.io()).get(1),
        ids(pendingId, baseSnapshotId, baseSnapshotId),
        files(FILE_A, FILE_B, FILE_C),
        statuses(DELETED, EXISTING, EXISTING));

    validateDeleteManifest(
        pending.allManifests(table.io()).get(2),
        dataSeqs(1L, 1L),
        fileSeqs(1L, 1L),
        ids(pendingId, baseSnapshotId),
        files(fileADeletes(), fileBDeletes()),
        statuses(DELETED, EXISTING));

    // We should only get the 5 manifests that this test is expected to add.
    assertThat(listManifestFiles()).hasSize(5);
  }

  @Test
  public void testRewriteDataAndAssignOldSequenceNumber() {
    assumeThat(formatVersion)
        .as("Sequence number is only supported in iceberg format v2 or later")
        .isGreaterThan(1);
    assertThat(listManifestFiles()).isEmpty();

    commit(
        table,
        table
            .newRowDelta()
            .addRows(FILE_A)
            .addRows(FILE_B)
            .addRows(FILE_C)
            .addDeletes(fileADeletes())
            .addDeletes(fileBDeletes()),
        branch);

    TableMetadata base = readMetadata();
    Snapshot baseSnap = latestSnapshot(base, branch);
    long baseSnapshotId = baseSnap.snapshotId();
    assertThat(baseSnap.allManifests(table.io())).hasSize(2);
    List<ManifestFile> initialManifests = baseSnap.allManifests(table.io());

    validateManifestEntries(
        initialManifests.get(0),
        ids(baseSnapshotId, baseSnapshotId, baseSnapshotId),
        files(FILE_A, FILE_B, FILE_C),
        statuses(ADDED, ADDED, ADDED));
    validateDeleteManifest(
        initialManifests.get(1),
        dataSeqs(1L, 1L),
        fileSeqs(1L, 1L),
        ids(baseSnapshotId, baseSnapshotId),
        files(fileADeletes(), fileBDeletes()),
        statuses(ADDED, ADDED));

    // Rewrite the files.
    long oldSequenceNumber = latestSnapshot(table, branch).sequenceNumber();
    Snapshot pending =
        apply(
            table
                .newRewrite()
                .validateFromSnapshot(latestSnapshot(table, branch).snapshotId())
                .rewriteFiles(ImmutableSet.of(FILE_A), ImmutableSet.of(FILE_D), oldSequenceNumber),
            branch);

    assertThat(pending.allManifests(table.io())).hasSize(3);
    assertThat(pending.dataManifests(table.io())).doesNotContainAnyElementsOf(initialManifests);

    long pendingId = pending.snapshotId();
    ManifestFile newManifest = pending.allManifests(table.io()).get(0);
    validateManifestEntries(newManifest, ids(pendingId), files(FILE_D), statuses(ADDED));
    assertThat(ManifestFiles.read(newManifest, FILE_IO, table.specs()).entries())
        .allSatisfy(entry -> assertThat(entry.dataSequenceNumber()).isEqualTo(oldSequenceNumber));
    assertThat(newManifest.sequenceNumber()).isEqualTo(oldSequenceNumber + 1);

    validateManifestEntries(
        pending.allManifests(table.io()).get(1),
        ids(pendingId, baseSnapshotId, baseSnapshotId),
        files(FILE_A, FILE_B, FILE_C),
        statuses(DELETED, EXISTING, EXISTING));

    validateDeleteManifest(
        pending.allManifests(table.io()).get(2),
        dataSeqs(1L, 1L),
        fileSeqs(1L, 1L),
        ids(formatVersion >= 3 ? pendingId : baseSnapshotId, baseSnapshotId),
        files(fileADeletes(), fileBDeletes()),
        statuses(formatVersion >= 3 ? DELETED : ADDED, formatVersion >= 3 ? EXISTING : ADDED));

    // We should only get the 4 (5 for v3) manifests that this test is expected to add.
    assertThat(listManifestFiles()).hasSize(formatVersion >= 3 ? 5 : 4);
  }

  @Test
  public void testFailure() {
    commit(table, table.newAppend().appendFile(FILE_A), branch);

    table.ops().failCommits(5);

    RewriteFiles rewrite =
        table.newRewrite().rewriteFiles(Sets.newSet(FILE_A), Sets.newSet(FILE_B));
    Snapshot pending = apply(rewrite, branch);

    assertThat(pending.allManifests(table.io())).hasSize(2);
    ManifestFile manifest1 = pending.allManifests(table.io()).get(0);
    ManifestFile manifest2 = pending.allManifests(table.io()).get(1);

    validateManifestEntries(manifest1, ids(pending.snapshotId()), files(FILE_B), statuses(ADDED));
    validateManifestEntries(manifest2, ids(pending.snapshotId()), files(FILE_A), statuses(DELETED));

    assertThatThrownBy(() -> commit(table, rewrite, branch))
        .isInstanceOf(CommitFailedException.class)
        .hasMessage("Injected failure");

    assertThat(new File(manifest1.path())).doesNotExist();
    assertThat(new File(manifest2.path())).doesNotExist();

    // As commit failed all the manifests added with rewrite should be cleaned up
    assertThat(listManifestFiles()).hasSize(1);
  }

  @Test
  public void testFailureWhenRewriteBothDataAndDeleteFiles() {
    assumeThat(formatVersion)
        .as("Rewriting delete files is only supported in iceberg format v2 or later")
        .isGreaterThan(1);

    commit(
        table,
        table
            .newRowDelta()
            .addRows(FILE_A)
            .addRows(FILE_B)
            .addRows(FILE_C)
            .addDeletes(fileADeletes())
            .addDeletes(fileBDeletes()),
        branch);

    long baseSnapshotId = latestSnapshot(readMetadata(), branch).snapshotId();
    table.ops().failCommits(5);

    RewriteFiles rewrite =
        table
            .newRewrite()
            .validateFromSnapshot(latestSnapshot(table, branch).snapshotId())
            .rewriteFiles(
                ImmutableSet.of(FILE_A),
                ImmutableSet.of(fileADeletes(), fileBDeletes()),
                ImmutableSet.of(FILE_D),
                ImmutableSet.of());
    Snapshot pending = apply(rewrite, branch);

    assertThat(pending.allManifests(table.io())).hasSize(3);
    ManifestFile manifest1 = pending.allManifests(table.io()).get(0);
    ManifestFile manifest2 = pending.allManifests(table.io()).get(1);
    ManifestFile manifest3 = pending.allManifests(table.io()).get(2);

    validateManifestEntries(
        pending.allManifests(table.io()).get(0),
        ids(pending.snapshotId()),
        files(FILE_D),
        statuses(ADDED));

    validateManifestEntries(
        pending.allManifests(table.io()).get(1),
        ids(pending.snapshotId(), baseSnapshotId, baseSnapshotId),
        files(FILE_A, FILE_B, FILE_C),
        statuses(DELETED, EXISTING, EXISTING));

    validateDeleteManifest(
        pending.allManifests(table.io()).get(2),
        dataSeqs(1L, 1L),
        fileSeqs(1L, 1L),
        ids(pending.snapshotId(), pending.snapshotId()),
        files(fileADeletes(), fileBDeletes()),
        statuses(DELETED, DELETED));

    assertThatThrownBy(rewrite::commit)
        .isInstanceOf(CommitFailedException.class)
        .hasMessage("Injected failure");

    assertThat(new File(manifest1.path())).doesNotExist();
    assertThat(new File(manifest2.path())).doesNotExist();
    assertThat(new File(manifest3.path())).doesNotExist();

    // As commit failed all the manifests added with rewrite should be cleaned up
    assertThat(listManifestFiles()).hasSize(2);
  }

  @Test
  public void testRecovery() {
    commit(table, table.newAppend().appendFile(FILE_A), branch);

    table.ops().failCommits(3);

    RewriteFiles rewrite =
        table.newRewrite().rewriteFiles(Sets.newSet(FILE_A), Sets.newSet(FILE_B));
    Snapshot pending = apply(rewrite, branch);

    assertThat(pending.allManifests(table.io())).hasSize(2);
    ManifestFile manifest1 = pending.allManifests(table.io()).get(0);
    ManifestFile manifest2 = pending.allManifests(table.io()).get(1);

    validateManifestEntries(manifest1, ids(pending.snapshotId()), files(FILE_B), statuses(ADDED));
    validateManifestEntries(manifest2, ids(pending.snapshotId()), files(FILE_A), statuses(DELETED));

    commit(table, rewrite, branch);

    assertThat(new File(manifest1.path())).exists();
    assertThat(new File(manifest2.path())).exists();

    TableMetadata metadata = readMetadata();
    assertThat(latestSnapshot(metadata, branch).allManifests(table.io())).contains(manifest2);

    // 2 manifests added by rewrite and 1 original manifest should be found.
    assertThat(listManifestFiles()).hasSize(3);
  }

  @Test
  public void testRecoverWhenRewriteBothDataAndDeleteFiles() {
    assumeThat(formatVersion)
        .as("Rewriting delete files is only supported in iceberg format v2 or later")
        .isGreaterThan(1);

    commit(
        table,
        table
            .newRowDelta()
            .addRows(FILE_A)
            .addRows(FILE_B)
            .addRows(FILE_C)
            .addDeletes(fileADeletes())
            .addDeletes(fileBDeletes()),
        branch);

    long baseSnapshotId = latestSnapshot(readMetadata(), branch).snapshotId();
    table.ops().failCommits(3);

    RewriteFiles rewrite =
        table
            .newRewrite()
            .validateFromSnapshot(latestSnapshot(table, branch).snapshotId())
            .rewriteFiles(
                ImmutableSet.of(FILE_A),
                ImmutableSet.of(fileADeletes(), fileBDeletes()),
                ImmutableSet.of(FILE_D),
                ImmutableSet.of());
    Snapshot pending = apply(rewrite, branch);

    assertThat(pending.allManifests(table.io())).hasSize(3);
    ManifestFile manifest1 = pending.allManifests(table.io()).get(0);
    ManifestFile manifest2 = pending.allManifests(table.io()).get(1);
    ManifestFile manifest3 = pending.allManifests(table.io()).get(2);

    validateManifestEntries(manifest1, ids(pending.snapshotId()), files(FILE_D), statuses(ADDED));

    validateManifestEntries(
        manifest2,
        ids(pending.snapshotId(), baseSnapshotId, baseSnapshotId),
        files(FILE_A, FILE_B, FILE_C),
        statuses(DELETED, EXISTING, EXISTING));

    validateDeleteManifest(
        manifest3,
        dataSeqs(1L, 1L),
        fileSeqs(1L, 1L),
        ids(pending.snapshotId(), pending.snapshotId()),
        files(fileADeletes(), fileBDeletes()),
        statuses(DELETED, DELETED));

    commit(table, rewrite, branch);

    assertThat(new File(manifest1.path())).exists();
    assertThat(new File(manifest2.path())).exists();
    assertThat(new File(manifest3.path())).exists();

    TableMetadata metadata = readMetadata();
    List<ManifestFile> committedManifests = Lists.newArrayList(manifest1, manifest2, manifest3);
    assertThat(latestSnapshot(metadata, branch).allManifests(table.io()))
        .isEqualTo(committedManifests);

    // As commit success all the manifests added with rewrite should be available.
    assertThat(listManifestFiles()).hasSize(5);
  }

  @Test
  public void testReplaceEqualityDeletesWithPositionDeletes() {
    assumeThat(formatVersion)
        .as("Rewriting delete files is only supported in iceberg format v2 or later")
        .isGreaterThan(1);

    commit(table, table.newRowDelta().addRows(FILE_A2).addDeletes(FILE_A2_DELETES), branch);

    TableMetadata metadata = readMetadata();
    long baseSnapshotId = latestSnapshot(metadata, branch).snapshotId();

    // Apply and commit the rewrite transaction.
    RewriteFiles rewrite =
        table
            .newRewrite()
            .rewriteFiles(
                ImmutableSet.of(), ImmutableSet.of(FILE_A2_DELETES),
                ImmutableSet.of(), ImmutableSet.of(fileBDeletes()));
    Snapshot pending = apply(rewrite, branch);

    assertThat(pending.allManifests(table.io())).hasSize(3);
    ManifestFile manifest1 = pending.allManifests(table.io()).get(0);
    ManifestFile manifest2 = pending.allManifests(table.io()).get(1);
    ManifestFile manifest3 = pending.allManifests(table.io()).get(2);

    validateManifestEntries(manifest1, ids(baseSnapshotId), files(FILE_A2), statuses(ADDED));

    validateDeleteManifest(
        manifest2,
        dataSeqs(2L),
        fileSeqs(2L),
        ids(pending.snapshotId()),
        files(fileBDeletes()),
        statuses(ADDED));

    validateDeleteManifest(
        manifest3,
        dataSeqs(1L),
        fileSeqs(1L),
        ids(pending.snapshotId()),
        files(FILE_A2_DELETES),
        statuses(DELETED));

    commit(table, rewrite, branch);

    assertThat(new File(manifest1.path())).exists();
    assertThat(new File(manifest2.path())).exists();
    assertThat(new File(manifest3.path())).exists();

    metadata = readMetadata();
    List<ManifestFile> committedManifests = Lists.newArrayList(manifest1, manifest2, manifest3);
    assertThat(latestSnapshot(metadata, branch).allManifests(table.io()))
        .isEqualTo(committedManifests);

    // As commit success all the manifests added with rewrite should be available.
    assertThat(listManifestFiles()).hasSize(4);
  }

  @Test
  public void testRemoveAllDeletes() {
    assumeThat(formatVersion)
        .as("Rewriting delete files is only supported in iceberg format v2 or later")
        .isGreaterThan(1);

    commit(table, table.newRowDelta().addRows(FILE_A).addDeletes(fileADeletes()), branch);

    // Apply and commit the rewrite transaction.
    RewriteFiles rewrite =
        table
            .newRewrite()
            .validateFromSnapshot(latestSnapshot(table, branch).snapshotId())
            .rewriteFiles(
                ImmutableSet.of(FILE_A), ImmutableSet.of(fileADeletes()),
                ImmutableSet.of(), ImmutableSet.of());
    Snapshot pending = apply(rewrite, branch);

    assertThat(pending.allManifests(table.io())).hasSize(2);
    ManifestFile manifest1 = pending.allManifests(table.io()).get(0);
    ManifestFile manifest2 = pending.allManifests(table.io()).get(1);

    validateManifestEntries(manifest1, ids(pending.snapshotId()), files(FILE_A), statuses(DELETED));

    validateDeleteManifest(
        manifest2,
        dataSeqs(1L),
        fileSeqs(1L),
        ids(pending.snapshotId()),
        files(fileADeletes()),
        statuses(DELETED));

    commit(table, rewrite, branch);

    assertThat(new File(manifest1.path())).exists();
    assertThat(new File(manifest2.path())).exists();

    TableMetadata metadata = readMetadata();
    List<ManifestFile> committedManifests = Lists.newArrayList(manifest1, manifest2);
    assertThat(latestSnapshot(metadata, branch).allManifests(table.io()))
        .containsAll(committedManifests);

    // As commit success all the manifests added with rewrite should be available.
    assertThat(listManifestFiles()).hasSize(4);
  }

  @Test
  public void testDeleteNonExistentFile() {
    assertThat(listManifestFiles()).isEmpty();

    commit(table, table.newAppend().appendFile(FILE_A).appendFile(FILE_B), branch);

    TableMetadata base = readMetadata();
    assertThat(latestSnapshot(base, branch).allManifests(table.io())).hasSize(1);

    assertThatThrownBy(
            () ->
                commit(
                    table,
                    table.newRewrite().rewriteFiles(Sets.newSet(FILE_C), Sets.newSet(FILE_D)),
                    branch))
        .isInstanceOf(ValidationException.class)
        .hasMessageContaining("Missing required files to delete")
        .hasMessageContaining("/path/to/data-c.parquet");

    assertThat(listManifestFiles()).hasSize(1);
  }

  @Test
  public void testAlreadyDeletedFile() {
    assertThat(listManifestFiles()).isEmpty();

    commit(table, table.newAppend().appendFile(FILE_A), branch);

    TableMetadata base = readMetadata();
    assertThat(latestSnapshot(base, branch).allManifests(table.io())).hasSize(1);

    RewriteFiles rewrite = table.newRewrite();
    Snapshot pending =
        apply(rewrite.rewriteFiles(Sets.newSet(FILE_A), Sets.newSet(FILE_B)), branch);

    assertThat(pending.allManifests(table.io())).hasSize(2);

    long pendingId = pending.snapshotId();

    validateManifestEntries(
        pending.allManifests(table.io()).get(0), ids(pendingId), files(FILE_B), statuses(ADDED));

    validateManifestEntries(
        pending.allManifests(table.io()).get(1),
        ids(pendingId, latestSnapshot(table, branch).snapshotId()),
        files(FILE_A),
        statuses(DELETED));

    commit(table, rewrite, branch);

    assertThatThrownBy(
            () ->
                commit(
                    table,
                    table.newRewrite().rewriteFiles(Sets.newSet(FILE_A), Sets.newSet(FILE_D)),
                    branch))
        .isInstanceOf(ValidationException.class)
        .hasMessageContaining("Missing required files to delete")
        .hasMessageContaining("/path/to/data-a.parquet");

    assertThat(listManifestFiles()).hasSize(3);
  }

  @Test
  public void testNewDeleteFile() {
    assumeThat(formatVersion)
        .as("Rewriting delete files is only supported in iceberg format v2 or later")
        .isGreaterThan(1);

    commit(table, table.newAppend().appendFile(FILE_A), branch);

    long snapshotBeforeDeletes = latestSnapshot(table, branch).snapshotId();

    commit(table, table.newRowDelta().addDeletes(fileADeletes()), branch);

    long snapshotAfterDeletes = latestSnapshot(table, branch).snapshotId();

    assertThatThrownBy(
            () ->
                apply(
                    table
                        .newRewrite()
                        .validateFromSnapshot(snapshotBeforeDeletes)
                        .rewriteFiles(Sets.newSet(FILE_A), Sets.newSet(FILE_A2)),
                    branch))
        .isInstanceOf(ValidationException.class)
        .hasMessageStartingWith("Cannot commit, found new delete for replaced data file");

    // the rewrite should be valid when validating from the snapshot after the deletes
    apply(
        table
            .newRewrite()
            .validateFromSnapshot(snapshotAfterDeletes)
            .rewriteFiles(Sets.newSet(FILE_A), Sets.newSet(FILE_A2)),
        branch);
  }

  @Test
  public void removingDataFileAlsoRemovesDV() {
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

    commit(
        table,
        table.newRewrite().validateFromSnapshot(snapshot.snapshotId()).deleteFile(FILE_A),
        branch);

    Snapshot deleteSnap = latestSnapshot(table, branch);
    assertThat(deleteSnap.sequenceNumber()).isEqualTo(2);
    assertThat(table.ops().current().lastSequenceNumber()).isEqualTo(2);

    assertThat(deleteSnap.deleteManifests(table.io())).hasSize(1);
    validateDeleteManifest(
        deleteSnap.deleteManifests(table.io()).get(0),
        dataSeqs(1L, 1L),
        fileSeqs(1L, 1L),
        ids(deleteSnap.snapshotId(), snapshot.snapshotId()),
        files(fileADeletes(), fileBDeletes()),
        statuses(ManifestEntry.Status.DELETED, ManifestEntry.Status.EXISTING));
  }

  @Test
  public void testRewriteOfFileWithSuccessiveDVReplacementsRejectedAsConflict() {
    assumeThat(formatVersion).isGreaterThanOrEqualTo(3);

    commit(table, table.newAppend().appendFile(FILE_A), branch);
    Snapshot s0 = latestSnapshot(table, branch);

    DeleteFile dv1 = newDV(FILE_A);
    commit(table, table.newRowDelta().addDeletes(dv1), branch);
    Snapshot s1 = latestSnapshot(table, branch);

    DeleteFile dv2 = newDV(FILE_A);
    commit(
        table,
        table
            .newRowDelta()
            .removeDeletes(dv1)
            .addDeletes(dv2)
            .validateFromSnapshot(s1.snapshotId()),
        branch);

    assertThatThrownBy(
            () ->
                commit(
                    table,
                    table
                        .newRewrite()
                        .validateFromSnapshot(s0.snapshotId())
                        .rewriteFiles(
                            ImmutableSet.of(FILE_A),
                            ImmutableSet.of(),
                            ImmutableSet.of(FILE_B),
                            ImmutableSet.of()),
                    branch))
        .isInstanceOf(ValidationException.class)
        .hasMessageStartingWith("Cannot commit, found new delete for replaced data file");
  }

  @Test
  public void testRewriteFilesDetectsConcurrentlyAddedDV() {
    assumeThat(formatVersion).isGreaterThanOrEqualTo(3);

    commit(table, table.newAppend().appendFile(FILE_A).appendFile(FILE_B), branch);

    DeleteFile oldDeleteB = newDeletes(FILE_B);
    commit(table, table.newRowDelta().addDeletes(oldDeleteB), branch);
    Snapshot s1 = latestSnapshot(table, branch);

    DeleteFile compactionDV = newDV(FILE_A);
    RewriteFiles compaction =
        table
            .newRewrite()
            .validateFromSnapshot(s1.snapshotId())
            .deleteFile(oldDeleteB)
            .addFile(compactionDV);

    DeleteFile mergeDV = newDV(FILE_A);
    commit(table, table.newRowDelta().addDeletes(mergeDV), branch);

    assertThatThrownBy(() -> commit(table, compaction, branch))
        .isInstanceOf(ValidationException.class)
        .hasMessageContaining("Found conflicting DV for %s", FILE_A.location());
  }

  @Test
  public void rejectExistingDVWithStartingSnapshot() {
    assumeThat(formatVersion).isGreaterThanOrEqualTo(3);

    DeleteFile dv = newDV(FILE_A);
    DeleteFile deletes = newDeletes(FILE_B);
    commit(
        table,
        table.newRowDelta().addRows(FILE_A).addRows(FILE_B).addDeletes(dv).addDeletes(deletes),
        branch);
    Snapshot snapshot = latestSnapshot(table, branch);
    RewriteFiles rewrite =
        table
            .newRewrite()
            .validateFromSnapshot(snapshot.snapshotId())
            .deleteFile(deletes)
            .addFile(newDV(FILE_A));

    assertThatThrownBy(() -> commit(table, rewrite, branch))
        .isInstanceOf(ValidationException.class)
        .hasMessageContaining("Found conflicting DV for %s", FILE_A.location());
    assertThat(latestSnapshot(table, branch).snapshotId()).isEqualTo(snapshot.snapshotId());
  }

  @Test
  public void rejectExistingDVWithoutStartingSnapshot() {
    assumeThat(formatVersion).isGreaterThanOrEqualTo(3);

    DeleteFile dv = newDV(FILE_A);
    DeleteFile deletes = newDeletes(FILE_B);
    commit(
        table,
        table.newRowDelta().addRows(FILE_A).addRows(FILE_B).addDeletes(dv).addDeletes(deletes),
        branch);
    Snapshot snapshot = latestSnapshot(table, branch);
    RewriteFiles rewrite = table.newRewrite().deleteFile(deletes).addFile(newDV(FILE_A));

    assertThatThrownBy(() -> commit(table, rewrite, branch))
        .isInstanceOf(ValidationException.class)
        .hasMessageContaining("Found conflicting DV for %s", FILE_A.location());
    assertThat(latestSnapshot(table, branch).snapshotId()).isEqualTo(snapshot.snapshotId());
  }

  @Test
  public void rejectExistingDVInSharedFile() throws Exception {
    assumeThat(formatVersion).isGreaterThanOrEqualTo(3);

    DeleteFile dvA = newDV(FILE_A);
    DeleteFile dvB =
        FileMetadata.deleteFileBuilder(table.specs().get(FILE_B.specId()))
            .ofPositionDeletes()
            .withPath(dvA.location())
            .withFileSizeInBytes(dvA.fileSizeInBytes())
            .withPartition(FILE_B.partition())
            .withRecordCount(dvA.recordCount())
            .withReferencedDataFile(FILE_B.location())
            .withContentOffset(dvA.contentOffset() + dvA.contentSizeInBytes())
            .withContentSizeInBytes(dvA.contentSizeInBytes())
            .build();
    commit(
        table,
        table.newRowDelta().addRows(FILE_A).addRows(FILE_B).addDeletes(dvA).addDeletes(dvB),
        branch);
    Snapshot snapshot = latestSnapshot(table, branch);
    DeleteFile replacement = newDV(FILE_A);

    assertThatThrownBy(
            () -> commit(table, table.newRewrite().deleteFile(dvB).addFile(replacement), branch))
        .isInstanceOf(ValidationException.class)
        .hasMessageContaining("Found conflicting DV for %s", FILE_A.location());
    assertThat(latestSnapshot(table, branch).snapshotId()).isEqualTo(snapshot.snapshotId());

    commit(table, table.newRewrite().deleteFile(dvA).addFile(replacement), branch);

    try (CloseableIterable<FileScanTask> tasks =
        table.newScan().useSnapshot(latestSnapshot(table, branch).snapshotId()).planFiles()) {
      assertThat(tasks).hasSize(2);
      for (FileScanTask task : tasks) {
        DeleteFile expected = task.file().location().equals(FILE_A.location()) ? replacement : dvB;
        assertThat(task.deletes()).hasSize(1);
        assertThat(task.deletes().get(0).location()).isEqualTo(expected.location());
        assertThat(task.deletes().get(0).contentOffset()).isEqualTo(expected.contentOffset());
        assertThat(task.deletes().get(0).contentSizeInBytes())
            .isEqualTo(expected.contentSizeInBytes());
      }
    }
  }

  @Test
  public void replaceDVWithoutStartingSnapshot() throws Exception {
    assumeThat(formatVersion).isGreaterThanOrEqualTo(3);

    commit(table, table.newAppend().appendFile(FILE_A), branch);
    DeleteFile dv = newDV(FILE_A);
    commit(table, table.newRowDelta().addDeletes(dv), branch);

    DeleteFile replacement = newDV(FILE_A);
    commit(table, table.newRewrite().deleteFile(dv).addFile(replacement), branch);

    try (CloseableIterable<FileScanTask> tasks =
        table.newScan().useSnapshot(latestSnapshot(table, branch).snapshotId()).planFiles()) {
      assertThat(tasks).hasSize(1);
      assertThat(tasks.iterator().next().deletes())
          .extracting(DeleteFile::location)
          .containsExactly(replacement.location());
    }
  }

  @Test
  public void rejectDVAddedAfterApply() {
    assumeThat(formatVersion).isGreaterThanOrEqualTo(3);

    DeleteFile deletes = newDeletes(FILE_B);
    commit(table, table.newRowDelta().addRows(FILE_A).addRows(FILE_B).addDeletes(deletes), branch);
    RewriteFiles rewrite = table.newRewrite().deleteFile(deletes).addFile(newDV(FILE_A));
    apply(rewrite, branch);

    commit(table, table.newRowDelta().addDeletes(newDV(FILE_A)), branch);
    Snapshot snapshot = latestSnapshot(table, branch);

    assertThatThrownBy(() -> commit(table, rewrite, branch))
        .isInstanceOf(ValidationException.class)
        .hasMessageContaining("Found conflicting DV for %s", FILE_A.location());
    assertThat(latestSnapshot(table, branch).snapshotId()).isEqualTo(snapshot.snapshotId());
  }

  @Test
  public void replaceDVWithoutStartingSnapshotAfterExpiration() throws Exception {
    assumeThat(formatVersion).isGreaterThanOrEqualTo(3);

    commit(table, table.newAppend().appendFile(FILE_A), branch);
    Snapshot firstSnapshot = latestSnapshot(table, branch);
    DeleteFile dv = newDV(FILE_A);
    commit(table, table.newRowDelta().addDeletes(dv), branch);

    table
        .expireSnapshots()
        .expireSnapshotId(firstSnapshot.snapshotId())
        .cleanExpiredFiles(false)
        .commit();
    assertThat(table.snapshot(firstSnapshot.snapshotId())).isNull();

    DeleteFile replacement = newDV(FILE_A);
    commit(table, table.newRewrite().deleteFile(dv).addFile(replacement), branch);

    try (CloseableIterable<FileScanTask> tasks =
        table.newScan().useSnapshot(latestSnapshot(table, branch).snapshotId()).planFiles()) {
      assertThat(tasks).hasSize(1);
      assertThat(tasks.iterator().next().deletes())
          .extracting(DeleteFile::location)
          .containsExactly(replacement.location());
    }
  }

  @Test
  public void replaceDVFromStartingSnapshotAfterExpiration() throws Exception {
    assumeThat(formatVersion).isGreaterThanOrEqualTo(3);

    commit(table, table.newAppend().appendFile(FILE_A), branch);
    Snapshot firstSnapshot = latestSnapshot(table, branch);
    DeleteFile dv = newDV(FILE_A);
    commit(table, table.newRowDelta().addDeletes(dv), branch);
    Snapshot snapshot = latestSnapshot(table, branch);

    table
        .expireSnapshots()
        .expireSnapshotId(firstSnapshot.snapshotId())
        .cleanExpiredFiles(false)
        .commit();
    assertThat(table.snapshot(firstSnapshot.snapshotId())).isNull();

    DeleteFile replacement = newDV(FILE_A);
    commit(
        table,
        table
            .newRewrite()
            .validateFromSnapshot(snapshot.snapshotId())
            .deleteFile(dv)
            .addFile(replacement),
        branch);

    try (CloseableIterable<FileScanTask> tasks =
        table.newScan().useSnapshot(latestSnapshot(table, branch).snapshotId()).planFiles()) {
      assertThat(tasks).hasSize(1);
      assertThat(tasks.iterator().next().deletes())
          .extracting(DeleteFile::location)
          .containsExactly(replacement.location());
    }
  }

  @Test
  public void testRewriteOfUnrelatedFileSucceedsWithSuccessiveDVReplacements() {
    assumeThat(formatVersion).isGreaterThanOrEqualTo(3);

    commit(table, table.newAppend().appendFile(FILE_A).appendFile(FILE_B), branch);
    Snapshot s0 = latestSnapshot(table, branch);

    DeleteFile dv1 = newDV(FILE_A);
    commit(table, table.newRowDelta().addDeletes(dv1), branch);
    Snapshot s1 = latestSnapshot(table, branch);

    DeleteFile dv2 = newDV(FILE_A);
    commit(
        table,
        table
            .newRowDelta()
            .removeDeletes(dv1)
            .addDeletes(dv2)
            .validateFromSnapshot(s1.snapshotId()),
        branch);
    Snapshot dvSnapshot = latestSnapshot(table, branch);

    commit(
        table,
        table
            .newRewrite()
            .validateFromSnapshot(s0.snapshotId())
            .rewriteFiles(
                ImmutableSet.of(FILE_B),
                ImmutableSet.of(),
                ImmutableSet.of(FILE_C),
                ImmutableSet.of()),
        branch);

    Snapshot finalSnapshot = latestSnapshot(table, branch);
    assertThat(finalSnapshot.operation()).isEqualTo(DataOperations.REPLACE);

    List<ManifestFile> manifests = finalSnapshot.allManifests(table.io());
    assertThat(manifests).hasSize(3);

    long rewriteSnapshotId = finalSnapshot.snapshotId();
    validateManifestEntries(
        manifests.get(0), ids(rewriteSnapshotId), files(FILE_C), statuses(ADDED));
    validateManifestEntries(
        manifests.get(1),
        ids(s0.snapshotId(), rewriteSnapshotId),
        files(FILE_A, FILE_B),
        statuses(EXISTING, DELETED));

    validateDeleteManifest(
        manifests.get(2),
        dataSeqs(dvSnapshot.sequenceNumber()),
        fileSeqs(dvSnapshot.sequenceNumber()),
        ids(dvSnapshot.snapshotId()),
        files(dv2),
        statuses(ADDED));
  }

  @Test
  public void testRewriteOfUnrelatedFileSucceedsWhenDVRemovedByReplaceSnapshot() {
    assumeThat(formatVersion).isGreaterThanOrEqualTo(3);

    commit(table, table.newAppend().appendFile(FILE_A).appendFile(FILE_B), branch);
    Snapshot s0 = latestSnapshot(table, branch);

    DeleteFile dv1 = newDV(FILE_A);
    commit(table, table.newRowDelta().addDeletes(dv1), branch);

    // VALIDATE_ADDED_DELETE_FILES_OPERATIONS excludes "replace", so the window never opens the
    // manifest that records the removal of DV1 and DV1 keeps a live entry in it
    DeleteFile dv1prime = newDV(FILE_A);
    commit(
        table,
        table
            .newRewrite()
            .rewriteFiles(
                ImmutableSet.of(),
                ImmutableSet.of(dv1),
                ImmutableSet.of(),
                ImmutableSet.of(dv1prime)),
        branch);
    Snapshot s2 = latestSnapshot(table, branch);
    assertThat(s2.operation()).isEqualTo(DataOperations.REPLACE);

    DeleteFile dv2 = newDV(FILE_A);
    commit(
        table,
        table
            .newRowDelta()
            .removeDeletes(dv1prime)
            .addDeletes(dv2)
            .validateFromSnapshot(s2.snapshotId()),
        branch);
    Snapshot dvSnapshot = latestSnapshot(table, branch);

    commit(
        table,
        table
            .newRewrite()
            .validateFromSnapshot(s0.snapshotId())
            .rewriteFiles(
                ImmutableSet.of(FILE_B),
                ImmutableSet.of(),
                ImmutableSet.of(FILE_C),
                ImmutableSet.of()),
        branch);

    Snapshot finalSnapshot = latestSnapshot(table, branch);
    assertThat(finalSnapshot.operation()).isEqualTo(DataOperations.REPLACE);

    List<ManifestFile> manifests = finalSnapshot.allManifests(table.io());
    assertThat(manifests).hasSize(3);

    long rewriteSnapshotId = finalSnapshot.snapshotId();
    validateManifestEntries(
        manifests.get(0), ids(rewriteSnapshotId), files(FILE_C), statuses(ADDED));
    validateManifestEntries(
        manifests.get(1),
        ids(s0.snapshotId(), rewriteSnapshotId),
        files(FILE_A, FILE_B),
        statuses(EXISTING, DELETED));

    validateDeleteManifest(
        manifests.get(2),
        dataSeqs(dvSnapshot.sequenceNumber()),
        fileSeqs(dvSnapshot.sequenceNumber()),
        ids(dvSnapshot.snapshotId()),
        files(dv2),
        statuses(ADDED));
  }

  @Test
  public void testRewriteWithOldSequenceNumberRejectsSuccessiveDVReplacements() {
    assumeThat(formatVersion).isGreaterThanOrEqualTo(3);

    commit(table, table.newAppend().appendFile(FILE_A), branch);
    Snapshot s0 = latestSnapshot(table, branch);
    long oldSequenceNumber = s0.sequenceNumber();

    DeleteFile dv1 = newDV(FILE_A);
    commit(table, table.newRowDelta().addDeletes(dv1), branch);
    Snapshot s1 = latestSnapshot(table, branch);

    DeleteFile dv2 = newDV(FILE_A);
    commit(
        table,
        table
            .newRowDelta()
            .removeDeletes(dv1)
            .addDeletes(dv2)
            .validateFromSnapshot(s1.snapshotId()),
        branch);

    assertThatThrownBy(
            () ->
                commit(
                    table,
                    table
                        .newRewrite()
                        .validateFromSnapshot(s0.snapshotId())
                        .rewriteFiles(
                            ImmutableSet.of(FILE_A), ImmutableSet.of(FILE_D), oldSequenceNumber),
                    branch))
        .isInstanceOf(ValidationException.class)
        .hasMessageStartingWith("Cannot commit, found new position delete for replaced data file");
  }

  @Test
  public void testRewriteOfUnrelatedFileSucceedsWhenDVIsLiveInTwoManifests() {
    assumeThat(formatVersion).isGreaterThanOrEqualTo(3);

    commit(
        table, table.newAppend().appendFile(FILE_A).appendFile(FILE_B).appendFile(FILE_C), branch);
    Snapshot s0 = latestSnapshot(table, branch);

    // both DVs land in one delete manifest
    DeleteFile dvA = newDV(FILE_A);
    DeleteFile dvB = newDV(FILE_B);
    commit(table, table.newRowDelta().addDeletes(dvA).addDeletes(dvB), branch);
    Snapshot dvSnapshot = latestSnapshot(table, branch);

    // dropping FILE_B's DV as dangling rewrites that manifest, and the copy still carries the DV
    // for FILE_A, leaving it live in both
    commit(table, table.newDelete().deleteFile(FILE_B), branch);
    Snapshot danglingSnapshot = latestSnapshot(table, branch);

    commit(
        table,
        table
            .newRewrite()
            .validateFromSnapshot(s0.snapshotId())
            .rewriteFiles(
                ImmutableSet.of(FILE_C),
                ImmutableSet.of(),
                ImmutableSet.of(FILE_D),
                ImmutableSet.of()),
        branch);

    Snapshot finalSnapshot = latestSnapshot(table, branch);
    assertThat(finalSnapshot.operation()).isEqualTo(DataOperations.REPLACE);

    List<ManifestFile> manifests = finalSnapshot.allManifests(table.io());
    assertThat(manifests).hasSize(3);

    long rewriteSnapshotId = finalSnapshot.snapshotId();
    validateManifestEntries(
        manifests.get(0), ids(rewriteSnapshotId), files(FILE_D), statuses(ADDED));
    validateManifestEntries(
        manifests.get(1),
        ids(s0.snapshotId(), rewriteSnapshotId),
        files(FILE_A, FILE_C),
        statuses(EXISTING, DELETED));

    // the rewrite carries the delete manifest forward untouched, so the DV for FILE_A is still
    // live in the copy written when FILE_B's DV was dropped
    assertThat(manifests.get(2).snapshotId()).isEqualTo(danglingSnapshot.snapshotId());
    validateDeleteManifest(
        manifests.get(2),
        dataSeqs(dvSnapshot.sequenceNumber(), dvSnapshot.sequenceNumber()),
        fileSeqs(dvSnapshot.sequenceNumber(), dvSnapshot.sequenceNumber()),
        ids(dvSnapshot.snapshotId(), danglingSnapshot.snapshotId()),
        files(dvA, dvB),
        statuses(EXISTING, DELETED));
  }

  @Test
  public void testRewriteOfUnrelatedFileSucceedsWithSingleDV() {
    assumeThat(formatVersion).isGreaterThanOrEqualTo(3);

    commit(table, table.newAppend().appendFile(FILE_A).appendFile(FILE_B), branch);
    Snapshot s0 = latestSnapshot(table, branch);

    DeleteFile dv = newDV(FILE_A);
    commit(table, table.newRowDelta().addDeletes(dv), branch);
    Snapshot dvSnapshot = latestSnapshot(table, branch);

    commit(
        table,
        table
            .newRewrite()
            .validateFromSnapshot(s0.snapshotId())
            .rewriteFiles(
                ImmutableSet.of(FILE_B),
                ImmutableSet.of(),
                ImmutableSet.of(FILE_C),
                ImmutableSet.of()),
        branch);

    Snapshot finalSnapshot = latestSnapshot(table, branch);
    assertThat(finalSnapshot.operation()).isEqualTo(DataOperations.REPLACE);

    List<ManifestFile> manifests = finalSnapshot.allManifests(table.io());
    assertThat(manifests).hasSize(3);

    long rewriteSnapshotId = finalSnapshot.snapshotId();
    validateManifestEntries(
        manifests.get(0), ids(rewriteSnapshotId), files(FILE_C), statuses(ADDED));
    validateManifestEntries(
        manifests.get(1),
        ids(s0.snapshotId(), rewriteSnapshotId),
        files(FILE_A, FILE_B),
        statuses(EXISTING, DELETED));

    validateDeleteManifest(
        manifests.get(2),
        dataSeqs(dvSnapshot.sequenceNumber()),
        fileSeqs(dvSnapshot.sequenceNumber()),
        ids(dvSnapshot.snapshotId()),
        files(dv),
        statuses(ADDED));
  }

  @Test
  public void testConflictingDataSequenceNumbers() {
    assertThatThrownBy(
            () ->
                table
                    .newRewrite()
                    .dataSequenceNumber(6L)
                    .rewriteFiles(ImmutableSet.of(FILE_A), ImmutableSet.of(FILE_D), 7L))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("Cannot change data sequence number for data files");
  }
}
