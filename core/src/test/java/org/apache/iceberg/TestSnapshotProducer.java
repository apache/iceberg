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

import static org.apache.iceberg.SnapshotSummary.PUBLISHED_WAP_ID_PROP;
import static org.apache.iceberg.avro.AvroTestHelpers.readAvroCodec;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assumptions.assumeThat;

import java.io.File;
import java.io.IOException;
import java.nio.file.Paths;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;
import javax.annotation.Nonnull;
import org.apache.iceberg.ScanPlanningAndReportingTestBase.TestMetricsReporter;
import org.apache.iceberg.exceptions.CommitFailedException;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.metrics.CommitReport;
import org.apache.iceberg.relocated.com.google.common.collect.Sets;
import org.apache.iceberg.relocated.com.google.common.collect.Streams;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

public class TestSnapshotProducer extends TestBase {

  @Test
  public void testManifestFileGroupSize() {
    assumeThat(formatVersion)
        .as("Manifest writer count does not depend on the format version")
        .isEqualTo(3);

    assertManifestWriterCount(
        4 /* worker pool size */,
        100 /* file count */,
        1 /* manifest writer count */,
        "Must use 1 writer if file count is small");

    assertManifestWriterCount(
        4 /* worker pool size */,
        ManifestWriteManager.MIN_FILE_GROUP_SIZE /* file count */,
        1 /* manifest writer count */,
        "Must use 1 writer if file count matches min group size");

    assertManifestWriterCount(
        4 /* worker pool size */,
        ManifestWriteManager.MIN_FILE_GROUP_SIZE + 1 /* file count */,
        1 /* manifest writer count */,
        "Must use 1 writer if file count is slightly above min group size");

    assertManifestWriterCount(
        4 /* worker pool size */,
        (int) (1.25 * ManifestWriteManager.MIN_FILE_GROUP_SIZE) /* file count */,
        1 /* manifest writer count */,
        "Must use 1 writer when file count is < 1.5 * min group size");

    assertManifestWriterCount(
        4 /* worker pool size */,
        (int) (1.5 * ManifestWriteManager.MIN_FILE_GROUP_SIZE) /* file count */,
        2 /* manifest writer count */,
        "Must use 2 writers when file count is >= 1.5 * min group size");

    assertManifestWriterCount(
        3 /* worker pool size */,
        100 * ManifestWriteManager.MIN_FILE_GROUP_SIZE /* file count */,
        3 /* manifest writer count */,
        "Must limit parallelism to worker pool size when file count is large");

    assertManifestWriterCount(
        32 /* worker pool size */,
        5 * ManifestWriteManager.MIN_FILE_GROUP_SIZE /* file count */,
        5 /* manifest writer count */,
        "Must limit parallelism to avoid tiny manifests");
  }

  private void assertManifestWriterCount(
      int workerPoolSize, int fileCount, int expectedManifestWriterCount, String errMsg) {
    int writerCount = ManifestWriteManager.manifestWriterCount(workerPoolSize, fileCount);
    assertThat(writerCount).as(errMsg).isEqualTo(expectedManifestWriterCount);
  }

  @Test
  public void testCommitValidationPreventsCommit() throws IOException {
    table.newAppend().commit();
    String validationMessage = "Validation force failed";

    // Create a CommitValidator that will reject commits
    SnapshotAncestryValidator validator =
        new SnapshotAncestryValidator() {
          @Override
          public boolean validate(Iterable<Snapshot> baseSnapshots) {
            return false;
          }

          @Nonnull
          @Override
          public String errorMessage() {
            return validationMessage;
          }
        };

    // Test that the validator rejects commit
    AppendFiles append1 = table.newAppend().validateWith(validator).appendFile(FILE_A);
    assertThatThrownBy(append1::commit)
        .isInstanceOf(ValidationException.class)
        .hasMessage("Snapshot ancestry validation failed: " + validationMessage);

    // Verify the file was not committed
    assertThat(table.currentSnapshot().allManifests(table.io())).hasSize(0);
  }

  @Test
  public void testCommitValidationWithCustomSummaryProperties() throws IOException {
    String wapId = "wap-12345-staging-audit";

    // Create a validator that checks custom summary properties
    SnapshotAncestryValidator customPropertyValidator =
        baseSnapshots -> {
          List<String> publishedWapIds =
              Streams.stream(baseSnapshots)
                  .filter(snapshot -> snapshot.summary().containsKey(PUBLISHED_WAP_ID_PROP))
                  .map(snapshot -> snapshot.summary().get(PUBLISHED_WAP_ID_PROP))
                  .collect(Collectors.toList());

          return !publishedWapIds.contains(wapId);
        };

    // Add a file with and set a published WAP id
    table
        .newFastAppend()
        .validateWith(customPropertyValidator)
        .appendFile(FILE_A)
        .set(PUBLISHED_WAP_ID_PROP, wapId)
        .commit();

    // Verify the current state of the table
    assertThat(table.currentSnapshot().summary().get(PUBLISHED_WAP_ID_PROP)).isEqualTo(wapId);

    // Attempt to add the same published WAP id
    AppendFiles append2 =
        table
            .newFastAppend()
            .validateWith(customPropertyValidator)
            .appendFile(FILE_A)
            .set(PUBLISHED_WAP_ID_PROP, wapId);

    assertThatThrownBy(append2::commit)
        .isInstanceOf(ValidationException.class)
        .hasMessageContaining("Snapshot ancestry validation failed");

    // Verify the table wasn't updated
    assertThat(table.snapshots()).hasSize(1);
  }

  @Test
  public void manifestNotCleanedUpWhenSnapshotNotLoadableAfterCommit() {
    // Uses a custom TableOps that returns stale metadata (without the new snapshot) from current()
    // and the first refresh() after commit, simulating eventual consistency. Verifies that commit
    // succeeds and that the committed data is visible once the table is refreshed again
    String tableName = "stale-table-on-first-refresh";
    TestTables.TestTableOperations ops = opsWithStaleRefreshAfterCommit(tableName, tableDir);
    TestTables.TestTable tableWithStaleRefresh =
        TestTables.create(
            tableDir, tableName, SCHEMA, SPEC, SortOrder.unsorted(), formatVersion, ops);

    // current() and the first refresh() after the commit will return stale metadata (without this
    // snapshot), so SnapshotProducer will skip cleanup to avoid accidentally deleting files that
    // are part of the committed snapshot but commit still succeeds
    tableWithStaleRefresh.newAppend().appendFile(FILE_A).commit();

    // Refresh again to get the real metadata; the snapshot must be visible now
    tableWithStaleRefresh.ops().refresh();
    Snapshot snapshot = tableWithStaleRefresh.currentSnapshot();
    assertThat(snapshot)
        .as("Committed snapshot must be visible after refresh (eventual consistency resolved)")
        .isNotNull();

    File metadata = Paths.get(tableDir.getPath(), "metadata").toFile();
    assertThat(snapshot.allManifests(tableWithStaleRefresh.io()))
        .isNotEmpty()
        .allSatisfy(
            manifest -> assertThat(metadata.listFiles()).contains(new File(manifest.path())));
  }

  /**
   * Creates a TableOperations that returns stale metadata (without the newly committed snapshot)
   * from current() and the first refresh() after a commit. This simulates eventual consistency
   * where the committed snapshot is not yet visible. Used to verify that when the snapshot cannot
   * be loaded after commit, cleanup is skipped to avoid accidentally deleting files that are part
   * of the committed snapshot.
   */
  private static TestTables.TestTableOperations opsWithStaleRefreshAfterCommit(
      String name, File location) {
    return new TestTables.TestTableOperations(name, location) {
      private TableMetadata metadataToReturnOnNextRefresh;

      @Override
      public void commit(TableMetadata base, TableMetadata updatedMetadata) {
        super.commit(base, updatedMetadata);
        if (base != null) {
          // return stale metadata from current() and the first refresh() call
          this.current = base;
          this.metadataToReturnOnNextRefresh = base;
        }
      }

      @Override
      public TableMetadata refresh() {
        if (metadataToReturnOnNextRefresh != null) {
          this.current = metadataToReturnOnNextRefresh;
          this.metadataToReturnOnNextRefresh = null;
          return current;
        }

        return super.refresh();
      }
    };
  }

  @Test
  public void cleanupUsesRefreshWhenCurrentMissesCommittedSnapshot() {
    // Uses a custom TableOps whose current() returns stale metadata (without the new snapshot)
    // after commit, while refresh() returns the committed metadata. Verifies that SnapshotProducer
    // falls back to refresh(), finds the committed snapshot, and runs cleanup
    String tableName = "stale-current-fresh-refresh";
    AtomicInteger refreshesAfterCommit = new AtomicInteger();
    TestTables.TestTableOperations ops =
        opsWithStaleCurrentAfterCommit(tableName, tableDir, refreshesAfterCommit);
    TestTables.TestTable tableWithStaleCurrent =
        TestTables.create(
            tableDir, tableName, SCHEMA, SPEC, SortOrder.unsorted(), formatVersion, ops);

    // force one retry so that two manifest lists are written; the unused one is only deleted if
    // the committed snapshot is found after commit
    ops.failCommits(1);
    tableWithStaleCurrent.newFastAppend().appendFile(FILE_A).commit();

    assertThat(refreshesAfterCommit)
        .as("current() does not contain the committed snapshot, so refresh() must be used")
        .hasValue(1);
    assertThat(listManifestLists(tableDir))
        .as("Unused manifest list must be cleaned up")
        .hasSize(1);

    tableWithStaleCurrent.ops().refresh();
    assertThat(tableWithStaleCurrent.currentSnapshot().manifestListLocation())
        .isEqualTo(listManifestLists(tableDir).get(0).getPath());
  }

  /**
   * Creates a TableOperations whose current() returns stale metadata (without the newly committed
   * snapshot) after a commit, while refresh() returns the committed metadata. Used to verify that
   * SnapshotProducer falls back to refresh() when current() does not contain the committed
   * snapshot.
   */
  private static TestTables.TestTableOperations opsWithStaleCurrentAfterCommit(
      String name, File location, AtomicInteger refreshesAfterCommit) {
    return new TestTables.TestTableOperations(name, location) {
      private boolean committed = false;

      @Override
      public void commit(TableMetadata base, TableMetadata updatedMetadata) {
        super.commit(base, updatedMetadata);
        if (base != null) {
          // return stale metadata from current() until the next refresh()
          this.current = base;
          this.committed = true;
        }
      }

      @Override
      public TableMetadata refresh() {
        if (committed) {
          refreshesAfterCommit.incrementAndGet();
        }

        return super.refresh();
      }
    };
  }

  @Test
  public void testDefaultAvroManifestCompression() throws IOException {
    assumeThat(formatVersion)
        .as("V4 uses Parquet manifests by default; Avro codec checks do not apply")
        .isLessThan(TableMetadata.MIN_FORMAT_VERSION_PARQUET_MANIFESTS);

    table.newFastAppend().appendFile(FILE_A).commit();

    ManifestFile manifest = table.currentSnapshot().dataManifests(table.io()).get(0);
    assertThat(readAvroCodec(new File(manifest.path()))).isEqualTo("deflate");
  }

  @Test
  public void testAvroManifestCompressionFromTableProperty() throws IOException {
    assumeThat(formatVersion)
        .as("V4 uses Parquet manifests by default; Avro codec checks do not apply")
        .isLessThan(TableMetadata.MIN_FORMAT_VERSION_PARQUET_MANIFESTS);

    table.updateProperties().set(TableProperties.MANIFEST_COMPRESSION, "snappy").commit();

    table.newFastAppend().appendFile(FILE_A).commit();

    ManifestFile manifest = table.currentSnapshot().dataManifests(table.io()).get(0);
    assertThat(readAvroCodec(new File(manifest.path()))).isEqualTo("snappy");
  }

  @Test
  public void testWriteManifestsWithNullExecutorThrows() {
    assertThatThrownBy(() -> table.newAppend().writeManifestsWith(null, 4))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Executor service cannot be null");
  }

  @Test
  public void testWriteManifestsWithInvalidParallelismThrows() {
    ExecutorService executor = Executors.newFixedThreadPool(4);
    try {
      assertThatThrownBy(() -> table.newAppend().writeManifestsWith(executor, 0))
          .isInstanceOf(IllegalArgumentException.class)
          .hasMessageContaining("Parallelism must be greater than 0");
      assertThatThrownBy(() -> table.newAppend().writeManifestsWith(executor, -1))
          .isInstanceOf(IllegalArgumentException.class)
          .hasMessageContaining("Parallelism must be greater than 0");
    } finally {
      executor.shutdownNow();
    }
  }

  @Test
  public void snapshotTimestampsAreMonotonicallyIncreasing() {
    table.newFastAppend().appendFile(FILE_A).commit();
    Snapshot first = table.currentSnapshot();

    table.newFastAppend().appendFile(FILE_B).commit();
    Snapshot second = table.currentSnapshot();
    assertThat(second.timestampMillis()).isGreaterThan(first.timestampMillis());

    table.newFastAppend().appendFile(FILE_C).commit();
    Snapshot third = table.currentSnapshot();
    assertThat(third.timestampMillis()).isGreaterThan(second.timestampMillis());
  }

  @Test
  public void lamportClockFastForwardsDriftedClock() {
    table.newFastAppend().appendFile(FILE_A).commit();
    long firstTs = table.currentSnapshot().timestampMillis();

    long driftedTime = firstTs - TimeUnit.MINUTES.toMillis(2);
    Clock driftedClock = Clock.fixed(Instant.ofEpochMilli(driftedTime), ZoneOffset.UTC);
    AppendFiles append = table.newFastAppend().appendFile(FILE_B);
    ((SnapshotProducer<?>) append).setClock(driftedClock);
    append.commit();

    assertThat(table.currentSnapshot().timestampMillis()).isGreaterThan(firstTs);
  }

  @Test
  public void transactionCommitsProduceMonotonicTimestamps() {
    table.newFastAppend().appendFile(FILE_A).commit();
    Snapshot base = table.currentSnapshot();

    Transaction txn = table.newTransaction();
    txn.newFastAppend().appendFile(FILE_B).commit();
    Snapshot first = txn.table().currentSnapshot();
    txn.newFastAppend().appendFile(FILE_C).commit();
    Snapshot second = txn.table().currentSnapshot();
    txn.commitTransaction();

    assertThat(first.parentId()).isEqualTo(base.snapshotId());
    assertThat(first.timestampMillis()).isGreaterThan(base.timestampMillis());
    assertThat(second.parentId()).isEqualTo(first.snapshotId());
    assertThat(second.timestampMillis()).isGreaterThan(first.timestampMillis());
    assertThat(table.currentSnapshot().snapshotId()).isEqualTo(second.snapshotId());
  }

  @Test
  public void transactionRetryFastForwardsTimestampsPastConflictingSnapshot() {
    table.updateProperties().set(TableProperties.COMMIT_NUM_RETRIES, "1").commit();

    table.newFastAppend().appendFile(FILE_A).commit();
    long baseTs = table.currentSnapshot().timestampMillis();
    Transaction txn = table.newTransaction();

    long firstCommitTs = baseTs + 1;
    Clock firstClock = Clock.fixed(Instant.ofEpochMilli(firstCommitTs), ZoneOffset.UTC);
    AppendFiles firstAppend = txn.newFastAppend().appendFile(FILE_B);
    ((SnapshotProducer<?>) firstAppend).setClock(firstClock);
    firstAppend.commit();

    long secondCommitTs = firstCommitTs + 1;
    Clock secondClock = Clock.fixed(Instant.ofEpochMilli(secondCommitTs), ZoneOffset.UTC);
    AppendFiles secondAppend = txn.newFastAppend().appendFile(FILE_C);
    ((SnapshotProducer<?>) secondAppend).setClock(secondClock);
    secondAppend.commit();

    long conflictTs = baseTs + 1_000_000L;
    AppendFiles conflictAppend = table.newFastAppend().appendFile(FILE_D);
    ((SnapshotProducer<?>) conflictAppend)
        .setClock(Clock.fixed(Instant.ofEpochMilli(conflictTs), ZoneOffset.UTC));
    conflictAppend.commit();
    Snapshot conflict = table.currentSnapshot();
    assertThat(conflict.timestampMillis()).isEqualTo(conflictTs);
    assertThat(txn.table().currentSnapshot().timestampMillis()).isLessThan(conflictTs);

    txn.commitTransaction();

    Snapshot retriedSecond = table.currentSnapshot();
    Snapshot retriedFirst = table.snapshot(retriedSecond.parentId());
    assertThat(retriedFirst.parentId()).isEqualTo(conflict.snapshotId());
    assertThat(retriedFirst.timestampMillis()).isGreaterThan(conflict.timestampMillis());
    assertThat(retriedSecond.timestampMillis()).isGreaterThan(retriedFirst.timestampMillis());
  }

  @Test
  public void monotonicityIsScopedToTargetBranch() {
    table.newFastAppend().appendFile(FILE_A).commit();
    long mainParentTs = table.currentSnapshot().timestampMillis();

    // Create a branch pointing at the current main head.
    String branchName = "test-branch";
    table.manageSnapshots().createBranch(branchName).commit();

    // Commit to the branch with a clock far in the future so the branch head's
    // timestamp-ms is much higher than main's head timestamp-ms.
    long branchFutureTs = mainParentTs + 1_000_000L;
    Clock branchClock = Clock.fixed(Instant.ofEpochMilli(branchFutureTs), ZoneOffset.UTC);
    AppendFiles branchAppend = table.newFastAppend().appendFile(FILE_B).toBranch(branchName);
    ((SnapshotProducer<?>) branchAppend).setClock(branchClock);
    branchAppend.commit();
    long branchTs = table.snapshot(branchName).timestampMillis();
    assertThat(branchTs)
        .as("branch commit should adopt the simulated far-future wall-clock value")
        .isEqualTo(branchFutureTs);

    // Commit to main with a clock just slightly after mainParentTs but far below branchTs.
    // The spec requires monotonicity "on the same branch", so main's new timestamp must be
    // constrained only by main's previous head, not by the unrelated future timestamp on
    // the other branch.
    long mainNewTs = mainParentTs + 5;
    Clock mainClock = Clock.fixed(Instant.ofEpochMilli(mainNewTs), ZoneOffset.UTC);
    AppendFiles mainAppend = table.newFastAppend().appendFile(FILE_C);
    ((SnapshotProducer<?>) mainAppend).setClock(mainClock);
    mainAppend.commit();

    long actualMainTs = table.currentSnapshot().timestampMillis();
    assertThat(actualMainTs)
        .as("Main's monotonicity must be relative to main's parent, not the branch head")
        .isEqualTo(mainNewTs)
        .isLessThan(branchTs);
  }

  @Test
  public void commitDoesNotReadCommittedManifestList() {
    String tableName = "no-manifest-list-reread";
    TestTables.LocalFileIO spyFileIO = Mockito.spy(new TestTables.LocalFileIO());
    TestTables.TestTable testTable =
        TestTables.create(
            tableDir,
            tableName,
            SCHEMA,
            SPEC,
            SortOrder.unsorted(),
            formatVersion,
            new TestTables.TestTableOperations(tableName, tableDir, spyFileIO));

    testTable.newAppend().appendFile(FILE_A).appendFile(FILE_B).commit();

    Snapshot committed = testTable.currentSnapshot();
    assertThat(committed).isNotNull();
    Mockito.verify(spyFileIO, Mockito.never()).newInputFile(committed.manifestListLocation());
  }

  @Test
  public void fastForwardCherryPickReadsCommittedManifestList() {
    String tableName = "fast-forward-cherry-pick";
    TestTables.LocalFileIO spyFileIO = Mockito.spy(new TestTables.LocalFileIO());
    TestTables.TestTable testTable =
        TestTables.create(
            tableDir,
            tableName,
            SCHEMA,
            SPEC,
            SortOrder.unsorted(),
            formatVersion,
            new TestTables.TestTableOperations(tableName, tableDir, spyFileIO));

    testTable.newAppend().appendFile(FILE_A).appendFile(FILE_B).commit();
    long parentId = testTable.currentSnapshot().snapshotId();
    // cherry-pick fast-forwards a delete without loading its manifests
    testTable.newDelete().deleteFile(FILE_A).stageOnly().commit();
    Snapshot staged =
        Streams.stream(testTable.snapshots())
            .filter(snapshot -> snapshot.snapshotId() != parentId)
            .findFirst()
            .orElseThrow();

    Mockito.clearInvocations(spyFileIO);
    testTable.manageSnapshots().cherrypick(staged.snapshotId()).commit();

    assertThat(testTable.currentSnapshot().snapshotId()).isEqualTo(staged.snapshotId());
    Mockito.verify(spyFileIO, Mockito.atLeastOnce()).newInputFile(staged.manifestListLocation());
    assertThat(staged.allManifests(testTable.io()))
        .allSatisfy(manifest -> assertThat(new File(manifest.path())).exists());
  }

  @Test
  public void cleanupUsesManifestsOfCommittedAttempt() {
    String tableName = "committed-attempt-cleanup";
    AtomicBoolean throwAfterCommit = new AtomicBoolean(false);
    TestTables.TestTableOperations ops =
        new TestTables.TestTableOperations(tableName, tableDir) {
          @Override
          public void commit(TableMetadata base, TableMetadata updatedMetadata) {
            super.commit(base, updatedMetadata);
            if (throwAfterCommit.getAndSet(false)) {
              throw new CommitFailedException("Injected failure after commit");
            }
          }
        };
    TestTables.TestTable retryTable =
        TestTables.create(
            tableDir, tableName, SCHEMA, SPEC, SortOrder.unsorted(), formatVersion, ops);
    retryTable
        .updateProperties()
        .set(TableProperties.MANIFEST_MIN_MERGE_COUNT, "1")
        .set(TableProperties.COMMIT_MIN_RETRY_WAIT_MS, "0")
        .commit();
    retryTable.newAppend().appendFile(FILE_A).commit();

    // the first attempt commits but reports failure, so the retry finds its snapshot committed
    throwAfterCommit.set(true);
    retryTable.newAppend().appendFile(FILE_B).commit();

    Snapshot committed = retryTable.currentSnapshot();
    assertThat(committed.allManifests(retryTable.io()))
        .allSatisfy(manifest -> assertThat(new File(manifest.path())).exists());

    Set<String> referencedManifests = Sets.newHashSet();
    for (Snapshot snapshot : retryTable.snapshots()) {
      for (ManifestFile manifest : snapshot.allManifests(retryTable.io())) {
        referencedManifests.add(new File(manifest.path()).getName());
      }
    }
    assertThat(listManifestFiles(tableDir))
        .extracting(File::getName)
        .containsExactlyInAnyOrderElementsOf(referencedManifests);
    assertThat(listManifestLists(tableDir))
        .extracting(File::getName)
        .containsExactlyInAnyOrder(
            Streams.stream(retryTable.snapshots())
                .map(snapshot -> new File(snapshot.manifestListLocation()).getName())
                .toArray(String[]::new));
  }

  @Test
  public void committedSnapshotFilesSurviveFailedCommitCleanup() {
    // Simulates a catalog that applies a commit but reports it as failed, followed by a retry
    // that fails validation because the snapshot is already on the table. The failure-path
    // cleanup must not delete the manifest list or manifests of the committed snapshot. Because
    // the snapshot is on the table, the reported failure is not propagated to the caller.
    String tableName = "apply-but-report-failure";
    AtomicLong appliedSnapshotId = new AtomicLong(-1L);
    TestTables.TestTableOperations ops =
        new TestTables.TestTableOperations(tableName, tableDir) {
          private boolean firstCommit = true;

          @Override
          public void commit(TableMetadata base, TableMetadata updatedMetadata) {
            super.commit(base, updatedMetadata);
            if (base != null && firstCommit) {
              firstCommit = false;
              appliedSnapshotId.set(current().currentSnapshot().snapshotId());
              throw new CommitFailedException("Injected apply-but-report-failure");
            }
          }
        };
    TestTables.TestTable commitTable =
        TestTables.create(
            tableDir, tableName, SCHEMA, SPEC, SortOrder.unsorted(), formatVersion, ops);

    SnapshotUpdate<?> append =
        commitTable
            .newAppend()
            .appendFile(FILE_A)
            .validateWith(
                baseSnapshots ->
                    Streams.stream(baseSnapshots)
                        .mapToLong(Snapshot::snapshotId)
                        .noneMatch(id -> id == appliedSnapshotId.get()));

    // The snapshot was committed despite the reported failure, so commit returns normally
    // instead of throwing the stale validation failure.
    append.commit();

    Snapshot committed = commitTable.currentSnapshot();
    assertThat(committed).isNotNull();
    assertThat(committed.snapshotId()).isEqualTo(appliedSnapshotId.get());

    assertThat(commitTable.io().newInputFile(committed.manifestListLocation()).exists())
        .as("Manifest list of the committed snapshot must not be deleted")
        .isTrue();
    assertThat(committed.allManifests(commitTable.io()))
        .isNotEmpty()
        .allSatisfy(
            manifest ->
                assertThat(commitTable.io().newInputFile(manifest.path()).exists())
                    .as("Manifest of the committed snapshot must not be deleted")
                    .isTrue());
  }

  @Test
  public void committedSnapshotAfterFailedCommitIsReported() {
    String tableName = "report-after-failed-commit";
    AtomicBoolean throwAfterCommit = new AtomicBoolean(false);
    TestTables.TestTableOperations ops =
        new TestTables.TestTableOperations(tableName, tableDir) {
          @Override
          public void commit(TableMetadata base, TableMetadata updatedMetadata) {
            super.commit(base, updatedMetadata);
            if (throwAfterCommit.getAndSet(false)) {
              throw new CommitFailedException("Injected failure after commit");
            }
          }
        };
    TestTables.create(tableDir, tableName, SCHEMA, SPEC, SortOrder.unsorted(), formatVersion, ops);
    TestMetricsReporter reporter = new TestMetricsReporter();
    Table reportTable = new BaseTable(ops, tableName, reporter);
    reportTable.updateProperties().set(TableProperties.COMMIT_NUM_RETRIES, "0").commit();

    throwAfterCommit.set(true);
    reportTable.newAppend().appendFile(FILE_A).commit();

    CommitReport report = reporter.lastCommitReport();
    assertThat(report).isNotNull();
    assertThat(report.snapshotId()).isEqualTo(reportTable.currentSnapshot().snapshotId());
  }

  @Test
  public void failedRefreshAfterFailedCommitSkipsCleanup() {
    String tableName = "refresh-failure-after-failed-commit";
    AtomicBoolean throwAfterCommit = new AtomicBoolean(false);
    AtomicBoolean failRefresh = new AtomicBoolean(false);
    TestTables.TestTableOperations ops =
        new TestTables.TestTableOperations(tableName, tableDir) {
          @Override
          public TableMetadata refresh() {
            if (failRefresh.get()) {
              throw new RuntimeException("Injected refresh failure");
            }

            return super.refresh();
          }

          @Override
          public void commit(TableMetadata base, TableMetadata updatedMetadata) {
            super.commit(base, updatedMetadata);
            if (throwAfterCommit.getAndSet(false)) {
              failRefresh.set(true);
              throw new CommitFailedException("Injected failure after commit");
            }
          }
        };
    TestTables.TestTable refreshTable =
        TestTables.create(
            tableDir, tableName, SCHEMA, SPEC, SortOrder.unsorted(), formatVersion, ops);
    refreshTable.updateProperties().set(TableProperties.COMMIT_NUM_RETRIES, "0").commit();

    throwAfterCommit.set(true);
    assertThatThrownBy(() -> refreshTable.newAppend().appendFile(FILE_A).commit())
        .isInstanceOf(CommitFailedException.class)
        .hasMessage("Injected failure after commit")
        .satisfies(
            e ->
                assertThat(e.getSuppressed())
                    .extracting(Throwable::getMessage)
                    .containsExactly("Injected refresh failure"));

    Snapshot committed = ops.current().currentSnapshot();
    assertThat(new File(committed.manifestListLocation())).exists();
    assertThat(committed.allManifests(refreshTable.io()))
        .isNotEmpty()
        .allSatisfy(manifest -> assertThat(new File(manifest.path())).exists());
  }

  @Test
  public void failedCherryPickFastForwardRetryIsReported() {
    // A cherry-pick whose first attempt stages a new snapshot that is not applied, and whose retry
    // fast-forwards to the existing picked snapshot and also fails. The picked snapshot is on the
    // table after the refresh, but it was not staged as new by this commit() call, so the failure
    // must still be reported instead of being treated as an applied commit.
    String tableName = "cherry-pick-fast-forward-retry";
    AtomicLong resetTo = new AtomicLong(-1L);
    TestTables.TestTableOperations ops =
        new TestTables.TestTableOperations(tableName, tableDir) {
          private int failures = 0;

          @Override
          public void commit(TableMetadata base, TableMetadata updatedMetadata) {
            if (resetTo.get() == -1L) {
              super.commit(base, updatedMetadata);
              return;
            }

            failures += 1;
            if (failures == 1) {
              // not applied, but a concurrent writer moves main back to the picked snapshot's
              // parent so the retry fast-forwards
              TableMetadata current = current();
              super.commit(
                  current,
                  TableMetadata.buildFrom(current)
                      .setBranchSnapshot(resetTo.get(), SnapshotRef.MAIN_BRANCH)
                      .build());
            }

            throw new CommitFailedException("Injected failure %s", failures);
          }
        };
    TestTables.TestTable commitTable =
        TestTables.create(
            tableDir, tableName, SCHEMA, SPEC, SortOrder.unsorted(), formatVersion, ops);
    commitTable.updateProperties().set(TableProperties.COMMIT_NUM_RETRIES, "1").commit();

    commitTable.newAppend().appendFile(FILE_A).commit();
    long parentId = commitTable.currentSnapshot().snapshotId();

    commitTable.newAppend().appendFile(FILE_B).set("wap.id", "wap-1").stageOnly().commit();
    long pickedId =
        Streams.stream(commitTable.snapshots())
            .filter(snap -> "wap-1".equals(snap.summary().get("wap.id")))
            .findFirst()
            .orElseThrow()
            .snapshotId();
    assertThat(commitTable.snapshot(pickedId).parentId()).isEqualTo(parentId);

    commitTable.newAppend().appendFile(FILE_C).commit();
    long movedId = commitTable.currentSnapshot().snapshotId();

    CherryPickOperation cherryPick = new CherryPickOperation(tableName, ops).cherrypick(pickedId);
    resetTo.set(parentId);

    assertThatThrownBy(cherryPick::commit)
        .isInstanceOf(CommitFailedException.class)
        .hasMessageContaining("Injected failure 2");

    commitTable.refresh();
    assertThat(commitTable.currentSnapshot().snapshotId())
        .as("main must not point at the picked snapshot")
        .isEqualTo(parentId)
        .isNotEqualTo(movedId);
  }
}
