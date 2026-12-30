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
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.Mockito.times;

import java.io.File;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import org.apache.iceberg.ManifestEntry.Status;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.io.BulkDeletionFailureException;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.PositionOutputStream;
import org.apache.iceberg.puffin.Blob;
import org.apache.iceberg.puffin.Puffin;
import org.apache.iceberg.puffin.PuffinWriter;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableList;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableSet;
import org.apache.iceberg.relocated.com.google.common.collect.Iterables;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.relocated.com.google.common.collect.Sets;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.Parameter;
import org.junit.jupiter.params.ParameterizedClass;
import org.mockito.Mockito;

@ParameterizedClass(name = "formatVersion = {0}, incrementalCleanup = {1}")
public class TestRemoveSnapshots extends TestBase {
  @Parameter(1)
  private boolean incrementalCleanup;

  protected static List<Object> parameters() {
    return Arrays.asList(
        new Object[] {1, true},
        new Object[] {2, true},
        new Object[] {3, true},
        new Object[] {1, false},
        new Object[] {2, false},
        new Object[] {3, false});
  }

  private long waitUntilAfter(long timestampMillis) {
    long current = System.currentTimeMillis();
    while (current <= timestampMillis) {
      current = System.currentTimeMillis();
    }
    return current;
  }

  @Test
  public void testExpireOlderThan() {
    table.newAppend().appendFile(FILE_A).commit();

    Snapshot firstSnapshot = table.currentSnapshot();

    waitUntilAfter(table.currentSnapshot().timestampMillis());

    table.newAppend().appendFile(FILE_B).commit();

    long snapshotId = table.currentSnapshot().snapshotId();

    long tAfterCommits = waitUntilAfter(table.currentSnapshot().timestampMillis());

    Set<String> deletedFiles = Sets.newHashSet();

    removeSnapshots(table).expireOlderThan(tAfterCommits).deleteWith(deletedFiles::add).commit();

    assertThat(table.currentSnapshot().snapshotId()).isEqualTo(snapshotId);
    assertThat(table.snapshot(firstSnapshot.snapshotId())).isNull();
    assertThat(deletedFiles).containsExactly(firstSnapshot.manifestListLocation());
  }

  @Test
  public void testExpireOlderThanWithDelete() {
    table.newAppend().appendFile(FILE_A).commit();

    Snapshot firstSnapshot = table.currentSnapshot();
    assertThat(firstSnapshot.allManifests(table.io())).hasSize(1);

    waitUntilAfter(table.currentSnapshot().timestampMillis());

    table.newDelete().deleteFile(FILE_A).commit();

    Snapshot secondSnapshot = table.currentSnapshot();
    assertThat(secondSnapshot.allManifests(table.io()))
        .as("Should create replace manifest with a rewritten manifest")
        .hasSize(1);

    table.newAppend().appendFile(FILE_B).commit();

    waitUntilAfter(table.currentSnapshot().timestampMillis());

    long snapshotId = table.currentSnapshot().snapshotId();

    long tAfterCommits = waitUntilAfter(table.currentSnapshot().timestampMillis());

    Set<String> deletedFiles = Sets.newHashSet();

    removeSnapshots(table).expireOlderThan(tAfterCommits).deleteWith(deletedFiles::add).commit();

    assertThat(table.currentSnapshot().snapshotId()).isEqualTo(snapshotId);
    assertThat(table.snapshot(firstSnapshot.snapshotId())).isNull();
    assertThat(table.snapshot(secondSnapshot.snapshotId())).isNull();

    assertThat(deletedFiles)
        .as("Should remove expired manifest lists and deleted data file")
        .isEqualTo(
            Sets.newHashSet(
                firstSnapshot.manifestListLocation(), // snapshot expired
                firstSnapshot
                    .allManifests(table.io())
                    .get(0)
                    .path(), // manifest was rewritten for delete
                secondSnapshot.manifestListLocation(), // snapshot expired
                secondSnapshot
                    .allManifests(table.io())
                    .get(0)
                    .path(), // manifest contained only deletes, was dropped
                FILE_A.location() // deleted
                ));
  }

  @Test
  public void testExpireOlderThanWithDeleteInMergedManifests() {
    // merge every commit
    table.updateProperties().set(TableProperties.MANIFEST_MIN_MERGE_COUNT, "0").commit();

    table.newAppend().appendFile(FILE_A).appendFile(FILE_B).commit();

    Snapshot firstSnapshot = table.currentSnapshot();
    assertThat(firstSnapshot.allManifests(table.io())).hasSize(1);

    waitUntilAfter(table.currentSnapshot().timestampMillis());

    table
        .newDelete()
        .deleteFile(FILE_A) // FILE_B is still in the dataset
        .commit();

    Snapshot secondSnapshot = table.currentSnapshot();
    assertThat(secondSnapshot.allManifests(table.io()))
        .as("Should replace manifest with a rewritten manifest")
        .hasSize(1);

    table
        .newFastAppend() // do not merge to keep the last snapshot's manifest valid
        .appendFile(FILE_C)
        .commit();

    waitUntilAfter(table.currentSnapshot().timestampMillis());

    long snapshotId = table.currentSnapshot().snapshotId();

    long tAfterCommits = waitUntilAfter(table.currentSnapshot().timestampMillis());

    Set<String> deletedFiles = Sets.newHashSet();

    removeSnapshots(table).expireOlderThan(tAfterCommits).deleteWith(deletedFiles::add).commit();

    assertThat(table.currentSnapshot().snapshotId()).isEqualTo(snapshotId);
    assertThat(table.snapshot(firstSnapshot.snapshotId())).isNull();
    assertThat(table.snapshot(secondSnapshot.snapshotId())).isNull();

    assertThat(deletedFiles)
        .as("Should remove expired manifest lists and deleted data file")
        .isEqualTo(
            Sets.newHashSet(
                firstSnapshot.manifestListLocation(), // snapshot expired
                firstSnapshot
                    .allManifests(table.io())
                    .get(0)
                    .path(), // manifest was rewritten for delete
                secondSnapshot.manifestListLocation(), // snapshot expired
                FILE_A.location() // deleted
                ));
  }

  @Test
  public void testExpireOlderThanWithRollbackWithReachableCleanup() {
    assumeThat(incrementalCleanup).isFalse();
    // merge every commit
    table.updateProperties().set(TableProperties.MANIFEST_MIN_MERGE_COUNT, "0").commit();

    table.newAppend().appendFile(FILE_A).appendFile(FILE_B).commit();

    Snapshot firstSnapshot = table.currentSnapshot();
    assertThat(firstSnapshot.allManifests(table.io())).hasSize(1);

    waitUntilAfter(table.currentSnapshot().timestampMillis());

    table.newDelete().deleteFile(FILE_B).commit();

    Snapshot secondSnapshot = table.currentSnapshot();
    Set<ManifestFile> secondSnapshotManifests =
        Sets.newHashSet(secondSnapshot.allManifests(table.io()));
    secondSnapshotManifests.removeAll(firstSnapshot.allManifests(table.io()));
    assertThat(secondSnapshotManifests).hasSize(1);

    table.manageSnapshots().rollbackTo(firstSnapshot.snapshotId()).commit();

    long tAfterCommits = waitUntilAfter(secondSnapshot.timestampMillis());

    long snapshotId = table.currentSnapshot().snapshotId();

    Set<String> deletedFiles = Sets.newHashSet();

    table.expireSnapshots().expireOlderThan(tAfterCommits).deleteWith(deletedFiles::add).commit();

    assertThat(table.currentSnapshot().snapshotId()).isEqualTo(snapshotId);
    assertThat(table.snapshot(firstSnapshot.snapshotId()))
        .as("Expire should keep the oldest snapshot, current")
        .isNotNull();
    assertThat(table.snapshot(secondSnapshot.snapshotId()))
        .as("Expire should remove the orphaned snapshot")
        .isNull();

    assertThat(deletedFiles)
        .as("Should remove expired manifest lists and reverted appended data file")
        .isEqualTo(
            Sets.newHashSet(
                secondSnapshot.manifestListLocation(), // snapshot expired
                Iterables.getOnlyElement(secondSnapshotManifests)
                    .path()) // manifest is no longer referenced
            );
  }

  @Test
  public void testCannotCleanupIncrementallyWithRollback() {
    assumeThat(incrementalCleanup).isTrue();

    table.newAppend().appendFile(FILE_A).appendFile(FILE_B).commit();

    Snapshot firstSnapshot = table.currentSnapshot();
    assertThat(firstSnapshot.allManifests(table.io())).hasSize(1);

    waitUntilAfter(table.currentSnapshot().timestampMillis());

    table.newDelete().deleteFile(FILE_B).commit();

    Snapshot secondSnapshot = table.currentSnapshot();

    table.manageSnapshots().rollbackTo(firstSnapshot.snapshotId()).commit();

    long tAfterCommits = waitUntilAfter(secondSnapshot.timestampMillis());

    assertThatThrownBy(() -> removeSnapshots(table).expireOlderThan(tAfterCommits).commit())
        .isInstanceOf(UnsupportedOperationException.class)
        .hasMessage(
            "Cannot incrementally clean files when snapshots outside of main ancestry were removed");
  }

  @Test
  public void testExpireOlderThanWithRollbackAndMergedManifests() {
    assumeThat(incrementalCleanup).isFalse();
    table.newAppend().appendFile(FILE_A).commit();

    Snapshot firstSnapshot = table.currentSnapshot();
    assertThat(firstSnapshot.allManifests(table.io())).hasSize(1);

    waitUntilAfter(table.currentSnapshot().timestampMillis());

    table.newAppend().appendFile(FILE_B).commit();

    Snapshot secondSnapshot = table.currentSnapshot();
    Set<ManifestFile> secondSnapshotManifests =
        Sets.newHashSet(secondSnapshot.allManifests(table.io()));
    secondSnapshotManifests.removeAll(firstSnapshot.allManifests(table.io()));
    assertThat(secondSnapshotManifests).hasSize(1);

    table.manageSnapshots().rollbackTo(firstSnapshot.snapshotId()).commit();

    long tAfterCommits = waitUntilAfter(secondSnapshot.timestampMillis());

    long snapshotId = table.currentSnapshot().snapshotId();

    Set<String> deletedFiles = Sets.newHashSet();

    removeSnapshots(table).expireOlderThan(tAfterCommits).deleteWith(deletedFiles::add).commit();

    assertThat(table.currentSnapshot().snapshotId()).isEqualTo(snapshotId);
    assertThat(table.snapshot(firstSnapshot.snapshotId()))
        .as("Expire should keep the oldest snapshot, current")
        .isNotNull();
    assertThat(table.snapshot(secondSnapshot.snapshotId()))
        .as("Expire should remove the orphaned snapshot")
        .isNull();

    assertThat(deletedFiles)
        .as("Should remove expired manifest lists and reverted appended data file")
        .isEqualTo(
            Sets.newHashSet(
                secondSnapshot.manifestListLocation(), // snapshot expired
                secondSnapshotManifests.stream()
                    .findFirst()
                    .get()
                    .path(), // manifest is no longer referenced
                FILE_B.location()) // added, but rolled back
            );
  }

  @Test
  public void testRetainLastWithExpireOlderThan() {
    table
        .newAppend()
        .appendFile(FILE_A) // data_bucket=0
        .commit();
    long firstSnapshotId = table.currentSnapshot().snapshotId();
    waitUntilAfter(table.currentSnapshot().timestampMillis());

    table
        .newAppend()
        .appendFile(FILE_B) // data_bucket=1
        .commit();

    waitUntilAfter(table.currentSnapshot().timestampMillis());

    table
        .newAppend()
        .appendFile(FILE_C) // data_bucket=2
        .commit();

    long t3 = waitUntilAfter(table.currentSnapshot().timestampMillis());

    // Retain last 2 snapshots
    removeSnapshots(table).expireOlderThan(t3).retainLast(2).commit();

    assertThat(table.snapshots()).hasSize(2);
    assertThat(table.snapshot(firstSnapshotId)).isNull();
  }

  @Test
  public void testRetainLastWithExpireById() {
    table
        .newAppend()
        .appendFile(FILE_A) // data_bucket=0
        .commit();
    long firstSnapshotId = table.currentSnapshot().snapshotId();
    waitUntilAfter(table.currentSnapshot().timestampMillis());

    table
        .newAppend()
        .appendFile(FILE_B) // data_bucket=1
        .commit();

    waitUntilAfter(table.currentSnapshot().timestampMillis());

    table
        .newAppend()
        .appendFile(FILE_C) // data_bucket=2
        .commit();

    waitUntilAfter(table.currentSnapshot().timestampMillis());

    // Retain last 3 snapshots, but explicitly remove the first snapshot
    table.expireSnapshots().expireSnapshotId(firstSnapshotId).retainLast(3).commit();

    assertThat(table.snapshots()).hasSize(2);
    assertThat(table.snapshot(firstSnapshotId)).isNull();
  }

  @Test
  public void testRetainNAvailableSnapshotsWithTransaction() {
    table
        .newAppend()
        .appendFile(FILE_A) // data_bucket=0
        .commit();
    long firstSnapshotId = table.currentSnapshot().snapshotId();
    waitUntilAfter(table.currentSnapshot().timestampMillis());

    table
        .newAppend()
        .appendFile(FILE_B) // data_bucket=1
        .commit();

    waitUntilAfter(table.currentSnapshot().timestampMillis());

    table
        .newAppend()
        .appendFile(FILE_C) // data_bucket=2
        .commit();

    long t3 = waitUntilAfter(table.currentSnapshot().timestampMillis());

    assertThat(listManifestFiles(new File(URI.create(table.location())))).hasSize(3);

    // Retain last 2 snapshots, which means 1 is deleted.
    Transaction tx = table.newTransaction();
    removeSnapshots(tx.table()).expireOlderThan(t3).retainLast(2).commit();
    tx.commitTransaction();

    assertThat(table.snapshots()).hasSize(2);
    assertThat(table.snapshot(firstSnapshotId)).isNull();
    assertThat(listManifestLists(new File(URI.create(table.location())))).hasSize(2);
  }

  @Test
  public void testRetainLastWithTooFewSnapshots() {
    table
        .newAppend()
        .appendFile(FILE_A) // data_bucket=0
        .appendFile(FILE_B) // data_bucket=1
        .commit();
    long firstSnapshotId = table.currentSnapshot().snapshotId();

    waitUntilAfter(table.currentSnapshot().timestampMillis());

    table
        .newAppend()
        .appendFile(FILE_C) // data_bucket=2
        .commit();

    long t2 = waitUntilAfter(table.currentSnapshot().timestampMillis());

    // Retain last 3 snapshots
    removeSnapshots(table).expireOlderThan(t2).retainLast(3).commit();

    assertThat(table.snapshots()).hasSize(2);
    assertThat(table.snapshot(firstSnapshotId).snapshotId()).isEqualTo(firstSnapshotId);
  }

  @Test
  public void testRetainNLargerThanCurrentSnapshots() {
    // Append 3 files
    table
        .newAppend()
        .appendFile(FILE_A) // data_bucket=0
        .commit();
    waitUntilAfter(table.currentSnapshot().timestampMillis());

    table
        .newAppend()
        .appendFile(FILE_B) // data_bucket=1
        .commit();

    waitUntilAfter(table.currentSnapshot().timestampMillis());

    table
        .newAppend()
        .appendFile(FILE_C) // data_bucket=2
        .commit();

    long t3 = waitUntilAfter(table.currentSnapshot().timestampMillis());

    // Retain last 4 snapshots
    Transaction tx = table.newTransaction();
    removeSnapshots(tx.table()).expireOlderThan(t3).retainLast(4).commit();
    tx.commitTransaction();

    assertThat(table.snapshots()).hasSize(3);
  }

  @Test
  public void testRetainLastKeepsExpiringSnapshot() {
    table
        .newAppend()
        .appendFile(FILE_A) // data_bucket=0
        .commit();
    waitUntilAfter(table.currentSnapshot().timestampMillis());

    table
        .newAppend()
        .appendFile(FILE_B) // data_bucket=1
        .commit();

    Snapshot secondSnapshot = table.currentSnapshot();
    waitUntilAfter(table.currentSnapshot().timestampMillis());

    table
        .newAppend()
        .appendFile(FILE_C) // data_bucket=2
        .commit();

    waitUntilAfter(table.currentSnapshot().timestampMillis());

    table
        .newAppend()
        .appendFile(FILE_D) // data_bucket=3
        .commit();

    waitUntilAfter(table.currentSnapshot().timestampMillis());

    // Retain last 2 snapshots and expire older than t3
    removeSnapshots(table).expireOlderThan(secondSnapshot.timestampMillis()).retainLast(2).commit();

    assertThat(table.snapshots()).hasSize(3);
    assertThat(table.snapshot(secondSnapshot.snapshotId())).isNotNull();
  }

  @Test
  public void testExpireOlderThanMultipleCalls() {
    table
        .newAppend()
        .appendFile(FILE_A) // data_bucket=0
        .commit();
    waitUntilAfter(table.currentSnapshot().timestampMillis());

    table
        .newAppend()
        .appendFile(FILE_B) // data_bucket=1
        .commit();

    Snapshot secondSnapshot = table.currentSnapshot();
    waitUntilAfter(table.currentSnapshot().timestampMillis());

    table
        .newAppend()
        .appendFile(FILE_C) // data_bucket=2
        .commit();

    Snapshot thirdSnapshot = table.currentSnapshot();
    waitUntilAfter(table.currentSnapshot().timestampMillis());

    // Retain last 2 snapshots and expire older than t3
    removeSnapshots(table)
        .expireOlderThan(secondSnapshot.timestampMillis())
        .expireOlderThan(thirdSnapshot.timestampMillis())
        .commit();

    assertThat(table.snapshots()).hasSize(1);
    assertThat(table.snapshot(secondSnapshot.snapshotId())).isNull();
  }

  @Test
  public void testRetainLastMultipleCalls() {
    table
        .newAppend()
        .appendFile(FILE_A) // data_bucket=0
        .commit();
    waitUntilAfter(table.currentSnapshot().timestampMillis());

    table
        .newAppend()
        .appendFile(FILE_B) // data_bucket=1
        .commit();

    Snapshot secondSnapshot = table.currentSnapshot();
    waitUntilAfter(table.currentSnapshot().timestampMillis());

    table
        .newAppend()
        .appendFile(FILE_C) // data_bucket=2
        .commit();

    long t3 = waitUntilAfter(table.currentSnapshot().timestampMillis());

    // Retain last 2 snapshots and expire older than t3
    removeSnapshots(table).expireOlderThan(t3).retainLast(2).retainLast(1).commit();

    assertThat(table.snapshots()).hasSize(1);
    assertThat(table.snapshot(secondSnapshot.snapshotId())).isNull();
  }

  @Test
  public void testRetainZeroSnapshots() {
    assertThatThrownBy(() -> removeSnapshots(table).retainLast(0).commit())
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Number of snapshots to retain must be at least 1, cannot be: 0");
  }

  @Test
  public void testScanExpiredManifestInValidSnapshotAppend() {
    table.newAppend().appendFile(FILE_A).appendFile(FILE_B).commit();

    table.newOverwrite().addFile(FILE_C).deleteFile(FILE_A).commit();

    table.newAppend().appendFile(FILE_D).commit();

    long t3 = waitUntilAfter(table.currentSnapshot().timestampMillis());

    Set<String> deletedFiles = Sets.newHashSet();

    removeSnapshots(table).expireOlderThan(t3).deleteWith(deletedFiles::add).commit();

    assertThat(deletedFiles).contains(FILE_A.location());
  }

  @Test
  public void testScanExpiredManifestInValidSnapshotFastAppend() {
    table
        .updateProperties()
        .set(TableProperties.MANIFEST_MERGE_ENABLED, "true")
        .set(TableProperties.MANIFEST_MIN_MERGE_COUNT, "1")
        .commit();

    table.newAppend().appendFile(FILE_A).appendFile(FILE_B).commit();

    table.newOverwrite().addFile(FILE_C).deleteFile(FILE_A).commit();

    table.newFastAppend().appendFile(FILE_D).commit();

    long t3 = waitUntilAfter(table.currentSnapshot().timestampMillis());

    Set<String> deletedFiles = Sets.newHashSet();

    removeSnapshots(table).expireOlderThan(t3).deleteWith(deletedFiles::add).commit();

    assertThat(deletedFiles).contains(FILE_A.location());
  }

  @Test
  public void dataFilesCleanup() throws IOException {
    table.newFastAppend().appendFile(FILE_A).commit();

    table.newFastAppend().appendFile(FILE_B).commit();

    table.newRewrite().rewriteFiles(ImmutableSet.of(FILE_B), ImmutableSet.of(FILE_D)).commit();
    long thirdSnapshotId = table.currentSnapshot().snapshotId();

    table.newRewrite().rewriteFiles(ImmutableSet.of(FILE_A), ImmutableSet.of(FILE_C)).commit();
    long fourthSnapshotId = table.currentSnapshot().snapshotId();

    long t4 = waitUntilAfter(table.currentSnapshot().timestampMillis());

    List<ManifestFile> manifests = table.currentSnapshot().dataManifests(table.io());

    ManifestFile newManifest =
        writeManifest(
            "manifest-file-1.avro",
            manifestEntry(Status.EXISTING, thirdSnapshotId, FILE_C),
            manifestEntry(Status.EXISTING, fourthSnapshotId, FILE_D));

    RewriteManifests rewriteManifests = table.rewriteManifests();
    manifests.forEach(rewriteManifests::deleteManifest);
    rewriteManifests.addManifest(newManifest);
    rewriteManifests.commit();

    Set<String> deletedFiles = Sets.newHashSet();

    removeSnapshots(table).expireOlderThan(t4).deleteWith(deletedFiles::add).commit();

    assertThat(deletedFiles).contains(FILE_A.location().toString());
    assertThat(deletedFiles).contains(FILE_B.location().toString());
  }

  @Test
  public void dataFilesCleanupWithParallelTasks() throws IOException {
    table.newFastAppend().appendFile(FILE_A).commit();

    table.newFastAppend().appendFile(FILE_B).commit();

    table.newRewrite().rewriteFiles(ImmutableSet.of(FILE_B), ImmutableSet.of(FILE_D)).commit();
    long thirdSnapshotId = table.currentSnapshot().snapshotId();

    table.newRewrite().rewriteFiles(ImmutableSet.of(FILE_A), ImmutableSet.of(FILE_C)).commit();
    long fourthSnapshotId = table.currentSnapshot().snapshotId();

    long t4 = waitUntilAfter(table.currentSnapshot().timestampMillis());

    List<ManifestFile> manifests = table.currentSnapshot().dataManifests(table.io());

    ManifestFile newManifest =
        writeManifest(
            "manifest-file-1.avro",
            manifestEntry(Status.EXISTING, thirdSnapshotId, FILE_C),
            manifestEntry(Status.EXISTING, fourthSnapshotId, FILE_D));

    RewriteManifests rewriteManifests = table.rewriteManifests();
    manifests.forEach(rewriteManifests::deleteManifest);
    rewriteManifests.addManifest(newManifest);
    rewriteManifests.commit();

    Set<String> deletedFiles = ConcurrentHashMap.newKeySet();
    Set<String> deleteThreads = ConcurrentHashMap.newKeySet();
    AtomicInteger deleteThreadsIndex = new AtomicInteger(0);
    AtomicInteger planThreadsIndex = new AtomicInteger(0);

    removeSnapshots(table)
        .executeDeleteWith(
            Executors.newFixedThreadPool(
                4,
                runnable -> {
                  Thread thread = new Thread(runnable);
                  thread.setName("remove-snapshot-" + deleteThreadsIndex.getAndIncrement());
                  thread.setDaemon(
                      true); // daemon threads will be terminated abruptly when the JVM exits
                  return thread;
                }))
        .planWith(
            Executors.newFixedThreadPool(
                1,
                runnable -> {
                  Thread thread = new Thread(runnable);
                  thread.setName("plan-" + planThreadsIndex.getAndIncrement());
                  thread.setDaemon(
                      true); // daemon threads will be terminated abruptly when the JVM exits
                  return thread;
                }))
        .expireOlderThan(t4)
        .deleteWith(
            s -> {
              deleteThreads.add(Thread.currentThread().getName());
              deletedFiles.add(s);
            })
        .commit();

    // Verifies that the delete methods ran in the threads created by the provided ExecutorService
    // ThreadFactory
    assertThat(deleteThreads)
        .containsExactly(
            "remove-snapshot-3", "remove-snapshot-2", "remove-snapshot-1", "remove-snapshot-0");

    assertThat(deletedFiles).contains(FILE_A.location());
    assertThat(deletedFiles).contains(FILE_B.location());
    assertThat(planThreadsIndex.get())
        .as("Thread should be created in provided pool")
        .isGreaterThan(0);
  }

  @Test
  public void noDataFileCleanup() throws IOException {
    table.newFastAppend().appendFile(FILE_A).commit();

    table.newFastAppend().appendFile(FILE_B).commit();

    table.newRewrite().rewriteFiles(ImmutableSet.of(FILE_B), ImmutableSet.of(FILE_D)).commit();

    table.newRewrite().rewriteFiles(ImmutableSet.of(FILE_A), ImmutableSet.of(FILE_C)).commit();

    long t4 = waitUntilAfter(table.currentSnapshot().timestampMillis());

    Set<String> deletedFiles = Sets.newHashSet();

    removeSnapshots(table)
        .cleanExpiredFiles(false)
        .expireOlderThan(t4)
        .deleteWith(deletedFiles::add)
        .commit();

    assertThat(deletedFiles).isEmpty();
  }

  /**
   * Test on table below, and expiring the staged commit `B` using `expireOlderThan` API. Table: A -
   * C ` B (staged)
   */
  @Test
  public void testWithExpiringDanglingStageCommitWithReachableCleanup() {
    assumeThat(incrementalCleanup).isFalse();
    // `A` commit
    table.newAppend().appendFile(FILE_A).commit();

    // `B` staged commit
    table.newAppend().appendFile(FILE_B).stageOnly().commit();

    TableMetadata base = readMetadata();
    Snapshot snapshotA = base.snapshots().get(0);
    Snapshot snapshotB = base.snapshots().get(1);

    // `C` commit
    table.newAppend().appendFile(FILE_C).commit();

    Set<String> deletedFiles = Sets.newHashSet();

    // Expire all commits including dangling staged snapshot.
    removeSnapshots(table)
        .deleteWith(deletedFiles::add)
        .expireOlderThan(snapshotB.timestampMillis() + 1)
        .commit();

    Set<String> expectedDeletes = Sets.newHashSet();
    expectedDeletes.add(snapshotA.manifestListLocation());

    // Files should be deleted of dangling staged snapshot
    SnapshotChanges.builderFor(table)
        .snapshot(snapshotB)
        .build()
        .addedDataFiles()
        .forEach(
            i -> {
              expectedDeletes.add(i.location());
            });

    // ManifestList should be deleted too
    expectedDeletes.add(snapshotB.manifestListLocation());
    snapshotB
        .dataManifests(table.io())
        .forEach(
            file -> {
              // Only the manifest of B should be deleted.
              if (file.snapshotId() == snapshotB.snapshotId()) {
                expectedDeletes.add(file.path());
              }
            });
    assertThat(deletedFiles).isEqualTo(expectedDeletes);
    // Take the diff
    expectedDeletes.removeAll(deletedFiles);
    assertThat(expectedDeletes).isEmpty();
  }

  @Test
  public void testCannotIncrementallyCleanupWithStagedCommit() {
    assumeThat(incrementalCleanup).isTrue();
    // `A` commit
    table.newAppend().appendFile(FILE_A).commit();

    // `B` staged commit
    table.newAppend().appendFile(FILE_B).stageOnly().commit();

    TableMetadata base = readMetadata();
    Snapshot snapshotB = base.snapshots().get(1);

    // `C` commit
    table.newAppend().appendFile(FILE_C).commit();

    // Attempt to expire all commits including dangling staged snapshot.
    assertThatThrownBy(
            () -> removeSnapshots(table).expireOlderThan(snapshotB.timestampMillis() + 1).commit())
        .isInstanceOf(UnsupportedOperationException.class)
        .hasMessage(
            "Cannot incrementally clean files when snapshots outside of main ancestry were removed");
  }

  /**
   * Expire cherry-pick the commit as shown below, when `B` is in table's current state Table: A - B
   * - C <--current snapshot `- D (source=B)
   */
  @Test
  public void testWithCherryPickTableSnapshot() {
    // `A` commit
    table.newAppend().appendFile(FILE_A).commit();
    Snapshot snapshotA = table.currentSnapshot();

    // `B` commit
    Set<String> deletedAFiles = Sets.newHashSet();
    table.newOverwrite().addFile(FILE_B).deleteFile(FILE_A).deleteWith(deletedAFiles::add).commit();
    assertThat(deletedAFiles).isEmpty();

    // pick the snapshot 'B`
    Snapshot snapshotB = readMetadata().currentSnapshot();

    // `C` commit to let cherry-pick take effect, and avoid fast-forward of `B` with cherry-pick
    table.newAppend().appendFile(FILE_C).commit();
    Snapshot snapshotC = readMetadata().currentSnapshot();

    // Move the table back to `A`
    table.manageSnapshots().setCurrentSnapshot(snapshotA.snapshotId()).commit();

    // Generate A -> `D (B)`
    table.manageSnapshots().cherrypick(snapshotB.snapshotId()).commit();
    Snapshot snapshotD = readMetadata().currentSnapshot();

    // Move the table back to `C`
    table.manageSnapshots().setCurrentSnapshot(snapshotC.snapshotId()).commit();
    List<String> deletedFiles = Lists.newArrayList();

    // Expire `C`
    removeSnapshots(table)
        .deleteWith(deletedFiles::add)
        .expireOlderThan(snapshotC.timestampMillis() + 1)
        .commit();

    // Make sure no dataFiles are deleted for the B, C, D snapshot
    Lists.newArrayList(snapshotB, snapshotC, snapshotD)
        .forEach(
            i -> {
              SnapshotChanges.builderFor(table)
                  .snapshot(i)
                  .build()
                  .addedDataFiles()
                  .forEach(
                      item -> {
                        assertThat(deletedFiles).doesNotContain(item.location());
                      });
            });
  }

  /**
   * Test on table below, and expiring `B` which is not in current table state. 1) Expire `B` 2) All
   * commit Table: A - C - D (B) ` B (staged)
   */
  @Test
  public void testWithExpiringStagedThenCherrypick() {
    // `A` commit
    table.newAppend().appendFile(FILE_A).commit();

    // `B` commit
    table.newAppend().appendFile(FILE_B).stageOnly().commit();

    // pick the snapshot that's staged but not committed
    TableMetadata base = readMetadata();
    Snapshot snapshotB = base.snapshots().get(1);

    // `C` commit to let cherry-pick take effect, and avoid fast-forward of `B` with cherry-pick
    table.newAppend().appendFile(FILE_C).commit();

    // `D (B)` cherry-pick commit
    table.manageSnapshots().cherrypick(snapshotB.snapshotId()).commit();

    base = readMetadata();
    Snapshot snapshotD = base.snapshots().get(3);

    List<String> deletedFiles = Lists.newArrayList();

    // Expire `B` commit.
    table
        .expireSnapshots()
        .deleteWith(deletedFiles::add)
        .expireSnapshotId(snapshotB.snapshotId())
        .commit();

    // Make sure no dataFiles are deleted for the staged snapshot
    Lists.newArrayList(snapshotB)
        .forEach(
            i -> {
              SnapshotChanges.builderFor(table)
                  .snapshot(i)
                  .build()
                  .addedDataFiles()
                  .forEach(
                      item -> {
                        assertThat(deletedFiles).doesNotContain(item.location());
                      });
            });

    // Expire all snapshots including cherry-pick
    removeSnapshots(table)
        .deleteWith(deletedFiles::add)
        .expireOlderThan(table.currentSnapshot().timestampMillis() + 1)
        .commit();

    // Make sure no dataFiles are deleted for the staged and cherry-pick
    Lists.newArrayList(snapshotB, snapshotD)
        .forEach(
            i -> {
              SnapshotChanges.builderFor(table)
                  .snapshot(i)
                  .build()
                  .addedDataFiles()
                  .forEach(
                      item -> {
                        assertThat(deletedFiles).doesNotContain(item.location());
                      });
            });
  }

  @Test
  public void testExpireSnapshotsWhenGarbageCollectionDisabled() {
    table.updateProperties().set(TableProperties.GC_ENABLED, "false").commit();

    table.newAppend().appendFile(FILE_A).commit();

    assertThatThrownBy(() -> table.expireSnapshots())
        .isInstanceOf(ValidationException.class)
        .hasMessageStartingWith("Cannot expire snapshots: GC is disabled");
  }

  @Test
  public void testExpireWithDefaultRetainLast() {
    table.newAppend().appendFile(FILE_A).commit();

    table.newAppend().appendFile(FILE_B).commit();

    table.newAppend().appendFile(FILE_C).commit();

    assertThat(table.snapshots()).hasSize(3);

    table.updateProperties().set(TableProperties.MIN_SNAPSHOTS_TO_KEEP, "3").commit();

    Set<String> deletedFiles = Sets.newHashSet();

    Snapshot snapshotBeforeExpiration = table.currentSnapshot();

    removeSnapshots(table)
        .expireOlderThan(System.currentTimeMillis())
        .deleteWith(deletedFiles::add)
        .commit();

    assertThat(table.currentSnapshot()).isEqualTo(snapshotBeforeExpiration);
    assertThat(table.snapshots()).hasSize(3);
    assertThat(deletedFiles).isEmpty();
  }

  @Test
  public void testExpireWithDefaultSnapshotAge() {
    table.newAppend().appendFile(FILE_A).commit();
    Snapshot firstSnapshot = table.currentSnapshot();

    waitUntilAfter(firstSnapshot.timestampMillis());

    table.newAppend().appendFile(FILE_B).commit();
    Snapshot secondSnapshot = table.currentSnapshot();

    waitUntilAfter(secondSnapshot.timestampMillis());

    table.newAppend().appendFile(FILE_C).commit();
    Snapshot thirdSnapshot = table.currentSnapshot();

    waitUntilAfter(thirdSnapshot.timestampMillis());

    assertThat(table.snapshots()).hasSize(3);

    table.updateProperties().set(TableProperties.MAX_SNAPSHOT_AGE_MS, "1").commit();

    Set<String> deletedFiles = Sets.newHashSet();

    // rely solely on default configs
    removeSnapshots(table).deleteWith(deletedFiles::add).commit();

    assertThat(table.currentSnapshot()).isEqualTo(thirdSnapshot);
    assertThat(table.snapshots()).hasSize(1);
    assertThat(deletedFiles)
        .containsExactlyInAnyOrder(
            firstSnapshot.manifestListLocation(), secondSnapshot.manifestListLocation());
  }

  @Test
  public void testExpireWithDeleteFiles() {
    assumeThat(formatVersion).as("Delete files only supported in V2 spec").isEqualTo(2);

    // Data Manifest => File_A
    table.newAppend().appendFile(FILE_A).commit();
    Snapshot firstSnapshot = table.currentSnapshot();

    // Data Manifest => FILE_A
    // Delete Manifest => FILE_A_DELETES
    table.newRowDelta().addDeletes(FILE_A_DELETES).commit();
    Snapshot secondSnapshot = table.currentSnapshot();
    assertThat(secondSnapshot.dataManifests(table.io())).hasSize(1);
    assertThat(secondSnapshot.deleteManifests(table.io())).hasSize(1);

    // FILE_A and FILE_A_DELETES move into "DELETED" state
    table
        .newRewrite()
        .rewriteFiles(
            ImmutableSet.of(FILE_A), ImmutableSet.of(FILE_A_DELETES), // deleted
            ImmutableSet.of(FILE_B), ImmutableSet.of(FILE_B_DELETES)) // added
        .validateFromSnapshot(secondSnapshot.snapshotId())
        .commit();
    Snapshot thirdSnapshot = table.currentSnapshot();
    Set<ManifestFile> manifestOfDeletedFiles =
        thirdSnapshot.allManifests(table.io()).stream()
            .filter(ManifestFile::hasDeletedFiles)
            .collect(Collectors.toSet());
    assertThat(manifestOfDeletedFiles).hasSize(2);

    // Need one more commit before manifests of files of DELETED state get cleared from current
    // snapshot.
    table.newAppend().appendFile(FILE_C).commit();

    Snapshot fourthSnapshot = table.currentSnapshot();
    long fourthSnapshotTs = waitUntilAfter(fourthSnapshot.timestampMillis());

    Set<String> deletedFiles = Sets.newHashSet();
    removeSnapshots(table).expireOlderThan(fourthSnapshotTs).deleteWith(deletedFiles::add).commit();

    assertThat(deletedFiles)
        .as("Should remove old delete files and delete file manifests")
        .isEqualTo(
            ImmutableSet.builder()
                .add(FILE_A.location())
                .add(FILE_A_DELETES.location())
                .add(firstSnapshot.manifestListLocation())
                .add(secondSnapshot.manifestListLocation())
                .add(thirdSnapshot.manifestListLocation())
                .addAll(manifestPaths(secondSnapshot, table.io()))
                .addAll(
                    manifestOfDeletedFiles.stream()
                        .map(ManifestFile::path)
                        .collect(Collectors.toList()))
                .build());
  }

  @Test
  public void testTagExpiration() {
    table.newAppend().appendFile(FILE_A).commit();

    long now = System.currentTimeMillis();
    long maxAgeMs = 100;
    long expirationTime = now + maxAgeMs;

    table
        .manageSnapshots()
        .createTag("tag", table.currentSnapshot().snapshotId())
        .setMaxRefAgeMs("tag", maxAgeMs)
        .commit();

    table.newAppend().appendFile(FILE_B).commit();

    table.manageSnapshots().createBranch("branch", table.currentSnapshot().snapshotId()).commit();

    waitUntilAfter(expirationTime);

    removeSnapshots(table).cleanExpiredFiles(false).commit();

    assertThat(table.ops().current().ref("tag")).isNull();
    assertThat(table.ops().current().ref("branch")).isNotNull();
    assertThat(table.ops().current().ref(SnapshotRef.MAIN_BRANCH)).isNotNull();
  }

  @Test
  public void testBranchExpiration() {
    table.newAppend().appendFile(FILE_A).commit();

    long now = System.currentTimeMillis();
    long maxAgeMs = 100;
    long expirationTime = now + maxAgeMs;

    table
        .manageSnapshots()
        .createBranch("branch", table.currentSnapshot().snapshotId())
        .setMaxRefAgeMs("branch", maxAgeMs)
        .commit();

    table.newAppend().appendFile(FILE_B).commit();

    table.manageSnapshots().createTag("tag", table.currentSnapshot().snapshotId()).commit();

    waitUntilAfter(expirationTime);

    removeSnapshots(table).cleanExpiredFiles(false).commit();

    assertThat(table.ops().current().ref("branch")).isNull();
    assertThat(table.ops().current().ref("tag")).isNotNull();
    assertThat(table.ops().current().ref(SnapshotRef.MAIN_BRANCH)).isNotNull();
  }

  @Test
  public void testIncrementalCleanupFailsWhenExpiringSnapshotId() {
    table.newAppend().appendFile(FILE_A).commit();
    table.newDelete().deleteFile(FILE_A).commit();
    long snapshotId = table.currentSnapshot().snapshotId();
    table.newAppend().appendFile(FILE_B).commit();
    waitUntilAfter(table.currentSnapshot().timestampMillis());
    RemoveSnapshots removeSnapshots = (RemoveSnapshots) table.expireSnapshots();

    assertThatThrownBy(
            () ->
                removeSnapshots
                    .withIncrementalCleanup(true)
                    .expireSnapshotId(snapshotId)
                    .cleanExpiredFiles(true)
                    .commit())
        .isInstanceOf(UnsupportedOperationException.class)
        .hasMessage("Cannot clean files incrementally when snapshot IDs are specified");
  }

  @Test
  public void testMultipleRefsAndCleanExpiredFilesFailsForIncrementalCleanup() {
    assumeThat(incrementalCleanup).isTrue();

    table.newAppend().appendFile(FILE_A).commit();
    table.newDelete().deleteFile(FILE_A).commit();
    String branch = "branchB";
    table.manageSnapshots().createBranch(branch, table.currentSnapshot().snapshotId()).commit();
    table.newAppend().appendFile(FILE_B).toBranch(branch).commit();
    waitUntilAfter(table.snapshot(branch).timestampMillis());

    assertThatThrownBy(
            () ->
                removeSnapshots(table)
                    .expireOlderThan(table.snapshot(branch).timestampMillis())
                    .cleanExpiredFiles(true)
                    .commit())
        .isInstanceOf(UnsupportedOperationException.class)
        .hasMessage("Cannot incrementally clean files when there are snapshots outside of main");
  }

  @Test
  public void testExpireWithStatisticsFiles() throws IOException {
    table.newAppend().appendFile(FILE_A).commit();
    String statsFileLocation1 = statsFileLocation(table.location());
    StatisticsFile statisticsFile1 =
        writeStatsFile(
            table.currentSnapshot().snapshotId(),
            table.currentSnapshot().sequenceNumber(),
            statsFileLocation1,
            table.io());
    commitStats(table, statisticsFile1);

    table.newAppend().appendFile(FILE_B).commit();
    String statsFileLocation2 = statsFileLocation(table.location());
    StatisticsFile statisticsFile2 =
        writeStatsFile(
            table.currentSnapshot().snapshotId(),
            table.currentSnapshot().sequenceNumber(),
            statsFileLocation2,
            table.io());
    commitStats(table, statisticsFile2);
    assertThat(table.statisticsFiles()).hasSize(2);

    long tAfterCommits = waitUntilAfter(table.currentSnapshot().timestampMillis());
    removeSnapshots(table).expireOlderThan(tAfterCommits).commit();

    // only the current snapshot and its stats file should be retained
    assertThat(table.snapshots()).hasSize(1);
    assertThat(table.statisticsFiles())
        .hasSize(1)
        .extracting(StatisticsFile::snapshotId)
        .as("Should contain only the statistics file of snapshot2")
        .isEqualTo(Lists.newArrayList(statisticsFile2.snapshotId()));

    assertThat(new File(URI.create(statsFileLocation1))).doesNotExist();
    assertThat(new File(URI.create(statsFileLocation2))).exists();
  }

  @Test
  public void testExpireWithStatisticsFilesWithReuse() throws IOException {
    table.newAppend().appendFile(FILE_A).commit();
    String statsFileLocation1 = statsFileLocation(table.location());
    StatisticsFile statisticsFile1 =
        writeStatsFile(
            table.currentSnapshot().snapshotId(),
            table.currentSnapshot().sequenceNumber(),
            statsFileLocation1,
            table.io());
    commitStats(table, statisticsFile1);

    table.newAppend().appendFile(FILE_B).commit();
    // If an expired snapshot's stats file is reused for some reason by the live snapshots,
    // that stats file should not get deleted from the file system as the live snapshots still
    // reference it.
    StatisticsFile statisticsFile2 =
        reuseStatsFile(table.currentSnapshot().snapshotId(), statisticsFile1);
    commitStats(table, statisticsFile2);

    assertThat(table.statisticsFiles()).hasSize(2);

    long tAfterCommits = waitUntilAfter(table.currentSnapshot().timestampMillis());
    removeSnapshots(table).expireOlderThan(tAfterCommits).commit();

    // only the current snapshot and its stats file (reused from previous snapshot) should be
    // retained
    assertThat(table.snapshots()).hasSize(1);
    assertThat(table.statisticsFiles())
        .hasSize(1)
        .extracting(StatisticsFile::snapshotId)
        .as("Should contain only the statistics file of snapshot2")
        .isEqualTo(Lists.newArrayList(statisticsFile2.snapshotId()));
    // the reused stats file should exist.
    assertThat(new File(URI.create(statsFileLocation1))).exists();
  }

  @Test
  public void testExpireWithPartitionStatisticsFiles() throws IOException {
    table.newAppend().appendFile(FILE_A).commit();
    String statsFileLocation1 = statsFileLocation(table.location());
    PartitionStatisticsFile statisticsFile1 =
        writePartitionStatsFile(
            table.currentSnapshot().snapshotId(), statsFileLocation1, table.io());
    commitPartitionStats(table, statisticsFile1);

    table.newAppend().appendFile(FILE_B).commit();
    String statsFileLocation2 = statsFileLocation(table.location());
    PartitionStatisticsFile statisticsFile2 =
        writePartitionStatsFile(
            table.currentSnapshot().snapshotId(), statsFileLocation2, table.io());
    commitPartitionStats(table, statisticsFile2);
    assertThat(table.partitionStatisticsFiles()).hasSize(2);

    long tAfterCommits = waitUntilAfter(table.currentSnapshot().timestampMillis());
    removeSnapshots(table).expireOlderThan(tAfterCommits).commit();

    // only the current snapshot and its stats file should be retained
    assertThat(table.snapshots()).hasSize(1);
    assertThat(table.partitionStatisticsFiles())
        .hasSize(1)
        .extracting(PartitionStatisticsFile::snapshotId)
        .as("Should contain only the statistics file of snapshot2")
        .isEqualTo(Lists.newArrayList(statisticsFile2.snapshotId()));

    assertThat(new File(URI.create(statsFileLocation1))).doesNotExist();
    assertThat(new File(URI.create(statsFileLocation2))).exists();
  }

  @Test
  public void testExpireWithPartitionStatisticsFilesWithReuse() throws IOException {
    table.newAppend().appendFile(FILE_A).commit();
    String statsFileLocation1 = statsFileLocation(table.location());
    PartitionStatisticsFile statisticsFile1 =
        writePartitionStatsFile(
            table.currentSnapshot().snapshotId(), statsFileLocation1, table.io());
    commitPartitionStats(table, statisticsFile1);

    table.newAppend().appendFile(FILE_B).commit();
    // If an expired snapshot's stats file is reused for some reason by the live snapshots,
    // that stats file should not get deleted from the file system as the live snapshots still
    // reference it.
    PartitionStatisticsFile statisticsFile2 =
        reusePartitionStatsFile(table.currentSnapshot().snapshotId(), statisticsFile1);
    commitPartitionStats(table, statisticsFile2);

    assertThat(table.partitionStatisticsFiles()).hasSize(2);

    long tAfterCommits = waitUntilAfter(table.currentSnapshot().timestampMillis());
    removeSnapshots(table).expireOlderThan(tAfterCommits).commit();

    // only the current snapshot and its stats file (reused from previous snapshot) should be
    // retained
    assertThat(table.snapshots()).hasSize(1);
    assertThat(table.partitionStatisticsFiles())
        .hasSize(1)
        .extracting(PartitionStatisticsFile::snapshotId)
        .as("Should contain only the statistics file of snapshot2")
        .isEqualTo(Lists.newArrayList(statisticsFile2.snapshotId()));
    // the reused stats file should exist.
    assertThat(new File(URI.create(statsFileLocation1))).exists();
  }

  @Test
  public void testFailRemovingSnapshotWhenStillReferencedByBranch() {
    table.newAppend().appendFile(FILE_A).commit();

    AppendFiles append = table.newAppend().appendFile(FILE_B).stageOnly();

    long snapshotId = append.apply().snapshotId();

    append.commit();

    table.manageSnapshots().createBranch("branch", snapshotId).commit();

    assertThatThrownBy(() -> removeSnapshots(table).expireSnapshotId(snapshotId).commit())
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Cannot expire 2. Still referenced by refs: [branch]");
  }

  @Test
  public void testFailRemovingSnapshotWhenStillReferencedByTag() {
    table.newAppend().appendFile(FILE_A).commit();

    long snapshotId = table.currentSnapshot().snapshotId();

    table.manageSnapshots().createTag("tag", snapshotId).commit();

    // commit another snapshot so the first one isn't referenced by main
    table.newAppend().appendFile(FILE_B).commit();

    assertThatThrownBy(() -> removeSnapshots(table).expireSnapshotId(snapshotId).commit())
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Cannot expire 1. Still referenced by refs: [tag]");
  }

  @Test
  public void testRetainUnreferencedSnapshotsWithinExpirationAge() {
    assumeThat(incrementalCleanup).isFalse();
    table.newAppend().appendFile(FILE_A).commit();

    long expireTimestampSnapshotA = waitUntilAfter(table.currentSnapshot().timestampMillis());
    waitUntilAfter(expireTimestampSnapshotA);

    table.newAppend().appendFile(FILE_B).stageOnly().commit();

    table.newAppend().appendFile(FILE_C).commit();

    removeSnapshots(table).expireOlderThan(expireTimestampSnapshotA).commit();

    assertThat(table.ops().current().snapshots()).hasSize(2);
  }

  @Test
  public void testUnreferencedSnapshotParentOfTag() {
    table.newAppend().appendFile(FILE_A).commit();

    long initialSnapshotId = table.currentSnapshot().snapshotId();

    // this will be expired because it is still unreferenced with a tag on its child snapshot
    table.newAppend().appendFile(FILE_B).commit();

    long expiredSnapshotId = table.currentSnapshot().snapshotId();

    long expireTimestampSnapshotB = waitUntilAfter(table.currentSnapshot().timestampMillis());
    waitUntilAfter(expireTimestampSnapshotB);

    table.newAppend().appendFile(FILE_C).commit();

    // create a tag that references the current history and rewrite main to point to the initial
    // snapshot
    table
        .manageSnapshots()
        .createTag("tag", table.currentSnapshot().snapshotId())
        .replaceBranch(SnapshotRef.MAIN_BRANCH, initialSnapshotId)
        .commit();

    removeSnapshots(table)
        .expireOlderThan(expireTimestampSnapshotB)
        .cleanExpiredFiles(false)
        .commit();

    assertThat(table.snapshot(expiredSnapshotId))
        .as("Should remove unreferenced snapshot beneath a tag")
        .isNull();
    assertThat(table.ops().current().snapshots()).hasSize(2);
  }

  @Test
  public void testSnapshotParentOfBranchNotUnreferenced() {
    // similar to testUnreferencedSnapshotParentOfTag, but checks that branch history is not
    // considered unreferenced
    table.newAppend().appendFile(FILE_A).commit();

    long initialSnapshotId = table.currentSnapshot().snapshotId();

    // this will be expired because it is still unreferenced with a tag on its child snapshot
    table.newAppend().appendFile(FILE_B).commit();

    long snapshotId = table.currentSnapshot().snapshotId();

    long expireTimestampSnapshotB = waitUntilAfter(table.currentSnapshot().timestampMillis());
    waitUntilAfter(expireTimestampSnapshotB);

    table.newAppend().appendFile(FILE_C).commit();

    // create a branch that references the current history and rewrite main to point to the initial
    // snapshot
    table
        .manageSnapshots()
        .createBranch("branch", table.currentSnapshot().snapshotId())
        .setMaxSnapshotAgeMs("branch", Long.MAX_VALUE)
        .replaceBranch(SnapshotRef.MAIN_BRANCH, initialSnapshotId)
        .commit();

    removeSnapshots(table)
        .expireOlderThan(expireTimestampSnapshotB)
        .cleanExpiredFiles(false)
        .commit();

    assertThat(table.snapshot(snapshotId))
        .as("Should not remove snapshot beneath a branch")
        .isNotNull();
    assertThat(table.ops().current().snapshots()).hasSize(3);
  }

  @Test
  public void testMinSnapshotsToKeepMultipleBranches() {
    table.newAppend().appendFile(FILE_A).commit();
    long initialSnapshotId = table.currentSnapshot().snapshotId();
    table.newAppend().appendFile(FILE_B).commit();

    // stage a snapshot and get its id
    AppendFiles append = table.newAppend().appendFile(FILE_C).stageOnly();
    long branchSnapshotId = append.apply().snapshotId();
    append.commit();

    assertThat(table.snapshots()).hasSize(3);

    long maxSnapshotAgeMs = 1;
    long expirationTime = System.currentTimeMillis() + maxSnapshotAgeMs;

    // configure main so that the initial snapshot will expire
    table
        .manageSnapshots()
        .setMinSnapshotsToKeep(SnapshotRef.MAIN_BRANCH, 1)
        .setMaxSnapshotAgeMs(SnapshotRef.MAIN_BRANCH, 1)
        .commit();

    // retain 3 snapshots on branch (including the initial snapshot)
    table
        .manageSnapshots()
        .createBranch("branch", branchSnapshotId)
        .setMinSnapshotsToKeep("branch", 3)
        .setMaxSnapshotAgeMs("branch", maxSnapshotAgeMs)
        .commit();

    waitUntilAfter(expirationTime);
    table.expireSnapshots().cleanExpiredFiles(false).commit();

    assertThat(table.snapshots()).hasSize(3);

    // stop retaining snapshots from the branch
    table.manageSnapshots().setMinSnapshotsToKeep("branch", 1).commit();

    removeSnapshots(table).cleanExpiredFiles(false).commit();

    assertThat(table.snapshots()).hasSize(2);
    assertThat(table.ops().current().snapshot(initialSnapshotId)).isNull();
  }

  @Test
  public void testMaxSnapshotAgeMultipleBranches() {
    table.newAppend().appendFile(FILE_A).commit();
    long initialSnapshotId = table.currentSnapshot().snapshotId();

    long ageMs = 10;
    long expirationTime = System.currentTimeMillis() + ageMs;

    waitUntilAfter(expirationTime);

    table.newAppend().appendFile(FILE_B).commit();

    // configure main so that the initial snapshot will expire
    table
        .manageSnapshots()
        .setMaxSnapshotAgeMs(SnapshotRef.MAIN_BRANCH, ageMs)
        .setMinSnapshotsToKeep(SnapshotRef.MAIN_BRANCH, 1)
        .commit();

    // stage a snapshot and get its id
    AppendFiles append = table.newAppend().appendFile(FILE_C).stageOnly();
    long branchSnapshotId = append.apply().snapshotId();
    append.commit();

    assertThat(table.snapshots()).hasSize(3);

    // retain all snapshots on branch (including the initial snapshot)
    table
        .manageSnapshots()
        .createBranch("branch", branchSnapshotId)
        .setMinSnapshotsToKeep("branch", 1)
        .setMaxSnapshotAgeMs("branch", Long.MAX_VALUE)
        .commit();

    removeSnapshots(table).cleanExpiredFiles(false).commit();

    assertThat(table.snapshots()).hasSize(3);

    // allow the initial snapshot to age off from branch
    table.manageSnapshots().setMaxSnapshotAgeMs("branch", ageMs).commit();

    table.expireSnapshots().cleanExpiredFiles(false).commit();

    assertThat(table.snapshots()).hasSize(2);
    assertThat(table.ops().current().snapshot(initialSnapshotId)).isNull();
  }

  @Test
  public void testRetainFilesOnRetainedBranches() {
    // Append a file to main and test branch
    String testBranch = "test-branch";
    table.newAppend().appendFile(FILE_A).commit();
    Snapshot appendA = table.currentSnapshot();
    table.manageSnapshots().createBranch(testBranch, appendA.snapshotId()).commit();

    // Delete A from main
    table.newDelete().deleteFile(FILE_A).commit();
    Snapshot deletionA = table.currentSnapshot();
    // Add B to main
    table.newAppend().appendFile(FILE_B).commit();
    long tAfterCommits = waitUntilAfter(table.currentSnapshot().timestampMillis());

    Set<String> deletedFiles = Sets.newHashSet();
    Set<String> expectedDeletes = Sets.newHashSet();

    // Only deletionA's manifest list and manifests should be removed
    expectedDeletes.add(deletionA.manifestListLocation());
    expectedDeletes.addAll(manifestPaths(deletionA, table.io()));
    table.expireSnapshots().expireOlderThan(tAfterCommits).deleteWith(deletedFiles::add).commit();

    assertThat(table.snapshots()).hasSize(2);
    assertThat(deletedFiles).isEqualTo(expectedDeletes);

    // Delete A on test branch
    table.newDelete().deleteFile(FILE_A).toBranch(testBranch).commit();
    Snapshot branchDelete = table.snapshot(testBranch);

    // Append C on test branch
    table.newAppend().appendFile(FILE_C).toBranch(testBranch).commit();
    Snapshot testBranchHead = table.snapshot(testBranch);

    deletedFiles = Sets.newHashSet();
    expectedDeletes = Sets.newHashSet();

    waitUntilAfter(testBranchHead.timestampMillis());
    table
        .expireSnapshots()
        .expireOlderThan(testBranchHead.timestampMillis())
        .deleteWith(deletedFiles::add)
        .commit();

    expectedDeletes.add(appendA.manifestListLocation());
    expectedDeletes.addAll(manifestPaths(appendA, table.io()));
    expectedDeletes.add(branchDelete.manifestListLocation());
    expectedDeletes.addAll(manifestPaths(branchDelete, table.io()));
    expectedDeletes.add(FILE_A.location());

    assertThat(table.snapshots()).hasSize(2);
    assertThat(deletedFiles).isEqualTo(expectedDeletes);
  }

  @Test
  public void testRemoveFromTableWithBulkIO() {
    TestTables.TestBulkLocalFileIO spyFileIO = Mockito.spy(new TestTables.TestBulkLocalFileIO());

    Mockito.doNothing().when(spyFileIO).deleteFiles(any());

    runBulkDeleteTest(spyFileIO);
  }

  @Test
  public void testBulkDeletionWithBulkDeletionFailureException() {
    TestTables.TestBulkLocalFileIO spyFileIO = Mockito.spy(new TestTables.TestBulkLocalFileIO());

    Mockito.doThrow(new BulkDeletionFailureException(2))
        .doNothing()
        .when(spyFileIO)
        .deleteFiles(any());

    runBulkDeleteTest(spyFileIO);
  }

  @Test
  public void testBulkDeletionWithRuntimeException() {
    TestTables.TestBulkLocalFileIO spyFileIO = Mockito.spy(new TestTables.TestBulkLocalFileIO());

    Mockito.doThrow(new RuntimeException("Exception when bulk deleting"))
        .doNothing()
        .when(spyFileIO)
        .deleteFiles(any());

    runBulkDeleteTest(spyFileIO);
  }

  private void runBulkDeleteTest(TestTables.TestBulkLocalFileIO spyFileIO) {
    String tableName = "tableWithBulkIO";
    Table tableWithBulkIO =
        TestTables.create(
            tableDir,
            tableName,
            SCHEMA,
            SPEC,
            SortOrder.unsorted(),
            formatVersion,
            new TestTables.TestTableOperations(tableName, tableDir, spyFileIO));

    tableWithBulkIO.newAppend().appendFile(FILE_A).commit();

    Set<String> deletedManifestLists =
        Sets.newHashSet(tableWithBulkIO.currentSnapshot().manifestListLocation());
    Set<String> deletedManifests =
        tableWithBulkIO.currentSnapshot().allManifests(table.io()).stream()
            .map(ManifestFile::path)
            .collect(Collectors.toSet());

    tableWithBulkIO.newDelete().deleteFile(FILE_A).commit();

    deletedManifestLists.add(tableWithBulkIO.currentSnapshot().manifestListLocation());
    deletedManifests.addAll(
        tableWithBulkIO.currentSnapshot().allManifests(table.io()).stream()
            .map(ManifestFile::path)
            .collect(Collectors.toSet()));

    tableWithBulkIO.newAppend().appendFile(FILE_B).commit();

    long lastSnapshotId = tableWithBulkIO.currentSnapshot().snapshotId();

    removeSnapshots(tableWithBulkIO)
        .expireOlderThan(tableWithBulkIO.currentSnapshot().timestampMillis() + 1)
        .commit();

    assertThat(tableWithBulkIO.currentSnapshot().snapshotId()).isEqualTo(lastSnapshotId);
    assertThat(tableWithBulkIO.snapshots()).containsOnly(tableWithBulkIO.currentSnapshot());

    Mockito.verify(spyFileIO, times(3)).deleteFiles(any());
    Mockito.verify(spyFileIO).deleteFiles(Set.of(FILE_A.location()));
    Mockito.verify(spyFileIO).deleteFiles(deletedManifestLists);
    Mockito.verify(spyFileIO).deleteFiles(deletedManifests);
  }

  @Test
  public void testRemoveSpecDuringExpiration() {
    DataFile file =
        DataFiles.builder(table.spec())
            .withPath("/path/to/data-0.parquet")
            .withPartitionPath("data_bucket=0")
            .withFileSizeInBytes(10)
            .withRecordCount(100)
            .build();
    table.newAppend().appendFile(file).commit();
    Snapshot append = table.currentSnapshot();
    String appendManifest =
        Iterables.getOnlyElement(
            table.currentSnapshot().allManifests(table.io()).stream()
                .map(ManifestFile::path)
                .collect(Collectors.toList()));
    table.newDelete().deleteFile(file).commit();
    Snapshot delete = table.currentSnapshot();
    String deleteManifest =
        Iterables.getOnlyElement(
            table.currentSnapshot().allManifests(table.io()).stream()
                .map(ManifestFile::path)
                .collect(Collectors.toList()));

    table.updateSpec().addField("id_bucket", Expressions.bucket("id", 16)).commit();
    PartitionSpec idAndDataBucketSpec = table.spec();
    DataFile bucketFile =
        DataFiles.builder(table.spec())
            .withPath("/path/to/data-0-id-0.parquet")
            .withFileSizeInBytes(10)
            .withRecordCount(100)
            .withPartitionPath("data_bucket=0/id_bucket=0")
            .build();
    table.newAppend().appendFile(bucketFile).commit();

    Set<String> deletedFiles = Sets.newHashSet();
    // Expiring snapshots should remove the data_bucket partition
    removeSnapshots(table)
        .expireOlderThan(table.currentSnapshot().timestampMillis() + 1)
        .cleanExpiredMetadata(true)
        .deleteWith(deletedFiles::add)
        .commit();

    assertThat(deletedFiles)
        .containsExactlyInAnyOrder(
            appendManifest,
            deleteManifest,
            file.location(),
            append.manifestListLocation(),
            delete.manifestListLocation());
    assertThat(table.specs().keySet())
        .as("Only id_bucket + data_bucket transform should exist")
        .containsExactly(idAndDataBucketSpec.specId());
  }

  @Test
  public void testRemoveSpecsDoesntRemoveDefaultSpec() throws IOException {
    // The default spec for table is bucketed on data, but write using unpartitioned
    PartitionSpec dataBucketSpec = table.spec();
    DataFile file =
        DataFiles.builder(PartitionSpec.unpartitioned())
            .withPath("/path/to/data-0.parquet")
            .withFileSizeInBytes(10)
            .withRecordCount(100)
            .build();

    table.newAppend().appendFile(file).commit();
    Snapshot append = table.currentSnapshot();
    table.newDelete().deleteFile(file).commit();

    Set<String> deletedFiles = Sets.newHashSet();
    // Expiring snapshots should remove only the unpartitioned spec
    removeSnapshots(table)
        .expireOlderThan(table.currentSnapshot().timestampMillis() + 1)
        .cleanExpiredMetadata(true)
        .deleteWith(deletedFiles::add)
        .commit();

    assertThat(deletedFiles).containsExactlyInAnyOrder(append.manifestListLocation());
    assertThat(table.specs().keySet())
        .as("Only data_bucket transform should exist")
        .containsExactly(dataBucketSpec.specId());
  }

  @Test
  public void testRemoveSchemas() {
    table.newAppend().appendFile(FILE_A).commit();

    Set<String> expectedDeletedFiles = Sets.newHashSet();
    expectedDeletedFiles.add(table.currentSnapshot().manifestListLocation());

    table.updateSchema().addColumn("extra_col1", Types.StringType.get()).commit();

    table.newAppend().appendFile(FILE_B).commit();
    expectedDeletedFiles.add(table.currentSnapshot().manifestListLocation());

    table.updateSchema().addColumn("extra_col2", Types.LongType.get()).deleteColumn("id").commit();

    table.newAppend().appendFile(FILE_A2).commit();

    assertThat(table.schemas()).hasSize(3);

    Set<String> deletedFiles = Sets.newHashSet();
    // Expire all snapshots and schemas except the current ones.
    removeSnapshots(table)
        .expireOlderThan(table.currentSnapshot().timestampMillis() + 1)
        .cleanExpiredMetadata(true)
        .deleteWith(deletedFiles::add)
        .commit();

    assertThat(deletedFiles).containsExactlyInAnyOrderElementsOf(expectedDeletedFiles);
    assertThat(table.schemas().values()).containsExactly(table.schema());
  }

  @Test
  public void testSchemasNeededByLiveEqualityDeletesAreRetained() throws IOException {
    assumeThat(formatVersion).as("Equality deletes require V2 or later").isGreaterThanOrEqualTo(2);

    table.updateSchema().addColumn("unused_col", Types.StringType.get()).commit();
    int unusedSchemaId = table.schema().schemaId();
    table.updateSchema().addColumn("extra_col", Types.StringType.get()).commit();
    int extraColId = table.schema().findField("extra_col").fieldId();
    int schemaWithExtraColId = table.schema().schemaId();

    table.newAppend().appendFile(FILE_A).commit();

    DeleteFile equalityDelete = equalityDelete("/path/to/equality-deletes.parquet", extraColId);
    table.newRowDelta().addDeletes(equalityDelete).commit();

    table.updateSchema().deleteColumn("extra_col").deleteColumn("unused_col").commit();
    int currentSchemaId = table.schema().schemaId();
    table.newAppend().appendFile(FILE_B).commit();

    removeSnapshots(table)
        .expireOlderThan(table.currentSnapshot().timestampMillis() + 1)
        .cleanExpiredMetadata(true)
        .commit();

    assertThat(table.schemas().keySet())
        .as("Only the equality delete schema and the current schema survive")
        .containsExactlyInAnyOrder(schemaWithExtraColId, currentSchemaId)
        .doesNotContain(unusedSchemaId);
    assertThat(schemaWithExtraColId).isNotEqualTo(currentSchemaId);

    try (CloseableIterable<FileScanTask> tasks = table.newScan().planFiles()) {
      List<FileScanTask> plannedTasks = Lists.newArrayList(tasks);
      assertThat(plannedTasks).hasSize(2);
      FileScanTask fileATask =
          plannedTasks.stream()
              .filter(task -> task.file().location().equals(FILE_A.location()))
              .findFirst()
              .orElseThrow();
      FileScanTask fileBTask =
          plannedTasks.stream()
              .filter(task -> task.file().location().equals(FILE_B.location()))
              .findFirst()
              .orElseThrow();
      assertThat(fileATask.deletes())
          .extracting(DeleteFile::location)
          .containsExactly(equalityDelete.location());
      assertThat(fileBTask.deletes()).isEmpty();
    }
  }

  @Test
  public void testEqualityDeletesRetainHighestSchemaForField() {
    assumeThat(formatVersion).as("Equality deletes require V2 or later").isGreaterThanOrEqualTo(2);

    table.updateSchema().addColumn("extra_col", Types.IntegerType.get()).commit();
    int olderSchemaId = table.schema().schemaId();
    table.updateSchema().updateColumn("extra_col", Types.LongType.get()).commit();
    int promotedSchemaId = table.schema().schemaId();
    int extraColId = table.schema().findField("extra_col").fieldId();

    table.newAppend().appendFile(FILE_A).commit();

    table
        .newRowDelta()
        .addDeletes(equalityDelete("/path/to/equality-deletes.parquet", extraColId))
        .commit();

    table.updateSchema().deleteColumn("extra_col").commit();
    int currentSchemaId = table.schema().schemaId();
    table.newAppend().appendFile(FILE_B).commit();

    removeSnapshots(table)
        .expireOlderThan(table.currentSnapshot().timestampMillis() + 1)
        .cleanExpiredMetadata(true)
        .commit();

    assertThat(table.schemas().keySet())
        .as("Only the latest schema containing the equality delete field must be retained")
        .containsExactlyInAnyOrder(promotedSchemaId, currentSchemaId)
        .doesNotContain(olderSchemaId);
  }

  @Test
  public void testRetainedSnapshotKeepsSchemaUntilExpired() {
    assumeThat(formatVersion).as("Equality deletes require V2 or later").isGreaterThanOrEqualTo(2);

    table.updateSchema().addColumn("extra_col", Types.StringType.get()).commit();
    int extraColId = table.schema().findField("extra_col").fieldId();
    int schemaWithExtraColId = table.schema().schemaId();

    table.newAppend().appendFile(FILE_A).commit();
    DeleteFile equalityDelete = equalityDelete("/path/to/equality-deletes.parquet", extraColId);
    table.newRowDelta().addDeletes(equalityDelete).commit();

    table.updateSchema().deleteColumn("extra_col").commit();
    int currentSchemaId = table.schema().schemaId();

    table.newRowDelta().removeDeletes(equalityDelete).commit();
    table.newAppend().appendFile(FILE_B).commit();

    removeSnapshots(table)
        .expireOlderThan(table.currentSnapshot().timestampMillis() + 1)
        .retainLast(3)
        .cleanExpiredMetadata(true)
        .commit();

    assertThat(table.schemas().keySet())
        .as("Schema used by a retained older snapshot must stay reachable")
        .containsExactlyInAnyOrder(schemaWithExtraColId, currentSchemaId);

    removeSnapshots(table)
        .expireOlderThan(table.currentSnapshot().timestampMillis() + 1)
        .retainLast(2)
        .cleanExpiredMetadata(true)
        .commit();

    assertThat(table.schemas().keySet())
        .as("Schema should be removed after the snapshot referencing it expires")
        .containsExactly(currentSchemaId);
  }

  @Test
  public void testPositionDeletesDoNotRetainSchemas() {
    assumeThat(formatVersion).as("Position delete files require V2").isEqualTo(2);

    table.updateSchema().addColumn("extra_col", Types.StringType.get()).commit();
    int unusedSchemaId = table.schema().schemaId();

    table.newAppend().appendFile(FILE_A).commit();
    table.newRowDelta().addDeletes(FILE_A_DELETES).commit();

    table.updateSchema().deleteColumn("extra_col").commit();
    int currentSchemaId = table.schema().schemaId();
    table.newAppend().appendFile(FILE_B).commit();

    removeSnapshots(table)
        .expireOlderThan(table.currentSnapshot().timestampMillis() + 1)
        .cleanExpiredMetadata(true)
        .commit();

    assertThat(unusedSchemaId).isNotEqualTo(currentSchemaId);
    assertThat(table.schemas().keySet())
        .as("Position deletes must not retain unused schemas")
        .containsExactly(currentSchemaId);
  }

  @Test
  public void testDeletionVectorsDoNotRetainSchemas() {
    assumeThat(formatVersion).as("Deletion vectors require V3 or later").isGreaterThanOrEqualTo(3);

    table.updateSchema().addColumn("extra_col", Types.StringType.get()).commit();
    int unusedSchemaId = table.schema().schemaId();

    table.newAppend().appendFile(FILE_A).commit();
    DeleteFile deletionVector =
        deletionVector("/path/to/deletes-" + UUID.randomUUID() + ".puffin", FILE_A, 4L);
    table.newRowDelta().addDeletes(deletionVector).commit();

    table.updateSchema().deleteColumn("extra_col").commit();
    int currentSchemaId = table.schema().schemaId();
    table.newAppend().appendFile(FILE_B).commit();

    removeSnapshots(table)
        .expireOlderThan(table.currentSnapshot().timestampMillis() + 1)
        .cleanExpiredMetadata(true)
        .commit();

    assertThat(unusedSchemaId).isNotEqualTo(currentSchemaId);
    assertThat(table.schemas().keySet())
        .as("Deletion vectors must not retain unused schemas")
        .containsExactly(currentSchemaId);
  }

  @Test
  public void testDeletedEqualityDeleteEntriesDoNotRetainSchemas() throws IOException {
    assumeThat(formatVersion).as("Equality deletes require V2 or later").isGreaterThanOrEqualTo(2);

    table.updateSchema().addColumn("unused_eq_col", Types.StringType.get()).commit();
    int unusedOnlySchemaId = table.schema().schemaId();
    table.updateSchema().addColumn("live_eq_col", Types.StringType.get()).commit();
    int schemaWithBothFieldsId = table.schema().schemaId();
    int unusedEqFieldId = table.schema().findField("unused_eq_col").fieldId();
    int liveEqFieldId = table.schema().findField("live_eq_col").fieldId();

    table.newAppend().appendFile(FILE_A).commit();

    DeleteFile unusedEqualityDelete =
        equalityDelete("/path/to/unused-equality-deletes.parquet", unusedEqFieldId);
    DeleteFile liveEqualityDelete =
        equalityDelete("/path/to/live-equality-deletes.parquet", liveEqFieldId);
    table.newRowDelta().addDeletes(unusedEqualityDelete).addDeletes(liveEqualityDelete).commit();

    table.updateSchema().deleteColumn("unused_eq_col").commit();
    int schemaWithLiveFieldId = table.schema().schemaId();
    table.newRowDelta().removeDeletes(unusedEqualityDelete).commit();

    table.updateSchema().deleteColumn("live_eq_col").commit();
    int currentSchemaId = table.schema().schemaId();
    table.newAppend().appendFile(FILE_B).commit();

    boolean hasDeletedEqualityDeleteEntry = false;
    for (ManifestFile manifest : table.currentSnapshot().deleteManifests(table.io())) {
      try (ManifestReader<DeleteFile> reader =
          ManifestFiles.readDeleteManifest(manifest, table.io(), table.specs())) {
        for (ManifestEntry<DeleteFile> entry : reader.entries()) {
          if (entry.status() == Status.DELETED
              && entry.file().location().equals(unusedEqualityDelete.location())) {
            hasDeletedEqualityDeleteEntry = true;
          }
        }
      }
    }
    assertThat(hasDeletedEqualityDeleteEntry)
        .as("Retained delete manifests should contain a DELETED equality delete entry")
        .isTrue();

    removeSnapshots(table)
        .expireOlderThan(table.currentSnapshot().timestampMillis() + 1)
        .cleanExpiredMetadata(true)
        .commit();

    assertThat(table.schemas().keySet())
        .as("DELETED equality delete manifest entries must not retain unused schemas")
        .containsExactlyInAnyOrder(currentSchemaId, schemaWithLiveFieldId)
        .doesNotContain(unusedOnlySchemaId, schemaWithBothFieldsId);
  }

  @Test
  public void testRootManifestSnapshotsSkipMetadataCleanup() {
    String tableName = "test_v4_root_manifest";
    TestTables.TestTable v4Table =
        TestTables.create(tableDir, tableName, SCHEMA, SPEC, SortOrder.unsorted(), 4);
    v4Table.updateSchema().addColumn("extra_col", Types.StringType.get()).commit();
    v4Table.newAppend().appendFile(FILE_A).commit();
    assertThat(v4Table.currentSnapshot().rootManifestLocation()).isNotNull();
    assertThat(v4Table.schemas()).hasSize(2);

    removeSnapshots(v4Table)
        .expireOlderThan(v4Table.currentSnapshot().timestampMillis() + 1)
        .cleanExpiredMetadata(true)
        .cleanupLevel(ExpireSnapshots.CleanupLevel.NONE)
        .commit();

    assertThat(v4Table.schemas())
        .as("Metadata cleanup should be skipped for root manifest snapshots")
        .hasSize(2);
  }

  @Test
  public void testNoSchemasOrSpecsToRemove() {
    String tableName = "test_no_schemas_or_specs_to_remove";
    TestTables.TestTableOperations ops =
        Mockito.spy(new TestTables.TestTableOperations(tableName, tableDir));
    TestTables.TestTable table =
        TestTables.create(
            tableDir,
            tableName,
            SCHEMA,
            PartitionSpec.unpartitioned(),
            SortOrder.unsorted(),
            formatVersion,
            ops);

    table.newAppend().appendFile(FILE_A).commit();

    Set<String> expectedDeletedFiles = Sets.newHashSet();
    expectedDeletedFiles.add(table.currentSnapshot().manifestListLocation());

    table.newAppend().appendFile(FILE_B).commit();

    Set<String> deletedFiles = Sets.newHashSet();
    // Expire all snapshots except the current one. No unused schemas or specs to be removed.
    removeSnapshots(table)
        .expireOlderThan(table.currentSnapshot().timestampMillis() + 1)
        .cleanExpiredMetadata(true)
        .deleteWith(deletedFiles::add)
        .commit();

    assertThat(deletedFiles).containsExactlyInAnyOrderElementsOf(expectedDeletedFiles);
    assertThat(table.schemas().values()).containsExactly(table.schema());
    Mockito.verify(ops, Mockito.never())
        .commit(
            any(),
            argThat(
                meta ->
                    meta.changes().stream()
                        .anyMatch(u -> u instanceof MetadataUpdate.RemovePartitionSpecs)));
    Mockito.verify(ops, Mockito.never())
        .commit(
            any(),
            argThat(
                meta ->
                    meta.changes().stream()
                        .anyMatch(u -> u instanceof MetadataUpdate.RemoveSchemas)));
  }

  @Test
  public void testExpireSnapshotsWithExecutor() {
    AtomicInteger scanThreadsIndex = new AtomicInteger(0);
    RemoveSnapshots removeSnapshots =
        (RemoveSnapshots)
            removeSnapshots(table)
                .planWith(
                    Executors.newFixedThreadPool(
                        1,
                        runnable -> {
                          Thread thread = new Thread(runnable);
                          thread.setName("scan-" + scanThreadsIndex.getAndIncrement());
                          thread.setDaemon(true);
                          return thread;
                        }));

    table.newAppend().appendFile(FILE_A).commit();
    table.newAppend().appendFile(FILE_A).commit();

    long tAfterCommits = waitUntilAfter(table.currentSnapshot().timestampMillis());
    removeSnapshots.expireOlderThan(tAfterCommits).commit();

    assertThat(scanThreadsIndex.get())
        .as("Thread should be created in provided pool")
        .isGreaterThan(0);
  }

  @Test
  public void testRemoveMetadataWithNoSnapshots() throws Exception {
    table.updateSchema().addColumn("extra_col1", Types.StringType.get()).commit();
    table.updateSchema().addColumn("extra_col2", Types.StringType.get()).commit();
    table.updateSpec().addField("extra_col2").commit();
    assertThat(table.schemas()).hasSize(3);
    assertThat(table.specs()).hasSize(2);

    removeSnapshots(table)
        .expireOlderThan(System.currentTimeMillis())
        .retainLast(1)
        .cleanExpiredMetadata(true)
        .commit();
    assertThat(table.schemas()).as("Expired schemas should be removed").hasSize(1);
    assertThat(table.specs()).as("Expired specs should be removed").hasSize(1);
  }

  @Test
  public void testRemoveSnapshotsNoOp() throws Exception {
    TableMetadata current = table.ops().current();
    removeSnapshots(table)
        .expireOlderThan(System.currentTimeMillis())
        .retainLast(1)
        .cleanExpiredMetadata(true)
        .commit();
    assertThat(table.ops().current())
        .as("No snapshot or metadata to remove, should be a no-op")
        .isSameAs(current);
  }

  @Test
  public void testFileCleanupOnAllRefsAgedOff() {
    table.newAppend().appendFile(FILE_A).commit();
    Snapshot snapshotA = table.currentSnapshot();
    String tag = "tag";
    long tagAgeMs = 20;
    table
        .manageSnapshots()
        .createTag(tag, table.currentSnapshot().snapshotId())
        .setMaxRefAgeMs(tag, tagAgeMs)
        .commit();
    long currentTime = System.currentTimeMillis();
    table.newAppend().appendFile(FILE_B).appendFile(FILE_C).commit();

    waitUntilAfter(currentTime + tagAgeMs);

    Set<String> deletedFiles = Sets.newHashSet();
    removeSnapshots(table)
        .cleanExpiredFiles(true)
        .expireOlderThan(System.currentTimeMillis())
        .deleteWith(deletedFiles::add)
        .commit();
    assertThat(deletedFiles).isEqualTo(ImmutableSet.of(snapshotA.manifestListLocation()));
  }

  @Test
  public void testCleanupWhenBranchOnMainAgedOff() {
    table.newAppend().appendFile(FILE_A).commit();
    String branch = "test";
    long branchAgeMs = 20;
    table
        .manageSnapshots()
        .createBranch(branch)
        .setMaxRefAgeMs(branch, branchAgeMs)
        .setMinSnapshotsToKeep(branch, 1)
        .commit();
    long currentTime = System.currentTimeMillis();
    Snapshot snapshotA = table.currentSnapshot();
    table.newDelete().deleteFile(FILE_A).commit();
    Snapshot snapshotDeleteA = table.currentSnapshot();
    table.newAppend().appendFile(FILE_B).commit();

    Set<String> deletedFiles = Sets.newHashSet();
    waitUntilAfter(currentTime + branchAgeMs);

    removeSnapshots(table)
        .deleteWith(deletedFiles::add)
        .expireOlderThan(System.currentTimeMillis())
        .commit();

    Set<String> expectedDeletedFiles =
        ImmutableSet.of(
            snapshotA.manifestListLocation(),
            snapshotDeleteA.manifestListLocation(),
            Iterables.getOnlyElement(snapshotA.allManifests(table.io())).path(),
            Iterables.getOnlyElement(snapshotDeleteA.allManifests(table.io())).path(),
            FILE_A.location());
    assertThat(deletedFiles).isEqualTo(expectedDeletedFiles);
  }

  private Set<String> manifestPaths(Snapshot snapshot, FileIO io) {
    return snapshot.allManifests(io).stream().map(ManifestFile::path).collect(Collectors.toSet());
  }

  private RemoveSnapshots removeSnapshots(Table table) {
    RemoveSnapshots removeSnapshots = (RemoveSnapshots) table.expireSnapshots();
    return (RemoveSnapshots) removeSnapshots.withIncrementalCleanup(incrementalCleanup);
  }

  @Test
  public void testCleanupLevelAll() {
    table.newAppend().appendFile(FILE_A).commit();
    Snapshot firstSnapshot = table.currentSnapshot();
    table.newDelete().deleteFile(FILE_A).commit();
    Snapshot secondSnapshot = table.currentSnapshot();
    table.newAppend().appendFile(FILE_B).commit();
    long tAfterCommits = waitUntilAfter(table.currentSnapshot().timestampMillis());

    Set<String> deletedFiles = Sets.newHashSet();

    table
        .expireSnapshots()
        .cleanupLevel(ExpireSnapshots.CleanupLevel.ALL)
        .expireOlderThan(tAfterCommits)
        .deleteWith(deletedFiles::add)
        .commit();

    assertThat(deletedFiles)
        .as("CleanupLevel.ALL should delete both metadata and data files")
        .containsExactlyInAnyOrder(
            firstSnapshot.manifestListLocation(),
            firstSnapshot.allManifests(table.io()).get(0).path(),
            secondSnapshot.manifestListLocation(),
            secondSnapshot.allManifests(table.io()).get(0).path(),
            FILE_A.location());
  }

  @Test
  public void testCleanupLevelMetadataOnly() {
    table.newAppend().appendFile(FILE_A).commit();
    Snapshot firstSnapshot = table.currentSnapshot();
    table.newDelete().deleteFile(FILE_A).commit();
    Snapshot secondSnapshot = table.currentSnapshot();
    table.newAppend().appendFile(FILE_B).commit();
    long tAfterCommits = waitUntilAfter(table.currentSnapshot().timestampMillis());

    Set<String> deletedFiles = Sets.newHashSet();

    table
        .expireSnapshots()
        .cleanupLevel(ExpireSnapshots.CleanupLevel.METADATA_ONLY)
        .expireOlderThan(tAfterCommits)
        .deleteWith(deletedFiles::add)
        .commit();

    assertThat(deletedFiles)
        .as("CleanupLevel.METADATA_ONLY should delete only metadata files")
        .containsExactlyInAnyOrder(
            firstSnapshot.manifestListLocation(),
            firstSnapshot.allManifests(table.io()).get(0).path(),
            secondSnapshot.manifestListLocation(),
            secondSnapshot.allManifests(table.io()).get(0).path());
  }

  @Test
  public void testCleanupLevelNone() {
    table.newAppend().appendFile(FILE_A).commit();
    Snapshot firstSnapshot = table.currentSnapshot();
    table.newDelete().deleteFile(FILE_A).commit();
    Snapshot secondSnapshot = table.currentSnapshot();
    table.newAppend().appendFile(FILE_B).commit();
    long tAfterCommits = waitUntilAfter(table.currentSnapshot().timestampMillis());

    Set<String> deletedFiles = Sets.newHashSet();

    table
        .expireSnapshots()
        .cleanupLevel(ExpireSnapshots.CleanupLevel.NONE)
        .expireOlderThan(tAfterCommits)
        .deleteWith(deletedFiles::add)
        .commit();

    assertThat(table.snapshot(firstSnapshot.snapshotId()))
        .as("First snapshot metadata should be removed even with CleanupLevel.NONE")
        .isNull();
    assertThat(table.snapshot(secondSnapshot.snapshotId()))
        .as("Second snapshot metadata should be removed even with CleanupLevel.NONE")
        .isNull();

    assertThat(deletedFiles).as("CleanupLevel.NONE should not delete any files").isEmpty();
  }

  @Test
  public void testCleanExpiredFilesAPI() {
    table.newAppend().appendFile(FILE_A).commit();
    Snapshot firstSnapshot = table.currentSnapshot();
    waitUntilAfter(firstSnapshot.timestampMillis());

    table.newAppend().appendFile(FILE_B).commit();
    long tAfterCommits = waitUntilAfter(table.currentSnapshot().timestampMillis());

    Set<String> deletedFiles = Sets.newHashSet();

    // Use deprecated cleanExpiredFiles(false) - should map to CleanupLevel.NONE
    table
        .expireSnapshots()
        .cleanExpiredFiles(false)
        .expireOlderThan(tAfterCommits)
        .deleteWith(deletedFiles::add)
        .commit();

    assertThat(deletedFiles)
        .as("Deprecated cleanExpiredFiles(false) should behave like CleanupLevel.NONE")
        .isEmpty();
  }

  @Test
  public void testCannotSetCleanExpiredFilesAndCleanupLevelTogether() {
    // Setting cleanExpiredFiles after cleanupLevel should fail
    assertThatThrownBy(
            () ->
                table
                    .expireSnapshots()
                    .cleanupLevel(ExpireSnapshots.CleanupLevel.METADATA_ONLY)
                    .cleanExpiredFiles(false))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining(
            "Cannot set cleanExpiredFiles when cleanupLevel has already been set");

    // Setting cleanupLevel after cleanExpiredFiles should also fail
    assertThatThrownBy(
            () ->
                table
                    .expireSnapshots()
                    .cleanExpiredFiles(false)
                    .cleanupLevel(ExpireSnapshots.CleanupLevel.METADATA_ONLY))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining(
            "Cannot set cleanupLevel to %s when cleanExpiredFiles was explicitly set to false",
            ExpireSnapshots.CleanupLevel.METADATA_ONLY);
  }

  @Test
  public void testCanOverrideCleanExpiredFilesWithCleanupLevel() {
    table.newAppend().appendFile(FILE_A).commit();
    Snapshot firstSnapshot = table.currentSnapshot();
    table.newDelete().deleteFile(FILE_A).commit();
    Snapshot secondSnapshot = table.currentSnapshot();
    table.newAppend().appendFile(FILE_B).commit();
    long tAfterCommits = waitUntilAfter(table.currentSnapshot().timestampMillis());

    Set<String> deletedFiles = Sets.newHashSet();

    // Setting cleanExpiredFiles(true) first, then overriding with cleanupLevel should work
    // because cleanExpiredFiles(true) doesn't create a conflicting intention
    table
        .expireSnapshots()
        .cleanExpiredFiles(true) // This sets cleanupLevel to ALL
        .cleanupLevel(
            ExpireSnapshots.CleanupLevel.METADATA_ONLY) // This should override to METADATA_ONLY
        .expireOlderThan(tAfterCommits)
        .deleteWith(deletedFiles::add)
        .commit();

    assertThat(deletedFiles)
        .as("Should only delete metadata files when overridden to METADATA_ONLY")
        .containsExactlyInAnyOrder(
            firstSnapshot.manifestListLocation(),
            firstSnapshot.allManifests(table.io()).get(0).path(),
            secondSnapshot.manifestListLocation(),
            secondSnapshot.allManifests(table.io()).get(0).path());

    // FILE_A should NOT be deleted because cleanupLevel was overridden to METADATA_ONLY
    assertThat(deletedFiles).doesNotContain(FILE_A.location());
  }

  @Test
  public void testCleanupLevelNullValidation() {
    assertThatThrownBy(() -> table.expireSnapshots().cleanupLevel(null))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("Invalid cleanup level: null");
  }

  @Test
  void expireDoesNotDeletePuffinFileSharedByLiveDeletionVectors() {
    assumeThat(formatVersion).as("Deletion vectors require V3 or later").isGreaterThanOrEqualTo(3);

    table.newAppend().appendFile(FILE_A).appendFile(FILE_B).commit();

    // one Puffin file with deletion vectors for FILE_A and FILE_B
    String sharedPuffinPath = "/path/to/shared-dvs-" + UUID.randomUUID() + ".puffin";
    DeleteFile dvA = deletionVector(sharedPuffinPath, FILE_A, 4L);
    DeleteFile dvB = deletionVector(sharedPuffinPath, FILE_B, 44L);
    table.newRowDelta().addDeletes(dvA).addDeletes(dvB).commit();

    // replace FILE_A's deletion vector; FILE_B's stays in the shared Puffin file
    DeleteFile newDvA =
        deletionVector("/path/to/new-dv-" + UUID.randomUUID() + ".puffin", FILE_A, 4L);
    table
        .newRowDelta()
        .validateFromSnapshot(table.currentSnapshot().snapshotId())
        .removeDeletes(dvA)
        .addDeletes(newDvA)
        .commit();

    table.newAppend().appendFile(FILE_C).commit();

    long tAfterCommits = waitUntilAfter(table.currentSnapshot().timestampMillis());

    Set<String> deletedFiles = Sets.newHashSet();
    removeSnapshots(table).expireOlderThan(tAfterCommits).deleteWith(deletedFiles::add).commit();

    assertThat(table.snapshots()).hasSize(1);
    assertThat(deletedFiles)
        .as("Puffin file with a live deletion vector must not be deleted")
        .doesNotContain(sharedPuffinPath);
  }

  @Test
  void expireDeletesPuffinFileWhenAllSharedDeletionVectorsReplaced() {
    assumeThat(formatVersion).as("Deletion vectors require V3 or later").isGreaterThanOrEqualTo(3);

    table.newAppend().appendFile(FILE_A).appendFile(FILE_B).commit();

    String sharedPuffinPath = "/path/to/shared-dvs-" + UUID.randomUUID() + ".puffin";
    DeleteFile dvA = deletionVector(sharedPuffinPath, FILE_A, 4L);
    DeleteFile dvB = deletionVector(sharedPuffinPath, FILE_B, 44L);
    table.newRowDelta().addDeletes(dvA).addDeletes(dvB).commit();

    DeleteFile newDvA =
        deletionVector("/path/to/new-dv-a-" + UUID.randomUUID() + ".puffin", FILE_A, 4L);
    DeleteFile newDvB =
        deletionVector("/path/to/new-dv-b-" + UUID.randomUUID() + ".puffin", FILE_B, 4L);
    table
        .newRowDelta()
        .validateFromSnapshot(table.currentSnapshot().snapshotId())
        .removeDeletes(dvA)
        .removeDeletes(dvB)
        .addDeletes(newDvA)
        .addDeletes(newDvB)
        .commit();

    table.newAppend().appendFile(FILE_C).commit();

    long tAfterCommits = waitUntilAfter(table.currentSnapshot().timestampMillis());

    Set<String> deletedFiles = Sets.newHashSet();
    removeSnapshots(table).expireOlderThan(tAfterCommits).deleteWith(deletedFiles::add).commit();

    assertThat(table.snapshots()).hasSize(1);
    assertThat(deletedFiles).contains(sharedPuffinPath);
  }

  private DeleteFile equalityDelete(String path, int fieldId) {
    return FileMetadata.deleteFileBuilder(table.spec())
        .ofEqualityDeletes(fieldId)
        .withPath(path)
        .withFileSizeInBytes(10)
        .withPartitionPath("data_bucket=0")
        .withRecordCount(1)
        .build();
  }

  private DeleteFile deletionVector(String puffinPath, DataFile dataFile, long contentOffset) {
    return FileMetadata.deleteFileBuilder(table.spec())
        .ofPositionDeletes()
        .withPath(puffinPath)
        .withFileSizeInBytes(100L)
        .withPartition(dataFile.partition())
        .withRecordCount(1L)
        .withReferencedDataFile(dataFile.location())
        .withContentOffset(contentOffset)
        .withContentSizeInBytes(40L)
        .build();
  }

  @Test
  void readManifestsProjectsManifestContent() throws IOException {
    assumeThat(formatVersion)
        .as("Delete files are only supported in V2 and later")
        .isGreaterThanOrEqualTo(2);

    table.newAppend().appendFile(FILE_A).commit();
    table.newRowDelta().addDeletes(fileADeletes()).commit();

    Snapshot snapshot = table.currentSnapshot();
    Map<String, ManifestContent> expected =
        snapshot.allManifests(table.io()).stream()
            .collect(Collectors.toMap(ManifestFile::path, ManifestFile::content));
    assertThat(expected).containsValue(ManifestContent.DELETES);

    FileCleanupStrategy cleanup =
        incrementalCleanup
            ? new IncrementalFileCleanup(table.io(), null, null, null)
            : new ReachableFileCleanup(table.io(), null, null, null);

    Map<String, ManifestContent> actual = Maps.newHashMap();
    try (CloseableIterable<ManifestFile> manifests = cleanup.readManifests(snapshot)) {
      for (ManifestFile manifest : manifests) {
        actual.put(manifest.path(), manifest.content());
      }
    }

    assertThat(actual).isEqualTo(expected);
  }

  private StatisticsFile writeStatsFile(
      long snapshotId, long snapshotSequenceNumber, String statsLocation, FileIO fileIO)
      throws IOException {
    try (PuffinWriter puffinWriter = Puffin.write(fileIO.newOutputFile(statsLocation)).build()) {
      puffinWriter.add(
          new Blob(
              "some-blob-type",
              ImmutableList.of(1),
              snapshotId,
              snapshotSequenceNumber,
              ByteBuffer.wrap("blob content".getBytes(StandardCharsets.UTF_8))));
      puffinWriter.finish();

      return new GenericStatisticsFile(
          snapshotId,
          statsLocation,
          puffinWriter.fileSize(),
          puffinWriter.footerSize(),
          puffinWriter.writtenBlobsMetadata().stream()
              .map(GenericBlobMetadata::from)
              .collect(ImmutableList.toImmutableList()));
    }
  }

  private StatisticsFile reuseStatsFile(long snapshotId, StatisticsFile statisticsFile) {
    return new GenericStatisticsFile(
        snapshotId,
        statisticsFile.path(),
        statisticsFile.fileSizeInBytes(),
        statisticsFile.fileFooterSizeInBytes(),
        statisticsFile.blobMetadata());
  }

  private void commitStats(Table table, StatisticsFile statisticsFile) {
    table.updateStatistics().setStatistics(statisticsFile).commit();
  }

  private String statsFileLocation(String tableLocation) {
    String statsFileName = "stats-file-" + UUID.randomUUID();
    return tableLocation + "/metadata/" + statsFileName;
  }

  private static PartitionStatisticsFile writePartitionStatsFile(
      long snapshotId, String statsLocation, FileIO fileIO) {
    PositionOutputStream positionOutputStream;
    try {
      positionOutputStream = fileIO.newOutputFile(statsLocation).create();
      positionOutputStream.close();
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }

    return ImmutableGenericPartitionStatisticsFile.builder()
        .snapshotId(snapshotId)
        .fileSizeInBytes(42L)
        .path(statsLocation)
        .build();
  }

  private static PartitionStatisticsFile reusePartitionStatsFile(
      long snapshotId, PartitionStatisticsFile statisticsFile) {
    return ImmutableGenericPartitionStatisticsFile.builder()
        .path(statisticsFile.path())
        .fileSizeInBytes(statisticsFile.fileSizeInBytes())
        .snapshotId(snapshotId)
        .build();
  }

  private static void commitPartitionStats(Table table, PartitionStatisticsFile statisticsFile) {
    table.updatePartitionStatistics().setPartitionStatistics(statisticsFile).commit();
  }

  @Test
  public void testAppendOnlyManifestsNotScannedDuringCleanup() {
    assumeThat(incrementalCleanup).isTrue();

    TestTables.LocalFileIO spyFileIO = Mockito.spy(new TestTables.LocalFileIO());
    String tableName = "testAppendOnlyManifests";
    Table testTable =
        TestTables.create(
            tableDir,
            tableName,
            SCHEMA,
            SPEC,
            SortOrder.unsorted(),
            formatVersion,
            new TestTables.TestTableOperations(tableName, tableDir, spyFileIO));

    testTable.newAppend().appendFile(FILE_A).commit();
    Snapshot firstSnapshot = testTable.currentSnapshot();

    Set<String> appendOnlyManifestPaths =
        firstSnapshot.allManifests(testTable.io()).stream()
            .map(ManifestFile::path)
            .collect(Collectors.toSet());

    waitUntilAfter(firstSnapshot.timestampMillis());

    testTable.newAppend().appendFile(FILE_B).commit();
    long tAfterCommits = waitUntilAfter(testTable.currentSnapshot().timestampMillis());

    Mockito.clearInvocations(spyFileIO);

    Set<String> deletedFiles = Sets.newHashSet();
    removeSnapshots(testTable)
        .expireOlderThan(tAfterCommits)
        .deleteWith(deletedFiles::add)
        .commit();

    assertThat(deletedFiles).containsExactly(firstSnapshot.manifestListLocation());

    appendOnlyManifestPaths.forEach(
        path -> Mockito.verify(spyFileIO, Mockito.never()).newInputFile(path));
  }
}
