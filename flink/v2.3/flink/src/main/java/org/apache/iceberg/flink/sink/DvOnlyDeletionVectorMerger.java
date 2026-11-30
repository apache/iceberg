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
package org.apache.iceberg.flink.sink;

import java.util.ArrayDeque;
import java.util.Arrays;
import java.util.Collection;
import java.util.Deque;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutorService;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SnapshotChanges;
import org.apache.iceberg.SnapshotSummary;
import org.apache.iceberg.Table;
import org.apache.iceberg.data.BaseDeleteLoader;
import org.apache.iceberg.data.DeleteLoader;
import org.apache.iceberg.deletes.PositionDeleteIndex;
import org.apache.iceberg.flink.maintenance.operator.DeletionVectorHelper;
import org.apache.iceberg.flink.maintenance.operator.DeletionVectorHelper.FilePositions;
import org.apache.iceberg.flink.maintenance.operator.SerializedEqualityValues;
import org.apache.iceberg.io.DeleteWriteResult;
import org.apache.iceberg.io.OutputFileFactory;
import org.apache.iceberg.io.WriteResult;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableList;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableSet;
import org.apache.iceberg.relocated.com.google.common.collect.Iterables;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.relocated.com.google.common.collect.Sets;
import org.apache.iceberg.util.ContentFileUtil;
import org.apache.iceberg.util.StructLikeWrapper;
import org.apache.iceberg.util.Tasks;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

class DvOnlyDeletionVectorMerger {

  private static final Logger LOG = LoggerFactory.getLogger(DvOnlyDeletionVectorMerger.class);

  /** Data files whose vectors end up in the same Puffin file when they are written again. */
  private static final int WRITE_BATCH_SIZE = 1000;

  private final Table table;
  private final String branch;
  private final Set<Integer> equalityFieldIds;
  private final DeletionVectorHelper deletionVectorHelper;
  private final DeleteLoader deleteLoader;
  private final OutputFileFactory fileFactory;
  private final ExecutorService workerPool;

  DvOnlyDeletionVectorMerger(
      Table table,
      String branch,
      Set<Integer> equalityFieldIds,
      OutputFileFactory fileFactory,
      ExecutorService workerPool) {
    this.table = table;
    this.branch = branch;
    this.equalityFieldIds = equalityFieldIds;
    this.deletionVectorHelper = new DeletionVectorHelper(table);
    this.deleteLoader = new BaseDeleteLoader(deleteFile -> table.io().newInputFile(deleteFile));
    this.fileFactory = fileFactory;
    this.workerPool = workerPool;
  }

  /**
   * Computes the deletion vectors to commit for one checkpoint. The table has to be refreshed by
   * the caller, since the result is only valid against the state it was computed from.
   *
   * @param result the files of the checkpoint, as written by {@link
   *     DvOnlyDeletionVectorWriterOperator}
   * @param baselineSnapshotId snapshot the deletes were resolved against, or null when the branch
   *     had none; has to be an ancestor of the branch head
   */
  Change merge(WriteResult result, Long baselineSnapshotId) {
    Snapshot head = table.snapshot(branch);
    Rewrites rewrites = rewritesSince(baselineSnapshotId, head);
    CheckpointVectors checkpoint = CheckpointVectors.of(result);
    Map<String, DeleteFile> vectors = checkpoint.vectors();

    Map<String, DeleteFile> attached =
        deletionVectorHelper.collectExistingDVs(
            head,
            Maps.transformValues(
                vectors, vector -> FilePositions.forPartition(vector.specId(), vector.partition())),
            workerPool);
    Set<String> affected =
        vectors.keySet().stream()
            .filter(path -> rewrites.wasRemoved(path) || checkpoint.isStale(path, attached))
            .collect(Collectors.toSet());

    Map<String, FilePositions> positionsByFile = addedPositions(checkpoint, affected);
    Set<String> removedTargets =
        Sets.intersection(affected, rewrites.removedPaths()).immutableCopy();
    if (!removedTargets.isEmpty()) {
      resolveAgain(removedTargets, positionsByFile, rewrites);
    }

    attached.putAll(
        deletionVectorHelper.collectExistingDVs(
            head,
            Maps.filterKeys(positionsByFile, path -> !vectors.containsKey(path)),
            workerPool));

    return new Change(
        snapshotIdOf(head), result, checkpoint, affected, write(positionsByFile, attached));
  }

  /**
   * Rebases the deletion vectors of one checkpoint onto the commits this sink made since the
   * baseline, without reading the delete manifests of the whole table. A vector stays as it was
   * written unless one of those commits changed the vector of its data file, in which case its
   * positions are merged with the vector that commit left.
   *
   * <p>Only applies while every snapshot since the baseline was committed by this sink. Those
   * commits never remove data files, and each of them replaced the vector it found with a superset,
   * so the vector they leave is the one the data file carries at the head.
   *
   * @param result the files of the checkpoint, as written by {@link
   *     DvOnlyDeletionVectorWriterOperator}
   * @param baselineSnapshotId snapshot the deletes were resolved against, or null when the branch
   *     had none; has to be an ancestor of the branch head
   * @param ownCommit tells whether a snapshot was committed by this sink
   * @return the deletion vectors to commit, validated from the branch head, or null when the branch
   *     is empty, the checkpoint has no deletion vectors or another writer committed since the
   *     baseline
   */
  Change rebaseOnOwnCommits(
      WriteResult result, Long baselineSnapshotId, Predicate<Snapshot> ownCommit) {
    Snapshot head = table.snapshot(branch);
    if (head == null || result.deleteFiles().length == 0) {
      return null;
    }

    List<Snapshot> since = SinkUtil.snapshotsSince(table, head, baselineSnapshotId);
    if (!since.stream().allMatch(ownCommit)) {
      return null;
    }

    CheckpointVectors checkpoint = CheckpointVectors.of(result);
    Map<String, DeleteFile> current = vectorsCommittedFor(since, checkpoint.vectors().keySet());
    Set<String> stale =
        current.keySet().stream()
            .filter(path -> checkpoint.isStale(path, current))
            .collect(Collectors.toSet());
    if (!stale.isEmpty()) {
      LOG.info(
          "Rebased {} of {} deletion vector(s) onto {} commit(s) of this sink to branch '{}' of "
              + "table {}",
          stale.size(),
          checkpoint.vectors().size(),
          since.size(),
          branch,
          table.name());
    }

    Map<String, FilePositions> positionsByFile = addedPositions(checkpoint, stale);
    return new Change(
        head.snapshotId(), result, checkpoint, stale, write(positionsByFile, current));
  }

  // The vector each data file was left with by the given snapshots, applied oldest first.
  private Map<String, DeleteFile> vectorsCommittedFor(
      List<Snapshot> snapshots, Set<String> dataFilePaths) {
    Map<String, DeleteFile> committed = Maps.newHashMap();
    for (Snapshot snapshot : snapshots) {
      if (SinkUtil.summaryCount(snapshot, SnapshotSummary.ADDED_DELETE_FILES_PROP) == 0) {
        continue;
      }

      SnapshotChanges changes =
          SnapshotChanges.builderFor(table).snapshot(snapshot).executeWith(workerPool).build();
      for (DeleteFile deleteFile : changes.addedDeleteFiles()) {
        if (ContentFileUtil.isDV(deleteFile)
            && dataFilePaths.contains(deleteFile.referencedDataFile())) {
          committed.put(deleteFile.referencedDataFile(), deleteFile);
        }
      }
    }

    return committed;
  }

  private Collection<DeleteWriteResult> write(
      Map<String, FilePositions> positionsByFile, Map<String, DeleteFile> attached) {
    Queue<DeleteWriteResult> written = new ConcurrentLinkedQueue<>();
    Tasks.foreach(Iterables.partition(positionsByFile.keySet(), WRITE_BATCH_SIZE))
        .stopOnFailure()
        .throwFailureWhenFinished()
        .executeWith(workerPool)
        .run(
            batch -> {
              Map<String, FilePositions> batchPositions =
                  Maps.newHashMapWithExpectedSize(batch.size());
              for (String path : batch) {
                batchPositions.put(path, positionsByFile.get(path));
              }

              written.add(deletionVectorHelper.write(fileFactory, batchPositions, attached));
            });
    return written;
  }

  private static Long snapshotIdOf(Snapshot snapshot) {
    return snapshot != null ? snapshot.snapshotId() : null;
  }

  // The positions the checkpoint adds to each of the given data files.
  private Map<String, FilePositions> addedPositions(
      CheckpointVectors checkpoint, Set<String> dataFilePaths) {
    Map<String, FilePositions> positionsByFile = Maps.newConcurrentMap();
    Tasks.foreach(dataFilePaths)
        .stopOnFailure()
        .throwFailureWhenFinished()
        .executeWith(workerPool)
        .run(
            path ->
                positionsByFile.put(
                    path,
                    addedPositions(
                        checkpoint.vectors().get(path), checkpoint.replaced().get(path))));
    return positionsByFile;
  }

  // The positions the checkpoint adds: the vector it wrote minus the one it replaces.
  private FilePositions addedPositions(DeleteFile vector, DeleteFile previous) {
    PositionDeleteIndex previousPositions = previous != null ? loadVector(previous) : null;
    FilePositions file = FilePositions.forPartition(vector.specId(), vector.partition());
    loadVector(vector)
        .forEach(
            position -> {
              if (previousPositions == null || !previousPositions.isDeleted(position)) {
                file.add(position);
              }
            });
    return file;
  }

  private PositionDeleteIndex loadVector(DeleteFile vector) {
    return deleteLoader.loadPositionDeletes(ImmutableList.of(vector), vector.referencedDataFile());
  }

  private Rewrites rewritesSince(Long baselineSnapshotId, Snapshot head) {
    Rewrites rewrites = new Rewrites();
    if (head == null) {
      return rewrites;
    }

    Preconditions.checkState(
        SinkUtil.isTraceable(table, head, baselineSnapshotId),
        "Snapshot %s the deletes were resolved against is no longer an ancestor of branch '%s' of "
            + "table %s",
        baselineSnapshotId,
        branch,
        table.name());

    for (Snapshot snapshot : SinkUtil.snapshotsSince(table, head, baselineSnapshotId)) {
      if (SinkUtil.summaryCount(snapshot, SnapshotSummary.DELETED_FILES_PROP) == 0) {
        continue;
      }

      SnapshotChanges changes =
          SnapshotChanges.builderFor(table).snapshot(snapshot).executeWith(workerPool).build();
      for (DataFile file : changes.removedDataFiles()) {
        rewrites.recordRemoval(file, snapshot.snapshotId());
      }

      rewrites.recordAdded(snapshot.snapshotId(), Lists.newArrayList(changes.addedDataFiles()));
    }

    return rewrites;
  }

  private void resolveAgain(
      Set<String> removedTargets, Map<String, FilePositions> positionsByFile, Rewrites rewrites) {
    Map<String, FilePositions> positionsByRemoved = Maps.newHashMap();
    for (String path : removedTargets) {
      positionsByRemoved.put(path, positionsByFile.remove(path));
    }

    Map<String, Set<SerializedEqualityValues>> keysByRemoved = Maps.newConcurrentMap();
    Tasks.foreach(removedTargets)
        .stopOnFailure()
        .throwFailureWhenFinished()
        .executeWith(workerPool)
        .run(
            path ->
                keysByRemoved.put(
                    path, collectKeys(rewrites.removedFile(path), positionsByRemoved.get(path))));

    Map<String, DataFile> replacements = Maps.newLinkedHashMap();
    Map<String, Set<SerializedEqualityValues>> keysByReplacement = Maps.newHashMap();
    long keyCount = 0;
    for (String path : removedTargets) {
      Set<SerializedEqualityValues> keys = keysByRemoved.get(path);
      keyCount += keys.size();
      if (keys.isEmpty()) {
        continue;
      }

      for (DataFile replacement : replacementsOf(rewrites.removedFile(path), rewrites)) {
        replacements.put(replacement.location(), replacement);
        keysByReplacement
            .computeIfAbsent(replacement.location(), location -> Sets.newHashSet())
            .addAll(keys);
      }
    }

    Map<String, FilePositions> matchedByReplacement = Maps.newConcurrentMap();
    Tasks.foreach(replacements.values())
        .stopOnFailure()
        .throwFailureWhenFinished()
        .executeWith(workerPool)
        .run(
            replacement -> {
              Set<SerializedEqualityValues> keys = keysByReplacement.get(replacement.location());
              FilePositions file =
                  FilePositions.forPartition(replacement.specId(), replacement.partition());
              newReader()
                  .read(
                      replacement,
                      ImmutableList.of(),
                      entry -> {
                        if (keys.contains(entry.key())) {
                          file.add(entry.position().position());
                        }
                      });

              if (!file.positions().isEmpty()) {
                matchedByReplacement.put(replacement.location(), file);
              }
            });

    long resolved = 0;
    for (Map.Entry<String, FilePositions> matched : matchedByReplacement.entrySet()) {
      resolved += matched.getValue().positions().getLongCardinality();
      positionsByFile.merge(
          matched.getKey(),
          matched.getValue(),
          (current, added) -> {
            current.positions().or(added.positions());
            return current;
          });
    }

    LOG.info(
        "Resolved again the deletes of {} key(s) aimed at {} data file(s) that left branch '{}' of "
            + "table {}: read {} replacement(s), which removed {} row(s)",
        keyCount,
        removedTargets.size(),
        branch,
        table.name(),
        replacements.size(),
        resolved);
  }

  private List<DataFile> replacementsOf(DataFile removedFile, Rewrites rewrites) {
    List<DataFile> replacements = Lists.newArrayList();
    Set<String> visited = Sets.newHashSet(removedFile.location());
    Deque<DataFile> toTrace = new ArrayDeque<>();
    toTrace.add(removedFile);
    while (!toTrace.isEmpty()) {
      DataFile traced = toTrace.poll();
      for (DataFile added : rewrites.addedInRemovalOf(traced.location())) {
        if (!mayHoldRowsOf(added, traced) || !visited.add(added.location())) {
          continue;
        }

        if (rewrites.wasRemoved(added.location())) {
          toTrace.add(added);
        } else {
          replacements.add(added);
        }
      }
    }

    return replacements;
  }

  private boolean mayHoldRowsOf(DataFile added, DataFile removedFile) {
    if (added.specId() != removedFile.specId()) {
      return true;
    }

    StructLikeWrapper partition =
        StructLikeWrapper.forType(table.specs().get(added.specId()).partitionType());
    return partition.copyFor(added.partition()).equals(partition.copyFor(removedFile.partition()));
  }

  private PkIndexFileReader newReader() {
    // The reader serializes keys through a shared buffer, so each task needs one of its own.
    return new PkIndexFileReader(table, equalityFieldIds);
  }

  private Set<SerializedEqualityValues> collectKeys(DataFile removedFile, FilePositions positions) {
    Set<SerializedEqualityValues> keys = Sets.newHashSet();
    try {
      newReader()
          .read(
              removedFile,
              ImmutableList.of(),
              entry -> {
                if (positions.positions().contains(entry.position().position())) {
                  keys.add(entry.key());
                }
              });
    } catch (RuntimeException e) {
      throw new IllegalStateException(
          String.format(
              "Cannot resolve again the deletes aimed at data file %s, which left branch '%s' of "
                  + "table %s after the deletes were resolved: the file is no longer readable",
              removedFile.location(), branch, table.name()),
          e);
    }

    return keys;
  }

  private static class Rewrites {
    private final Map<String, DataFile> removed = Maps.newHashMap();
    private final Map<String, Long> removedBy = Maps.newHashMap();
    private final Map<Long, List<DataFile>> addedBy = Maps.newHashMap();

    void recordRemoval(DataFile file, long snapshotId) {
      removed.put(file.location(), file);
      removedBy.put(file.location(), snapshotId);
    }

    void recordAdded(long snapshotId, List<DataFile> files) {
      addedBy.put(snapshotId, files);
    }

    Set<String> removedPaths() {
      return removedBy.keySet();
    }

    boolean wasRemoved(String path) {
      return removedBy.containsKey(path);
    }

    DataFile removedFile(String path) {
      return removed.get(path);
    }

    List<DataFile> addedInRemovalOf(String path) {
      return addedBy.getOrDefault(removedBy.get(path), ImmutableList.of());
    }
  }

  /**
   * The deletion vectors a checkpoint wrote, by data file, and the vectors they replace.
   *
   * @param vectors the vector written for each data file
   * @param replaced the vector each data file carried when the checkpoint wrote its own, if any
   */
  private record CheckpointVectors(
      Map<String, DeleteFile> vectors, Map<String, DeleteFile> replaced) {

    static CheckpointVectors of(WriteResult result) {
      Preconditions.checkState(
          Arrays.stream(result.deleteFiles()).allMatch(ContentFileUtil::isDV),
          "Expected deletion vectors only, but found other delete files");
      return new CheckpointVectors(
          Maps.uniqueIndex(Arrays.asList(result.deleteFiles()), DeleteFile::referencedDataFile),
          Maps.uniqueIndex(
              Arrays.asList(result.rewrittenDeleteFiles()), DeleteFile::referencedDataFile));
    }

    /** Whether a data file carries another vector than the one the checkpoint replaced. */
    boolean isStale(String dataFilePath, Map<String, DeleteFile> attached) {
      DeleteFile expected = replaced.get(dataFilePath);
      DeleteFile actual = attached.get(dataFilePath);
      if (expected == null || actual == null) {
        return expected != actual;
      }

      return !expected.location().equals(actual.location())
          || !Objects.equals(expected.contentOffset(), actual.contentOffset());
    }
  }

  /**
   * The deletion vectors to commit for one checkpoint and the snapshot to validate the commit from.
   * Vectors of the checkpoint that are still valid are committed as they were written; the others
   * were merged again and are listed in {@link #writtenFiles()}.
   */
  static class Change {
    private final Long validateFromSnapshotId;
    private final List<DeleteFile> deletionVectors;
    private final List<DeleteFile> replacedDeletionVectors;
    private final Set<String> writtenFiles;
    private final Set<String> obsoleteFiles;

    private Change(
        Long validateFromSnapshotId,
        WriteResult result,
        CheckpointVectors checkpoint,
        Set<String> mergedAgain,
        Collection<DeleteWriteResult> written) {
      Map<String, DeleteFile> reused =
          Maps.filterKeys(checkpoint.vectors(), path -> !mergedAgain.contains(path));
      List<DeleteFile> newDeletionVectors =
          written.stream()
              .flatMap(writeResult -> writeResult.deleteFiles().stream())
              .collect(Collectors.toList());
      this.validateFromSnapshotId = validateFromSnapshotId;
      this.deletionVectors = Lists.newArrayList(reused.values());
      this.deletionVectors.addAll(newDeletionVectors);
      this.replacedDeletionVectors =
          reused.keySet().stream()
              .map(checkpoint.replaced()::get)
              .filter(Objects::nonNull)
              .collect(Collectors.toList());
      written.forEach(
          writeResult -> replacedDeletionVectors.addAll(writeResult.rewrittenDeleteFiles()));
      this.writtenFiles =
          newDeletionVectors.stream().map(DeleteFile::location).collect(Collectors.toSet());

      Set<String> keptFiles =
          reused.values().stream().map(DeleteFile::location).collect(Collectors.toSet());
      this.obsoleteFiles =
          Arrays.stream(result.deleteFiles())
              .map(DeleteFile::location)
              .filter(location -> !keptFiles.contains(location))
              .collect(Collectors.toSet());
    }

    static Change asWritten(WriteResult result, Long baselineSnapshotId) {
      return new Change(
          baselineSnapshotId,
          result,
          CheckpointVectors.of(result),
          ImmutableSet.of(),
          ImmutableList.of());
    }

    Long validateFromSnapshotId() {
      return validateFromSnapshotId;
    }

    List<DeleteFile> deletionVectors() {
      return deletionVectors;
    }

    List<DeleteFile> replacedDeletionVectors() {
      return replacedDeletionVectors;
    }

    List<String> referencedDataFiles() {
      return Lists.transform(deletionVectors, DeleteFile::referencedDataFile);
    }

    Set<String> writtenFiles() {
      return writtenFiles;
    }

    Set<String> obsoleteFiles() {
      return obsoleteFiles;
    }
  }
}
