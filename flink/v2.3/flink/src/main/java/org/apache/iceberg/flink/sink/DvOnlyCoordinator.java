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

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.runtime.state.StateInitializationContext;
import org.apache.flink.runtime.state.StateSnapshotContext;
import org.apache.flink.streaming.api.connector.sink2.CommittableMessage;
import org.apache.flink.streaming.api.connector.sink2.CommittableMessageTypeInfo;
import org.apache.flink.streaming.api.connector.sink2.CommittableWithLineage;
import org.apache.flink.streaming.api.operators.AbstractStreamOperator;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.util.OutputTag;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataOperations;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SnapshotChanges;
import org.apache.iceberg.SnapshotSummary;
import org.apache.iceberg.Table;
import org.apache.iceberg.flink.TableLoader;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableList;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.relocated.com.google.common.collect.Sets;
import org.apache.iceberg.util.ThreadPools;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Decides, at every checkpoint, which data files the primary key index has to read and which ones
 * it has to forget. Runs with a parallelism of one, so that one view of the table drives every
 * shard of the index.
 *
 * <ul>
 *   <li>The first checkpoint requests every data file of the branch.
 *   <li>Later checkpoints only look at the snapshots committed since the one the index reflects.
 *       Commits of this sink are skipped, because the writer reports the rows it wrote. Files
 *       removed by anyone else, typically a compaction, are dropped, and files added by anyone
 *       else are read.
 *   <li>When that snapshot is no longer an ancestor of the branch, for instance because it expired,
 *       the index is rebuilt for a new generation and a {@link DvOnlyRecord.Type#CLEANUP} is
 *       broadcast on {@link #CLEANUP_STREAM}.
 * </ul>
 *
 * <p>Commits of this sink are recognized by the sink id rather than the job id, so that another
 * sink of the same job writing to the same branch is treated like any other writer.
 *
 * <p>The snapshot the index reflects is reported on {@link #BASELINE_STREAM} at every checkpoint,
 * so that {@link IcebergCommitter} can tell whether anything committed since invalidates the
 * deletes resolved against it.
 *
 * <p>Commands are emitted before the barrier is forwarded, or when the input ends, so they reach
 * the index ahead of the deletes resolved at the same point. They are idempotent, so replaying
 * them after a failure is harmless.
 */
class DvOnlyCoordinator extends AbstractStreamOperator<DvOnlyRecord>
    implements OneInputStreamOperator<CommittableMessage<SinkWriteResult>, DvOnlyRecord> {

  private static final Logger LOG = LoggerFactory.getLogger(DvOnlyCoordinator.class);

  static final OutputTag<CommittableMessage<SinkWriteResult>> BASELINE_STREAM =
      new OutputTag<>(
          "dv-only-baseline", CommittableMessageTypeInfo.of(SinkWriteResultSerializer::dvOnly));

  static final OutputTag<DvOnlyRecord> CLEANUP_STREAM =
      new OutputTag<>("dv-only-cleanup", TypeInformation.of(DvOnlyRecord.class));

  private static final ListStateDescriptor<DvOnlyIndexState> INDEX_STATE_DESCRIPTOR =
      new ListStateDescriptor<>("dvOnlyIndexState", TypeInformation.of(DvOnlyIndexState.class));

  private final TableLoader tableLoader;
  private final String branch;
  private final String sinkId;
  private final String keyFingerprint;
  private final int workerPoolSize;

  private transient Table table;
  private transient ExecutorService workerPool;
  private transient ListState<DvOnlyIndexState> indexState;

  private transient boolean built;

  /** Snapshot the index reflects, or null while the branch has none. */
  private transient Long baselineSnapshotId;

  /** Generation the index was last rebuilt for; every data file read is stamped with it. */
  private transient long generation;

  /** Last checkpoint of this sink seen committed to the branch. */
  private transient long committedCheckpointId;

  private transient boolean finished;

  DvOnlyCoordinator(
      TableLoader tableLoader,
      String branch,
      String sinkId,
      String keyFingerprint,
      int workerPoolSize) {
    this.tableLoader = tableLoader;
    this.branch = branch;
    this.sinkId = sinkId;
    this.keyFingerprint = keyFingerprint;
    this.workerPoolSize = workerPoolSize;
  }

  @Override
  public void initializeState(StateInitializationContext context) throws Exception {
    super.initializeState(context);
    indexState = context.getOperatorStateStore().getListState(INDEX_STATE_DESCRIPTOR);
    generation = 0L;
    committedCheckpointId = DvOnlyRecord.NO_CHECKPOINT;
    for (DvOnlyIndexState restored : indexState.get()) {
      built = restored.built();
      baselineSnapshotId = restored.baselineSnapshotId();
      generation = restored.generation();
      committedCheckpointId = restored.committedCheckpointId();

      // The index is keyed by serialized equality values, so an index built from other equality
      // fields than the ones currently configured can no longer match them.
      Preconditions.checkState(
          restored.keyFingerprint().equals(keyFingerprint),
          "The primary key index was built from equality fields [%s], but the sink is configured "
              + "with [%s]. Clear the job state and restart to rebuild the index.",
          restored.keyFingerprint(),
          keyFingerprint);
    }
  }

  @Override
  public void open() throws Exception {
    super.open();
    DvOnlyExecution.checkAligned(getContainingTask().getEnvironment().getJobConfiguration());
    if (!tableLoader.isOpen()) {
      tableLoader.open();
    }

    table = tableLoader.loadTable();
    workerPool =
        ThreadPools.newFixedThreadPool(
            "iceberg-dv-only-coordinator-pool-" + getRuntimeContext().getOperatorUniqueID(),
            workerPoolSize);
  }

  @Override
  public void snapshotState(StateSnapshotContext context) throws Exception {
    super.snapshotState(context);
    indexState.update(
        ImmutableList.of(
            new DvOnlyIndexState(
                built, baselineSnapshotId, generation, committedCheckpointId, keyFingerprint)));
  }

  @Override
  public void processElement(StreamRecord<CommittableMessage<SinkWriteResult>> element) {
    // The committables travel to the aggregator through the other branch of the topology. This
    // operator only consumes the stream to be driven by its checkpoint barriers.
  }

  @Override
  public void prepareSnapshotPreBarrier(long checkpointId) throws Exception {
    // Once the input ended every change has been reported, see finish().
    if (!finished) {
      updateIndex(checkpointId);
    }

    super.prepareSnapshotPreBarrier(checkpointId);
  }

  /**
   * Updates the index one last time when the input ends. The deletes of the last changes are
   * resolved while the downstream operators finish, and no further barrier arrives to trigger it.
   */
  @Override
  public void finish() throws Exception {
    updateIndex(DvOnlyExecution.END_OF_INPUT);
    finished = true;
    super.finish();
  }

  private void updateIndex(long checkpointId) {
    table.refresh();
    Snapshot head = table.snapshot(branch);
    if (!built) {
      indexBranch(head);
      built = true;
    } else if (!SinkUtil.isTraceable(table, head, baselineSnapshotId)) {
      LOG.warn(
          "Snapshot {} that the primary key index of table {} reflects is no longer an ancestor of "
              + "branch '{}', most likely because it expired. Rebuilding the index from the whole "
              + "branch.",
          baselineSnapshotId,
          table.name(),
          branch);
      rebuildIndex(head);
    } else if (head != null) {
      indexChanges(head);
    }

    baselineSnapshotId = head != null ? head.snapshotId() : null;

    // The deletes resolved now resolve against the index as of this snapshot. The committer has to
    // know it, because anything committed after it was not seen by the index.
    output.collect(
        BASELINE_STREAM,
        new StreamRecord<>(
            new CommittableWithLineage<>(
                SinkWriteResult.baseline(baselineSnapshotId), checkpointId, 0)));
  }

  private void rebuildIndex(Snapshot head) {
    generation++;
    committedCheckpointId =
        Math.max(
            committedCheckpointId, SinkUtil.maxCommittedCheckpointIdBySink(table, head, sinkId));
    output.collect(
        CLEANUP_STREAM,
        new StreamRecord<>(DvOnlyRecord.cleanup(generation, committedCheckpointId)));
    indexBranch(head);
  }

  private void indexBranch(Snapshot head) {
    if (head == null) {
      LOG.info("Branch '{}' of table {} is empty, nothing to index", branch, table.name());
      return;
    }

    long files = 0;
    try (CloseableIterable<FileScanTask> tasks =
        table.newScan().useSnapshot(head.snapshotId()).planWith(workerPool).planFiles()) {
      for (FileScanTask task : tasks) {
        requestRead(task.file(), task.deletes());
        files++;
      }
    } catch (IOException e) {
      throw new UncheckedIOException(
          "Failed to plan files for the primary key index of table " + table.name(), e);
    }

    LOG.info(
        "Requested indexing of {} data file(s) from snapshot {} of branch '{}' of table {} for "
            + "generation {}",
        files,
        head.snapshotId(),
        branch,
        table.name(),
        generation);
  }

  private void indexChanges(Snapshot head) {
    Set<String> removed = Sets.newLinkedHashSet();
    Map<String, DataFile> added = Maps.newLinkedHashMap();
    for (Snapshot snapshot : SinkUtil.snapshotsSince(table, head, baselineSnapshotId)) {
      Long ownCheckpointId = SinkUtil.checkpointCommittedBySink(snapshot, sinkId);
      boolean ownCommit = ownCheckpointId != null;
      if (ownCommit) {
        committedCheckpointId = Math.max(committedCheckpointId, ownCheckpointId);
      }

      boolean addsFiles = SinkUtil.summaryCount(snapshot, SnapshotSummary.ADDED_FILES_PROP) > 0;
      boolean removesFiles =
          SinkUtil.summaryCount(snapshot, SnapshotSummary.DELETED_FILES_PROP) > 0;
      if (removesFiles || (addsFiles && !ownCommit)) {
        collectChanges(snapshot, removed, added);
      }
    }

    removed.forEach(path -> output.collect(new StreamRecord<>(DvOnlyRecord.dropFile(path))));
    // The deletion vectors of the added files are not read along: a row indexed although it is
    // deleted only makes a later delete of its key mark it deleted again.
    added.values().forEach(file -> requestRead(file, ImmutableList.of()));

    if (!removed.isEmpty() || !added.isEmpty()) {
      LOG.info(
          "Dropped {} data file(s) from the primary key index and requested indexing of {} "
              + "data file(s) on branch '{}' of table {}",
          removed.size(),
          added.size(),
          branch,
          table.name());
    }
  }

  private void collectChanges(Snapshot snapshot, Set<String> removed, Map<String, DataFile> added) {
    SnapshotChanges changes =
        SnapshotChanges.builderFor(table).snapshot(snapshot).executeWith(workerPool).build();
    for (DataFile file : changes.removedDataFiles()) {
      if (added.remove(file.location()) == null) {
        removed.add(file.location());
      }
    }

    long addedBySnapshot = 0;
    for (DataFile file : changes.addedDataFiles()) {
      added.put(file.location(), file);
      addedBySnapshot++;
    }

    if (addedBySnapshot > 0 && !DataOperations.REPLACE.equals(snapshot.operation())) {
      LOG.info(
          "Snapshot {} ({}) of branch '{}' of table {} was committed by another writer and added "
              + "{} data file(s). Their rows are indexed now; deletes this sink resolved earlier "
              + "do not apply to them.",
          snapshot.snapshotId(),
          snapshot.operation(),
          branch,
          table.name(),
          addedBySnapshot);
    }
  }

  private void requestRead(DataFile file, List<DeleteFile> deletes) {
    output.collect(new StreamRecord<>(DvOnlyRecord.readFile(file, deletes, generation)));
  }

  @Override
  public void close() throws Exception {
    super.close();
    if (workerPool != null) {
      workerPool.shutdown();
    }

    tableLoader.close();
  }
}
