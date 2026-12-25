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
package org.apache.iceberg.flink.maintenance.operator;

import java.util.ArrayDeque;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import org.apache.flink.annotation.Internal;
import org.apache.flink.api.common.typeinfo.TypeHint;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.dag.Transformation;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.metrics.Counter;
import org.apache.flink.runtime.checkpoint.CheckpointOptions;
import org.apache.flink.runtime.checkpoint.OperatorSubtaskState;
import org.apache.flink.runtime.state.CheckpointStreamFactory;
import org.apache.flink.runtime.state.StateInitializationContext;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.operators.AbstractStreamOperator;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.api.operators.OperatorSnapshotFutures;
import org.apache.flink.streaming.api.operators.TwoInputStreamOperator;
import org.apache.flink.streaming.api.transformations.PartitionTransformation;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.util.OutputTag;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.ManifestReader;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SnapshotRef;
import org.apache.iceberg.Table;
import org.apache.iceberg.actions.RemoveDanglingDeleteFiles;
import org.apache.iceberg.actions.RemoveDanglingDeleteFilesAction;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.flink.TableLoader;
import org.apache.iceberg.flink.maintenance.api.TaskResult;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.relocated.com.google.common.collect.Iterables;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.relocated.com.google.common.collect.Sets;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Removes delete-file references that no longer apply to live data files. */
@Internal
public final class RemoveDanglingDeletes {
  static final OutputTag<Plan> PLAN =
      new OutputTag<>("dangling-delete-plan", TypeInformation.of(Plan.class));
  static final OutputTag<Work> MANIFESTS =
      new OutputTag<>("dangling-delete-manifests", TypeInformation.of(Work.class));
  private static final TypeInformation<Tuple3<String, Long, Long>> DELETE_KEY_TYPE =
      TypeInformation.of(new TypeHint<Tuple3<String, Long, Long>>() {});
  static final OutputTag<Exception> ERRORS = TaskResultAggregator.ERROR_STREAM;
  private static final Logger LOG = LoggerFactory.getLogger(RemoveDanglingDeletes.class);
  private static final long NO_SNAPSHOT = -1L;

  private RemoveDanglingDeletes() {}

  /**
   * Appends dangling-delete cleanup to a maintenance task's result stream.
   *
   * <p>The caller must run at most one maintenance cycle at a time and follow each input result
   * with a watermark at or beyond its {@link TaskResult#startEpoch() start epoch}.
   *
   * <p>Unfinished discovery is discarded on recovery and repeated by a later maintenance cycle.
   * Cleanup exchanges use aligned checkpoints. Restoring saved cleanup channel data is rejected.
   *
   * @return a stream of task results emitted after cleanup completes
   */
  public static DataStream<TaskResult> append(
      DataStream<TaskResult> input,
      String tableName,
      String taskName,
      TableLoader loader,
      String branch,
      int parallelism,
      String uidSuffix,
      String slotSharingGroup,
      int taskIndex) {
    int workers = parallelism > 0 ? parallelism : input.getExecutionEnvironment().getParallelism();
    SingleOutputStreamOperator<Plan> planned =
        configure(
            input
                .global()
                .transform(
                    "Remove dangling deletes plan",
                    TypeInformation.of(Plan.class),
                    new Planner(tableName, taskName, loader.clone(), branch)),
            "Remove dangling deletes plan",
            uidSuffix,
            slotSharingGroup,
            taskIndex,
            1);
    SingleOutputStreamOperator<Tuple3<String, Long, Long>> references =
        configure(
            planned
                .global()
                .transform(
                    "Remove dangling deletes references",
                    DELETE_KEY_TYPE,
                    new ReferenceScanner(loader.clone())),
            "Remove dangling deletes references",
            uidSuffix,
            slotSharingGroup,
            taskIndex,
            1);
    SingleOutputStreamOperator<DeleteFile> deletes =
        configure(
            planned
                .getSideOutput(MANIFESTS)
                .rebalance()
                .transform(
                    "Remove dangling deletes read",
                    TypeInformation.of(DeleteFile.class),
                    new Reader(tableName, taskName, taskIndex, loader.clone())),
            "Remove dangling deletes read",
            uidSuffix,
            slotSharingGroup,
            taskIndex,
            workers);
    SingleOutputStreamOperator<Candidate> candidates =
        configure(
            deletes
                .keyBy(RemoveDanglingDeletes::key)
                .connect(references.keyBy(key -> key, DELETE_KEY_TYPE))
                .transform(
                    "Remove dangling deletes difference",
                    TypeInformation.of(Candidate.class),
                    new AntiJoin()),
            "Remove dangling deletes difference",
            uidSuffix,
            slotSharingGroup,
            taskIndex,
            workers);
    SingleOutputStreamOperator<Candidate> errors =
        configure(
            deletes
                .getSideOutput(ERRORS)
                .union(references.getSideOutput(ERRORS))
                .global()
                .map(Candidate::failure)
                .returns(TypeInformation.of(Candidate.class)),
            "Remove dangling deletes errors",
            uidSuffix,
            slotSharingGroup,
            taskIndex,
            1);
    SingleOutputStreamOperator<TaskResult> committed =
        configure(
            candidates
                .union(errors)
                .global()
                .connect(planned.getSideOutput(PLAN).global())
                .transform(
                    "Remove dangling deletes commit",
                    TypeInformation.of(TaskResult.class),
                    new Committer(tableName, taskName, loader.clone(), branch)),
            "Remove dangling deletes commit",
            uidSuffix,
            slotSharingGroup,
            taskIndex,
            1);
    DataStream<TaskResult> result = committed.global();
    alignCheckpoints(result, input);
    return result;
  }

  private static void alignCheckpoints(DataStream<?> result, DataStream<?> input) {
    Set<Integer> seen = Sets.newHashSet();
    ArrayDeque<Transformation<?>> pending = new ArrayDeque<>();
    pending.add(result.getTransformation());
    while (!pending.isEmpty()) {
      Transformation<?> transformation = pending.remove();
      if (transformation.getId() == input.getTransformation().getId()
          || !seen.add(transformation.getId())) {
        continue;
      }
      if (transformation instanceof PartitionTransformation<?> partition) {
        partition.getPartitioner().disableUnalignedCheckpoints();
      }
      pending.addAll(transformation.getInputs());
    }
  }

  private static <T> SingleOutputStreamOperator<T> configure(
      SingleOutputStreamOperator<T> stream,
      String name,
      String uidSuffix,
      String slotSharingGroup,
      int taskIndex,
      int parallelism) {
    stream.name(name + "[" + taskIndex + "]").uid(name + uidSuffix).setParallelism(parallelism);
    return slotSharingGroup == null ? stream : stream.slotSharingGroup(slotSharingGroup);
  }

  static Tuple3<String, Long, Long> key(DeleteFile file) {
    return Tuple3.of(
        file.location(),
        file.contentOffset() == null ? -1L : file.contentOffset(),
        file.contentSizeInBytes() == null ? -1L : file.contentSizeInBytes());
  }

  static TaskResult failure(TaskResult original, Exception error) {
    List<Exception> errors = Lists.newArrayList(original.exceptions());
    errors.add(error);
    return new TaskResult(original.taskIndex(), original.startEpoch(), false, errors);
  }

  static class Plan {
    private final TaskResult result;
    private final long snapshotId;

    Plan(TaskResult result, long snapshotId) {
      this.result = result;
      this.snapshotId = snapshotId;
    }

    TaskResult result() {
      return result;
    }
  }

  static class Work {
    private final ManifestFile manifest;
    private final long epoch;

    Work(ManifestFile manifest, long epoch) {
      this.manifest = manifest;
      this.epoch = epoch;
    }
  }

  static class Candidate {
    private final DeleteFile delete;
    private final Exception error;

    Candidate(DeleteFile delete, Exception error) {
      this.delete = delete;
      this.error = error;
    }

    DeleteFile delete() {
      return delete;
    }

    static Candidate failure(Exception error) {
      return new Candidate(null, error);
    }
  }

  abstract static class CleanupOperator<T> extends AbstractStreamOperator<T> {
    @Override
    public void initializeState(StateInitializationContext context) {
      Optional<OperatorSubtaskState> restored =
          getContainingTask()
              .getEnvironment()
              .getTaskStateManager()
              .getSubtaskJobManagerRestoredState(getOperatorID());
      Preconditions.checkState(
          restored.isEmpty()
              || (restored.get().getInputChannelState().isEmpty()
                  && restored.get().getResultSubpartitionState().isEmpty()),
          "Cannot restore dangling-delete cleanup from saved channel state; use an aligned checkpoint or savepoint");
    }

    @Override
    public OperatorSnapshotFutures snapshotState(
        long checkpointId,
        long timestamp,
        CheckpointOptions options,
        CheckpointStreamFactory factory) {
      return new OperatorSnapshotFutures();
    }
  }

  static class Planner extends CleanupOperator<Plan>
      implements OneInputStreamOperator<TaskResult, Plan> {
    private final String tableName;
    private final String taskName;
    private final TableLoader loader;
    private final String branch;

    Planner(String tableName, String taskName, TableLoader loader, String branch) {
      this.tableName = tableName;
      this.taskName = taskName;
      this.loader = loader;
      this.branch = branch;
    }

    @Override
    public void open() throws Exception {
      super.open();
      loader.open();
    }

    @Override
    public void processElement(StreamRecord<TaskResult> record) {
      TaskResult result = record.getValue();
      long epoch = result.startEpoch();
      RemoveDanglingDeletes.LOG.info(
          DataFileRewritePlanner.MESSAGE_PREFIX
              + "Creating dangling-delete cleanup plan on branch {}",
          tableName,
          taskName,
          result.taskIndex(),
          epoch,
          branch);
      try {
        Table table = loader.loadTable();
        table.refresh();
        Snapshot snapshot = table.snapshot(branch);
        Preconditions.checkArgument(
            snapshot != null || branch.equals(SnapshotRef.MAIN_BRANCH),
            "Cannot remove dangling delete files from branch %s: branch does not exist",
            branch);
        List<ManifestFile> deletes =
            snapshot == null ? List.of() : snapshot.deleteManifests(table.io());
        List<ManifestFile> data =
            deletes.isEmpty() ? List.of() : snapshot.dataManifests(table.io());
        RemoveDanglingDeletes.LOG.info(
            DataFileRewritePlanner.MESSAGE_PREFIX
                + "Dangling-delete cleanup plan created on branch {} for snapshot {}: {} data manifests, {} delete manifests",
            tableName,
            taskName,
            result.taskIndex(),
            epoch,
            branch,
            snapshot != null ? snapshot.snapshotId() : null,
            data.size(),
            deletes.size());
        Plan plan = new Plan(result, snapshot == null ? NO_SNAPSHOT : snapshot.snapshotId());
        output.collect(PLAN, new StreamRecord<>(plan, epoch));
        if (!deletes.isEmpty()) {
          output.collect(new StreamRecord<>(plan, epoch));
          for (ManifestFile manifest : deletes) {
            output.collect(MANIFESTS, new StreamRecord<>(new Work(manifest, epoch), epoch));
          }
        }
      } catch (Exception e) {
        RemoveDanglingDeletes.LOG.warn(
            DataFileRewritePlanner.MESSAGE_PREFIX
                + "Failed to plan dangling-delete cleanup on branch {}",
            tableName,
            taskName,
            result.taskIndex(),
            epoch,
            branch,
            e);
        output.collect(PLAN, new StreamRecord<>(new Plan(failure(result, e), NO_SNAPSHOT), epoch));
      }
    }

    @Override
    public void close() throws Exception {
      try {
        loader.close();
      } finally {
        super.close();
      }
    }
  }

  static class ReferenceScanner extends CleanupOperator<Tuple3<String, Long, Long>>
      implements OneInputStreamOperator<Plan, Tuple3<String, Long, Long>> {
    private final TableLoader loader;
    private transient Table table;
    private transient FileIO io;

    ReferenceScanner(TableLoader loader) {
      this.loader = loader;
    }

    @Override
    public void open() throws Exception {
      super.open();
      loader.open();
    }

    @Override
    public void processElement(StreamRecord<Plan> record) {
      Plan plan = record.getValue();
      long epoch = plan.result.startEpoch();
      try {
        if (table == null) {
          table = loader.loadTable();
          io = table.io();
        }
        table.refresh();
        Set<Tuple3<String, Long, Long>> referenced = Sets.newHashSet();
        try (CloseableIterable<FileScanTask> tasks =
            table.newScan().useSnapshot(plan.snapshotId).planFiles()) {
          for (FileScanTask task : tasks) {
            for (DeleteFile delete : task.deletes()) {
              Tuple3<String, Long, Long> identity = key(delete);
              if (referenced.add(identity)) {
                output.collect(new StreamRecord<>(identity, epoch));
              }
            }
          }
        }
      } catch (Exception e) {
        output.collect(ERRORS, new StreamRecord<>(e, epoch));
      }
    }

    @Override
    public void close() throws Exception {
      try {
        if (io != null) {
          io.close();
        }
      } finally {
        try {
          loader.close();
        } finally {
          super.close();
        }
      }
    }
  }

  static class Reader extends CleanupOperator<DeleteFile>
      implements OneInputStreamOperator<Work, DeleteFile> {
    private final String tableName;
    private final String taskName;
    private final int taskIndex;
    private final TableLoader loader;
    private transient Counter manifestsRead;
    private transient Table table;
    private transient FileIO io;
    private transient long epoch;

    Reader(String tableName, String taskName, int taskIndex, TableLoader loader) {
      this.tableName = tableName;
      this.taskName = taskName;
      this.taskIndex = taskIndex;
      this.loader = loader;
    }

    @Override
    public void open() throws Exception {
      super.open();
      loader.open();
      manifestsRead = getRuntimeContext().getMetricGroup().counter("danglingDeleteManifestsRead");
    }

    @Override
    public void processElement(StreamRecord<Work> record) {
      Work work = record.getValue();
      try {
        if (table == null) {
          table = loader.loadTable();
          io = table.io();
        }
        if (epoch != work.epoch) {
          table.refresh();
          epoch = work.epoch;
        }
        try (ManifestReader<DeleteFile> reader =
            RemoveDanglingDeleteFilesAction.readDeleteManifest(work.manifest, io, table.specs())) {
          for (DeleteFile file : reader) {
            output.collect(new StreamRecord<>(file.copyWithoutStats(), work.epoch));
          }
        }
        manifestsRead.inc();
        RemoveDanglingDeletes.LOG.debug(
            DataFileRewritePlanner.MESSAGE_PREFIX
                + "Read dangling-delete discovery manifest {} on subtask {}",
            tableName,
            taskName,
            taskIndex,
            work.epoch,
            work.manifest.path(),
            getRuntimeContext().getTaskInfo().getIndexOfThisSubtask());
      } catch (Exception e) {
        output.collect(ERRORS, new StreamRecord<>(e, work.epoch));
      }
    }

    @Override
    public void close() throws Exception {
      try {
        if (io != null) {
          io.close();
        }
      } finally {
        try {
          loader.close();
        } finally {
          super.close();
        }
      }
    }
  }

  static class AntiJoin extends CleanupOperator<Candidate>
      implements TwoInputStreamOperator<DeleteFile, Tuple3<String, Long, Long>, Candidate> {
    private transient Map<Long, Map<Tuple3<String, Long, Long>, DeleteFile>> candidates;
    private transient Map<Long, Set<Tuple3<String, Long, Long>>> references;

    @Override
    public void open() throws Exception {
      super.open();
      candidates = Maps.newHashMap();
      references = Maps.newHashMap();
    }

    @Override
    public void processElement1(StreamRecord<DeleteFile> record) {
      DeleteFile file = record.getValue();
      candidates
          .computeIfAbsent(record.getTimestamp(), ignored -> Maps.newHashMap())
          .put(key(file), file);
    }

    @Override
    public void processElement2(StreamRecord<Tuple3<String, Long, Long>> record) {
      references
          .computeIfAbsent(record.getTimestamp(), ignored -> Sets.newHashSet())
          .add(record.getValue());
    }

    @Override
    public void processWatermark(Watermark watermark) throws Exception {
      Iterator<Map.Entry<Long, Map<Tuple3<String, Long, Long>, DeleteFile>>> entries =
          candidates.entrySet().iterator();
      while (entries.hasNext()) {
        Map.Entry<Long, Map<Tuple3<String, Long, Long>, DeleteFile>> entry = entries.next();
        long timestamp = entry.getKey();
        if (timestamp > watermark.getTimestamp()) {
          continue;
        }
        Set<Tuple3<String, Long, Long>> used = references.getOrDefault(timestamp, Set.of());
        for (Map.Entry<Tuple3<String, Long, Long>, DeleteFile> file : entry.getValue().entrySet()) {
          if (!used.contains(file.getKey())) {
            output.collect(new StreamRecord<>(new Candidate(file.getValue(), null), timestamp));
          }
        }
        entries.remove();
      }
      references.keySet().removeIf(timestamp -> timestamp <= watermark.getTimestamp());
      super.processWatermark(watermark);
    }
  }

  static class Committer extends CleanupOperator<TaskResult>
      implements TwoInputStreamOperator<Candidate, Plan, TaskResult> {
    private final String tableName;
    private final String taskName;
    private final TableLoader loader;
    private final String branch;
    private transient List<Plan> plans;
    private transient List<DeleteFile> deletes;
    private transient List<Exception> errors;

    Committer(String tableName, String taskName, TableLoader loader, String branch) {
      this.tableName = tableName;
      this.taskName = taskName;
      this.loader = loader;
      this.branch = branch;
    }

    @Override
    public void open() throws Exception {
      super.open();
      loader.open();
      plans = Lists.newArrayList();
      deletes = Lists.newArrayList();
      errors = Lists.newArrayList();
    }

    @Override
    public void processElement1(StreamRecord<Candidate> record) throws Exception {
      Candidate candidate = record.getValue();
      if (candidate.error == null) {
        deletes.add(candidate.delete);
      } else {
        errors.add(candidate.error);
      }
    }

    @Override
    public void processElement2(StreamRecord<Plan> record) throws Exception {
      plans.add(record.getValue());
    }

    @Override
    public void processWatermark(Watermark mark) throws Exception {
      List<Plan> pending = plans;
      if (!pending.isEmpty() && pending.get(0).result.startEpoch() > mark.getTimestamp()) {
        super.processWatermark(mark);
        return;
      }
      try {
        if (!pending.isEmpty()) {
          Plan plan = pending.get(0);
          TaskResult result = plan.result;
          boolean canCommit = plan.snapshotId != NO_SNAPSHOT;
          for (Exception error : errors) {
            RemoveDanglingDeletes.LOG.warn(
                DataFileRewritePlanner.MESSAGE_PREFIX
                    + "Cannot commit dangling-delete cleanup on branch {}: discovery failed",
                tableName,
                taskName,
                result.taskIndex(),
                result.startEpoch(),
                branch,
                error);
            result = failure(result, error);
            canCommit = false;
          }
          if (pending.size() != 1) {
            IllegalStateException error =
                new IllegalStateException(
                    "Cannot commit dangling-delete cleanup: expected one cleanup plan, found "
                        + pending.size());
            RemoveDanglingDeletes.LOG.warn(
                DataFileRewritePlanner.MESSAGE_PREFIX
                    + "Cannot commit dangling-delete cleanup on branch {}: expected one cleanup plan, found {}",
                tableName,
                taskName,
                result.taskIndex(),
                result.startEpoch(),
                branch,
                pending.size(),
                error);
            result = failure(result, error);
            canCommit = false;
          }
          if (canCommit) {
            try {
              List<DeleteFile> candidates = deletes;
              int removedFiles = 0;
              if (!candidates.isEmpty()) {
                Table table = loader.loadTable();
                table.refresh();
                Snapshot snapshot = table.snapshot(branch);
                ValidationException.check(
                    snapshot != null && snapshot.snapshotId() == plan.snapshotId,
                    "Cannot remove dangling deletes: snapshot for branch %s changed from %s to %s",
                    branch,
                    plan.snapshotId,
                    snapshot != null ? snapshot.snapshotId() : null);
                RemoveDanglingDeleteFiles.Result cleanupResult =
                    new RemoveDanglingDeleteFilesAction(
                            table,
                            (snapshotId, manifests) -> {
                              ValidationException.check(
                                  snapshotId == plan.snapshotId,
                                  "Cannot remove dangling deletes from branch %s: cleanup candidates were"
                                      + " planned for snapshot %s, but cleanup is using snapshot %s",
                                  branch,
                                  plan.snapshotId,
                                  snapshotId);
                              return candidates;
                            })
                        .toBranch(branch)
                        .execute();
                removedFiles = Iterables.size(cleanupResult.removedDeleteFiles());
              }
              RemoveDanglingDeletes.LOG.info(
                  DataFileRewritePlanner.MESSAGE_PREFIX
                      + "Successfully completed dangling-delete cleanup on branch {}: removed {} delete-file references planned from snapshot {}",
                  tableName,
                  taskName,
                  result.taskIndex(),
                  result.startEpoch(),
                  branch,
                  removedFiles,
                  plan.snapshotId);
            } catch (Exception e) {
              RemoveDanglingDeletes.LOG.warn(
                  DataFileRewritePlanner.MESSAGE_PREFIX
                      + "Failed to commit dangling-delete cleanup on branch {} planned from snapshot {}",
                  tableName,
                  taskName,
                  result.taskIndex(),
                  result.startEpoch(),
                  branch,
                  plan.snapshotId,
                  e);
              result = failure(result, e);
            }
          }
          output.collect(new StreamRecord<>(result));
        }
      } finally {
        plans.clear();
        deletes.clear();
        errors.clear();
      }
      super.processWatermark(mark);
    }

    @Override
    public void close() throws Exception {
      try {
        loader.close();
      } finally {
        super.close();
      }
    }
  }
}
