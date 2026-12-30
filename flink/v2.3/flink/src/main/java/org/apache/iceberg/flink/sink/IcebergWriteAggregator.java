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
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import org.apache.flink.core.io.SimpleVersionedSerialization;
import org.apache.flink.runtime.checkpoint.CheckpointIDCounter;
import org.apache.flink.runtime.state.StateInitializationContext;
import org.apache.flink.streaming.api.connector.sink2.CommittableMessage;
import org.apache.flink.streaming.api.connector.sink2.CommittableSummary;
import org.apache.flink.streaming.api.connector.sink2.CommittableWithLineage;
import org.apache.flink.streaming.api.operators.AbstractStreamOperator;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableUtil;
import org.apache.iceberg.flink.TableLoader;
import org.apache.iceberg.io.WriteResult;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Operator which aggregates the individual {@link WriteResult} objects to a single {@link
 * IcebergCommittable} per checkpoint (storing the serialized {@link
 * org.apache.iceberg.flink.sink.DeltaManifests}, jobId, operatorId, checkpointId).
 *
 * <p>The {@link WriteResult}s are grouped by the checkpoint id of the writer which produced them.
 * If a checkpoint is aborted after the writers emitted their results, but before this operator
 * flushed them, the results are emitted with the next checkpoint as a separate {@link
 * IcebergCommittable}, so the committer commits them in a separate Iceberg snapshot. Merging them
 * would give the equality deletes of both checkpoints the same data sequence number, so the deletes
 * of the later checkpoint would not apply to the data files of the earlier one.
 */
class IcebergWriteAggregator extends AbstractStreamOperator<CommittableMessage<IcebergCommittable>>
    implements OneInputStreamOperator<
        CommittableMessage<WriteResult>, CommittableMessage<IcebergCommittable>> {

  private static final Logger LOG = LoggerFactory.getLogger(IcebergWriteAggregator.class);
  private static final byte[] EMPTY_MANIFEST_DATA = new byte[0];

  private final NavigableMap<Long, List<WriteResult>> results;
  private final TableLoader tableLoader;
  private final String sinkId;

  private long lastCheckpointId = CheckpointIDCounter.INITIAL_CHECKPOINT_ID - 1;

  private transient ManifestOutputFileFactory icebergManifestOutputFileFactory;
  private transient Table table;

  IcebergWriteAggregator(TableLoader tableLoader, String sinkId) {
    this.results = Maps.newTreeMap();
    this.tableLoader = tableLoader;
    this.sinkId = sinkId;
  }

  @Override
  public void initializeState(StateInitializationContext context) throws Exception {
    context
        .getRestoredCheckpointId()
        .ifPresent(checkpointId -> this.lastCheckpointId = checkpointId);
  }

  @Override
  public void open() throws Exception {
    if (!tableLoader.isOpen()) {
      tableLoader.open();
    }

    String flinkJobId = getContainingTask().getEnvironment().getJobID().toString();
    String operatorId = getOperatorID().toString();
    int subTaskId = getRuntimeContext().getTaskInfo().getIndexOfThisSubtask();
    Preconditions.checkArgument(
        subTaskId == 0, "The subTaskId must be zero in the IcebergWriteAggregator");
    int attemptId = getRuntimeContext().getTaskInfo().getAttemptNumber();
    this.table = tableLoader.loadTable();

    this.icebergManifestOutputFileFactory =
        FlinkManifestUtil.createOutputFileFactory(
            () -> table, table.properties(), flinkJobId, operatorId, subTaskId, attemptId);
  }

  @Override
  public void close() throws Exception {
    try {
      super.close();
    } finally {
      tableLoader.close();
    }
  }

  @Override
  public void finish() throws IOException {
    prepareSnapshotPreBarrier(lastCheckpointId + 1);
  }

  @Override
  public void prepareSnapshotPreBarrier(long checkpointId) throws IOException {
    if (checkpointId == lastCheckpointId) {
      // Already flushed. This can happen when finish() above triggers flushing prior creating the
      // final checkpoint. The calls are mutually exclusive, but we need to ensure we don't flush
      // twice.
      LOG.info("Aggregated writes for checkpoint id {} already flushed.", checkpointId);
      return;
    }

    long previousCheckpointId = lastCheckpointId;
    this.lastCheckpointId = checkpointId;

    NavigableMap<Long, List<WriteResult>> resultsPerCheckpoint = Maps.newTreeMap();
    for (Map.Entry<Long, List<WriteResult>> entry : results.entrySet()) {
      // Results of an aborted checkpoint keep their own checkpoint id. The id must stay above the
      // previously emitted checkpoint, so the committer does not skip it as already committed, and
      // must not exceed the current checkpoint.
      long committableCheckpointId =
          Math.min(Math.max(entry.getKey(), previousCheckpointId + 1), checkpointId);
      resultsPerCheckpoint
          .computeIfAbsent(committableCheckpointId, id -> Lists.newArrayList())
          .addAll(entry.getValue());
    }

    if (resultsPerCheckpoint.isEmpty()) {
      resultsPerCheckpoint.put(checkpointId, Lists.newArrayList());
    }

    String flinkJobId = getContainingTask().getEnvironment().getJobID().toString();
    String operatorId = getRuntimeContext().getOperatorUniqueID();
    int numberOfCommittables = resultsPerCheckpoint.size();
    CommittableMessage<IcebergCommittable> summary =
        new CommittableSummary<>(0, 1, checkpointId, numberOfCommittables, numberOfCommittables, 0);
    output.collect(new StreamRecord<>(summary));
    for (Map.Entry<Long, List<WriteResult>> entry : resultsPerCheckpoint.entrySet()) {
      IcebergCommittable committable =
          new IcebergCommittable(
              writeToManifest(entry.getValue(), entry.getKey()),
              flinkJobId,
              sinkId,
              operatorId,
              entry.getKey());
      CommittableMessage<IcebergCommittable> message =
          new CommittableWithLineage<>(committable, checkpointId, 0);
      output.collect(new StreamRecord<>(message));
    }

    LOG.info(
        "Emitted {} commit message(s) for checkpoint(s) {} to downstream committer operator",
        numberOfCommittables,
        resultsPerCheckpoint.keySet());
    results.clear();
  }

  /**
   * Write all the completed data files to a newly created manifest file and return the manifest's
   * avro serialized bytes.
   */
  public byte[] writeToManifest(Collection<WriteResult> writeResults, long checkpointId)
      throws IOException {
    if (writeResults.isEmpty()) {
      return EMPTY_MANIFEST_DATA;
    }

    WriteResult result = WriteResult.builder().addAll(writeResults).build();
    DeltaManifests deltaManifests =
        FlinkManifestUtil.writeCompletedFiles(
            result,
            () -> icebergManifestOutputFileFactory.create(checkpointId),
            table.spec(),
            TableUtil.formatVersion(table));

    return SimpleVersionedSerialization.writeVersionAndSerialize(
        DeltaManifestsSerializer.INSTANCE, deltaManifests);
  }

  @Override
  public void processElement(StreamRecord<CommittableMessage<WriteResult>> element)
      throws Exception {

    if (element.isRecord() && element.getValue() instanceof CommittableWithLineage) {
      CommittableWithLineage<WriteResult> committable =
          (CommittableWithLineage<WriteResult>) element.getValue();
      results
          .computeIfAbsent(committable.getCheckpointId(), id -> Lists.newArrayList())
          .add(committable.getCommittable());
    }
  }
}
