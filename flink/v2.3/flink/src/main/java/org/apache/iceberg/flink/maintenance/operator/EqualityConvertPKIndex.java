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

import java.util.List;
import java.util.Set;
import java.util.function.Predicate;
import org.apache.flink.annotation.Internal;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.metrics.Counter;
import org.apache.flink.streaming.api.functions.co.KeyedBroadcastProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableList;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableSet;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.collect.Sets;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Parallel operator that maintains a shard of the primary key index. Keyed by the full serialized
 * primary key ({@link SerializedEqualityValues}), each instance handles a subset of PK values.
 *
 * <p>Every data row joins the index on arrival, tagged with the timestamp of the planner phase that
 * sent it. An equality delete resolves only rows of earlier phases. A staging snapshot's new rows
 * ({@link IndexCommand.Type#ADD_STAGING_DATA_ROW}) belong to a strictly later phase than the
 * snapshot's deletes, so a re-inserted key survives a same-cycle delete regardless of the order the
 * parallel readers deliver records, and the next cycle's delete sees it.
 *
 * <p>A RESOLVE_DELETE of phase {@code T} resolves on arrival when the watermark has reached {@code
 * T - 1}: no row of an earlier phase can still arrive. The watermark is the minimum over the keyed
 * and the broadcast input, and the planner emits a cycle-start watermark right below the cycle's
 * first phase. While an earlier phase of the cycle is still in flight, the resolve waits for an
 * event-time timer at {@code T} instead.
 *
 * <p>Between rebuilds, external commits on the target branch arrive as {@link
 * IndexCommand.Type#ADD_DATA_ROW} and {@link IndexCommand.Type#REMOVE_DATA_ROW}, both applied on
 * arrival in the phase before the delete. A removal matches an entry by file path and position.
 *
 * <p>On a shared staging/target branch, resolution is sequence-number aware: an equality delete
 * deletes an indexed row only when the row's data sequence number is below the delete's. A
 * re-insert of the same key with a higher sequence survives and stays indexed for a later delete.
 * On a separate target branch the committer reassigns data sequence numbers, so every match is
 * deleted; the phase ordering prevents over-deletion.
 *
 * <p>Stale-index protection runs on two levels. Each row carries the generation of the command that
 * added it. The planner hands out a strictly higher generation on every rebuild of the index, so it
 * serves both the equality test below and the ordering test:
 *
 * <ul>
 *   <li><b>Lazy (per-key)</b>: a REMOVE_DATA_ROW or RESOLVE_DELETE drops the key's rows whose
 *       generation differs from the command's. Equality suffices here. Required because the
 *       broadcast and keyed inputs are independent streams with no ordering guarantee, so a command
 *       can reach a key before the broadcast that evicts its stale rows.
 *   <li><b>Eager (all keys)</b>: a CLEAR_INDEX broadcast iterates all keys on the subtask via
 *       {@link KeyedBroadcastProcessFunction.Context#applyToKeyedState} and drops the rows whose
 *       generation is older than the broadcast's, so the rows a rebuild sent before the broadcast
 *       stay. Staleness is ordered by generation. Bounds state size for PKs that were removed from
 *       main by an external CoW commit and won't receive any keyed command next cycle.
 * </ul>
 */
@Internal
public class EqualityConvertPKIndex
    extends KeyedBroadcastProcessFunction<
        SerializedEqualityValues, IndexCommand, IndexCommand, DVPosition> {

  private static final Logger LOG = LoggerFactory.getLogger(EqualityConvertPKIndex.class);

  private static final String RESOLVED_DELETE_NUM_METRIC = "resolvedDeleteNum";
  private static final String DEFERRED_RESOLVE_NUM_METRIC = "deferredResolveNum";
  private static final String INDEXED_KEY_NUM_METRIC = "indexedKeyNum";
  private static final String EAGERLY_EVICTED_KEY_NUM_METRIC = "eagerlyEvictedKeyNum";

  public static final MapStateDescriptor<Void, Void> CLEAR_BROADCAST_DESCRIPTOR =
      new MapStateDescriptor<>("eq-convert-clear-broadcast", Types.VOID, Types.VOID);

  private static final ListStateDescriptor<IndexedRow> INDEXED_ROWS_DESCRIPTOR =
      new ListStateDescriptor<>("indexedRows", TypeInformation.of(IndexedRow.class));
  private static final ValueStateDescriptor<Long> RESOLVE_TIMESTAMP_DESCRIPTOR =
      new ValueStateDescriptor<>("resolveTimestamp", Types.LONG);
  private static final ValueStateDescriptor<Long> RESOLVE_SEQUENCE_NUMBER_DESCRIPTOR =
      new ValueStateDescriptor<>("resolveSequenceNumber", Types.LONG);
  private static final ListStateDescriptor<Integer> RESOLVE_SPEC_IDS_DESCRIPTOR =
      new ListStateDescriptor<>("resolveSpecIds", Types.INT);

  // State layout of Iceberg 1.12.0. Flink keeps restored state that is never accessed in every
  // later checkpoint. The planner rebuilds the index after restoring such state, and the rebuild's
  // CLEAR_INDEX removes it.
  private static final ValueStateDescriptor<Long> LEGACY_INDEX_GENERATION_DESCRIPTOR =
      new ValueStateDescriptor<>("indexGeneration", Types.LONG);
  private static final ListStateDescriptor<DVPosition> LEGACY_FILE_POSITIONS_DESCRIPTOR =
      new ListStateDescriptor<>("filePositions", TypeInformation.of(DVPosition.class));

  // Rows of this key. Also holds rows of phases after a pending resolve, which the resolve skips.
  private transient ListState<IndexedRow> indexedRows;
  // Phase timestamp of the pending RESOLVE_DELETE.
  private transient ValueState<Long> resolveTimestamp;
  // Maximum sequence number among the pending RESOLVE_DELETEs for this key. Deletes a
  // data row only when the row's sequence number is below it.
  private transient ValueState<Long> resolveSequenceNumber;
  // Spec ids of the pending RESOLVE_DELETEs for this key. A delete phase may carry same-key deletes
  // from multiple specs, and each scope must apply.
  private transient ListState<Integer> resolveSpecIds;
  private transient ListState<DVPosition> legacyFilePositions;

  private transient Counter resolvedDeleteNumCounter;
  private transient Counter deferredResolveNumCounter;
  private transient Counter indexedKeyNumCounter;
  private transient Counter eagerlyEvictedKeyNumCounter;

  private final boolean stagingOnTargetBranch;

  public EqualityConvertPKIndex(boolean stagingOnTargetBranch) {
    this.stagingOnTargetBranch = stagingOnTargetBranch;
  }

  @Override
  public void open(OpenContext context) throws Exception {
    super.open(context);
    indexedRows = getRuntimeContext().getListState(INDEXED_ROWS_DESCRIPTOR);
    resolveTimestamp = getRuntimeContext().getState(RESOLVE_TIMESTAMP_DESCRIPTOR);
    resolveSequenceNumber = getRuntimeContext().getState(RESOLVE_SEQUENCE_NUMBER_DESCRIPTOR);
    resolveSpecIds = getRuntimeContext().getListState(RESOLVE_SPEC_IDS_DESCRIPTOR);
    legacyFilePositions = getRuntimeContext().getListState(LEGACY_FILE_POSITIONS_DESCRIPTOR);
    resolvedDeleteNumCounter =
        getRuntimeContext().getMetricGroup().counter(RESOLVED_DELETE_NUM_METRIC);
    deferredResolveNumCounter =
        getRuntimeContext().getMetricGroup().counter(DEFERRED_RESOLVE_NUM_METRIC);
    indexedKeyNumCounter = getRuntimeContext().getMetricGroup().counter(INDEXED_KEY_NUM_METRIC);
    eagerlyEvictedKeyNumCounter =
        getRuntimeContext().getMetricGroup().counter(EAGERLY_EVICTED_KEY_NUM_METRIC);
  }

  @Override
  public void processElement(IndexCommand cmd, ReadOnlyContext ctx, Collector<DVPosition> out)
      throws Exception {
    try {
      long ts = ctx.timestamp();

      if (cmd.type() == IndexCommand.Type.ADD_DATA_ROW
          || cmd.type() == IndexCommand.Type.ADD_STAGING_DATA_ROW) {
        // A delete only sees rows of earlier phases, so a staging row can join the index at once.
        indexedRows.add(new IndexedRow(cmd.rowPosition(), cmd.indexGeneration(), ts));
        indexedKeyNumCounter.inc();
      } else if (cmd.type() == IndexCommand.Type.REMOVE_DATA_ROW) {
        removeFromIndex(cmd);
      } else if (cmd.type() == IndexCommand.Type.RESOLVE_DELETE) {
        if (ctx.currentWatermark() >= ts - 1) {
          resolveDeletes(
              dropRowsOfOtherGenerations(cmd),
              ts,
              cmd.deleteSequenceNumber(),
              ImmutableSet.of(cmd.deleteSpecId()),
              out);
        } else {
          deferResolve(cmd, ts, ctx);
        }
      } else {
        throw new IllegalStateException("Unexpected command type in keyed stream: " + cmd.type());
      }
    } catch (Exception e) {
      LOG.error("PKIndex failed to process command of type {}", cmd.type(), e);
      ctx.output(TaskResultAggregator.ERROR_STREAM, e);
      out.collect(DVPosition.ABORT);
    }
  }

  @Override
  public void processBroadcastElement(IndexCommand cmd, Context ctx, Collector<DVPosition> out) {
    Preconditions.checkArgument(
        cmd.type() == IndexCommand.Type.CLEAR_INDEX
            || cmd.type() == IndexCommand.Type.EVICT_PARTITIONS,
        "Broadcast element must be %s or %s",
        IndexCommand.Type.CLEAR_INDEX,
        IndexCommand.Type.EVICT_PARTITIONS);

    try {
      if (cmd.type() == IndexCommand.Type.CLEAR_INDEX) {
        long broadcastGeneration = cmd.indexGeneration();
        ctx.applyToKeyedState(
            INDEXED_ROWS_DESCRIPTOR, (key, rows) -> evictOlderRows(rows, broadcastGeneration));
        ctx.applyToKeyedState(
            LEGACY_INDEX_GENERATION_DESCRIPTOR,
            (key, legacyGeneration) -> {
              // Every key with legacy rows has a legacy generation.
              legacyGeneration.clear();
              legacyFilePositions.clear();
            });
      } else {
        Set<IndexPartition> partitions = Sets.newHashSet(cmd.partitions());
        ctx.applyToKeyedState(
            INDEXED_ROWS_DESCRIPTOR, (key, rows) -> evictPartitions(rows, partitions));
      }
    } catch (Exception e) {
      LOG.error("PKIndex failed to apply {} for snapshot {}", cmd.type(), cmd.mainSnapshotId(), e);
      ctx.output(TaskResultAggregator.ERROR_STREAM, e);
      out.collect(DVPosition.ABORT);
    }
  }

  @Override
  public void onTimer(long timestamp, OnTimerContext ctx, Collector<DVPosition> out) {
    try {
      Long resolveTs = resolveTimestamp.value();
      // Every timer belongs to the pending resolve of its phase.
      Preconditions.checkState(
          resolveTs != null && resolveTs == timestamp,
          "Cannot resolve at %s: the pending resolve is at %s",
          timestamp,
          resolveTs);
      try {
        resolveDeletes(
            Lists.newArrayList(indexedRows.get()),
            timestamp,
            resolveSequenceNumber.value(),
            Sets.newHashSet(resolveSpecIds.get()),
            out);
      } finally {
        resolveTimestamp.clear();
        resolveSequenceNumber.clear();
        resolveSpecIds.clear();
      }
    } catch (Exception e) {
      LOG.error("PKIndex failed in onTimer at ts={}", timestamp, e);
      ctx.output(TaskResultAggregator.ERROR_STREAM, e);
      out.collect(DVPosition.ABORT);
    }
  }

  /** Stores a RESOLVE_DELETE for the timer at its phase. */
  private void deferResolve(IndexCommand cmd, long ts, ReadOnlyContext ctx) throws Exception {
    deferredResolveNumCounter.inc();
    Long resolveTs = resolveTimestamp.value();
    // A cycle has one delete phase, and the next cycle starts only after this one commits.
    Preconditions.checkState(
        resolveTs == null || resolveTs == ts,
        "Cannot defer a delete of phase %s: a delete of phase %s is still pending",
        ts,
        resolveTs);
    if (resolveTs != null) {
      if (cmd.deleteSequenceNumber() > resolveSequenceNumber.value()) {
        resolveSequenceNumber.update(cmd.deleteSequenceNumber());
      }

      // Accumulate every delete's scope.
      // One delete phase can carry same-key deletes from multiple specs.
      resolveSpecIds.add(cmd.deleteSpecId());
      return;
    }

    // The cycle's later commands only add rows of its generation, so onTimer resolves without a
    // generation check.
    dropRowsOfOtherGenerations(cmd);
    resolveTimestamp.update(ts);
    resolveSequenceNumber.update(cmd.deleteSequenceNumber());
    resolveSpecIds.update(ImmutableList.of(cmd.deleteSpecId()));
    ctx.timerService().registerEventTimeTimer(ts);
  }

  private List<IndexedRow> dropRowsOfOtherGenerations(IndexCommand cmd) throws Exception {
    long generation = cmd.indexGeneration();
    List<IndexedRow> rows = Lists.newArrayList();
    boolean stale = false;
    for (IndexedRow row : indexedRows.get()) {
      if (row.indexGeneration() == generation) {
        rows.add(row);
      } else {
        stale = true;
      }
    }

    if (stale) {
      LOG.debug(
          "Index generation changed to {} (snapshot {}), dropping rows of other generations",
          generation,
          cmd.mainSnapshotId());
      indexedRows.update(rows);
    }

    return rows;
  }

  private void removeFromIndex(IndexCommand cmd) throws Exception {
    DVPosition removed = cmd.rowPosition();
    List<IndexedRow> rows = dropRowsOfOtherGenerations(cmd);
    boolean found =
        rows.removeIf(
            row ->
                row.position().position() == removed.position()
                    && row.position().dataFilePath().equals(removed.dataFilePath()));
    if (found) {
      indexedRows.update(rows);
    }
  }

  /**
   * Emits the rows of phases before {@code deleteTimestamp} that the delete applies to and removes
   * them from the index.
   */
  private void resolveDeletes(
      List<IndexedRow> rows,
      long deleteTimestamp,
      long deleteSeq,
      Set<Integer> deleteSpecIds,
      Collector<DVPosition> out)
      throws Exception {
    // An equality delete with sequence S deletes only data rows with sequence < S. Rows at or
    // above S are re-inserts the delete does not affect; keep them indexed for a later delete.
    // Only valid on a shared staging/target branch, where data and deletes share one sequence
    // space. On a separate target branch the committer reassigns data sequence numbers, so the
    // indexed sequence is not comparable to the staging delete's; the phase ordering already
    // prevents false deletion.
    // A partitioned delete applies only to data rows of the same spec. An unpartitioned delete
    // (GLOBAL_DELETE_SPEC_ID) applies to every spec. deleteSpecIds holds every scope seen this
    // cycle (usually one).
    boolean globalDelete = deleteSpecIds.contains(IndexCommand.GLOBAL_DELETE_SPEC_ID);
    List<IndexedRow> kept = Lists.newArrayList();
    int count = 0;
    for (IndexedRow row : rows) {
      DVPosition pos = row.position();
      boolean earlierPhase = row.phaseTimestamp() < deleteTimestamp;
      boolean specMatch = globalDelete || deleteSpecIds.contains(pos.specId());
      boolean sequenceMatch = !stagingOnTargetBranch || pos.dataSequenceNumber() < deleteSeq;
      if (earlierPhase && specMatch && sequenceMatch) {
        out.collect(pos);
        count++;
      } else {
        kept.add(row);
      }
    }

    if (count > 0) {
      resolvedDeleteNumCounter.inc(count);
      indexedRows.update(kept);
    }
  }

  private void evictOlderRows(ListState<IndexedRow> rows, long broadcastGeneration)
      throws Exception {
    if (evictRows(rows, row -> row.indexGeneration() < broadcastGeneration)) {
      eagerlyEvictedKeyNumCounter.inc();
    }
  }

  // The planner evicts only partitions that receive no keyed command in the evicting cycle, and the
  // maintenance lock delays the next cycle until this broadcast is applied, so no row of an evicted
  // partition can arrive after its eviction.
  private void evictPartitions(ListState<IndexedRow> rows, Set<IndexPartition> partitions)
      throws Exception {
    evictRows(rows, row -> partitions.contains(IndexPartition.of(row.position())));
  }

  /** Removes the rows matching {@code predicate} and returns whether the key has no rows left. */
  private boolean evictRows(ListState<IndexedRow> rows, Predicate<IndexedRow> predicate)
      throws Exception {
    List<IndexedRow> kept = Lists.newArrayList();
    boolean evicted = false;
    for (IndexedRow row : rows.get()) {
      if (predicate.test(row)) {
        evicted = true;
      } else {
        kept.add(row);
      }
    }

    if (evicted) {
      rows.update(kept);
      return kept.isEmpty();
    }

    return false;
  }
}
