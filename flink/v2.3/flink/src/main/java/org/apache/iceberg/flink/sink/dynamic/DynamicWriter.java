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
package org.apache.iceberg.flink.sink.dynamic;

import java.io.Closeable;
import java.io.IOException;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import org.apache.flink.annotation.VisibleForTesting;
import org.apache.flink.api.connector.sink2.CommittingSinkWriter;
import org.apache.flink.api.connector.sink2.SinkWriter;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.table.data.RowData;
import org.apache.iceberg.PartitionField;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.flink.FlinkSchemaUtil;
import org.apache.iceberg.flink.FlinkWriteConf;
import org.apache.iceberg.flink.sink.RowDataTaskWriterFactory;
import org.apache.iceberg.flink.sink.SinkUtil;
import org.apache.iceberg.io.BaseTaskWriter.InsertedRowTracker;
import org.apache.iceberg.io.TaskWriter;
import org.apache.iceberg.io.WriteResult;
import org.apache.iceberg.relocated.com.google.common.base.MoreObjects;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.StructLikeMap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Iceberg writer implementation for the {@link SinkWriter} interface. Used by the
 * DynamicIcebergSink. Writes out the data to the final place, and emits {@link DynamicWriteResult}
 * for every unique {@link WriteTarget} at checkpoint time.
 */
class DynamicWriter implements CommittingSinkWriter<DynamicRecordInternal, DynamicWriteResult> {

  private static final Logger LOG = LoggerFactory.getLogger(DynamicWriter.class);

  private final Map<WriteTarget, RowDataTaskWriterFactory> taskWriterFactories;
  private final Map<WriteTarget, TaskWriter<RowData>> writers;
  // Inserted-row trackers shared within the current checkpoint by writers of the same table, e.g.
  // after a schema evolution or a change of upsert mode; without a shared tracker re-writes of keys
  // written by another writer would produce equality deletes at the same sequence number as their
  // targets, which never apply.
  private final Map<TrackerScope, TableTrackers> insertedRowTrackers;
  private final Configuration flinkConfig;
  private final Map<String, String> commonWriteProperties;
  private final DynamicWriterMetrics metrics;
  private final int subTaskId;
  private final int attemptId;
  private final Catalog catalog;

  DynamicWriter(
      Catalog catalog,
      Map<String, String> commonWriteProperties,
      Configuration flinkConfig,
      int cacheMaximumSize,
      DynamicWriterMetrics metrics,
      int subTaskId,
      int attemptId) {
    this.catalog = catalog;
    this.commonWriteProperties = commonWriteProperties;
    this.flinkConfig = flinkConfig;
    this.metrics = metrics;
    this.subTaskId = subTaskId;
    this.attemptId = attemptId;
    this.taskWriterFactories = new LRUCache<>(cacheMaximumSize);
    this.writers = Maps.newHashMap();
    this.insertedRowTrackers = Maps.newHashMap();

    LOG.debug("DynamicIcebergSinkWriter created for subtask {} attemptId {}", subTaskId, attemptId);
  }

  @Override
  public void write(DynamicRecordInternal element, Context context)
      throws IOException, InterruptedException {
    writers
        .computeIfAbsent(
            new WriteTarget(
                element.tableName(),
                element.branch(),
                element.schema().schemaId(),
                element.spec().specId(),
                element.upsertMode(),
                element.equalityFields()),
            writerKey -> {
              RowDataTaskWriterFactory taskWriterFactory =
                  taskWriterFactories.computeIfAbsent(
                      writerKey,
                      factoryKey -> {
                        Table table =
                            catalog.loadTable(TableIdentifier.parse(factoryKey.tableName()));

                        Set<Integer> equalityFieldIds =
                            getEqualityFields(table, element.equalityFields());
                        if (element.upsertMode()) {
                          Preconditions.checkState(
                              !equalityFieldIds.isEmpty(),
                              "Equality field columns shouldn't be empty when configuring to use UPSERT data.");

                          if (!table.spec().isUnpartitioned()) {
                            for (PartitionField partitionField : table.spec().fields()) {
                              Preconditions.checkState(
                                  equalityFieldIds.contains(partitionField.sourceId()),
                                  "In UPSERT mode, partition field '%s' should be included in equality fields: '%s'",
                                  partitionField,
                                  equalityFieldIds);
                            }
                          }
                        }

                        FlinkWriteConf flinkWriteConf =
                            new FlinkWriteConf(table, commonWriteProperties, flinkConfig);
                        Map<String, String> tableWriteProperties =
                            SinkUtil.writeProperties(
                                flinkWriteConf.dataFileFormat(), flinkWriteConf, table);

                        TrackerScope trackerScope = new TrackerScope(factoryKey);
                        LOG.debug("Creating new writer factory for table '{}'", table.name());
                        return new RowDataTaskWriterFactory(
                            () -> table,
                            FlinkSchemaUtil.convert(element.schema()),
                            flinkWriteConf.targetDataFileSize(),
                            flinkWriteConf.dataFileFormat(),
                            tableWriteProperties,
                            Lists.newArrayList(equalityFieldIds),
                            element.upsertMode(),
                            element.schema(),
                            element.spec(),
                            (partition, keyType) ->
                                insertedRowTracker(
                                    trackerScope, element.spec(), partition, keyType));
                      });

              taskWriterFactory.initialize(subTaskId, attemptId);
              return taskWriterFactory.create();
            })
        .write(element.rowData());
    metrics.mainMetricsGroup().getNumRecordsSendCounter().inc();
  }

  @Override
  public void flush(boolean endOfInput) {
    // flush is used to handle flush/endOfInput, so no action is taken here.
  }

  @Override
  public void close() throws Exception {
    // Every successful prepareCommit clears the writers, so the writers that are still here belong
    // to a task that failed or was cancelled: their files are never committed. An exception thrown
    // while Flink cleans up a failed task is fatal for the whole TaskManager.
    try (Closeable ignored = DynamicSinkUtil.closeable(catalog)) {
      for (Map.Entry<WriteTarget, TaskWriter<RowData>> entry : writers.entrySet()) {
        try {
          entry.getValue().abort();
        } catch (Exception e) {
          LOG.warn(
              "Failed to abort the writer for table {} subtask {} attempt {}, "
                  + "uncommitted files may be left behind",
              entry.getKey().tableName(),
              subTaskId,
              attemptId,
              e);
        }
      }

      writers.clear();
      insertedRowTrackers.clear();
    }
  }

  @Override
  public String toString() {
    return MoreObjects.toStringHelper(this)
        .add("subtaskId", subTaskId)
        .add("attemptId", attemptId)
        .add("writeProperties", commonWriteProperties)
        .toString();
  }

  @Override
  public Collection<DynamicWriteResult> prepareCommit() throws IOException {
    List<DynamicWriteResult> result = Lists.newArrayList();
    for (Map.Entry<WriteTarget, TaskWriter<RowData>> entry : writers.entrySet()) {
      long startNano = System.nanoTime();
      WriteResult writeResult = entry.getValue().complete();
      WriteTarget writeTarget = entry.getKey();
      metrics.updateFlushResult(writeTarget.tableName(), writeResult);
      metrics.flushDuration(
          writeTarget.tableName(), TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNano));
      LOG.debug(
          "Iceberg writer for table {} subtask {} attempt {} flushed {} data files and {} delete files",
          writeTarget.tableName(),
          subTaskId,
          attemptId,
          writeResult.dataFiles().length,
          writeResult.deleteFiles().length);

      result.add(
          new DynamicWriteResult(
              new TableKey(writeTarget.tableName(), writeTarget.branch()),
              writeTarget.specId(),
              writeResult));
    }

    writers.clear();
    insertedRowTrackers.clear();

    return result;
  }

  private static Set<Integer> getEqualityFields(Table table, Set<Integer> equalityFieldIds) {
    if (equalityFieldIds != null && !equalityFieldIds.isEmpty()) {
      return equalityFieldIds;
    }
    Set<Integer> identifierFieldIds = table.schema().identifierFieldIds();
    if (identifierFieldIds != null && !identifierFieldIds.isEmpty()) {
      return identifierFieldIds;
    }
    return Collections.emptySet();
  }

  @VisibleForTesting
  DynamicWriterMetrics getMetrics() {
    return metrics;
  }

  @VisibleForTesting
  Map<WriteTarget, RowDataTaskWriterFactory> getTaskWriterFactories() {
    return taskWriterFactories;
  }

  private InsertedRowTracker insertedRowTracker(
      TrackerScope trackerScope,
      PartitionSpec spec,
      StructLike partition,
      Types.StructType keyType) {
    return insertedRowTrackers
        .computeIfAbsent(trackerScope, scope -> new TableTrackers(spec.partitionType(), keyType))
        .forPartition(partition);
  }

  private static class TrackerScope {
    private final String tableName;
    private final String branch;
    private final Integer specId;
    private final Set<Integer> equalityFields;

    private TrackerScope(WriteTarget writeTarget) {
      this.tableName = writeTarget.tableName();
      this.branch = writeTarget.branch();
      this.specId = writeTarget.specId();
      this.equalityFields = writeTarget.equalityFields();
    }

    @Override
    public boolean equals(Object other) {
      if (this == other) {
        return true;
      }

      if (other == null || getClass() != other.getClass()) {
        return false;
      }

      TrackerScope that = (TrackerScope) other;
      return Objects.equals(tableName, that.tableName)
          && Objects.equals(branch, that.branch)
          && Objects.equals(specId, that.specId)
          && Objects.equals(equalityFields, that.equalityFields);
    }

    @Override
    public int hashCode() {
      return Objects.hash(tableName, branch, specId, equalityFields);
    }
  }

  /** Inserted-row trackers of one table within one checkpoint, one per partition. */
  private static class TableTrackers {
    private final Types.StructType keyType;
    private final Map<StructLike, InsertedRowTracker> byPartition;
    private InsertedRowTracker unpartitioned;

    private TableTrackers(Types.StructType partitionType, Types.StructType keyType) {
      this.keyType = keyType;
      this.byPartition = StructLikeMap.create(partitionType);
    }

    private InsertedRowTracker forPartition(StructLike partition) {
      if (partition == null) {
        if (unpartitioned == null) {
          unpartitioned = InsertedRowTracker.create(keyType);
        }

        return unpartitioned;
      }

      return byPartition.computeIfAbsent(partition, part -> InsertedRowTracker.create(keyType));
    }
  }
}
