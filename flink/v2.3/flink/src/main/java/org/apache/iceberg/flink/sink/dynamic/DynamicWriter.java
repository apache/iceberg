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
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.apache.flink.annotation.VisibleForTesting;
import org.apache.flink.api.connector.sink2.CommittingSinkWriter;
import org.apache.flink.api.connector.sink2.SinkWriter;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.table.data.RowData;
import org.apache.iceberg.PartitionField;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.flink.FlinkSchemaUtil;
import org.apache.iceberg.flink.FlinkWriteConf;
import org.apache.iceberg.flink.sink.RowDataTaskWriterFactory;
import org.apache.iceberg.flink.sink.SinkUtil;
import org.apache.iceberg.io.TaskWriter;
import org.apache.iceberg.io.WriteResult;
import org.apache.iceberg.relocated.com.google.common.base.MoreObjects;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Iceberg writer implementation for the {@link SinkWriter} interface. Used by the
 * DynamicIcebergSink. Writes out the data to the final place, and emits {@link DynamicWriteResult}
 * for every unique {@link WriteTarget} at checkpoint time.
 */
class DynamicWriter implements CommittingSinkWriter<DynamicRecordInternal, DynamicWriteResult> {

  private static final Logger LOG = LoggerFactory.getLogger(DynamicWriter.class);

  private final Map<WriteTarget, CachedTaskWriterFactory> taskWriterFactories;
  private final Map<WriteTarget, TaskWriter<RowData>> writers;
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
              Table table = catalog.loadTable(TableIdentifier.parse(writerKey.tableName()));
              CachedTaskWriterFactory cachedFactory = taskWriterFactories.get(writerKey);
              RowDataTaskWriterFactory taskWriterFactory;
              if (cachedFactory != null && cachedFactory.matches(table)) {
                taskWriterFactory = cachedFactory.factory;
              } else {
                if (cachedFactory != null) {
                  LOG.info(
                      "Table {} was re-created, rebuilding writer factory for the new table",
                      writerKey.tableName());
                }
                taskWriterFactory = createTaskWriterFactory(table, element);
                taskWriterFactories.put(
                    writerKey, new CachedTaskWriterFactory(table, taskWriterFactory));
              }

              taskWriterFactory.initialize(subTaskId, attemptId);
              return taskWriterFactory.create();
            })
        .write(element.rowData());
    metrics.mainMetricsGroup().getNumRecordsSendCounter().inc();
  }

  private RowDataTaskWriterFactory createTaskWriterFactory(
      Table table, DynamicRecordInternal element) {
    Set<Integer> equalityFieldIds = getEqualityFields(table, element.equalityFields());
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

    FlinkWriteConf flinkWriteConf = new FlinkWriteConf(table, commonWriteProperties, flinkConfig);
    Map<String, String> tableWriteProperties =
        SinkUtil.writeProperties(flinkWriteConf.dataFileFormat(), flinkWriteConf, table);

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
        element.spec());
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
  Map<WriteTarget, CachedTaskWriterFactory> getTaskWriterFactories() {
    return taskWriterFactories;
  }

  static class CachedTaskWriterFactory {
    private final UUID tableUuid;
    private final String tableLocation;
    private final RowDataTaskWriterFactory factory;

    CachedTaskWriterFactory(Table table, RowDataTaskWriterFactory factory) {
      this.tableUuid = table.uuid();
      this.tableLocation = table.location();
      this.factory = factory;
    }

    boolean matches(Table table) {
      return Objects.equals(tableUuid, table.uuid())
          && Objects.equals(tableLocation, table.location());
    }
  }
}
