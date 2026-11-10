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
import java.util.Collections;
import java.util.Map;
import java.util.Set;
import org.apache.flink.annotation.Internal;
import org.apache.flink.annotation.VisibleForTesting;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.api.java.typeutils.TupleTypeInfo;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.table.data.RowData;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.flink.CatalogLoader;
import org.apache.iceberg.flink.FlinkWriteConf;

@Internal
class DynamicRecordProcessor<T> extends ProcessFunction<T, DynamicRecordInternal>
    implements Collector<DynamicRecord> {
  @VisibleForTesting
  static final String DYNAMIC_TABLE_UPDATE_STREAM = "dynamic-table-update-stream";

  @VisibleForTesting static final String DYNAMIC_FORWARD_STREAM = "dynamic-forward-stream";

  @VisibleForTesting static final String ERROR_STREAM = "error-stream";

  private final DynamicRecordGenerator<T> generator;
  private final CatalogLoader catalogLoader;
  private final Map<String, String> writeProperties;
  private final Configuration flinkConfig;
  private final boolean immediateUpdate;
  private final boolean dropUnusedColumns;
  private final int cacheMaximumSize;
  private final long cacheRefreshMs;
  private final int inputSchemasPerTableCacheMaximumSize;
  private final TableCreator tableCreator;
  private final boolean caseSensitive;
  private final DynamicRecordExceptionFilter errorFilter;

  private transient Catalog catalog;
  private transient TableMetadataCache tableCache;
  private transient HashKeyGenerator hashKeyGenerator;
  private transient TableUpdater updater;
  private transient OutputTag<DynamicRecordInternal> updateStream;
  private transient OutputTag<DynamicRecordInternal> forwardStream;
  private transient OutputTag<Tuple2<DynamicRecordInternal, Exception>> errorStream;
  private transient Collector<DynamicRecordInternal> collector;
  private transient DynamicRecordInternal prepared;
  private transient OutputTag<DynamicRecordInternal> preparedTag;
  private transient DynamicRecordWithConfig dynamicRecordWithConfig;
  private transient Context context;

  DynamicRecordProcessor(
      DynamicRecordGenerator<T> generator,
      CatalogLoader catalogLoader,
      TableCreator tableCreator,
      FlinkDynamicSinkConf sinkConfig,
      Map<String, String> writeProperties,
      Configuration flinkConfig,
      DynamicRecordExceptionFilter errorFilter) {
    this.generator = generator;
    this.catalogLoader = catalogLoader;
    this.flinkConfig = flinkConfig;
    this.writeProperties = writeProperties;
    this.immediateUpdate = sinkConfig.immediateTableUpdate();
    this.cacheMaximumSize = sinkConfig.cacheMaxSize();
    this.cacheRefreshMs = sinkConfig.cacheRefreshMs();
    this.inputSchemasPerTableCacheMaximumSize = sinkConfig.inputSchemasPerTableCacheMaxSize();
    this.tableCreator = tableCreator;
    this.caseSensitive = sinkConfig.caseSensitive();
    this.dropUnusedColumns = sinkConfig.dropUnusedColumns();
    this.errorFilter = errorFilter;
  }

  @Override
  public void open(OpenContext openContext) throws Exception {
    super.open(openContext);
    this.catalog = catalogLoader.loadCatalog();
    this.tableCache =
        new TableMetadataCache(
            catalog,
            cacheMaximumSize,
            cacheRefreshMs,
            inputSchemasPerTableCacheMaximumSize,
            caseSensitive,
            dropUnusedColumns);
    this.hashKeyGenerator =
        new HashKeyGenerator(
            cacheMaximumSize, getRuntimeContext().getTaskInfo().getMaxNumberOfParallelSubtasks());
    // Always create updater — needed for forced immediate updates on forward records
    this.updater = new TableUpdater(tableCache, catalog, caseSensitive, dropUnusedColumns);
    // Always create forward stream tag for forward (distributionMode == null) records
    this.forwardStream =
        new OutputTag<>(
            DYNAMIC_FORWARD_STREAM,
            new DynamicRecordInternalType(
                catalogLoader, true, cacheMaximumSize, inputSchemasPerTableCacheMaximumSize)) {};
    if (!immediateUpdate) {
      updateStream =
          new OutputTag<>(
              DYNAMIC_TABLE_UPDATE_STREAM,
              new DynamicRecordInternalType(
                  catalogLoader, true, cacheMaximumSize, inputSchemasPerTableCacheMaximumSize)) {};
    }

    if (errorFilter != null) {
      errorStream =
          new OutputTag<>(
              ERROR_STREAM,
              new TupleTypeInfo<>(
                  new DynamicRecordInternalType(
                      catalogLoader, true, cacheMaximumSize, inputSchemasPerTableCacheMaximumSize),
                  TypeInformation.of(Exception.class)));
    }

    this.dynamicRecordWithConfig =
        new DynamicRecordWithConfig(new FlinkWriteConf(writeProperties, flinkConfig));
    generator.open(openContext);
  }

  @Override
  public void processElement(T element, Context ctx, Collector<DynamicRecordInternal> out)
      throws Exception {
    this.context = ctx;
    this.collector = out;
    generator.generate(element, this);
  }

  @Override
  public void collect(DynamicRecord inputData) {
    DynamicRecordWithConfig data = dynamicRecordWithConfig.wrap(inputData);
    try {
      prepare(data);
    } catch (RuntimeException e) {
      // Divert only failures the filter whitelists; otherwise propagate so Flink can retry.
      if (errorFilter != null && errorFilter.shouldDivert(e)) {
        context.output(
            errorStream,
            Tuple2.of(
                new DynamicRecordInternal(
                    data.tableIdentifier().toString(),
                    data.branch(),
                    data.schema(),
                    data.rowData(),
                    data.spec(),
                    -1,
                    data.upsertMode(),
                    equalityFieldIdsOrEmpty(data)),
                e));
        return;
      }

      throw e;
    }

    // Emitting runs the operators chained to this one: their failures are not about this record.
    if (preparedTag != null) {
      context.output(preparedTag, prepared);
    } else {
      collector.collect(prepared);
    }
  }

  private static Set<Integer> equalityFieldIdsOrEmpty(DynamicRecord data) {
    try {
      return DynamicSinkUtil.getEqualityFieldIds(data.equalityFields(), data.schema());
    } catch (RuntimeException e) {
      return Collections.emptySet();
    }
  }

  private void prepare(DynamicRecordWithConfig data) {
    boolean isForward = isForwardEligible(data);
    boolean exists = tableCache.exists(data.tableIdentifier());
    String foundBranch = exists ? tableCache.branch(data.tableIdentifier(), data.branch()) : null;

    TableMetadataCache.ResolvedSchemaInfo foundSchema =
        exists
            ? tableCache.schema(data.tableIdentifier(), data.schema())
            : TableMetadataCache.NOT_FOUND;

    PartitionSpec foundSpec = exists ? tableCache.spec(data.tableIdentifier(), data.spec()) : null;

    boolean needsUpdate =
        !exists
            || foundBranch == null
            || foundSpec == null
            || foundSchema.compareResult() == CompareSchemasVisitor.Result.SCHEMA_UPDATE_NEEDED;

    if (needsUpdate) {
      if (isForward || immediateUpdate) {
        // Forward records always force immediate update
        Tuple2<TableMetadataCache.ResolvedSchemaInfo, PartitionSpec> newData =
            updater.update(
                data.tableIdentifier(), data.branch(), data.schema(), data.spec(), tableCreator);
        prepareEmit(
            data,
            newData.f0.resolvedTableSchema(),
            newData.f0.recordConverter(),
            newData.f1,
            isForward);
      } else {
        // Shuffled records with immediateUpdate=false go to the update side output.
        // Key them with the record's own schema, spec and row: the raw row is laid out by the
        // record's schema, so the table's schema or spec cannot be used with it.
        int writerKey = hashKeyGenerator.generateKey(data);
        this.prepared =
            new DynamicRecordInternal(
                data.tableIdentifier().toString(),
                data.branch(),
                data.schema(),
                data.rowData(),
                data.spec(),
                writerKey,
                data.upsertMode(),
                DynamicSinkUtil.getEqualityFieldIds(data.equalityFields(), data.schema()));
        this.preparedTag = updateStream;
      }
    } else {
      prepareEmit(
          data,
          foundSchema.resolvedTableSchema(),
          foundSchema.recordConverter(),
          foundSpec,
          isForward);
    }
  }

  private void prepareEmit(
      DynamicRecord data,
      Schema schema,
      DataConverter recordConverter,
      PartitionSpec spec,
      boolean forward) {
    Set<Integer> equalityFieldIds =
        DynamicSinkUtil.getEqualityFieldIds(data.equalityFields(), schema);
    // Validate before writing: an invalid upsert config or a record that cannot be converted to the
    // target schema throws here and is diverted/failed at this stage, never reaching the writer.
    DynamicSinkUtil.validateUpsert(data.upsertMode(), spec, equalityFieldIds);
    RowData rowData = (RowData) recordConverter.convert(data.rowData());
    // writerKey is unused in the forward path.
    int writerKey = forward ? -1 : hashKeyGenerator.generateKey(data, schema, spec, rowData);
    this.prepared =
        new DynamicRecordInternal(
            data.tableIdentifier().toString(),
            data.branch(),
            schema,
            rowData,
            spec,
            writerKey,
            data.upsertMode(),
            equalityFieldIds);
    this.preparedTag = forward ? forwardStream : null;
  }

  @Override
  public void close() {
    try (Closeable ignored = DynamicSinkUtil.closeable(catalog)) {
      super.close();
    } catch (Exception e) {
      throw new RuntimeException(e);
    }
  }

  /**
   * Forward mode is incompatible with equality fields: records sharing the same equality key must
   * land on the same writer subtask to preserve equality-delete semantics. A record can only take
   * the forward path when the user requested it (null distribution mode) and the record resolves to
   * an empty equality-field set (no user-supplied set and no schema identifier fields).
   */
  @VisibleForTesting
  static boolean isForwardEligible(DynamicRecord data) {
    return data.distributionMode() == null
        && DynamicSinkUtil.resolveEqualityFieldNames(data.equalityFields(), data.schema())
            .isEmpty();
  }
}
