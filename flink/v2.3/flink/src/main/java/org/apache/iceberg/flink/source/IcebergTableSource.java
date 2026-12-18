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
package org.apache.iceberg.flink.source;

import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;
import org.apache.flink.annotation.Internal;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.ReadableConfig;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.catalog.Column;
import org.apache.flink.table.catalog.ResolvedSchema;
import org.apache.flink.table.connector.ChangelogMode;
import org.apache.flink.table.connector.ProviderContext;
import org.apache.flink.table.connector.source.DataStreamScanProvider;
import org.apache.flink.table.connector.source.DynamicTableSource;
import org.apache.flink.table.connector.source.LookupTableSource;
import org.apache.flink.table.connector.source.ScanTableSource;
import org.apache.flink.table.connector.source.abilities.SupportsFilterPushDown;
import org.apache.flink.table.connector.source.abilities.SupportsLimitPushDown;
import org.apache.flink.table.connector.source.abilities.SupportsProjectionPushDown;
import org.apache.flink.table.connector.source.abilities.SupportsSourceWatermark;
import org.apache.flink.table.connector.source.lookup.LookupFunctionProvider;
import org.apache.flink.table.connector.source.lookup.LookupOptions;
import org.apache.flink.table.connector.source.lookup.cache.trigger.CacheReloadTrigger;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.expressions.ResolvedExpression;
import org.apache.flink.table.factories.FactoryUtil;
import org.apache.flink.table.functions.LookupFunction;
import org.apache.flink.table.legacy.api.TableSchema;
import org.apache.flink.table.types.DataType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.flink.FlinkConfParser;
import org.apache.iceberg.flink.FlinkConfigOptions;
import org.apache.iceberg.flink.FlinkFilters;
import org.apache.iceberg.flink.FlinkReadOptions;
import org.apache.iceberg.flink.TableLoader;
import org.apache.iceberg.flink.source.assigner.SplitAssignerType;
import org.apache.iceberg.flink.source.lookup.FullCacheReloadTriggerFactory;
import org.apache.iceberg.flink.source.lookup.IcebergFullCachingLookupFunction;
import org.apache.iceberg.flink.source.lookup.IcebergLookupOptions;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableList;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.util.PropertyUtil;

/** Flink Iceberg table source. */
@Internal
public class IcebergTableSource
    implements ScanTableSource,
        SupportsProjectionPushDown,
        SupportsFilterPushDown,
        SupportsLimitPushDown,
        SupportsSourceWatermark,
        LookupTableSource {

  private int[] projectedFields;
  private Long limit;
  private List<Expression> filters;

  private final TableLoader loader;
  private final ResolvedSchema schema;
  private final Map<String, String> properties;
  private final boolean isLimitPushDown;
  private final ReadableConfig readableConfig;
  private final FlinkConfParser flinkConfParser;

  private IcebergTableSource(IcebergTableSource toCopy) {
    this.loader = toCopy.loader;
    this.schema = toCopy.schema;
    this.properties = toCopy.properties;
    this.projectedFields = toCopy.projectedFields;
    this.isLimitPushDown = toCopy.isLimitPushDown;
    this.limit = toCopy.limit;
    this.filters = toCopy.filters;
    this.readableConfig = toCopy.readableConfig;
    this.flinkConfParser = toCopy.flinkConfParser;
  }

  public IcebergTableSource(
      TableLoader loader,
      ResolvedSchema schema,
      Map<String, String> properties,
      ReadableConfig readableConfig) {
    this(loader, schema, properties, null, false, null, ImmutableList.of(), readableConfig);
  }

  private IcebergTableSource(
      TableLoader loader,
      ResolvedSchema schema,
      Map<String, String> properties,
      int[] projectedFields,
      boolean isLimitPushDown,
      Long limit,
      List<Expression> filters,
      ReadableConfig readableConfig) {
    this.loader = loader;
    this.schema = schema;
    this.properties = properties;
    this.projectedFields = projectedFields;
    this.isLimitPushDown = isLimitPushDown;
    this.limit = limit;
    this.filters = filters;
    this.readableConfig = readableConfig;
    this.flinkConfParser = new FlinkConfParser(properties, readableConfig);
  }

  @Override
  public void applyProjection(int[][] projectFields, DataType producedDataType) {
    this.projectedFields = new int[projectFields.length];
    for (int i = 0; i < projectFields.length; i++) {
      Preconditions.checkArgument(
          projectFields[i].length == 1, "Don't support nested projection in iceberg source now.");
      this.projectedFields[i] = projectFields[i][0];
    }
  }

  @SuppressWarnings("deprecation")
  private DataStream<RowData> createDataStream(StreamExecutionEnvironment execEnv) {
    return FlinkSource.forRowData()
        .env(execEnv)
        .tableLoader(loader)
        .setAll(properties)
        .project(TableSchema.fromResolvedSchema(getProjectedSchema()))
        .limit(limit)
        .filters(filters)
        .flinkConf(readableConfig)
        .build();
  }

  private DataStream<RowData> createFLIP27Stream(StreamExecutionEnvironment env) {
    SplitAssignerType assignerType =
        readableConfig.get(FlinkConfigOptions.TABLE_EXEC_SPLIT_ASSIGNER_TYPE);
    return IcebergSource.forRowData()
        .tableLoader(loader)
        .assignerFactory(assignerType.factory())
        .setAll(properties)
        .project(getProjectedSchema())
        .limit(limit)
        .filters(filters)
        .flinkConfig(readableConfig)
        .buildStream(env);
  }

  private ResolvedSchema getProjectedSchema() {
    if (projectedFields == null) {
      return schema;
    } else {
      List<Column> fullColumns = schema.getColumns();
      return ResolvedSchema.of(
          Arrays.stream(projectedFields).mapToObj(fullColumns::get).collect(Collectors.toList()));
    }
  }

  @Override
  public void applyLimit(long newLimit) {
    this.limit = newLimit;
  }

  @Override
  public Result applyFilters(List<ResolvedExpression> flinkFilters) {
    List<ResolvedExpression> acceptedFilters = Lists.newArrayList();
    List<Expression> expressions = Lists.newArrayList();

    for (ResolvedExpression resolvedExpression : flinkFilters) {
      Optional<Expression> icebergExpression = FlinkFilters.convert(resolvedExpression);
      if (icebergExpression.isPresent()) {
        expressions.add(icebergExpression.get());
        acceptedFilters.add(resolvedExpression);
      }
    }

    this.filters = expressions;
    return Result.of(acceptedFilters, flinkFilters);
  }

  @Override
  public void applySourceWatermark() {
    Preconditions.checkArgument(
        readableConfig.get(FlinkConfigOptions.TABLE_EXEC_ICEBERG_USE_FLIP27_SOURCE),
        "Source watermarks are supported only in flip-27 iceberg source implementation");

    String watermarkColumn =
        flinkConfParser
            .stringConf()
            .option(FlinkReadOptions.WATERMARK_COLUMN)
            .flinkConfig(FlinkReadOptions.WATERMARK_COLUMN_OPTION)
            .parseOptional();
    Preconditions.checkArgument(
        watermarkColumn != null,
        "Cannot use source watermarks: neither table option '%s' nor session option '%s' is set",
        FlinkReadOptions.WATERMARK_COLUMN,
        FlinkReadOptions.WATERMARK_COLUMN_OPTION.key());
  }

  @Override
  public boolean supportsNestedProjection() {
    // TODO: support nested projection
    return false;
  }

  @Override
  public ChangelogMode getChangelogMode() {
    return ChangelogMode.insertOnly();
  }

  @Override
  public ScanRuntimeProvider getScanRuntimeProvider(ScanContext runtimeProviderContext) {
    return new DataStreamScanProvider() {
      @Override
      public DataStream<RowData> produceDataStream(
          ProviderContext providerContext, StreamExecutionEnvironment execEnv) {
        if (readableConfig.get(FlinkConfigOptions.TABLE_EXEC_ICEBERG_USE_FLIP27_SOURCE)) {
          return createFLIP27Stream(execEnv);
        } else {
          return createDataStream(execEnv);
        }
      }

      @Override
      public boolean isBounded() {
        return FlinkSource.isBounded(properties);
      }

      @Override
      public Optional<Integer> getParallelism() {
        return Optional.ofNullable(
            PropertyUtil.propertyAsNullableInt(properties, FactoryUtil.SOURCE_PARALLELISM.key()));
      }
    };
  }

  @Override
  public DynamicTableSource copy() {
    return new IcebergTableSource(this);
  }

  @Override
  public String asSummaryString() {
    return "Iceberg table source";
  }

  @Override
  public LookupRuntimeProvider getLookupRuntimeProvider(LookupContext context) {
    int[][] lookupKeys = context.getKeys();
    int[] lookupKeyIndexes = new int[lookupKeys.length];
    for (int i = 0; i < lookupKeys.length; i++) {
      Preconditions.checkArgument(
          lookupKeys[i].length == 1, "Iceberg lookup source doesn't support nested lookup key.");
      lookupKeyIndexes[i] = lookupKeys[i][0];
    }

    ResolvedSchema projected = getProjectedSchema();
    RowType projectedRowType = (RowType) projected.toPhysicalRowDataType().getLogicalType();

    LookupOptions.LookupCacheType requestedCacheType =
        flinkConfParser
            .enumConfParser(LookupOptions.LookupCacheType.class)
            .option(LookupOptions.CACHE_TYPE.key())
            .flinkConfig(IcebergLookupOptions.CACHE_TYPE)
            .parseOptional();
    Preconditions.checkArgument(
        requestedCacheType == null || requestedCacheType == LookupOptions.LookupCacheType.FULL,
        "Iceberg lookup join only supports %s=FULL, but it is set to '%s'. NONE and PARTIAL are "
            + "not supported, because an Iceberg table cannot be point-looked-up.",
        LookupOptions.CACHE_TYPE.key(),
        requestedCacheType);

    boolean eagerLoad =
        flinkConfParser
            .booleanConf()
            .option(IcebergLookupOptions.FULL_CACHE_EAGER_LOAD.key())
            .flinkConfig(IcebergLookupOptions.FULL_CACHE_EAGER_LOAD)
            .defaultValue(IcebergLookupOptions.FULL_CACHE_EAGER_LOAD.defaultValue())
            .parse();

    boolean caseSensitive =
        flinkConfParser
            .booleanConf()
            .option(FlinkReadOptions.CASE_SENSITIVE)
            .flinkConfig(FlinkReadOptions.CASE_SENSITIVE_OPTION)
            .defaultValue(FlinkReadOptions.CASE_SENSITIVE_OPTION.defaultValue())
            .parse();

    CacheReloadTrigger reloadTrigger = FullCacheReloadTriggerFactory.create(lookupConfiguration());

    LookupFunction lookupFn =
        new IcebergFullCachingLookupFunction(
            loader,
            projectedRowType,
            lookupKeyIndexes,
            filters,
            caseSensitive,
            eagerLoad,
            reloadTrigger);
    return LookupFunctionProvider.of(lookupFn);
  }

  private Configuration lookupConfiguration() {
    Map<String, String> options = Maps.newHashMap(readableConfig.toMap());
    options.putAll(properties);
    return Configuration.fromMap(options);
  }
}
