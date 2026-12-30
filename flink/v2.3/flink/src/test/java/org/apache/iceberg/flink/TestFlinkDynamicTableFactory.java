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
package org.apache.iceberg.flink;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.IOException;
import java.nio.file.Path;
import java.util.Map;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.Schema;
import org.apache.flink.table.catalog.CatalogTable;
import org.apache.flink.table.catalog.Column;
import org.apache.flink.table.catalog.ObjectIdentifier;
import org.apache.flink.table.catalog.ResolvedCatalogTable;
import org.apache.flink.table.catalog.ResolvedSchema;
import org.apache.flink.table.catalog.exceptions.CatalogException;
import org.apache.flink.table.connector.sink.DynamicTableSink;
import org.apache.flink.table.connector.source.DynamicTableSource;
import org.apache.flink.table.factories.FactoryUtil;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.common.DynFields;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class TestFlinkDynamicTableFactory {
  private static final ObjectIdentifier IDENTIFIER = ObjectIdentifier.of("catalog", "db", "tbl");

  private final Map<String, String> options = Maps.newHashMap();

  @TempDir private Path warehouse;

  @BeforeEach
  void before() {
    TrackingCatalog.opened = 0;
    TrackingCatalog.closed = 0;
    options.put(CatalogProperties.CATALOG_IMPL, TrackingCatalog.class.getName());
    options.put(CatalogProperties.WAREHOUSE_LOCATION, warehouse.toUri().toString());
    options.put(FlinkCreateTableOptions.CATALOG_NAME.key(), "catalog");
  }

  @Test
  void sourceClosesTemporaryCatalog() {
    createSource(new FlinkDynamicTableFactory());

    assertThat(TrackingCatalog.opened).isEqualTo(1);
    assertThat(TrackingCatalog.closed).isEqualTo(1);
  }

  @Test
  void sinkClosesTemporaryCatalog() {
    createSink(new FlinkDynamicTableFactory());

    assertThat(TrackingCatalog.opened).isEqualTo(1);
    assertThat(TrackingCatalog.closed).isEqualTo(1);
  }

  @Test
  void dynamicSinkClosesTemporaryCatalog() {
    options.put(FlinkCreateTableOptions.USE_DYNAMIC_ICEBERG_SINK.key(), "true");
    options.put(FlinkCreateTableOptions.DYNAMIC_RECORD_GENERATOR_IMPL.key(), "unused");

    createSink(new FlinkDynamicTableFactory());

    assertThat(TrackingCatalog.opened).isEqualTo(1);
    assertThat(TrackingCatalog.closed).isEqualTo(1);
  }

  @Test
  void existingTableClosesTemporaryCatalog() {
    createSink(new FlinkDynamicTableFactory());
    createSource(new FlinkDynamicTableFactory());

    assertThat(TrackingCatalog.opened).isEqualTo(2);
    assertThat(TrackingCatalog.closed).isEqualTo(2);
  }

  @Test
  void sourceLoaderOpensNewCatalog() throws IOException {
    DynamicTableSource source = createSource(new FlinkDynamicTableFactory());

    try (TableLoader loader = hiddenField(source, "loader")) {
      loader.open();

      assertThat(loader.loadTable().name()).isEqualTo(IDENTIFIER.asSummaryString());
      assertThat(TrackingCatalog.opened).isEqualTo(2);
      assertThat(TrackingCatalog.closed).isEqualTo(1);
    }
  }

  @Test
  void sinkLoaderOpensNewCatalog() throws IOException {
    DynamicTableSink sink = createSink(new FlinkDynamicTableFactory());

    try (TableLoader loader = hiddenField(sink, "tableLoader")) {
      loader.open();

      assertThat(loader.loadTable().name()).isEqualTo(IDENTIFIER.asSummaryString());
      assertThat(TrackingCatalog.opened).isEqualTo(2);
      assertThat(TrackingCatalog.closed).isEqualTo(1);
    }
  }

  @Test
  void dynamicSinkLoaderOpensNewCatalog() throws IOException {
    options.put(FlinkCreateTableOptions.USE_DYNAMIC_ICEBERG_SINK.key(), "true");
    options.put(FlinkCreateTableOptions.DYNAMIC_RECORD_GENERATOR_IMPL.key(), "unused");

    DynamicTableSink sink = createSink(new FlinkDynamicTableFactory());
    CatalogLoader loader = hiddenField(sink, "catalogLoader");

    try (TrackingCatalog catalog = (TrackingCatalog) loader.loadCatalog()) {
      assertThat(TrackingCatalog.opened).isEqualTo(2);
      assertThat(TrackingCatalog.closed).isEqualTo(1);
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"create namespace", "load table", "create table"})
  void failureClosesTemporaryCatalog(String operation) {
    options.put(TrackingCatalog.FAIL_OPERATION, operation);

    assertThatThrownBy(() -> createSink(new FlinkDynamicTableFactory()))
        .rootCause()
        .isInstanceOf(IllegalStateException.class)
        .hasMessage("Cannot %s", operation);

    assertThat(TrackingCatalog.opened).isEqualTo(1);
    assertThat(TrackingCatalog.closed).isEqualTo(1);
  }

  @Test
  void closeFailureDoesNotHideOriginalFailure() {
    options.put(TrackingCatalog.FAIL_OPERATION, "load table");
    options.put(TrackingCatalog.FAIL_CLOSE, "true");

    assertThatThrownBy(() -> createSink(new FlinkDynamicTableFactory()))
        .rootCause()
        .isInstanceOf(IllegalStateException.class)
        .hasMessage("Cannot load table")
        .hasSuppressedException(new CatalogException(new IOException("Cannot close catalog")));
  }

  @Test
  void providedCatalogStaysOpen() {
    try (FlinkCatalog catalog =
        (FlinkCatalog)
            new FlinkCatalogFactory()
                .createCatalog("catalog", options, FlinkCatalogFactory.clusterHadoopConf())) {
      createSource(new FlinkDynamicTableFactory(catalog));
      createSink(new FlinkDynamicTableFactory(catalog));

      options.put(FlinkCreateTableOptions.USE_DYNAMIC_ICEBERG_SINK.key(), "true");
      options.put(FlinkCreateTableOptions.DYNAMIC_RECORD_GENERATOR_IMPL.key(), "unused");
      createSink(new FlinkDynamicTableFactory(catalog));

      assertThat(TrackingCatalog.opened).isEqualTo(1);
      assertThat(TrackingCatalog.closed).isZero();
    }
  }

  private DynamicTableSource createSource(FlinkDynamicTableFactory factory) {
    return FactoryUtil.createDynamicTableSource(
        factory, IDENTIFIER, table(), Map.of(), new Configuration(), loader(), false);
  }

  private DynamicTableSink createSink(FlinkDynamicTableFactory factory) {
    return FactoryUtil.createDynamicTableSink(
        factory, IDENTIFIER, table(), Map.of(), new Configuration(), loader(), false);
  }

  private static ClassLoader loader() {
    return Thread.currentThread().getContextClassLoader();
  }

  private static <T> T hiddenField(Object connector, String name) {
    return DynFields.builder().hiddenImpl(connector.getClass(), name).<T>build(connector).get();
  }

  private ResolvedCatalogTable table() {
    ResolvedSchema schema = ResolvedSchema.of(Column.physical("id", DataTypes.BIGINT()));
    return new ResolvedCatalogTable(
        CatalogTable.newBuilder()
            .schema(Schema.newBuilder().fromResolvedSchema(schema).build())
            .options(options)
            .build(),
        schema);
  }

  public static class TrackingCatalog extends HadoopCatalog {
    private static final String FAIL_OPERATION = "fail-operation";
    private static final String FAIL_CLOSE = "fail-close";
    private static int opened = 0;
    private static int closed = 0;

    private String failOperation;
    private boolean failClose;

    @Override
    public void initialize(String name, Map<String, String> properties) {
      super.initialize(name, properties);
      this.failOperation = properties.get(FAIL_OPERATION);
      this.failClose = Boolean.parseBoolean(properties.get(FAIL_CLOSE));
      opened += 1;
    }

    @Override
    public void createNamespace(Namespace namespace, Map<String, String> metadata) {
      failIfRequested("create namespace");
      super.createNamespace(namespace, metadata);
    }

    @Override
    public Table loadTable(TableIdentifier identifier) {
      failIfRequested("load table");
      return super.loadTable(identifier);
    }

    @Override
    public TableBuilder buildTable(TableIdentifier identifier, org.apache.iceberg.Schema schema) {
      failIfRequested("create table");
      return super.buildTable(identifier, schema);
    }

    @Override
    public void close() throws IOException {
      closed += 1;
      super.close();
      if (failClose) {
        throw new IOException("Cannot close catalog");
      }
    }

    private void failIfRequested(String operation) {
      if (operation.equals(failOperation)) {
        throw new IllegalStateException("Cannot " + operation);
      }
    }
  }
}
