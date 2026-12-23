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
import java.util.Map;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.Schema;
import org.apache.flink.table.catalog.CatalogTable;
import org.apache.flink.table.catalog.Column;
import org.apache.flink.table.catalog.ObjectIdentifier;
import org.apache.flink.table.catalog.ResolvedCatalogTable;
import org.apache.flink.table.catalog.ResolvedSchema;
import org.apache.flink.table.factories.FactoryUtil;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class TestFlinkDynamicTableFactory {
  private static final ObjectIdentifier IDENTIFIER = ObjectIdentifier.of("catalog", "db", "tbl");

  private final Map<String, String> options = Maps.newHashMap();

  @BeforeEach
  void before() {
    TrackingCatalog.opened = 0;
    TrackingCatalog.closed = 0;
    options.put(CatalogProperties.CATALOG_IMPL, TrackingCatalog.class.getName());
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
  void failedTableCreationClosesTemporaryCatalog() {
    options.put(TrackingCatalog.FAIL_CREATE, "true");

    assertThatThrownBy(() -> createSink(new FlinkDynamicTableFactory()))
        .hasRootCauseMessage("Cannot create table");

    assertThat(TrackingCatalog.opened).isEqualTo(1);
    assertThat(TrackingCatalog.closed).isEqualTo(1);
  }

  @Test
  void providedCatalogStaysOpen() {
    FlinkCatalog catalog =
        (FlinkCatalog)
            new FlinkCatalogFactory()
                .createCatalog("catalog", options, FlinkCatalogFactory.clusterHadoopConf());

    createSource(new FlinkDynamicTableFactory(catalog));
    createSink(new FlinkDynamicTableFactory(catalog));

    assertThat(TrackingCatalog.opened).isEqualTo(1);
    assertThat(TrackingCatalog.closed).isZero();
  }

  private void createSource(FlinkDynamicTableFactory factory) {
    FactoryUtil.createDynamicTableSource(
        factory, IDENTIFIER, table(), Map.of(), new Configuration(), loader(), false);
  }

  private void createSink(FlinkDynamicTableFactory factory) {
    FactoryUtil.createDynamicTableSink(
        factory, IDENTIFIER, table(), Map.of(), new Configuration(), loader(), false);
  }

  private static ClassLoader loader() {
    return Thread.currentThread().getContextClassLoader();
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

  public static class TrackingCatalog extends InMemoryCatalog {
    private static final String FAIL_CREATE = "fail-create";
    private static int opened = 0;
    private static int closed = 0;

    private boolean failCreate;

    @Override
    public void initialize(String name, Map<String, String> properties) {
      super.initialize(name, properties);
      this.failCreate = Boolean.parseBoolean(properties.get(FAIL_CREATE));
      opened += 1;
    }

    @Override
    public TableBuilder buildTable(TableIdentifier identifier, org.apache.iceberg.Schema schema) {
      if (failCreate) {
        throw new IllegalStateException("Cannot create table");
      }

      return super.buildTable(identifier, schema);
    }

    @Override
    public void close() throws IOException {
      closed += 1;
      super.close();
    }
  }
}
