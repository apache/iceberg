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
package org.apache.iceberg.jdbc;

import static org.apache.iceberg.types.Types.NestedField.optional;
import static org.apache.iceberg.types.Types.NestedField.required;
import static org.assertj.core.api.Assertions.assertThat;

import java.nio.file.Path;
import java.util.Map;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.Schema;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Checks the catalog's own SQL on a real database: the upgrade of the catalog tables from the V0 to
 * the V1 schema, and the queries behind {@link JdbcCatalog#namespaceExists(Namespace)}.
 */
public abstract class JdbcSchemaUpgradeIntegrationTestBase {

  private static final Schema SCHEMA =
      new Schema(
          required(1, "id", Types.IntegerType.get()), optional(2, "data", Types.StringType.get()));

  private static final Namespace NAMESPACE = Namespace.of("db", "ns1");
  private static final TableIdentifier TABLE = TableIdentifier.of(NAMESPACE, "t1");

  @TempDir private Path tableDir;

  protected abstract JdbcTestDatabase database();

  @BeforeEach
  public void dropCatalogTables() {
    database().dropCatalogTables();
  }

  private JdbcCatalog initCatalog(JdbcUtil.SchemaVersion schemaVersion) {
    Map<String, String> properties = Maps.newHashMap(database().connectionProperties());
    properties.put(CatalogProperties.WAREHOUSE_LOCATION, tableDir.toAbsolutePath().toString());
    properties.put(JdbcUtil.SCHEMA_VERSION_PROPERTY, schemaVersion.name());

    JdbcCatalog catalog = new JdbcCatalog();
    catalog.setConf(new Configuration());
    catalog.initialize("testCatalog", properties);
    return catalog;
  }

  private boolean hasRecordTypeColumn() {
    return database().hasColumn(JdbcUtil.CATALOG_TABLE_VIEW_NAME, JdbcUtil.RECORD_TYPE);
  }

  @Test
  public void upgradeFromV0ToV1() {
    try (JdbcCatalog catalog = initCatalog(JdbcUtil.SchemaVersion.V0)) {
      catalog.createTable(TABLE, SCHEMA);
      assertThat(catalog.namespaceExists(NAMESPACE)).isTrue();
    }

    assertThat(hasRecordTypeColumn()).isFalse();

    // opening the catalog with the V1 schema adds the record type column to the existing table
    try (JdbcCatalog catalog = initCatalog(JdbcUtil.SchemaVersion.V1)) {
      assertThat(hasRecordTypeColumn()).isTrue();
      assertThat(catalog.listTables(NAMESPACE)).containsExactly(TABLE);
      assertThat(catalog.loadTable(TABLE).schema().asStruct()).isEqualTo(SCHEMA.asStruct());

      TableIdentifier view = TableIdentifier.of(NAMESPACE, "v1");
      catalog
          .buildView(view)
          .withSchema(SCHEMA)
          .withDefaultNamespace(NAMESPACE)
          .withQuery("spark", "select * from db.ns1.t1")
          .create();

      assertThat(catalog.listViews(NAMESPACE)).containsExactly(view);
      assertThat(catalog.listTables(NAMESPACE)).containsExactly(TABLE);
    }

    // opening it again with the V1 schema finds the upgraded table and changes nothing
    try (JdbcCatalog catalog = initCatalog(JdbcUtil.SchemaVersion.V1)) {
      assertThat(catalog.listViews(NAMESPACE)).hasSize(1);
      assertThat(catalog.listTables(NAMESPACE)).containsExactly(TABLE);
    }
  }

  @Test
  public void namespaceExists() {
    try (JdbcCatalog catalog = initCatalog(JdbcUtil.SchemaVersion.V1)) {
      catalog.createTable(TABLE, SCHEMA);
      catalog.createNamespace(Namespace.of("props"), ImmutableMap.of("owner", "iceberg"));

      // namespaces that only hold tables, and their parents
      assertThat(catalog.namespaceExists(NAMESPACE)).isTrue();
      assertThat(catalog.namespaceExists(Namespace.of("db"))).isTrue();
      // a namespace that only has properties
      assertThat(catalog.namespaceExists(Namespace.of("props"))).isTrue();

      assertThat(catalog.namespaceExists(Namespace.of("other"))).isFalse();
      assertThat(catalog.namespaceExists(Namespace.of("db", "ns2"))).isFalse();
      assertThat(catalog.namespaceExists(Namespace.of("db", "ns1", "ns2"))).isFalse();
    }
  }
}
