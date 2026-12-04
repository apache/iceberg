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
package org.apache.iceberg.spark;

import static org.apache.hadoop.hive.conf.HiveConf.ConfVars.METASTOREURIS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.withSettings;

import java.util.Collections;
import java.util.List;
import org.apache.iceberg.catalog.LoadContext;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.spark.sql.catalyst.analysis.NoSuchNamespaceException;
import org.apache.spark.sql.catalyst.analysis.NoSuchTableException;
import org.apache.spark.sql.catalyst.analysis.NoSuchViewException;
import org.apache.spark.sql.connector.catalog.FunctionCatalog;
import org.apache.spark.sql.connector.catalog.Identifier;
import org.apache.spark.sql.connector.catalog.SupportsNamespaces;
import org.apache.spark.sql.connector.catalog.TableCatalog;
import org.apache.spark.sql.connector.catalog.ViewCatalog;
import org.apache.spark.sql.util.CaseInsensitiveStringMap;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

public class TestSparkSessionCatalog extends TestBase {
  private static final Identifier TABLE_IDENT = Identifier.of(new String[] {"default"}, "table");
  private static final Identifier VIEW_IDENT = Identifier.of(new String[] {"default"}, "view");
  private static final LoadContext REFERENCED_BY_CONTEXT =
      LoadContext.builder().referencedBy(List.of(TableIdentifier.of("default", "outer"))).build();

  private final String envHmsUriKey = "spark.hadoop." + METASTOREURIS.varname;
  private final String catalogHmsUriKey = "spark.sql.catalog.spark_catalog.uri";
  private final String hmsUri = hiveConf.get(METASTOREURIS.varname);

  @BeforeAll
  public static void setUpCatalog() {
    spark
        .conf()
        .set("spark.sql.catalog.spark_catalog", "org.apache.iceberg.spark.SparkSessionCatalog");
    spark.conf().set("spark.sql.catalog.spark_catalog.type", "hive");
  }

  @BeforeEach
  public void setupHmsUri() {
    spark.sessionState().catalogManager().reset();
    spark.conf().set(envHmsUriKey, hmsUri);
    spark.conf().set(catalogHmsUriKey, hmsUri);
  }

  @Test
  public void testValidateHmsUri() {
    // HMS uris match
    assertThat(spark.sessionState().catalogManager().v2SessionCatalog().defaultNamespace())
        .containsExactly("default");

    // HMS uris doesn't match
    spark.sessionState().catalogManager().reset();
    String catalogHmsUri = "RandomString";
    spark.conf().set(envHmsUriKey, hmsUri);
    spark.conf().set(catalogHmsUriKey, catalogHmsUri);

    assertThatThrownBy(() -> spark.sessionState().catalogManager().v2SessionCatalog())
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage(
            String.format(
                "Inconsistent Hive metastore URIs: %s (Spark session) != %s (spark_catalog)",
                hmsUri, catalogHmsUri));

    // no env HMS uri, only catalog HMS uri
    spark.sessionState().catalogManager().reset();
    spark.conf().set(catalogHmsUriKey, hmsUri);
    spark.conf().unset(envHmsUriKey);
    assertThat(spark.sessionState().catalogManager().v2SessionCatalog().defaultNamespace())
        .containsExactly("default");

    // no catalog HMS uri, only env HMS uri
    spark.sessionState().catalogManager().reset();
    spark.conf().set(envHmsUriKey, hmsUri);
    spark.conf().unset(catalogHmsUriKey);
    assertThat(spark.sessionState().catalogManager().v2SessionCatalog().defaultNamespace())
        .containsExactly("default");
  }

  @Test
  public void testLoadFunction() {
    String functionClass = "org.apache.hadoop.hive.ql.udf.generic.GenericUDFUpper";

    // load permanent UDF in Hive via FunctionCatalog
    spark.sql(String.format("CREATE FUNCTION perm_upper AS '%s'", functionClass));
    assertThat(scalarSql("SELECT perm_upper('xyz')"))
        .as("Load permanent UDF in Hive")
        .isEqualTo("XYZ");

    // load temporary UDF in Hive via FunctionCatalog
    spark.sql(String.format("CREATE TEMPORARY FUNCTION temp_upper AS '%s'", functionClass));
    assertThat(scalarSql("SELECT temp_upper('xyz')"))
        .as("Load temporary UDF in Hive")
        .isEqualTo("XYZ");

    // TODO: fix loading Iceberg built-in functions in SessionCatalog
  }

  @Test
  public void listViewsReturnsSessionCatalogViews() throws NoSuchNamespaceException {
    Identifier viewIdent = Identifier.of(new String[] {"default"}, "session_catalog_list_views");
    Identifier[] views = new Identifier[] {viewIdent};
    TableCatalog sessionCatalog =
        mock(
            TableCatalog.class,
            withSettings()
                .extraInterfaces(
                    FunctionCatalog.class, SupportsNamespaces.class, ViewCatalog.class));
    when(((ViewCatalog) sessionCatalog).listViews("default")).thenReturn(views);

    SparkSessionCatalog<?> catalog = new NoViewCatalog<>();
    catalog.initialize("spark_catalog", new CaseInsensitiveStringMap(Collections.emptyMap()));
    catalog.setDelegateCatalog(sessionCatalog);

    assertThat(catalog.listViews("default")).containsExactly(viewIdent);
  }

  @Test
  void loadTableWithReferencedByFailsWhenCatalogCannotPassContext() {
    TableCatalog icebergCatalog = icebergCatalogWithViews();
    SparkSessionCatalog<?> catalog = catalogWithViews(icebergCatalog, sessionCatalogWithViews());

    assertThatThrownBy(() -> catalog.loadTable(TABLE_IDENT, REFERENCED_BY_CONTEXT))
        .isInstanceOf(UnsupportedOperationException.class)
        .hasMessage(
            "Cannot load table default.table with referenced-by: %s does not support load context",
            icebergCatalog.getClass().getName());
  }

  @Test
  void loadTableWithoutReferencedByUsesCatalogWithoutContext() throws NoSuchTableException {
    TableCatalog icebergCatalog = icebergCatalogWithViews();
    SparkSessionCatalog<?> catalog = catalogWithViews(icebergCatalog, sessionCatalogWithViews());

    catalog.loadTable(TABLE_IDENT, LoadContext.empty());

    verify(icebergCatalog).loadTable(TABLE_IDENT);
  }

  @Test
  void loadTableWithoutReferencedByUsesCatalogWithoutContextWhenContextSupported()
      throws NoSuchTableException {
    TableCatalog icebergCatalog = icebergCatalogWithLoadContext();
    SparkSessionCatalog<?> catalog = catalogWithViews(icebergCatalog, sessionCatalogWithViews());

    catalog.loadTable(TABLE_IDENT, LoadContext.empty());

    verify(icebergCatalog).loadTable(TABLE_IDENT);
    verify((SparkSupportsLoadContext) icebergCatalog, never())
        .loadTable(any(Identifier.class), any(LoadContext.class));
  }

  @Test
  void loadTableWithReferencedByPassesContext() throws NoSuchTableException {
    TableCatalog icebergCatalog = icebergCatalogWithLoadContext();
    SparkSessionCatalog<?> catalog = catalogWithViews(icebergCatalog, sessionCatalogWithViews());

    catalog.loadTable(TABLE_IDENT, REFERENCED_BY_CONTEXT);

    verify((SparkSupportsLoadContext) icebergCatalog).loadTable(TABLE_IDENT, REFERENCED_BY_CONTEXT);
    verify(icebergCatalog, never()).loadTable(TABLE_IDENT);
  }

  @Test
  void loadTableAsOfVersionWithReferencedByPassesContext() throws NoSuchTableException {
    TableCatalog icebergCatalog = icebergCatalogWithLoadContext();
    SparkSessionCatalog<?> catalog = catalogWithViews(icebergCatalog, sessionCatalogWithViews());

    catalog.loadTable(TABLE_IDENT, "1", REFERENCED_BY_CONTEXT);

    verify((SparkSupportsLoadContext) icebergCatalog)
        .loadTable(TABLE_IDENT, "1", REFERENCED_BY_CONTEXT);
    verify(icebergCatalog, never()).loadTable(TABLE_IDENT, "1");
  }

  @Test
  void loadTableAsOfTimestampWithReferencedByPassesContext() throws NoSuchTableException {
    TableCatalog icebergCatalog = icebergCatalogWithLoadContext();
    SparkSessionCatalog<?> catalog = catalogWithViews(icebergCatalog, sessionCatalogWithViews());

    catalog.loadTable(TABLE_IDENT, 1L, REFERENCED_BY_CONTEXT);

    verify((SparkSupportsLoadContext) icebergCatalog)
        .loadTable(TABLE_IDENT, 1L, REFERENCED_BY_CONTEXT);
    verify(icebergCatalog, never()).loadTable(TABLE_IDENT, 1L);
  }

  @Test
  void loadViewWithoutReferencedByUsesCatalogWithoutContextWhenContextSupported()
      throws NoSuchViewException {
    TableCatalog icebergCatalog = icebergCatalogWithLoadContext();
    when(((ViewCatalog) icebergCatalog).viewExists(VIEW_IDENT)).thenReturn(true);
    SparkSessionCatalog<?> catalog = catalogWithViews(icebergCatalog, sessionCatalogWithViews());

    catalog.loadView(VIEW_IDENT, LoadContext.empty());

    verify((ViewCatalog) icebergCatalog).loadView(VIEW_IDENT);
    verify((SparkSupportsLoadContext) icebergCatalog, never())
        .loadView(any(Identifier.class), any(LoadContext.class));
  }

  @Test
  void loadViewWithReferencedByDoesNotCheckExistenceWithoutContext() throws NoSuchViewException {
    TableCatalog icebergCatalog = icebergCatalogWithLoadContext();
    SparkSessionCatalog<?> catalog = catalogWithViews(icebergCatalog, sessionCatalogWithViews());

    catalog.loadView(VIEW_IDENT, REFERENCED_BY_CONTEXT);

    verify((SparkSupportsLoadContext) icebergCatalog).loadView(VIEW_IDENT, REFERENCED_BY_CONTEXT);
    verify((ViewCatalog) icebergCatalog, never()).viewExists(any());
  }

  private static TableCatalog sessionCatalogWithViews() {
    return mock(
        TableCatalog.class,
        withSettings()
            .extraInterfaces(FunctionCatalog.class, SupportsNamespaces.class, ViewCatalog.class));
  }

  private static TableCatalog icebergCatalogWithViews() {
    return mock(TableCatalog.class, withSettings().extraInterfaces(ViewCatalog.class));
  }

  private static TableCatalog icebergCatalogWithLoadContext() {
    return mock(
        TableCatalog.class,
        withSettings().extraInterfaces(ViewCatalog.class, SparkSupportsLoadContext.class));
  }

  private static SparkSessionCatalog<?> catalogWithViews(
      TableCatalog icebergCatalog, TableCatalog sessionCatalog) {
    SparkSessionCatalog<?> catalog = new CatalogWithIcebergViews<>(icebergCatalog);
    catalog.initialize("spark_catalog", new CaseInsensitiveStringMap(Collections.emptyMap()));
    catalog.setDelegateCatalog(sessionCatalog);
    return catalog;
  }

  private static class CatalogWithIcebergViews<
          T extends TableCatalog & FunctionCatalog & SupportsNamespaces & ViewCatalog>
      extends SparkSessionCatalog<T> {
    private final TableCatalog icebergCatalog;

    private CatalogWithIcebergViews(TableCatalog icebergCatalog) {
      this.icebergCatalog = icebergCatalog;
    }

    @Override
    protected TableCatalog buildSparkCatalog(String name, CaseInsensitiveStringMap options) {
      return icebergCatalog;
    }
  }

  private static class NoViewCatalog<
          T extends TableCatalog & FunctionCatalog & SupportsNamespaces & ViewCatalog>
      extends SparkSessionCatalog<T> {
    @Override
    protected TableCatalog buildSparkCatalog(String name, CaseInsensitiveStringMap options) {
      return mock(TableCatalog.class);
    }
  }
}
