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
package org.apache.iceberg.spark.extensions;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatNoException;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assumptions.assumeThat;

import java.nio.file.Paths;
import java.util.List;
import java.util.Random;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.IcebergBuild;
import org.apache.iceberg.Schema;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.catalog.ViewCatalog;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.spark.Spark3Util;
import org.apache.iceberg.spark.SparkCatalogConfig;
import org.apache.iceberg.spark.SparkSchemaUtil;
import org.apache.iceberg.spark.source.HasIcebergCatalog;
import org.apache.iceberg.spark.source.SimpleRecord;
import org.apache.iceberg.spark.source.SparkView;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.view.ImmutableSQLViewRepresentation;
import org.apache.iceberg.view.SQLViewRepresentation;
import org.apache.iceberg.view.View;
import org.apache.iceberg.view.ViewHistoryEntry;
import org.apache.iceberg.view.ViewProperties;
import org.apache.iceberg.view.ViewUtil;
import org.apache.iceberg.view.ViewVersion;
import org.apache.spark.sql.AnalysisException;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.catalyst.analysis.NoSuchTableException;
import org.apache.spark.sql.catalyst.analysis.NoSuchViewException;
import org.apache.spark.sql.catalyst.catalog.SessionCatalog;
import org.apache.spark.sql.connector.catalog.Identifier;
import org.apache.spark.sql.connector.catalog.TableCatalog;
import org.apache.spark.sql.connector.catalog.TableSummary;
import org.apache.spark.sql.types.DataTypes;
import org.assertj.core.api.InstanceOfAssertFactories;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

public class TestViews extends ExtensionsTestBase {
  private static final Namespace NAMESPACE = Namespace.of("default");
  private static final String SPARK_CATALOG = "spark_catalog";
  private static final String QUERY_COLUMN_NAMES_JSON = "spark.query-column-names-json";
  private final String tableName = "table";

  @BeforeEach
  @Override
  public void before() {
    super.before();
    spark.conf().set("spark.sql.defaultCatalog", catalogName);
    sql("USE %s", catalogName);
    sql("CREATE NAMESPACE IF NOT EXISTS %s", NAMESPACE);
    sql(
        "CREATE TABLE IF NOT EXISTS %s.%s (id INT, data STRING)%s",
        NAMESPACE, tableName, catalogName.equals(SPARK_CATALOG) ? " USING iceberg" : "");
    sql("USE %s.%s", catalogName, NAMESPACE);
  }

  @AfterEach
  public void removeTable() {
    sql("USE %s", catalogName);
    sql("DROP TABLE IF EXISTS %s.%s", NAMESPACE, tableName);

    // reset spark session catalog
    spark.sessionState().catalogManager().reset();
    spark.conf().unset("spark.sql.catalog.spark_catalog");
  }

  public static Object[][] parameters() {
    return new Object[][] {
      {
        SparkCatalogConfig.SPARK_WITH_VIEWS.catalogName(),
        SparkCatalogConfig.SPARK_WITH_VIEWS.implementation(),
        SparkCatalogConfig.SPARK_WITH_VIEWS.properties()
      },
      {
        SparkCatalogConfig.SPARK_SESSION_WITH_VIEWS.catalogName(),
        SparkCatalogConfig.SPARK_SESSION_WITH_VIEWS.implementation(),
        ImmutableMap.builder()
            .putAll(SparkCatalogConfig.SPARK_SESSION_WITH_VIEWS.properties())
            .put(CatalogProperties.URI, restCatalog.properties().get(CatalogProperties.URI))
            .build()
      },
      {
        SparkCatalogConfig.SPARK_WITH_HIVE_VIEWS.catalogName(),
        SparkCatalogConfig.SPARK_WITH_HIVE_VIEWS.implementation(),
        SparkCatalogConfig.SPARK_WITH_HIVE_VIEWS.properties()
      },
    };
  }

  @Test
  void showColumnsOfView() {
    String viewName = viewName("show_columns_view");
    sql(
        "CREATE VIEW %s (renamed_id, renamed_data) AS SELECT id, data FROM %s",
        viewName, tableName);

    assertThat(sql("SHOW COLUMNS IN %s", viewName))
        .containsExactly(row("renamed_id"), row("renamed_data"));
  }

  @Test
  void showColumnsOfViewWithNamespace() {
    String viewName = viewName("show_columns_view");
    sql("CREATE VIEW %s AS SELECT id FROM %s", viewName, tableName);

    assertThat(sql("SHOW COLUMNS IN %s FROM %s", viewName, NAMESPACE)).containsExactly(row("id"));
  }

  @Test
  void showColumnsOfViewWithConflictingNamespace() {
    String viewName = viewName("show_columns_view");
    sql("CREATE VIEW %s AS SELECT id FROM %s", viewName, tableName);

    for (String namespace : List.of("other", "other.default")) {
      assertThatThrownBy(
              () ->
                  sql(
                      "SHOW COLUMNS IN %s.%s.%s FROM %s",
                      catalogName, NAMESPACE, viewName, namespace))
          .isInstanceOf(AnalysisException.class)
          .hasMessageContaining("SHOW_COLUMNS_WITH_CONFLICT_NAMESPACE")
          .hasMessageContaining("`" + namespace.replace(".", "`.`") + "`");
    }
  }

  @Test
  void showColumnsOfViewWithCaseInsensitiveNamespace() {
    String viewName = viewName("show_columns_view");
    sql("CREATE VIEW %s AS SELECT id FROM %s", viewName, tableName);

    withSQLConf(
        ImmutableMap.of("spark.sql.caseSensitive", "false"),
        () ->
            assertThat(
                    sql("SHOW COLUMNS IN %s.%s.%s FROM DEFAULT", catalogName, NAMESPACE, viewName))
                .containsExactly(row("id")));
  }

  @Test
  void showColumnsOfViewWithCaseSensitiveNamespace() {
    String viewName = viewName("show_columns_view");
    sql("CREATE VIEW %s AS SELECT id FROM %s", viewName, tableName);

    withSQLConf(
        ImmutableMap.of("spark.sql.caseSensitive", "true"),
        () ->
            assertThatThrownBy(
                    () ->
                        sql(
                            "SHOW COLUMNS IN %s.%s.%s FROM DEFAULT",
                            catalogName, NAMESPACE, viewName))
                .isInstanceOf(AnalysisException.class)
                .hasMessageContaining("SHOW COLUMNS")
                .hasMessageContaining("DEFAULT"));
  }

  @Test
  void showColumnsOfTemporaryViewShadowsPersistentView() {
    String viewName = viewName("show_columns_view");
    sql("CREATE VIEW %s AS SELECT id FROM %s", viewName, tableName);
    sql("CREATE TEMPORARY VIEW %s AS SELECT 1 AS temp_id", viewName);

    try {
      assertThat(sql("SHOW COLUMNS IN %s", viewName)).containsExactly(row("temp_id"));
    } finally {
      sql("DROP VIEW %s", viewName);
    }
  }

  @Test
  void showColumnsOfGlobalTemporaryView() {
    String viewName = viewName("show_columns_view");
    sql("CREATE GLOBAL TEMPORARY VIEW %s AS SELECT 1 AS temp_id", viewName);

    try {
      assertThat(sql("SHOW COLUMNS IN global_temp.%s", viewName)).containsExactly(row("temp_id"));
    } finally {
      sql("DROP VIEW global_temp.%s", viewName);
    }
  }

  @Test
  void showColumnsOfTable() {
    assertThat(sql("SHOW COLUMNS IN %s", tableName)).containsExactly(row("id"), row("data"));
  }

  @Test
  void analyzeViewUnsupported() {
    String viewName = viewName("analyze_view");
    sql("CREATE VIEW %s AS SELECT id, data FROM %s", viewName, tableName);

    for (String suffix : List.of("", " NOSCAN")) {
      assertThatThrownBy(() -> sql("ANALYZE TABLE %s COMPUTE STATISTICS%s", viewName, suffix))
          .isInstanceOf(AnalysisException.class)
          .hasMessageContaining("UNSUPPORTED_FEATURE.TABLE_OPERATION")
          .hasMessageContaining("ANALYZE TABLE")
          .hasMessageContaining(String.format("`%s`.`%s`.`%s`", catalogName, NAMESPACE, viewName));
    }
  }

  @Test
  void analyzeViewColumnsUnsupported() {
    String viewName = viewName("analyze_columns_view");
    sql("CREATE VIEW %s AS SELECT id, data FROM %s", viewName, tableName);

    for (String columns : List.of("FOR COLUMNS id", "FOR ALL COLUMNS")) {
      assertThatThrownBy(() -> sql("ANALYZE TABLE %s COMPUTE STATISTICS %s", viewName, columns))
          .isInstanceOf(AnalysisException.class)
          .hasMessageContaining("UNSUPPORTED_FEATURE.TABLE_OPERATION")
          .hasMessageContaining("ANALYZE TABLE ... FOR COLUMNS")
          .hasMessageContaining(String.format("`%s`.`%s`.`%s`", catalogName, NAMESPACE, viewName));
    }
  }

  @Test
  void analyzeCachedTemporaryViewColumns() {
    String viewName = viewName("analyze_view");
    sql("CREATE VIEW %s AS SELECT id FROM %s", viewName, tableName);
    sql("CREATE TEMPORARY VIEW %s AS SELECT 1 AS temp_id", viewName);

    try {
      sql("CACHE TABLE %s", viewName);
      sql("ANALYZE TABLE %s COMPUTE STATISTICS FOR COLUMNS temp_id", viewName);
    } finally {
      sql("UNCACHE TABLE %s", viewName);
      sql("DROP VIEW %s", viewName);
    }
  }

  @Test
  void analyzeTemporaryViewRetainsSparkError() {
    String viewName = viewName("analyze_view");
    sql("CREATE VIEW %s AS SELECT id FROM %s", viewName, tableName);
    sql("CREATE TEMPORARY VIEW %s AS SELECT 1 AS temp_id", viewName);

    try {
      assertThatThrownBy(() -> sql("ANALYZE TABLE %s COMPUTE STATISTICS", viewName))
          .isInstanceOf(AnalysisException.class)
          .hasMessageContaining("EXPECT_PERMANENT_VIEW_NOT_TEMP");
    } finally {
      sql("DROP VIEW %s", viewName);
    }
  }

  @Test
  public void readFromView() throws NoSuchTableException {
    insertRows(10);
    String viewName = viewName("simpleView");
    String sql = String.format("SELECT id FROM %s", tableName);

    ViewCatalog viewCatalog = viewCatalog();

    viewCatalog
        .buildView(TableIdentifier.of(NAMESPACE, viewName))
        .withQuery("spark", sql)
        // use non-existing column name to make sure only the SQL definition for spark is loaded
        .withQuery("trino", String.format("SELECT non_existing FROM %s", tableName))
        .withDefaultNamespace(NAMESPACE)
        .withDefaultCatalog(catalogName)
        .withSchema(schema(sql))
        .create();

    List<Object[]> expected =
        IntStream.rangeClosed(1, 10).mapToObj(this::row).collect(Collectors.toList());

    assertThat(sql("SELECT * FROM %s", viewName))
        .hasSize(10)
        .containsExactlyInAnyOrderElementsOf(expected);
  }

  @Test
  public void readLegacyViewWithoutSchemaModeAfterTypePromotion()
      throws NoSuchTableException, NoSuchViewException {
    insertRows(3);
    String viewName = viewName("viewWithoutSparkProperties");
    String query = String.format("SELECT id FROM %s", tableName);
    TableIdentifier identifier = TableIdentifier.of(NAMESPACE, viewName);

    viewCatalog()
        .buildView(identifier)
        .withQuery("spark", query)
        .withDefaultNamespace(NAMESPACE)
        .withDefaultCatalog(catalogName)
        .withSchema(schema(query))
        .create();

    sql("ALTER TABLE %s ALTER COLUMN id TYPE BIGINT", tableName);

    org.apache.spark.sql.connector.catalog.View sparkView =
        ((org.apache.spark.sql.connector.catalog.ViewCatalog)
                spark.sessionState().catalogManager().catalog(catalogName))
            .loadView(Identifier.of(NAMESPACE.levels(), viewName));
    assertThat(sparkView.schemaMode()).isEqualTo("BINDING");
    assertThatThrownBy(() -> sql("SELECT id FROM %s", viewName))
        .isInstanceOf(AnalysisException.class)
        .hasMessageContaining("Cannot up cast")
        .hasMessageContaining("from \"BIGINT\" to \"INT\"");
  }

  @Test
  public void readViewWithLegacyQueryColumnNamesProperty() throws NoSuchViewException {
    String viewName = viewName("viewWithLegacyQueryColumnNames");
    String query = String.format("SELECT id, data FROM %s", tableName);

    viewCatalog()
        .buildView(TableIdentifier.of(NAMESPACE, viewName))
        .withQuery("spark", query)
        .withDefaultNamespace(NAMESPACE)
        .withDefaultCatalog(catalogName)
        .withSchema(schema(query))
        .withProperty(SparkView.QUERY_COLUMN_NAMES, "id,data")
        .create();

    org.apache.spark.sql.connector.catalog.View sparkView =
        ((org.apache.spark.sql.connector.catalog.ViewCatalog)
                spark.sessionState().catalogManager().catalog(catalogName))
            .loadView(Identifier.of(NAMESPACE.levels(), viewName));
    assertThat(sparkView.queryColumnNames()).containsExactly("id", "data");
  }

  @Test
  public void readViewWithJsonLikeLegacyQueryColumnNamesProperty() throws NoSuchViewException {
    String viewName = viewName("viewWithJsonLikeLegacyQueryColumnNames");
    String query = String.format("SELECT id AS `[\"id\"]` FROM %s", tableName);

    viewCatalog()
        .buildView(TableIdentifier.of(NAMESPACE, viewName))
        .withQuery("spark", query)
        .withDefaultNamespace(NAMESPACE)
        .withDefaultCatalog(catalogName)
        .withSchema(schema(query))
        .withProperty(SparkView.QUERY_COLUMN_NAMES, "[\"id\"]")
        .create();

    org.apache.spark.sql.connector.catalog.View sparkView =
        ((org.apache.spark.sql.connector.catalog.ViewCatalog)
                spark.sessionState().catalogManager().catalog(catalogName))
            .loadView(Identifier.of(NAMESPACE.levels(), viewName));
    assertThat(sparkView.queryColumnNames()).containsExactly("[\"id\"]");
  }

  @Test
  public void readViewWithJsonQueryColumnNamesProperty() throws NoSuchViewException {
    String viewName = viewName("viewWithJsonQueryColumnNames");
    String query = String.format("SELECT id, data FROM %s", tableName);

    viewCatalog()
        .buildView(TableIdentifier.of(NAMESPACE, viewName))
        .withQuery("spark", query)
        .withDefaultNamespace(NAMESPACE)
        .withDefaultCatalog(catalogName)
        .withSchema(schema(query))
        .withProperty(QUERY_COLUMN_NAMES_JSON, "[\"id\",\"data\"]")
        .create();

    org.apache.spark.sql.connector.catalog.View sparkView =
        ((org.apache.spark.sql.connector.catalog.ViewCatalog)
                spark.sessionState().catalogManager().catalog(catalogName))
            .loadView(Identifier.of(NAMESPACE.levels(), viewName));
    assertThat(sparkView.queryColumnNames()).containsExactly("id", "data");
  }

  @Test
  public void readFromTrinoView() throws NoSuchTableException {
    insertRows(10);
    String viewName = viewName("trinoView");
    String sql = String.format("SELECT id FROM %s", tableName);

    ViewCatalog viewCatalog = viewCatalog();

    viewCatalog
        .buildView(TableIdentifier.of(NAMESPACE, viewName))
        .withQuery("trino", sql)
        .withDefaultNamespace(NAMESPACE)
        .withDefaultCatalog(catalogName)
        .withSchema(schema(sql))
        .create();

    List<Object[]> expected =
        IntStream.rangeClosed(1, 10).mapToObj(this::row).collect(Collectors.toList());

    // there's no explicit view defined for spark, so it will fall back to the defined trino view
    assertThat(sql("SELECT * FROM %s", viewName))
        .hasSize(10)
        .containsExactlyInAnyOrderElementsOf(expected);
  }

  @Test
  public void readFromMultipleViews() throws NoSuchTableException {
    insertRows(6);
    String viewName = viewName("firstView");
    String secondView = viewName("secondView");
    String viewSQL = String.format("SELECT id FROM %s WHERE id <= 3", tableName);
    String secondViewSQL = String.format("SELECT id FROM %s WHERE id > 3", tableName);

    ViewCatalog viewCatalog = viewCatalog();

    viewCatalog
        .buildView(TableIdentifier.of(NAMESPACE, viewName))
        .withQuery("spark", viewSQL)
        .withDefaultNamespace(NAMESPACE)
        .withSchema(schema(viewSQL))
        .create();

    viewCatalog
        .buildView(TableIdentifier.of(NAMESPACE, secondView))
        .withQuery("spark", secondViewSQL)
        .withDefaultNamespace(NAMESPACE)
        .withSchema(schema(secondViewSQL))
        .create();

    assertThat(sql("SELECT * FROM %s", viewName))
        .hasSize(3)
        .containsExactlyInAnyOrder(row(1), row(2), row(3));

    assertThat(sql("SELECT * FROM %s", secondView))
        .hasSize(3)
        .containsExactlyInAnyOrder(row(4), row(5), row(6));
  }

  @Test
  public void readFromViewUsingNonExistingTable() throws NoSuchTableException {
    insertRows(10);
    String viewName = viewName("viewWithNonExistingTable");

    ViewCatalog viewCatalog = viewCatalog();
    Schema schema = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()));

    viewCatalog
        .buildView(TableIdentifier.of(NAMESPACE, viewName))
        .withQuery("spark", "SELECT id FROM non_existing")
        .withDefaultNamespace(NAMESPACE)
        .withDefaultCatalog(catalogName)
        .withSchema(schema)
        .create();

    assertThatThrownBy(() -> sql("SELECT * FROM %s", viewName))
        .isInstanceOf(AnalysisException.class)
        .hasMessageContaining("The table or view `non_existing` cannot be found")
        .hasMessageContaining("`%s`.`%s`", catalogName, NAMESPACE);
  }

  @Test
  public void readFromViewUsingNonExistingTableColumn() throws NoSuchTableException {
    insertRows(10);
    String viewName = viewName("viewWithNonExistingColumn");

    ViewCatalog viewCatalog = viewCatalog();
    Schema schema = new Schema(Types.NestedField.required(1, "non_existing", Types.LongType.get()));

    viewCatalog
        .buildView(TableIdentifier.of(NAMESPACE, viewName))
        .withQuery("spark", String.format("SELECT non_existing FROM %s", tableName))
        .withDefaultNamespace(NAMESPACE)
        .withDefaultCatalog(catalogName)
        .withSchema(schema)
        .create();

    assertThatThrownBy(() -> sql("SELECT * FROM %s", viewName))
        .isInstanceOf(AnalysisException.class)
        .hasMessageContaining(
            "A column, variable, or function parameter with name `non_existing` cannot be resolved");
  }

  @Test
  public void readFromViewUsingInvalidSQL() throws NoSuchTableException {
    insertRows(10);
    String viewName = viewName("viewWithInvalidSQL");

    ViewCatalog viewCatalog = viewCatalog();
    Schema schema = tableCatalog().loadTable(TableIdentifier.of(NAMESPACE, tableName)).schema();

    viewCatalog
        .buildView(TableIdentifier.of(NAMESPACE, viewName))
        .withQuery("spark", "invalid SQL")
        .withDefaultNamespace(NAMESPACE)
        .withDefaultCatalog(catalogName)
        .withSchema(schema)
        .create();

    assertThatThrownBy(() -> sql("SELECT * FROM %s", viewName))
        .isInstanceOf(AnalysisException.class)
        .hasMessageContaining("[PARSE_SYNTAX_ERROR]")
        .hasMessageContaining("Syntax error at or near 'invalid'")
        .hasMessageContaining("SQL of VIEW")
        .hasMessageContaining(viewName);
  }

  @Test
  public void readFromViewWithStaleSchema() throws NoSuchTableException {
    insertRows(10);
    String viewName = viewName("staleView");
    String sql = String.format("SELECT id, data FROM %s", tableName);

    ViewCatalog viewCatalog = viewCatalog();

    viewCatalog
        .buildView(TableIdentifier.of(NAMESPACE, viewName))
        .withQuery("spark", sql)
        .withDefaultNamespace(NAMESPACE)
        .withDefaultCatalog(catalogName)
        .withSchema(schema(sql))
        .create();

    // drop a column the view depends on
    // note that this tests `data` because it has an invalid ordinal
    sql("ALTER TABLE %s DROP COLUMN data", tableName);

    // reading from the view should now fail
    assertThatThrownBy(() -> sql("SELECT * FROM %s", viewName))
        .isInstanceOf(AnalysisException.class)
        .hasMessageContaining(
            "A column, variable, or function parameter with name `data` cannot be resolved");
  }

  @Test
  public void readFromSelectStarViewAfterAddingColumnFirst() throws NoSuchTableException {
    insertRows(10);
    String viewName = viewName("selectStarView");
    sql("CREATE VIEW %s AS SELECT * FROM %s", viewName, tableName);

    sql("ALTER TABLE %s ADD COLUMN new_col INT FIRST", tableName);

    assertThat(sql("SELECT * FROM %s", viewName))
        .containsExactlyInAnyOrderElementsOf(
            IntStream.rangeClosed(1, 10)
                .mapToObj(i -> row(i, Integer.toString(i * 2)))
                .collect(Collectors.toList()));
  }

  @Test
  public void readFromSelectStarViewAfterAddingColumnInTheMiddle() throws NoSuchTableException {
    insertRows(10);
    String viewName = viewName("selectStarView");
    sql("CREATE VIEW %s AS SELECT * FROM %s", viewName, tableName);

    sql("ALTER TABLE %s ADD COLUMN new_col DOUBLE AFTER id", tableName);

    assertThat(sql("SELECT * FROM %s", viewName))
        .containsExactlyInAnyOrderElementsOf(
            IntStream.rangeClosed(1, 10)
                .mapToObj(i -> row(i, Integer.toString(i * 2)))
                .collect(Collectors.toList()));
  }

  @Test
  public void readFromSelectStarViewFailsAfterDroppingColumn() throws NoSuchTableException {
    insertRows(10);
    String viewName = viewName("selectStarView");
    sql("CREATE VIEW %s AS SELECT * FROM %s", viewName, tableName);

    sql("ALTER TABLE %s DROP COLUMN data", tableName);

    assertThatThrownBy(() -> sql("SELECT * FROM %s", viewName))
        .isInstanceOf(AnalysisException.class)
        .hasMessage(
            "[INCOMPATIBLE_VIEW_SCHEMA_CHANGE] The SQL query of view `%s`.`%s`.`%s` has an "
                + "incompatible schema change and column data cannot be resolved. Expected 1 "
                + "columns named data but got [].\nPlease try to re-create the view by running: "
                + "CREATE OR REPLACE VIEW %s.%s.%s AS SELECT * FROM %s. SQLSTATE: 51024",
            catalogName, NAMESPACE, viewName, catalogName, NAMESPACE, viewName, tableName);
  }

  @Test
  public void readFromSelectStarViewFailsAfterRenamingColumn() throws NoSuchTableException {
    insertRows(10);
    String viewName = viewName("selectStarView");
    sql("CREATE VIEW %s AS SELECT * FROM %s", viewName, tableName);

    sql("ALTER TABLE %s RENAME COLUMN data TO payload", tableName);

    assertThatThrownBy(() -> sql("SELECT * FROM %s", viewName))
        .isInstanceOf(AnalysisException.class)
        .hasMessage(
            "[INCOMPATIBLE_VIEW_SCHEMA_CHANGE] The SQL query of view `%s`.`%s`.`%s` has an "
                + "incompatible schema change and column data cannot be resolved. Expected 1 "
                + "columns named data but got [].\nPlease try to re-create the view by running: "
                + "CREATE OR REPLACE VIEW %s.%s.%s AS SELECT * FROM %s. SQLSTATE: 51024",
            catalogName, NAMESPACE, viewName, catalogName, NAMESPACE, viewName, tableName);
  }

  @Test
  public void readFromViewWithExplicitColumnsAfterAddingColumnFirst() throws NoSuchTableException {
    insertRows(10);
    String viewName = viewName("explicitColumnsView");
    sql("CREATE VIEW %s AS SELECT id, data FROM %s", viewName, tableName);

    sql("ALTER TABLE %s ADD COLUMN new_col INT FIRST", tableName);

    assertThat(sql("SELECT * FROM %s", viewName))
        .containsExactlyInAnyOrderElementsOf(
            IntStream.rangeClosed(1, 10)
                .mapToObj(i -> row(i, Integer.toString(i * 2)))
                .collect(Collectors.toList()));
  }

  @Test
  public void readFromSelectStarViewAfterAddingColumnLast() throws NoSuchTableException {
    insertRows(10);
    String viewName = viewName("selectStarView");
    sql("CREATE VIEW %s AS SELECT * FROM %s", viewName, tableName);

    sql("ALTER TABLE %s ADD COLUMN new_col INT", tableName);

    assertThat(sql("SELECT * FROM %s", viewName))
        .containsExactlyInAnyOrderElementsOf(
            IntStream.rangeClosed(1, 10)
                .mapToObj(i -> row(i, Integer.toString(i * 2)))
                .collect(Collectors.toList()));
  }

  @Test
  public void readFromTrinoViewAfterAddingColumnFirst() throws NoSuchTableException {
    insertRows(10);
    String viewName = viewName("trinoViewWithoutQueryColumnNames");
    String sql = String.format("SELECT * FROM %s", tableName);

    viewCatalog()
        .buildView(TableIdentifier.of(NAMESPACE, viewName))
        .withQuery("trino", sql)
        .withDefaultNamespace(NAMESPACE)
        .withDefaultCatalog(catalogName)
        .withSchema(schema(sql))
        .create();

    sql("ALTER TABLE %s ADD COLUMN new_col INT FIRST", tableName);

    assertThat(sql("SELECT * FROM %s", viewName))
        .containsExactlyInAnyOrderElementsOf(
            IntStream.rangeClosed(1, 10)
                .mapToObj(i -> row(i, Integer.toString(i * 2)))
                .collect(Collectors.toList()));
  }

  @Test
  public void readFromSelectStarJoinViewFailsAfterAddingDuplicateColumnName()
      throws NoSuchTableException {
    insertRows(1);
    String otherTable = viewName("other_table");
    sql(
        "CREATE TABLE IF NOT EXISTS %s (category STRING)%s",
        otherTable, catalogName.equals(SPARK_CATALOG) ? " USING iceberg" : "");
    sql("INSERT INTO %s VALUES ('c')", otherTable);
    String viewName = viewName("joinView");
    sql("CREATE VIEW %s AS SELECT * FROM %s CROSS JOIN %s", viewName, tableName, otherTable);
    assertThat(sql("SELECT * FROM %s", viewName)).containsExactly(row(1, "2", "c"));

    sql("ALTER TABLE %s ADD COLUMN category STRING", tableName);
    assertThatThrownBy(() -> sql("SELECT * FROM %s", viewName))
        .isInstanceOf(AnalysisException.class)
        .hasMessage(
            "[INCOMPATIBLE_VIEW_SCHEMA_CHANGE] The SQL query of view `%s`.`%s`.`%s` has an "
                + "incompatible schema change and column category cannot be resolved. Expected 1 "
                + "columns named category but got [category,category].\nPlease try to re-create "
                + "the view by running: CREATE OR REPLACE VIEW %s.%s.%s AS SELECT * FROM %s "
                + "CROSS JOIN %s. SQLSTATE: 51024",
            catalogName,
            NAMESPACE,
            viewName,
            catalogName,
            NAMESPACE,
            viewName,
            tableName,
            otherTable);
  }

  @Test
  public void readFromViewHiddenByTempView() throws NoSuchTableException {
    insertRows(10);
    String viewName = viewName("viewHiddenByTempView");

    ViewCatalog viewCatalog = viewCatalog();
    Schema schema = tableCatalog().loadTable(TableIdentifier.of(NAMESPACE, tableName)).schema();

    sql("CREATE TEMPORARY VIEW %s AS SELECT id FROM %s WHERE id <= 5", viewName, tableName);

    viewCatalog
        .buildView(TableIdentifier.of(NAMESPACE, viewName))
        .withQuery("spark", String.format("SELECT id FROM %s WHERE id > 5", tableName))
        .withDefaultNamespace(NAMESPACE)
        .withDefaultCatalog(catalogName)
        .withSchema(schema)
        .create();

    List<Object[]> expected =
        IntStream.rangeClosed(1, 5).mapToObj(this::row).collect(Collectors.toList());

    // returns the results from the TEMP VIEW
    assertThat(sql("SELECT * FROM %s", viewName))
        .hasSize(5)
        .containsExactlyInAnyOrderElementsOf(expected);
  }

  @Test
  public void readFromViewWithGlobalTempView() throws NoSuchTableException {
    insertRows(10);
    String viewName = viewName("viewWithGlobalTempView");
    String sql = String.format("SELECT id FROM %s WHERE id > 5", tableName);

    ViewCatalog viewCatalog = viewCatalog();

    sql("CREATE GLOBAL TEMPORARY VIEW %s AS SELECT id FROM %s WHERE id <= 5", viewName, tableName);

    viewCatalog
        .buildView(TableIdentifier.of(NAMESPACE, viewName))
        .withQuery("spark", sql)
        .withDefaultNamespace(NAMESPACE)
        .withDefaultCatalog(catalogName)
        .withSchema(schema(sql))
        .create();

    // GLOBAL TEMP VIEWS are stored in a global_temp namespace
    assertThat(sql("SELECT * FROM global_temp.%s", viewName))
        .hasSize(5)
        .containsExactlyInAnyOrderElementsOf(
            IntStream.rangeClosed(1, 5).mapToObj(this::row).collect(Collectors.toList()));

    assertThat(sql("SELECT * FROM %s", viewName))
        .hasSize(5)
        .containsExactlyInAnyOrderElementsOf(
            IntStream.rangeClosed(6, 10).mapToObj(this::row).collect(Collectors.toList()));
  }

  @Test
  public void readFromViewReferencingAnotherView() throws NoSuchTableException {
    insertRows(10);
    String firstView = viewName("viewBeingReferencedInAnotherView");
    String viewReferencingOtherView = viewName("viewReferencingOtherView");
    String firstSQL = String.format("SELECT id FROM %s WHERE id <= 5", tableName);
    String secondSQL = String.format("SELECT id FROM %s WHERE id > 4", firstView);

    ViewCatalog viewCatalog = viewCatalog();

    viewCatalog
        .buildView(TableIdentifier.of(NAMESPACE, firstView))
        .withQuery("spark", firstSQL)
        .withDefaultNamespace(NAMESPACE)
        .withDefaultCatalog(catalogName)
        .withSchema(schema(firstSQL))
        .create();

    viewCatalog
        .buildView(TableIdentifier.of(NAMESPACE, viewReferencingOtherView))
        .withQuery("spark", secondSQL)
        .withDefaultNamespace(NAMESPACE)
        .withDefaultCatalog(catalogName)
        .withSchema(schema(secondSQL))
        .create();

    assertThat(sql("SELECT * FROM %s", viewReferencingOtherView))
        .hasSize(1)
        .containsExactly(row(5));
  }

  @Test
  public void readFromViewReferencingTempView() throws NoSuchTableException {
    insertRows(10);
    String tempView = viewName("tempViewBeingReferencedInAnotherView");
    String viewReferencingTempView = viewName("viewReferencingTempView");
    String sql = String.format("SELECT id FROM %s", tempView);

    ViewCatalog viewCatalog = viewCatalog();

    sql("CREATE TEMPORARY VIEW %s AS SELECT id FROM %s WHERE id <= 5", tempView, tableName);

    // it wouldn't be possible to reference a TEMP VIEW if the view had been created via SQL,
    // but this can't be prevented when using the API directly
    viewCatalog
        .buildView(TableIdentifier.of(NAMESPACE, viewReferencingTempView))
        .withQuery("spark", sql)
        .withDefaultNamespace(NAMESPACE)
        .withDefaultCatalog(catalogName)
        .withSchema(schema(sql))
        .create();

    List<Object[]> expected =
        IntStream.rangeClosed(1, 5).mapToObj(this::row).collect(Collectors.toList());

    assertThat(sql("SELECT * FROM %s", tempView))
        .hasSize(5)
        .containsExactlyInAnyOrderElementsOf(expected);

    // reading from a view that references a TEMP VIEW shouldn't be possible
    assertThatThrownBy(() -> sql("SELECT * FROM %s", viewReferencingTempView))
        .isInstanceOf(AnalysisException.class)
        .hasMessageContaining("The table or view")
        .hasMessageContaining(tempView)
        .hasMessageContaining("cannot be found");
  }

  @Test
  public void readFromViewReferencingAnotherViewHiddenByTempView() throws NoSuchTableException {
    insertRows(10);
    String innerViewName = viewName("inner_view");
    String outerViewName = viewName("outer_view");
    String innerViewSQL = String.format("SELECT * FROM %s WHERE id > 5", tableName);
    String outerViewSQL = String.format("SELECT id FROM %s", innerViewName);

    ViewCatalog viewCatalog = viewCatalog();

    viewCatalog
        .buildView(TableIdentifier.of(NAMESPACE, innerViewName))
        .withQuery("spark", innerViewSQL)
        .withDefaultNamespace(NAMESPACE)
        .withDefaultCatalog(catalogName)
        .withSchema(schema(innerViewSQL))
        .create();

    viewCatalog
        .buildView(TableIdentifier.of(NAMESPACE, outerViewName))
        .withQuery("spark", outerViewSQL)
        .withDefaultNamespace(NAMESPACE)
        .withDefaultCatalog(catalogName)
        .withSchema(schema(outerViewSQL))
        .create();

    // create a temporary view that conflicts with the inner view to verify the inner name is
    // resolved using the catalog and namespace defaults from the outer view
    sql("CREATE TEMPORARY VIEW %s AS SELECT id FROM %s WHERE id <= 5", innerViewName, tableName);

    // ensure that the inner view resolution uses the view namespace and catalog
    sql("USE spark_catalog");

    List<Object[]> tempViewRows =
        IntStream.rangeClosed(1, 5).mapToObj(this::row).collect(Collectors.toList());

    assertThat(sql("SELECT * FROM %s", innerViewName))
        .hasSize(5)
        .containsExactlyInAnyOrderElementsOf(tempViewRows);

    List<Object[]> expectedViewRows =
        IntStream.rangeClosed(6, 10).mapToObj(this::row).collect(Collectors.toList());

    assertThat(sql("SELECT * FROM %s.%s.%s", catalogName, NAMESPACE, outerViewName))
        .hasSize(5)
        .containsExactlyInAnyOrderElementsOf(expectedViewRows);
  }

  @Test
  public void readFromViewReferencingGlobalTempView() throws NoSuchTableException {
    insertRows(10);
    String globalTempView = viewName("globalTempViewBeingReferenced");
    String viewReferencingTempView = viewName("viewReferencingGlobalTempView");

    ViewCatalog viewCatalog = viewCatalog();
    Schema schema = tableCatalog().loadTable(TableIdentifier.of(NAMESPACE, tableName)).schema();

    sql(
        "CREATE GLOBAL TEMPORARY VIEW %s AS SELECT id FROM %s WHERE id <= 5",
        globalTempView, tableName);

    // it wouldn't be possible to reference a GLOBAL TEMP VIEW if the view had been created via SQL,
    // but this can't be prevented when using the API directly
    viewCatalog
        .buildView(TableIdentifier.of(NAMESPACE, viewReferencingTempView))
        .withQuery("spark", String.format("SELECT id FROM global_temp.%s", globalTempView))
        .withDefaultNamespace(NAMESPACE)
        .withDefaultCatalog(catalogName)
        .withSchema(schema)
        .create();

    List<Object[]> expected =
        IntStream.rangeClosed(1, 5).mapToObj(this::row).collect(Collectors.toList());

    assertThat(sql("SELECT * FROM global_temp.%s", globalTempView))
        .hasSize(5)
        .containsExactlyInAnyOrderElementsOf(expected);

    // reading from a view that references a GLOBAL TEMP VIEW shouldn't be possible
    assertThatThrownBy(() -> sql("SELECT * FROM %s", viewReferencingTempView))
        .isInstanceOf(AnalysisException.class)
        .hasMessageContaining("The table or view")
        .hasMessageContaining(globalTempView)
        .hasMessageContaining("cannot be found");
  }

  @Test
  public void readFromViewReferencingTempFunction() throws NoSuchTableException {
    insertRows(10);
    String viewName = viewName("viewReferencingTempFunction");
    String functionName = viewName("test_avg");
    String sql = String.format("SELECT %s(id) FROM %s", functionName, tableName);
    sql(
        "CREATE TEMPORARY FUNCTION %s AS 'org.apache.hadoop.hive.ql.udf.generic.GenericUDAFAverage'",
        functionName);

    ViewCatalog viewCatalog = viewCatalog();
    Schema schema = tableCatalog().loadTable(TableIdentifier.of(NAMESPACE, tableName)).schema();

    // it wouldn't be possible to reference a TEMP FUNCTION if the view had been created via SQL,
    // but this can't be prevented when using the API directly
    viewCatalog
        .buildView(TableIdentifier.of(NAMESPACE, viewName))
        .withQuery("spark", sql)
        .withDefaultNamespace(NAMESPACE)
        .withDefaultCatalog(catalogName)
        .withSchema(schema)
        .create();

    assertThat(sql(sql)).hasSize(1).containsExactly(row(5.5));

    // reading from a view that references a TEMP FUNCTION shouldn't be possible
    assertThatThrownBy(() -> sql("SELECT * FROM %s", viewName))
        .isInstanceOf(AnalysisException.class)
        .hasMessageContaining("Cannot resolve routine")
        .hasMessageContaining("`%s`", functionName)
        .hasMessageContaining("`%s`.`%s`", catalogName, NAMESPACE);
  }

  @Test
  public void readFromViewWithCTE() throws NoSuchTableException {
    insertRows(10);
    String viewName = viewName("viewWithCTE");
    String sql =
        String.format(
            "WITH max_by_data AS (SELECT max(id) as max FROM %s) "
                + "SELECT max, count(1) AS count FROM max_by_data GROUP BY max",
            tableName);

    ViewCatalog viewCatalog = viewCatalog();

    viewCatalog
        .buildView(TableIdentifier.of(NAMESPACE, viewName))
        .withQuery("spark", sql)
        .withDefaultNamespace(NAMESPACE)
        .withDefaultCatalog(catalogName)
        .withSchema(schema(sql))
        .create();

    assertThat(sql("SELECT * FROM %s", viewName)).hasSize(1).containsExactly(row(10, 1L));
  }

  @Test
  public void readFromViewWithGroupByOrdinal() throws NoSuchTableException {
    insertRows(3);
    insertRows(2);
    String viewName = viewName("viewWithGroupByOrdinal");
    String sql = String.format("SELECT id, count(1) FROM %s GROUP BY 1", tableName);

    ViewCatalog viewCatalog = viewCatalog();

    viewCatalog
        .buildView(TableIdentifier.of(NAMESPACE, viewName))
        .withQuery("spark", sql)
        .withDefaultNamespace(NAMESPACE)
        .withDefaultCatalog(catalogName)
        .withSchema(schema(sql))
        .create();

    assertThat(sql("SELECT * FROM %s", viewName))
        .hasSize(3)
        .containsExactlyInAnyOrder(row(1, 2L), row(2, 2L), row(3, 1L));
  }

  @Test
  public void createViewWithGroupByOrdinal() throws NoSuchTableException {
    insertRows(3);
    insertRows(2);
    String viewName = viewName("createViewWithGroupByOrdinal");
    sql("CREATE VIEW %s AS SELECT id, count(1) AS count FROM %s GROUP BY 1", viewName, tableName);

    assertThat(sql("SELECT * FROM %s", viewName))
        .hasSize(3)
        .containsExactlyInAnyOrder(row(1, 2L), row(2, 2L), row(3, 1L));
  }

  @Test
  public void rewriteFunctionIdentifier() {
    assumeThat(catalogName)
        .as("system namespace doesn't exist in SparkSessionCatalog")
        .isNotEqualTo(SPARK_CATALOG);
    String viewName = viewName("rewriteFunctionIdentifier");
    String sql = "SELECT iceberg_version() AS version";

    assertThatThrownBy(() -> sql(sql))
        .isInstanceOf(AnalysisException.class)
        .hasMessageContaining("Cannot resolve routine")
        .hasMessageContaining("iceberg_version");

    ViewCatalog viewCatalog = viewCatalog();
    Schema schema = new Schema(Types.NestedField.required(1, "version", Types.StringType.get()));

    viewCatalog
        .buildView(TableIdentifier.of(NAMESPACE, viewName))
        .withQuery("spark", sql)
        .withDefaultNamespace(Namespace.of("system"))
        .withDefaultCatalog(catalogName)
        .withSchema(schema)
        .create();

    assertThat(sql("SELECT * FROM %s", viewName))
        .hasSize(1)
        .containsExactly(row(IcebergBuild.version()));
  }

  @Test
  public void builtinFunctionIdentifierNotRewritten() {
    String viewName = viewName("builtinFunctionIdentifierNotRewritten");
    String sql = "SELECT trim('  abc   ') AS result";

    ViewCatalog viewCatalog = viewCatalog();
    Schema schema = new Schema(Types.NestedField.required(1, "result", Types.StringType.get()));

    viewCatalog
        .buildView(TableIdentifier.of(NAMESPACE, viewName))
        .withQuery("spark", sql)
        .withDefaultNamespace(Namespace.of("system"))
        .withDefaultCatalog(catalogName)
        .withSchema(schema)
        .create();

    assertThat(sql("SELECT * FROM %s", viewName)).hasSize(1).containsExactly(row("abc"));
  }

  @Test
  public void rewriteFunctionIdentifierWithNamespace() {
    assumeThat(catalogName)
        .as("system namespace doesn't exist in SparkSessionCatalog")
        .isNotEqualTo(SPARK_CATALOG);
    String viewName = viewName("rewriteFunctionIdentifierWithNamespace");
    String sql = "SELECT system.bucket(100, 'a') AS bucket_result, 'a' AS value";

    ViewCatalog viewCatalog = viewCatalog();

    viewCatalog
        .buildView(TableIdentifier.of(NAMESPACE, viewName))
        .withQuery("spark", sql)
        .withDefaultNamespace(Namespace.of("system"))
        .withDefaultCatalog(catalogName)
        .withSchema(schema(sql))
        .create();

    sql("USE spark_catalog");

    assertThatThrownBy(() -> sql(sql))
        .isInstanceOf(AnalysisException.class)
        .hasMessageContaining("Cannot resolve routine `system`.`bucket`");

    assertThat(sql("SELECT * FROM %s.%s.%s", catalogName, NAMESPACE, viewName))
        .hasSize(1)
        .containsExactly(row(50, "a"));
  }

  @Test
  public void fullFunctionIdentifier() {
    assumeThat(catalogName)
        .as("system namespace doesn't exist in SparkSessionCatalog")
        .isNotEqualTo(SPARK_CATALOG);
    String viewName = viewName("fullFunctionIdentifier");
    String sql =
        String.format(
            "SELECT %s.system.bucket(100, 'a') AS bucket_result, 'a' AS value", catalogName);

    sql("USE spark_catalog");

    ViewCatalog viewCatalog = viewCatalog();

    viewCatalog
        .buildView(TableIdentifier.of(NAMESPACE, viewName))
        .withQuery("spark", sql)
        .withDefaultNamespace(Namespace.of("system"))
        .withDefaultCatalog(catalogName)
        .withSchema(schema(sql))
        .create();

    assertThat(sql("SELECT * FROM %s.%s.%s", catalogName, NAMESPACE, viewName))
        .hasSize(1)
        .containsExactly(row(50, "a"));
  }

  @Test
  public void fullFunctionIdentifierNotRewrittenLoadFailure() {
    String viewName = viewName("fullFunctionIdentifierNotRewrittenLoadFailure");
    String sql = "SELECT spark_catalog.system.bucket(100, 'a') AS bucket_result, 'a' AS value";

    // avoid namespace failures
    sql("USE spark_catalog");
    sql("CREATE NAMESPACE IF NOT EXISTS system");
    sql("USE %s", catalogName);

    Schema schema =
        new Schema(
            Types.NestedField.required(1, "bucket_result", Types.IntegerType.get()),
            Types.NestedField.required(2, "value", Types.StringType.get()));

    ViewCatalog viewCatalog = viewCatalog();

    viewCatalog
        .buildView(TableIdentifier.of(NAMESPACE, viewName))
        .withQuery("spark", sql)
        .withDefaultNamespace(Namespace.of("system"))
        .withDefaultCatalog(catalogName)
        .withSchema(schema)
        .create();

    if (SPARK_CATALOG.equals(catalogName)) {
      assertThat(sql("SELECT * FROM %s", viewName)).hasSize(1).containsExactly(row(50, "a"));
    } else {
      assertThatThrownBy(() -> sql("SELECT * FROM %s", viewName))
          .isInstanceOf(AnalysisException.class)
          .hasMessageContaining("Cannot resolve routine")
          .hasMessageContaining("`spark_catalog`.`system`.`bucket`");
    }
  }

  private Schema schema(String sql) {
    return SparkSchemaUtil.convert(spark.sql(sql).schema());
  }

  private ViewCatalog viewCatalog() {
    HasIcebergCatalog sparkCatalog =
        (HasIcebergCatalog) spark.sessionState().catalogManager().catalog(catalogName);
    assertThat(sparkCatalog.icebergViewCatalog()).isNotNull();
    return sparkCatalog.icebergViewCatalog();
  }

  private Catalog tableCatalog() {
    return Spark3Util.loadIcebergCatalog(spark, catalogName);
  }

  @Test
  public void renameView() throws NoSuchTableException {
    insertRows(10);
    String viewName = viewName("originalView");
    String renamedView = viewName("renamedView");
    String sql = String.format("SELECT id FROM %s", tableName);

    ViewCatalog viewCatalog = viewCatalog();

    viewCatalog
        .buildView(TableIdentifier.of(NAMESPACE, viewName))
        .withQuery("spark", sql)
        .withDefaultNamespace(NAMESPACE)
        .withDefaultCatalog(catalogName)
        .withSchema(schema(sql))
        .create();

    spark.catalog().cacheTable(viewName);
    assertThat(spark.catalog().isCached(viewName)).isTrue();

    sql("ALTER VIEW %s RENAME TO %s", viewName, renamedView);
    assertThat(spark.catalog().isCached(renamedView)).isTrue();

    List<Object[]> expected =
        IntStream.rangeClosed(1, 10).mapToObj(this::row).collect(Collectors.toList());
    assertThat(sql("SELECT * FROM %s", renamedView))
        .hasSize(10)
        .containsExactlyInAnyOrderElementsOf(expected);
    spark.catalog().uncacheTable(renamedView);
  }

  @Test
  public void renameViewWithUnresolvableQuery() {
    String viewName = viewName("brokenView");
    String renamedView = viewName("renamedBrokenView");

    sql("CREATE VIEW %s AS SELECT id FROM %s", viewName, tableName);
    sql("DROP TABLE %s", tableName);

    assertThatNoException()
        .isThrownBy(() -> sql("ALTER VIEW %s RENAME TO %s", viewName, renamedView));
    assertThat(viewCatalog().viewExists(TableIdentifier.of(NAMESPACE, renamedView))).isTrue();
  }

  @Test
  public void renameQualifiedViewToUnqualifiedTargetKeepsSourceNamespace() {
    Namespace sourceNamespace = Namespace.of(viewName("rename_source_ns"));
    Namespace currentNamespace = Namespace.of(viewName("rename_current_ns"));
    String viewName = viewName("originalView");
    String renamedView = viewName("renamedView");
    String sql = String.format("SELECT id FROM %s.%s.%s", catalogName, NAMESPACE, tableName);

    sql("CREATE NAMESPACE IF NOT EXISTS %s.%s", catalogName, sourceNamespace);
    sql("CREATE NAMESPACE IF NOT EXISTS %s.%s", catalogName, currentNamespace);

    ViewCatalog viewCatalog = viewCatalog();
    viewCatalog
        .buildView(TableIdentifier.of(sourceNamespace, viewName))
        .withQuery("spark", sql)
        .withDefaultNamespace(sourceNamespace)
        .withDefaultCatalog(catalogName)
        .withSchema(schema(sql))
        .create();

    sql("USE %s.%s", catalogName, currentNamespace);
    sql("ALTER VIEW %s.%s RENAME TO %s", sourceNamespace, viewName, renamedView);

    assertThat(viewCatalog.viewExists(TableIdentifier.of(sourceNamespace, viewName))).isFalse();
    assertThat(viewCatalog.viewExists(TableIdentifier.of(sourceNamespace, renamedView))).isTrue();
    assertThat(viewCatalog.viewExists(TableIdentifier.of(currentNamespace, renamedView))).isFalse();
  }

  @Test
  public void renameViewHiddenByTempView() throws NoSuchTableException {
    insertRows(10);
    String viewName = viewName("originalView");
    String renamedView = viewName("renamedView");
    String sql = String.format("SELECT id FROM %s WHERE id > 5", tableName);

    ViewCatalog viewCatalog = viewCatalog();

    sql("CREATE TEMPORARY VIEW %s AS SELECT id FROM %s WHERE id <= 5", viewName, tableName);

    viewCatalog
        .buildView(TableIdentifier.of(NAMESPACE, viewName))
        .withQuery("spark", sql)
        .withDefaultNamespace(NAMESPACE)
        .withDefaultCatalog(catalogName)
        .withSchema(schema(sql))
        .create();

    // renames the TEMP VIEW
    sql("ALTER VIEW %s RENAME TO %s", viewName, renamedView);
    assertThat(sql("SELECT * FROM %s", renamedView))
        .hasSize(5)
        .containsExactlyInAnyOrderElementsOf(
            IntStream.rangeClosed(1, 5).mapToObj(this::row).collect(Collectors.toList()));

    // original view still exists with its name
    assertThat(viewCatalog.viewExists(TableIdentifier.of(NAMESPACE, viewName))).isTrue();
    assertThat(viewCatalog.viewExists(TableIdentifier.of(NAMESPACE, renamedView))).isFalse();
    assertThat(sql("SELECT * FROM %s", viewName))
        .hasSize(5)
        .containsExactlyInAnyOrderElementsOf(
            IntStream.rangeClosed(6, 10).mapToObj(this::row).collect(Collectors.toList()));

    // will rename the Iceberg view
    sql("ALTER VIEW %s RENAME TO %s", viewName, renamedView);
    assertThat(viewCatalog.viewExists(TableIdentifier.of(NAMESPACE, renamedView))).isTrue();
  }

  @Test
  public void renameViewToDifferentTargetCatalog() {
    String viewName = viewName("originalView");
    String renamedView = viewName("renamedView");
    String sql = String.format("SELECT id FROM %s", tableName);

    ViewCatalog viewCatalog = viewCatalog();

    viewCatalog
        .buildView(TableIdentifier.of(NAMESPACE, viewName))
        .withQuery("spark", sql)
        .withDefaultNamespace(NAMESPACE)
        .withDefaultCatalog(catalogName)
        .withSchema(schema(sql))
        .create();

    String targetCatalog =
        catalogName.equals(SPARK_CATALOG)
            ? SparkCatalogConfig.SPARK_WITH_VIEWS.catalogName()
            : SPARK_CATALOG;

    assertThatThrownBy(
            () ->
                sql(
                    "ALTER VIEW %s RENAME TO %s.%s.%s",
                    viewName, targetCatalog, NAMESPACE, renamedView))
        .isInstanceOf(AnalysisException.class)
        .hasMessageContaining(
            "Cannot move view between catalogs: from=%s and to=%s", catalogName, targetCatalog);
  }

  @Test
  public void renameNonExistingView() {
    assertThatThrownBy(() -> sql("ALTER VIEW non_existing RENAME TO target"))
        .isInstanceOf(AnalysisException.class)
        .hasMessageContaining("The table or view `non_existing` cannot be found");
  }

  @Test
  public void renameViewTargetAlreadyExistsAsView() {
    String viewName = viewName("renameViewSource");
    String target = viewName("renameViewTarget");
    String sql = String.format("SELECT id FROM %s", tableName);

    ViewCatalog viewCatalog = viewCatalog();

    viewCatalog
        .buildView(TableIdentifier.of(NAMESPACE, viewName))
        .withQuery("spark", sql)
        .withDefaultNamespace(NAMESPACE)
        .withDefaultCatalog(catalogName)
        .withSchema(schema(sql))
        .create();

    viewCatalog
        .buildView(TableIdentifier.of(NAMESPACE, target))
        .withQuery("spark", sql)
        .withDefaultNamespace(NAMESPACE)
        .withDefaultCatalog(catalogName)
        .withSchema(schema(sql))
        .create();

    assertThatThrownBy(() -> sql("ALTER VIEW %s RENAME TO %s", viewName, target))
        .isInstanceOf(AnalysisException.class)
        .hasMessageContaining("Cannot create view default.%s because it already exists", target);
  }

  @Test
  public void renameViewTargetAlreadyExistsAsTable() {
    String viewName = viewName("renameViewSource");
    String target = viewName("renameViewTarget");
    String sql = String.format("SELECT id FROM %s", tableName);

    ViewCatalog viewCatalog = viewCatalog();

    viewCatalog
        .buildView(TableIdentifier.of(NAMESPACE, viewName))
        .withQuery("spark", sql)
        .withDefaultNamespace(NAMESPACE)
        .withDefaultCatalog(catalogName)
        .withSchema(schema(sql))
        .create();

    sql(
        "CREATE TABLE %s.%s.%s (id INT, data STRING)%s",
        catalogName, NAMESPACE, target, catalogName.equals(SPARK_CATALOG) ? " USING iceberg" : "");
    assertThatThrownBy(() -> sql("ALTER VIEW %s RENAME TO %s", viewName, target))
        .isInstanceOf(AnalysisException.class)
        .hasMessageContaining("Cannot create view default.%s because it already exists", target);
  }

  @Test
  public void dropView() {
    String viewName = viewName("viewToBeDropped");
    String sql = String.format("SELECT id FROM %s", tableName);

    ViewCatalog viewCatalog = viewCatalog();

    TableIdentifier identifier = TableIdentifier.of(NAMESPACE, viewName);
    viewCatalog
        .buildView(identifier)
        .withQuery("spark", sql)
        .withDefaultNamespace(NAMESPACE)
        .withDefaultCatalog(catalogName)
        .withSchema(schema(sql))
        .create();

    assertThat(viewCatalog.viewExists(identifier)).isTrue();

    sql("DROP VIEW %s", viewName);
    assertThat(viewCatalog.viewExists(identifier)).isFalse();
  }

  @Test
  public void dropNonExistingView() {
    assertThatThrownBy(() -> sql("DROP VIEW non_existing"))
        .isInstanceOf(AnalysisException.class)
        .hasMessageContaining("The view %s.%s cannot be found", NAMESPACE, "non_existing");
  }

  @Test
  public void dropViewIfExists() {
    String viewName = viewName("viewToBeDropped");
    String sql = String.format("SELECT id FROM %s", tableName);

    ViewCatalog viewCatalog = viewCatalog();

    TableIdentifier identifier = TableIdentifier.of(NAMESPACE, viewName);
    viewCatalog
        .buildView(identifier)
        .withQuery("spark", sql)
        .withDefaultNamespace(NAMESPACE)
        .withDefaultCatalog(catalogName)
        .withSchema(schema(sql))
        .create();

    assertThat(viewCatalog.viewExists(identifier)).isTrue();

    sql("DROP VIEW IF EXISTS %s", viewName);
    assertThat(viewCatalog.viewExists(identifier)).isFalse();

    assertThatNoException().isThrownBy(() -> sql("DROP VIEW IF EXISTS %s", viewName));
  }

  /** The purpose of this test is mainly to make sure that normal view deletion isn't messed up */
  @Test
  public void dropGlobalTempView() {
    String globalTempView = viewName("globalViewToBeDropped");
    sql("CREATE GLOBAL TEMPORARY VIEW %s AS SELECT id FROM %s", globalTempView, tableName);
    assertThat(v1SessionCatalog().getGlobalTempView(globalTempView).isDefined()).isTrue();

    sql("DROP VIEW global_temp.%s", globalTempView);
    assertThat(v1SessionCatalog().getGlobalTempView(globalTempView).isDefined()).isFalse();
  }

  /** The purpose of this test is mainly to make sure that normal view deletion isn't messed up */
  @Test
  public void dropTempView() {
    String tempView = viewName("tempViewToBeDropped");
    sql("CREATE TEMPORARY VIEW %s AS SELECT id FROM %s", tempView, tableName);
    assertThat(v1SessionCatalog().getTempView(tempView).isDefined()).isTrue();

    sql("DROP VIEW %s", tempView);
    assertThat(v1SessionCatalog().getTempView(tempView).isDefined()).isFalse();
  }

  private SessionCatalog v1SessionCatalog() {
    return spark.sessionState().catalogManager().v1SessionCatalog();
  }

  private String viewName(String viewName) {
    return viewName + new Random().nextInt(1000000);
  }

  @Test
  public void createViewIfNotExists() {
    String viewName = viewName("viewThatAlreadyExists");
    sql("CREATE VIEW %s AS SELECT id FROM %s", viewName, tableName);

    assertThatThrownBy(() -> sql("CREATE VIEW %s AS SELECT id FROM %s", viewName, tableName))
        .isInstanceOf(AnalysisException.class)
        .hasMessageContaining("Cannot create table or view")
        .hasMessageContaining(viewName);

    // using IF NOT EXISTS should work
    assertThatNoException()
        .isThrownBy(
            () -> sql("CREATE VIEW IF NOT EXISTS %s AS SELECT id FROM %s", viewName, tableName));
  }

  @Test
  public void createOrReplaceView() throws NoSuchTableException {
    insertRows(6);
    String viewName = viewName("simpleView");

    sql("CREATE OR REPLACE VIEW %s AS SELECT id FROM %s WHERE id <= 3", viewName, tableName);
    assertThat(sql("SELECT id FROM %s", viewName))
        .hasSize(3)
        .containsExactlyInAnyOrder(row(1), row(2), row(3));

    sql("CREATE OR REPLACE VIEW %s AS SELECT id FROM %s WHERE id > 3", viewName, tableName);
    assertThat(sql("SELECT id FROM %s", viewName))
        .hasSize(3)
        .containsExactlyInAnyOrder(row(4), row(5), row(6));
  }

  @Test
  public void createOrReplaceViewDropsOmittedProperties() {
    String viewName = viewName("viewWithReplacedProperties");
    TableIdentifier identifier = TableIdentifier.of(NAMESPACE, viewName);

    sql(
        "CREATE OR REPLACE VIEW %s TBLPROPERTIES ('keep'='old', 'drop'='old') AS SELECT id FROM %s",
        viewName, tableName);
    viewCatalog()
        .loadView(identifier)
        .updateProperties()
        .set(ViewProperties.METADATA_COMPRESSION, "none")
        .commit();
    sql(
        "CREATE OR REPLACE VIEW %s TBLPROPERTIES ('keep'='new') AS SELECT id FROM %s",
        viewName, tableName);

    assertThat(viewCatalog().loadView(identifier).properties())
        .containsEntry("keep", "new")
        .containsEntry(ViewProperties.METADATA_COMPRESSION, "none")
        .doesNotContainKey("drop");
  }

  @Test
  public void createViewWithInvalidSQL() {
    assertThatThrownBy(() -> sql("CREATE VIEW simpleViewWithInvalidSQL AS invalid SQL"))
        .isInstanceOf(AnalysisException.class)
        .hasMessageContaining("Syntax error");
  }

  @Test
  public void createViewReferencingTempView() throws NoSuchTableException {
    insertRows(10);
    String tempView = viewName("temporaryViewBeingReferencedInAnotherView");
    String viewReferencingTempView = viewName("viewReferencingTemporaryView");

    sql("CREATE TEMPORARY VIEW %s AS SELECT id FROM %s WHERE id <= 5", tempView, tableName);

    // creating a view that references a TEMP VIEW shouldn't be possible
    assertThatThrownBy(
            () -> sql("CREATE VIEW %s AS SELECT id FROM %s", viewReferencingTempView, tempView))
        .isInstanceOf(AnalysisException.class)
        .hasMessageContaining(
            "Cannot create the persistent object `%s`.`%s`.`%s`",
            catalogName, NAMESPACE, viewReferencingTempView)
        .hasMessageContaining("because it references to the temporary object")
        .hasMessageContaining("of the type VIEW")
        .hasMessageContaining(tempView);
  }

  @Test
  public void createViewReferencingGlobalTempView() throws NoSuchTableException {
    insertRows(10);
    String globalTempView = viewName("globalTemporaryViewBeingReferenced");
    String viewReferencingTempView = viewName("viewReferencingGlobalTemporaryView");

    sql(
        "CREATE GLOBAL TEMPORARY VIEW %s AS SELECT id FROM %s WHERE id <= 5",
        globalTempView, tableName);

    // creating a view that references a GLOBAL TEMP VIEW shouldn't be possible
    assertThatThrownBy(
            () ->
                sql(
                    "CREATE VIEW %s AS SELECT id FROM global_temp.%s",
                    viewReferencingTempView, globalTempView))
        .isInstanceOf(AnalysisException.class)
        .hasMessageContaining(
            "Cannot create the persistent object `%s`.`%s`.`%s`",
            catalogName, NAMESPACE, viewReferencingTempView)
        .hasMessageContaining("because it references to the temporary object")
        .hasMessageContaining("of the type VIEW")
        .hasMessageContaining("global_temp")
        .hasMessageContaining(globalTempView);
  }

  @Test
  public void createViewReferencingTempFunction() {
    String viewName = viewName("viewReferencingTemporaryFunction");
    String functionName = viewName("test_avg_func");

    sql(
        "CREATE TEMPORARY FUNCTION %s AS 'org.apache.hadoop.hive.ql.udf.generic.GenericUDAFAverage'",
        functionName);

    // creating a view that references a TEMP FUNCTION shouldn't be possible
    assertThatThrownBy(
            () -> sql("CREATE VIEW %s AS SELECT %s(id) FROM %s", viewName, functionName, tableName))
        .isInstanceOf(AnalysisException.class)
        .hasMessageContaining(
            "Cannot create the persistent object `%s`.`%s`.`%s`", catalogName, NAMESPACE, viewName)
        .hasMessageContaining("because it references to the temporary object")
        .hasMessageContaining("of the type FUNCTION")
        .hasMessageContaining(functionName);
  }

  @Test
  public void createViewReferencingTemporaryVariable() {
    String viewName = viewName("viewReferencingTemporaryVariable");
    String variableName = viewName("temporaryVariable");

    sql("DECLARE OR REPLACE VARIABLE %s INT DEFAULT 1", variableName);
    try {
      assertThatThrownBy(() -> sql("CREATE VIEW %s AS SELECT %s AS id", viewName, variableName))
          .isInstanceOf(AnalysisException.class)
          .hasMessageContaining(
              "Cannot create the persistent object `%s`.`%s`.`%s`",
              catalogName, NAMESPACE, viewName)
          .hasMessageContaining("because it references to the temporary object")
          .hasMessageContaining("of the type VARIABLE")
          .hasMessageContaining(variableName);
    } finally {
      sql("DROP TEMPORARY VARIABLE IF EXISTS %s", variableName);
    }
  }

  @Test
  public void createViewWithoutExplicitAlias() {
    String viewName = viewName("viewWithoutExplicitAlias");

    assertThatThrownBy(() -> sql("CREATE VIEW %s AS SELECT id + 1 FROM %s", viewName, tableName))
        .isInstanceOf(AnalysisException.class)
        .hasMessageContaining("Not allowed to create the permanent view")
        .hasMessageContaining("without explicitly assigning an alias");
  }

  @Test
  public void createViewReferencingQualifiedTempFunction() {
    String viewName = viewName("viewReferencingTemporaryFunction");
    String functionName = viewName("test_avg_func_qualified");

    sql(
        "CREATE TEMPORARY FUNCTION %s AS 'org.apache.hadoop.hive.ql.udf.generic.GenericUDAFAverage'",
        functionName);

    // TEMP Function can't be referenced using catalog.schema.name
    assertThatThrownBy(
            () ->
                sql(
                    "CREATE VIEW %s AS SELECT %s.%s.%s(id) FROM %s",
                    viewName, catalogName, NAMESPACE, functionName, tableName))
        .isInstanceOf(AnalysisException.class)
        .hasMessageContaining("Cannot resolve routine")
        .hasMessageContaining("`%s`.`%s`.`%s`", catalogName, NAMESPACE, functionName);

    // TEMP Function can't be referenced using schema.name
    assertThatThrownBy(
            () ->
                sql(
                    "CREATE VIEW %s AS SELECT %s.%s(id) FROM %s",
                    viewName, NAMESPACE, functionName, tableName))
        .isInstanceOf(AnalysisException.class)
        .hasMessageContaining("Cannot resolve routine")
        .hasMessageContaining("`%s`.`%s`", NAMESPACE, functionName);
  }

  @Test
  public void createViewUsingNonExistingTable() {
    assertThatThrownBy(
            () -> sql("CREATE VIEW viewWithNonExistingTable AS SELECT id FROM non_existing"))
        .isInstanceOf(AnalysisException.class)
        .hasMessageContaining("The table or view `non_existing` cannot be found");
  }

  @Test
  public void createViewWithMismatchedColumnCounts() {
    String viewName = viewName("viewWithMismatchedColumnCounts");

    assertThatThrownBy(
            () -> sql("CREATE VIEW %s (id, data) AS SELECT id FROM %s", viewName, tableName))
        .isInstanceOf(AnalysisException.class)
        .hasMessageContaining("Cannot create view `%s`.`%s`.`%s`", catalogName, NAMESPACE, viewName)
        .hasMessageContaining("not enough data columns")
        .hasMessageContaining("View columns: `id`, `data`")
        .hasMessageContaining("Data columns: `id`");

    assertThatThrownBy(
            () -> sql("CREATE VIEW %s (id) AS SELECT id, data FROM %s", viewName, tableName))
        .isInstanceOf(AnalysisException.class)
        .hasMessageContaining("Cannot create view `%s`.`%s`.`%s`", catalogName, NAMESPACE, viewName)
        .hasMessageContaining("too many data columns")
        .hasMessageContaining("View columns: `id`")
        .hasMessageContaining("Data columns: `id`, `data`");
  }

  @Test
  public void createViewWithColumnAliases() throws NoSuchTableException {
    insertRows(6);
    String viewName = viewName("viewWithColumnAliases");

    sql(
        "CREATE VIEW %s (new_id COMMENT 'ID', new_data COMMENT 'DATA') AS SELECT id, data FROM %s WHERE id <= 3",
        viewName, tableName);

    View view = viewCatalog().loadView(TableIdentifier.of(NAMESPACE, viewName));
    assertThat(view.properties())
        .containsEntry(SparkView.QUERY_COLUMN_NAMES, "id,data")
        .containsEntry(QUERY_COLUMN_NAMES_JSON, "[\"id\",\"data\"]");

    assertThat(view.schema().columns()).hasSize(2);
    Types.NestedField first = view.schema().columns().get(0);
    assertThat(first.name()).isEqualTo("new_id");
    assertThat(first.doc()).isEqualTo("ID");

    Types.NestedField second = view.schema().columns().get(1);
    assertThat(second.name()).isEqualTo("new_data");
    assertThat(second.doc()).isEqualTo("DATA");

    assertThat(sql("SELECT new_id FROM %s", viewName))
        .hasSize(3)
        .containsExactlyInAnyOrder(row(1), row(2), row(3));

    sql("DROP VIEW %s", viewName);

    sql(
        "CREATE VIEW %s (new_data, new_id) AS SELECT data, id FROM %s WHERE id <= 3",
        viewName, tableName);

    assertThat(sql("SELECT new_id FROM %s", viewName))
        .hasSize(3)
        .containsExactlyInAnyOrder(row(1), row(2), row(3));
  }

  @Test
  public void createViewWithCommaInQueryColumnName() throws NoSuchTableException {
    insertRows(3);
    String viewName = viewName("viewWithCommaInQueryColumnName");

    sql("CREATE VIEW %s AS SELECT id AS `id,data` FROM %s", viewName, tableName);

    View view = viewCatalog().loadView(TableIdentifier.of(NAMESPACE, viewName));
    assertThat(view.properties())
        .containsEntry(QUERY_COLUMN_NAMES_JSON, "[\"id,data\"]")
        .doesNotContainKey(SparkView.QUERY_COLUMN_NAMES);
    assertThat(sql("SELECT `id,data` FROM %s", viewName)).containsExactly(row(1), row(2), row(3));
  }

  @Test
  public void createViewWithDuplicateColumnNames() {
    assertThatThrownBy(
            () ->
                sql(
                    "CREATE VIEW viewWithDuplicateColumnNames (new_id, new_id) AS SELECT id, id FROM %s WHERE id <= 3",
                    tableName))
        .isInstanceOf(AnalysisException.class)
        .hasMessageContaining("The column `new_id` already exists");
  }

  @Test
  public void createViewWithDuplicateQueryColumnNames() throws NoSuchTableException {
    insertRows(3);
    String viewName = viewName("viewWithDuplicateQueryColumnNames");
    String sql = String.format("SELECT id, id FROM %s WHERE id <= 3", tableName);

    // not specifying column aliases in the view should fail
    assertThatThrownBy(() -> sql("CREATE VIEW %s AS %s", viewName, sql))
        .isInstanceOf(AnalysisException.class)
        .hasMessageContaining("The column `id` already exists");

    sql("CREATE VIEW %s (id_one, id_two) AS %s", viewName, sql);

    assertThat(sql("SELECT * FROM %s", viewName))
        .hasSize(3)
        .containsExactlyInAnyOrder(row(1, 1), row(2, 2), row(3, 3));
  }

  @Test
  public void createViewWithCTE() throws NoSuchTableException {
    insertRows(10);
    String viewName = viewName("simpleViewWithCTE");
    String sql =
        String.format(
            "WITH max_by_data AS (SELECT max(id) as max FROM %s) "
                + "SELECT max, count(1) AS count FROM max_by_data GROUP BY max",
            tableName);

    sql("CREATE VIEW %s AS %s", viewName, sql);

    assertThat(sql("SELECT * FROM %s", viewName)).hasSize(1).containsExactly(row(10, 1L));
  }

  @Test
  public void createViewWithConflictingNamesForCTEAndTempView() throws NoSuchTableException {
    insertRows(10);
    String viewName = viewName("viewWithConflictingNamesForCTEAndTempView");
    String cteName = viewName("cteName");
    String sql =
        String.format(
            "WITH %s AS (SELECT max(id) as max FROM %s) "
                + "(SELECT max, count(1) AS count FROM %s GROUP BY max)",
            cteName, tableName, cteName);

    // create a CTE and a TEMP VIEW with the same name
    sql("CREATE TEMPORARY VIEW %s AS SELECT * from %s", cteName, tableName);
    sql("CREATE VIEW %s AS %s", viewName, sql);

    // CTE should take precedence over the TEMP VIEW when data is read
    assertThat(sql("SELECT * FROM %s", viewName)).hasSize(1).containsExactly(row(10, 1L));
  }

  @Test
  public void createViewWithCTEReferencingTempView() {
    String viewName = viewName("viewWithCTEReferencingTempView");
    String tempViewInCTE = viewName("tempViewInCTE");
    String sql =
        String.format(
            "WITH max_by_data AS (SELECT max(id) as max FROM %s) "
                + "SELECT max, count(1) AS count FROM max_by_data GROUP BY max",
            tempViewInCTE);

    sql("CREATE TEMPORARY VIEW %s AS SELECT id FROM %s WHERE ID <= 5", tempViewInCTE, tableName);

    assertThatThrownBy(() -> sql("CREATE VIEW %s AS %s", viewName, sql))
        .isInstanceOf(AnalysisException.class)
        .hasMessageContaining(
            "Cannot create the persistent object `%s`.`%s`.`%s`", catalogName, NAMESPACE, viewName)
        .hasMessageContaining("because it references to the temporary object")
        .hasMessageContaining("of the type VIEW")
        .hasMessageContaining(tempViewInCTE);
  }

  @Test
  public void createViewWithCTEReferencingTempFunction() {
    String viewName = viewName("viewWithCTEReferencingTempFunction");
    String functionName = viewName("avg_function_in_cte");
    String sql =
        String.format(
            "WITH avg_data AS (SELECT %s(id) as avg FROM %s) "
                + "SELECT avg, count(1) AS count FROM avg_data GROUP BY avg",
            functionName, tableName);

    sql(
        "CREATE TEMPORARY FUNCTION %s AS 'org.apache.hadoop.hive.ql.udf.generic.GenericUDAFAverage'",
        functionName);

    assertThatThrownBy(() -> sql("CREATE VIEW %s AS %s", viewName, sql))
        .isInstanceOf(AnalysisException.class)
        .hasMessageContaining(
            "Cannot create the persistent object `%s`.`%s`.`%s`", catalogName, NAMESPACE, viewName)
        .hasMessageContaining("because it references to the temporary object")
        .hasMessageContaining("of the type FUNCTION")
        .hasMessageContaining(functionName);
  }

  @Test
  public void createViewWithNonExistingQueryColumn() {
    assertThatThrownBy(
            () ->
                sql(
                    "CREATE VIEW viewWithNonExistingQueryColumn AS SELECT non_existing FROM %s WHERE id <= 3",
                    tableName))
        .isInstanceOf(AnalysisException.class)
        .hasMessageContaining(
            "A column, variable, or function parameter with name `non_existing` cannot be resolved");
  }

  @Test
  public void createViewWithSubqueryExpressionUsingTempView() {
    String viewName = viewName("viewWithSubqueryExpression");
    String tempView = viewName("simpleTempView");
    String sql =
        String.format("SELECT * FROM %s WHERE id = (SELECT id FROM %s)", tableName, tempView);

    sql("CREATE TEMPORARY VIEW %s AS SELECT id from %s WHERE id = 5", tempView, tableName);

    assertThatThrownBy(() -> sql("CREATE VIEW %s AS %s", viewName, sql))
        .isInstanceOf(AnalysisException.class)
        .hasMessageContaining(
            "Cannot create the persistent object `%s`.`%s`.`%s`", catalogName, NAMESPACE, viewName)
        .hasMessageContaining("because it references to the temporary object")
        .hasMessageContaining("of the type VIEW")
        .hasMessageContaining(tempView);
  }

  @Test
  public void createViewWithSubqueryExpressionUsingGlobalTempView() {
    String viewName = viewName("simpleViewWithSubqueryExpression");
    String globalTempView = viewName("simpleGlobalTempView");
    String sql =
        String.format(
            "SELECT * FROM %s WHERE id = (SELECT id FROM global_temp.%s)",
            tableName, globalTempView);

    sql(
        "CREATE GLOBAL TEMPORARY VIEW %s AS SELECT id from %s WHERE id = 5",
        globalTempView, tableName);

    assertThatThrownBy(() -> sql("CREATE VIEW %s AS %s", viewName, sql))
        .isInstanceOf(AnalysisException.class)
        .hasMessageContaining(
            "Cannot create the persistent object `%s`.`%s`.`%s`", catalogName, NAMESPACE, viewName)
        .hasMessageContaining("because it references to the temporary object")
        .hasMessageContaining("of the type VIEW")
        .hasMessageContaining("global_temp")
        .hasMessageContaining(globalTempView);
  }

  @Test
  public void createViewWithSubqueryExpressionUsingTempFunction() {
    String viewName = viewName("viewWithSubqueryExpression");
    String functionName = viewName("avg_function_in_subquery");
    String sql =
        String.format(
            "SELECT * FROM %s WHERE id < (SELECT %s(id) FROM %s)",
            tableName, functionName, tableName);

    sql(
        "CREATE TEMPORARY FUNCTION %s AS 'org.apache.hadoop.hive.ql.udf.generic.GenericUDAFAverage'",
        functionName);

    assertThatThrownBy(() -> sql("CREATE VIEW %s AS %s", viewName, sql))
        .isInstanceOf(AnalysisException.class)
        .hasMessageContaining(
            "Cannot create the persistent object `%s`.`%s`.`%s`", catalogName, NAMESPACE, viewName)
        .hasMessageContaining("because it references to the temporary object")
        .hasMessageContaining("of the type FUNCTION")
        .hasMessageContaining(functionName);
  }

  @Test
  public void createViewWithSubqueryExpressionInFilterThatIsRewritten()
      throws NoSuchTableException {
    assumeThat(catalogConfig.get(CatalogUtil.ICEBERG_CATALOG_TYPE))
        .as(
            "Executing subquery expression with Hive fails due to an exception when instantiating the FileInputFormat")
        .isNotEqualTo("hive");
    insertRows(5);
    String viewName = viewName("viewWithSubqueryExpression");
    String sql =
        String.format(
            "SELECT id FROM %s WHERE id = (SELECT max(id) FROM %s)", tableName, tableName);

    sql("CREATE VIEW %s AS %s", viewName, sql);

    assertThat(sql("SELECT * FROM %s", viewName)).hasSize(1).containsExactly(row(5));

    if (!catalogName.equals(SPARK_CATALOG)) {
      sql("USE spark_catalog");

      assertThatThrownBy(() -> sql(sql))
          .isInstanceOf(AnalysisException.class)
          .hasMessageContaining("The table or view `%s` cannot be found", tableName);
    }

    // the underlying SQL in the View should be rewritten to have catalog & namespace
    assertThat(sql("SELECT * FROM %s.%s.%s", catalogName, NAMESPACE, viewName))
        .hasSize(1)
        .containsExactly(row(5));
  }

  @Test
  public void createViewWithSubqueryExpressionInQueryThatIsRewritten() throws NoSuchTableException {
    assumeThat(catalogConfig.get(CatalogUtil.ICEBERG_CATALOG_TYPE))
        .as(
            "Executing subquery expression with Hive fails due to an exception when instantiating the FileInputFormat")
        .isNotEqualTo("hive");
    insertRows(3);
    String viewName = viewName("viewWithSubqueryExpression");
    String sql =
        String.format("SELECT (SELECT max(id) FROM %s) max_id FROM %s", tableName, tableName);

    sql("CREATE VIEW %s AS %s", viewName, sql);

    assertThat(sql("SELECT * FROM %s", viewName))
        .hasSize(3)
        .containsExactly(row(3), row(3), row(3));

    if (!catalogName.equals(SPARK_CATALOG)) {
      sql("USE spark_catalog");

      assertThatThrownBy(() -> sql(sql))
          .isInstanceOf(AnalysisException.class)
          .hasMessageContaining("The table or view `%s` cannot be found", tableName);
    }

    // the underlying SQL in the View should be rewritten to have catalog & namespace
    assertThat(sql("SELECT * FROM %s.%s.%s", catalogName, NAMESPACE, viewName))
        .hasSize(3)
        .containsExactly(row(3), row(3), row(3));
  }

  @Test
  public void describeView() {
    String viewName = viewName("describeView");

    sql("CREATE VIEW %s AS SELECT id, data FROM %s WHERE id <= 3", viewName, tableName);
    assertThat(sql("DESCRIBE %s", viewName))
        .containsExactly(row("id", "int", ""), row("data", "string", ""));
  }

  @Test
  public void describeExtendedView() {
    String viewName = viewName("describeExtendedView");
    String sql = String.format("SELECT id, data FROM %s WHERE id <= 3", tableName);

    sql(
        "CREATE VIEW %s (new_id COMMENT 'ID', new_data COMMENT 'DATA') COMMENT 'view comment' AS %s",
        viewName, sql);
    View view = viewCatalog().loadView(TableIdentifier.of(NAMESPACE, viewName));
    String engineVersion = "Spark " + spark.version();
    assertThat(view.properties())
        .containsEntry("create_engine_version", engineVersion)
        .containsEntry("engine_version", engineVersion);

    String location = view.location();
    assertThat(sql("DESCRIBE EXTENDED %s", viewName))
        .contains(
            row("new_id", "int", "ID"),
            row("new_data", "string", "DATA"),
            row("", "", ""),
            row("# Detailed View Information", "", ""),
            row("Comment", "view comment", ""),
            row("View Catalog and Namespace", String.format("%s.%s", catalogName, NAMESPACE), ""),
            row("View Query Output Columns", "[id, data]", ""),
            row("Created By", engineVersion, ""),
            row(
                "View Properties",
                String.format(
                    "['format-version' = '1', 'location' = '%s', 'provider' = 'iceberg']",
                    location),
                ""));
  }

  @Test
  public void createAndDescribeViewInDefaultNamespace() {
    String viewName = viewName("createViewInDefaultNamespace");
    String sql = String.format("SELECT id, data FROM %s WHERE id <= 3", tableName);

    sql("CREATE VIEW %s (id, data) AS %s", viewName, sql);
    TableIdentifier identifier = TableIdentifier.of(NAMESPACE, viewName);
    View view = viewCatalog().loadView(identifier);
    assertThat(view.currentVersion().defaultCatalog()).isEqualTo(catalogName);
    assertThat(view.name()).isEqualTo(ViewUtil.fullViewName(catalogName, identifier));
    assertThat(view.currentVersion().defaultNamespace()).isEqualTo(NAMESPACE);

    String location = viewCatalog().loadView(identifier).location();
    assertThat(sql("DESCRIBE EXTENDED %s.%s", NAMESPACE, viewName))
        .contains(
            row("id", "int", ""),
            row("data", "string", ""),
            row("", "", ""),
            row("# Detailed View Information", "", ""),
            row("Comment", "", ""),
            row("View Catalog and Namespace", String.format("%s.%s", catalogName, NAMESPACE), ""),
            row("View Query Output Columns", "[id, data]", ""),
            row(
                "View Properties",
                String.format(
                    "['format-version' = '1', 'location' = '%s', 'provider' = 'iceberg']",
                    location),
                ""));
  }

  @Test
  public void createAndDescribeViewWithoutCurrentNamespace() {
    String viewName = viewName("createViewWithoutCurrentNamespace");
    Namespace namespace = Namespace.of("test_namespace");
    String sql = String.format("SELECT id, data FROM %s WHERE id <= 3", tableName);

    sql("CREATE NAMESPACE IF NOT EXISTS %s", namespace);
    sql("CREATE VIEW %s.%s (id, data) AS %s", namespace, viewName, sql);
    TableIdentifier identifier = TableIdentifier.of(namespace, viewName);
    View view = viewCatalog().loadView(identifier);
    assertThat(view.currentVersion().defaultCatalog()).isEqualTo(catalogName);
    assertThat(view.name()).isEqualTo(ViewUtil.fullViewName(catalogName, identifier));
    assertThat(view.currentVersion().defaultNamespace()).isEqualTo(NAMESPACE);

    String location = viewCatalog().loadView(identifier).location();
    assertThat(sql("DESCRIBE EXTENDED %s.%s", namespace, viewName))
        .contains(
            row("id", "int", ""),
            row("data", "string", ""),
            row("", "", ""),
            row("# Detailed View Information", "", ""),
            row("Comment", "", ""),
            row("View Catalog and Namespace", String.format("%s.%s", catalogName, namespace), ""),
            row("View Query Output Columns", "[id, data]", ""),
            row(
                "View Properties",
                String.format(
                    "['format-version' = '1', 'location' = '%s', 'provider' = 'iceberg']",
                    location),
                ""));
  }

  @Test
  public void showViewProperties() {
    String viewName = viewName("showViewProps");

    sql(
        "CREATE VIEW %s TBLPROPERTIES ('key1'='val1', 'key2'='val2') AS SELECT id, data FROM %s WHERE id <= 3",
        viewName, tableName);
    assertThat(sql("SHOW TBLPROPERTIES %s", viewName))
        .contains(row("key1", "val1"), row("key2", "val2"));
  }

  @Test
  public void showViewPropertiesByKey() {
    String viewName = viewName("showViewPropsByKey");

    sql("CREATE VIEW %s AS SELECT id, data FROM %s WHERE id <= 3", viewName, tableName);
    assertThat(sql("SHOW TBLPROPERTIES %s", viewName)).contains(row("provider", "iceberg"));

    assertThat(sql("SHOW TBLPROPERTIES %s (provider)", viewName))
        .contains(row("provider", "iceberg"));

    assertThat(sql("SHOW TBLPROPERTIES %s (non.existing)", viewName))
        .contains(
            row(
                "non.existing",
                String.format(
                    "View %s.%s.%s does not have property: non.existing",
                    catalogName, NAMESPACE, viewName)));
  }

  @Test
  public void redactViewProperties() {
    String viewName = viewName("redactViewProperties");
    String secret = "top-secret";
    String redacted = "*********(redacted)";

    sql(
        "CREATE VIEW %s TBLPROPERTIES ('db.password'='%s', 'visible'='value') AS SELECT id FROM %s",
        viewName, secret, tableName);

    withSQLConf(
        ImmutableMap.of("spark.sql.redaction.options.regex", "(?i).*password.*"),
        () -> {
          assertThat(sql("SHOW TBLPROPERTIES %s", viewName))
              .contains(row("db.password", redacted), row("visible", "value"));
          assertThat(sql("SHOW TBLPROPERTIES %s (db.password)", viewName))
              .containsExactly(row("db.password", redacted));

          String describeOutput =
              sql("DESCRIBE EXTENDED %s", viewName).stream()
                  .map(columns -> String.valueOf(columns[1]))
                  .collect(Collectors.joining("\n"));
          assertThat(describeOutput).contains(redacted).doesNotContain(secret);
        });
  }

  @Test
  public void showViews() throws NoSuchTableException {
    insertRows(6);
    String sql = String.format("SELECT * from %s", tableName);
    String v1 = viewName("v1");
    String prefixV2 = viewName("prefix_v2");
    String prefixV3 = viewName("prefix_v3");
    String globalViewForListing = viewName("global_view_for_listing");
    String tempViewForListing = viewName("temp_view_for_listing");
    sql("CREATE VIEW %s AS %s", v1, sql);
    sql("CREATE VIEW %s AS %s", prefixV2, sql);
    sql("CREATE VIEW %s AS %s", prefixV3, sql);
    sql("CREATE GLOBAL TEMPORARY VIEW %s AS %s", globalViewForListing, sql);
    sql("CREATE TEMPORARY VIEW %s AS %s", tempViewForListing, sql);

    Object[] globalView = row("global_temp", globalViewForListing, true);
    Object[] tempView = row("", tempViewForListing, true);
    Object[] v1Row = row(NAMESPACE.toString(), v1, false);
    Object[] v2Row = row(NAMESPACE.toString(), prefixV2, false);
    Object[] v3Row = row(NAMESPACE.toString(), prefixV3, false);
    assertThat(sql("SHOW VIEWS")).contains(v2Row, v3Row, v1Row, tempView);

    String catalogType = catalogConfig.get(CatalogUtil.ICEBERG_CATALOG_TYPE);
    if (!"rest".equals(catalogType) && !"hive".equals(catalogType)) {
      // REST & Hive catalog require a namespace
      assertThat(sql("SHOW VIEWS IN %s", catalogName))
          .contains(tempView)
          .doesNotContain(v1Row, v2Row, v3Row);
    }

    assertThat(sql("SHOW VIEWS IN %s.%s", catalogName, NAMESPACE))
        .contains(v2Row, v3Row, v1Row, tempView);

    assertThat(sql("SHOW VIEWS LIKE 'pref*'"))
        .contains(v2Row, v3Row)
        .doesNotContain(v1Row, tempView);

    assertThat(sql("SHOW VIEWS LIKE 'non-existing'")).isEmpty();

    if (catalogName.equals(SparkCatalogConfig.SPARK_WITH_VIEWS.catalogName())) {
      sql("CREATE NAMESPACE IF NOT EXISTS spark_catalog.%s", NAMESPACE);
      assertThat(sql("SHOW VIEWS IN spark_catalog.%s", NAMESPACE))
          .contains(tempView)
          .doesNotContain(v1Row, v2Row, v3Row);
    }

    assertThat(sql("SHOW VIEWS IN global_temp"))
        .contains(globalView, tempView)
        .doesNotContain(v1Row, v2Row, v3Row);

    sql("USE spark_catalog");
    assertThat(sql("SHOW VIEWS")).contains(tempView);

    assertThat(sql("SHOW VIEWS IN default")).contains(tempView);
  }

  @Test
  public void showViewsWithCurrentNamespace() {
    String namespaceOne = "show_views_ns1";
    String namespaceTwo = "show_views_ns2";
    String viewOne = viewName("view_one");
    String viewTwo = viewName("view_two");
    sql("CREATE NAMESPACE IF NOT EXISTS %s", namespaceOne);
    sql("CREATE NAMESPACE IF NOT EXISTS %s", namespaceTwo);

    // create one view in each namespace
    sql("CREATE VIEW %s.%s AS SELECT * FROM %s.%s", namespaceOne, viewOne, NAMESPACE, tableName);
    sql("CREATE VIEW %s.%s AS SELECT * FROM %s.%s", namespaceTwo, viewTwo, NAMESPACE, tableName);

    Object[] v1 = row(namespaceOne, viewOne, false);
    Object[] v2 = row(namespaceTwo, viewTwo, false);

    assertThat(sql("SHOW VIEWS IN %s.%s", catalogName, namespaceOne))
        .contains(v1)
        .doesNotContain(v2);
    sql("USE %s", namespaceOne);
    assertThat(sql("SHOW VIEWS")).contains(v1).doesNotContain(v2);
    assertThat(sql("SHOW VIEWS LIKE 'view_one*'")).contains(v1).doesNotContain(v2);

    assertThat(sql("SHOW VIEWS IN %s.%s", catalogName, namespaceTwo))
        .contains(v2)
        .doesNotContain(v1);
    sql("USE %s", namespaceTwo);
    assertThat(sql("SHOW VIEWS")).contains(v2).doesNotContain(v1);
    assertThat(sql("SHOW VIEWS LIKE 'view_two*'")).contains(v2).doesNotContain(v1);
  }

  @Test
  public void showCreateSimpleView() {
    String viewName = viewName("showCreateSimpleView");
    String sql = String.format("SELECT id, data FROM %s WHERE id <= 3", tableName);

    sql("CREATE VIEW %s AS %s", viewName, sql);

    String location = viewCatalog().loadView(TableIdentifier.of(NAMESPACE, viewName)).location();
    String expected =
        String.format(
            "CREATE VIEW %s.%s.%s (\n"
                + "  id,\n"
                + "  data)\n"
                + "TBLPROPERTIES (\n"
                + "  'format-version' = '1',\n"
                + "  'location' = '%s',\n"
                + "  'provider' = 'iceberg')\n"
                + "AS\n%s\n",
            catalogName, NAMESPACE, viewName, location, sql);
    assertThat(sql("SHOW CREATE TABLE %s", viewName)).containsExactly(row(expected));
  }

  @Test
  public void showCreateComplexView() {
    String viewName = viewName("showCreateComplexView");
    String sql = String.format("SELECT id, data FROM %s WHERE id <= 3", tableName);

    sql(
        "CREATE VIEW %s (new_id COMMENT 'ID', new_data COMMENT 'DATA')"
            + "COMMENT 'view comment' TBLPROPERTIES ('key1'='val1', 'key2'='val2') AS %s",
        viewName, sql);

    String location = viewCatalog().loadView(TableIdentifier.of(NAMESPACE, viewName)).location();
    String expected =
        String.format(
            "CREATE VIEW %s.%s.%s (\n"
                + "  new_id COMMENT 'ID',\n"
                + "  new_data COMMENT 'DATA')\n"
                + "COMMENT 'view comment'\n"
                + "TBLPROPERTIES (\n"
                + "  'format-version' = '1',\n"
                + "  'key1' = 'val1',\n"
                + "  'key2' = 'val2',\n"
                + "  'location' = '%s',\n"
                + "  'provider' = 'iceberg')\n"
                + "AS\n%s\n",
            catalogName, NAMESPACE, viewName, location, sql);
    assertThat(sql("SHOW CREATE TABLE %s", viewName)).containsExactly(row(expected));
  }

  @Test
  public void showCreateViewWithDefaultCollation() {
    String viewName = viewName("showCreateViewWithDefaultCollation");

    sql(
        "CREATE VIEW %s DEFAULT COLLATION UTF8_LCASE AS SELECT id, data FROM %s",
        viewName, tableName);

    String createDDL = (String) sql("SHOW CREATE TABLE %s", viewName).get(0)[0];
    assertThat(createDDL).contains("DEFAULT COLLATION UTF8_LCASE\n").doesNotContain("'collation'");
    assertThat(sql("SHOW TBLPROPERTIES %s", viewName))
        .noneMatch(row -> TableCatalog.PROP_COLLATION.equals(row[0]));

    String describeOutput =
        sql("DESCRIBE EXTENDED %s", viewName).stream()
            .map(row -> String.valueOf(row[1]))
            .collect(Collectors.joining("\n"));
    assertThat(describeOutput).doesNotContain("'collation'");
  }

  @Test
  public void showCreateMetricViewIsUnsupported() {
    String viewName = viewName("showCreateMetricViewIsUnsupported");
    String query = String.format("SELECT id FROM %s", tableName);
    TableIdentifier identifier = TableIdentifier.of(NAMESPACE, viewName);

    viewCatalog()
        .buildView(identifier)
        .withQuery("spark", query)
        .withDefaultNamespace(NAMESPACE)
        .withDefaultCatalog(catalogName)
        .withSchema(schema(query))
        .withProperty(TableCatalog.PROP_TABLE_TYPE, TableSummary.METRIC_VIEW_TABLE_TYPE)
        .create();

    assertThatThrownBy(() -> sql("SHOW CREATE TABLE %s", viewName))
        .isInstanceOf(AnalysisException.class)
        .hasMessageContaining("The command is not supported on a metric view");
  }

  @Test
  public void alterViewSetProperties() {
    String viewName = viewName("viewWithSetProperties");

    sql("CREATE VIEW %s AS SELECT id FROM %s WHERE id <= 3", viewName, tableName);

    ViewCatalog viewCatalog = viewCatalog();
    View view = viewCatalog.loadView(TableIdentifier.of(NAMESPACE, viewName));
    assertThat(view.properties()).doesNotContainKey("key1").doesNotContainKey("comment");
    assertThat(view.history()).hasSize(1);
    assertThat(view.versions()).hasSize(1);
    assertThat(view.currentVersion().versionId()).isEqualTo(1);

    spark.catalog().cacheTable(viewName);
    assertThat(spark.catalog().isCached(viewName)).isTrue();

    sql("ALTER VIEW %s SET TBLPROPERTIES ('key1' = 'val1', 'comment' = 'view comment')", viewName);
    assertThat(spark.catalog().isCached(viewName)).isFalse();
    view = viewCatalog.loadView(TableIdentifier.of(NAMESPACE, viewName));
    assertThat(view.properties())
        .containsEntry("key1", "val1")
        .containsEntry("comment", "view comment");
    assertThat(view.history()).hasSize(1);
    assertThat(view.versions()).hasSize(1);
    assertThat(view.currentVersion().versionId()).isEqualTo(1);

    sql("ALTER VIEW %s SET TBLPROPERTIES ('key1' = 'new_val1')", viewName);
    view = viewCatalog.loadView(TableIdentifier.of(NAMESPACE, viewName));
    assertThat(view.properties())
        .containsEntry("key1", "new_val1")
        .containsEntry("comment", "view comment");
    assertThat(view.history()).hasSize(1);
    assertThat(view.versions()).hasSize(1);
    assertThat(view.currentVersion().versionId()).isEqualTo(1);
  }

  @Test
  public void alterViewSetReservedProperties() {
    String viewName = viewName("viewWithSetReservedProperties");

    sql("CREATE VIEW %s AS SELECT id FROM %s WHERE id <= 3", viewName, tableName);

    assertThatThrownBy(() -> sql("ALTER VIEW %s SET TBLPROPERTIES ('provider' = 'val1')", viewName))
        .isInstanceOf(AnalysisException.class)
        .hasMessageContaining(
            "The feature is not supported: provider is a reserved table property");

    assertThatThrownBy(
            () -> sql("ALTER VIEW %s SET TBLPROPERTIES ('location' = 'random_location')", viewName))
        .isInstanceOf(AnalysisException.class)
        .hasMessageContaining(
            "The feature is not supported: location is a reserved table property");

    assertThatThrownBy(
            () -> sql("ALTER VIEW %s SET TBLPROPERTIES ('format-version' = '99')", viewName))
        .isInstanceOf(UnsupportedOperationException.class)
        .hasMessageContaining("Cannot set reserved property: 'format-version'");

    assertThatThrownBy(
            () ->
                sql(
                    "ALTER VIEW %s SET TBLPROPERTIES ('spark.query-column-names' = 'a,b,c')",
                    viewName))
        .isInstanceOf(UnsupportedOperationException.class)
        .hasMessageContaining("Cannot set reserved property: 'spark.query-column-names'");
  }

  @Test
  public void alterViewUnsetProperties() {
    String viewName = viewName("viewWithUnsetProperties");
    TableIdentifier identifier = TableIdentifier.of(NAMESPACE, viewName);
    sql("CREATE VIEW %s AS SELECT id FROM %s WHERE id <= 3", viewName, tableName);

    ViewCatalog viewCatalog = viewCatalog();
    View view = viewCatalog.loadView(identifier);
    assertThat(view.properties()).doesNotContainKey("key1").doesNotContainKey("comment");
    assertThat(view.history()).hasSize(1);
    assertThat(view.versions()).hasSize(1);

    sql("ALTER VIEW %s SET TBLPROPERTIES ('key1' = 'val1', 'comment' = 'view comment')", viewName);
    view = viewCatalog.loadView(identifier);
    assertThat(view.properties())
        .containsEntry("key1", "val1")
        .containsEntry("comment", "view comment");
    assertThat(view.history()).hasSize(1);
    assertThat(view.versions()).hasSize(1);

    spark.catalog().cacheTable(viewName);
    assertThat(spark.catalog().isCached(viewName)).isTrue();

    sql("ALTER VIEW %s UNSET TBLPROPERTIES ('key1')", viewName);
    assertThat(spark.catalog().isCached(viewName)).isFalse();
    view = viewCatalog.loadView(identifier);
    assertThat(view.properties())
        .doesNotContainKey("key1")
        .containsEntry("comment", "view comment");
    assertThat(view.history()).hasSize(1);
    assertThat(view.versions()).hasSize(1);
    assertThat(view.currentVersion().versionId()).isEqualTo(1);
  }

  @Test
  public void alterViewUnsetUnknownProperty() {
    String viewName = viewName("viewWithUnsetUnknownProp");
    sql("CREATE VIEW %s AS SELECT id FROM %s WHERE id <= 3", viewName, tableName);

    assertThatThrownBy(() -> sql("ALTER VIEW %s UNSET TBLPROPERTIES ('unknown-key')", viewName))
        .isInstanceOf(AnalysisException.class)
        .hasMessageContaining("Cannot remove property that is not set: 'unknown-key'");

    assertThatNoException()
        .isThrownBy(
            () -> sql("ALTER VIEW %s UNSET TBLPROPERTIES IF EXISTS ('unknown-key')", viewName));
  }

  @Test
  public void alterViewUnsetReservedProperties() {
    String viewName = viewName("viewWithUnsetReservedProperties");

    sql("CREATE VIEW %s AS SELECT id FROM %s WHERE id <= 3", viewName, tableName);

    assertThatThrownBy(() -> sql("ALTER VIEW %s UNSET TBLPROPERTIES ('provider')", viewName))
        .isInstanceOf(AnalysisException.class)
        .hasMessageContaining(
            "The feature is not supported: provider is a reserved table property");

    assertThatThrownBy(() -> sql("ALTER VIEW %s UNSET TBLPROPERTIES ('location')", viewName))
        .isInstanceOf(AnalysisException.class)
        .hasMessageContaining(
            "The feature is not supported: location is a reserved table property");

    assertThatThrownBy(() -> sql("ALTER VIEW %s UNSET TBLPROPERTIES ('format-version')", viewName))
        .isInstanceOf(UnsupportedOperationException.class)
        .hasMessageContaining("Cannot unset reserved property: 'format-version'");

    assertThatThrownBy(
            () -> sql("ALTER VIEW %s UNSET TBLPROPERTIES ('spark.query-column-names')", viewName))
        .isInstanceOf(UnsupportedOperationException.class)
        .hasMessageContaining("Cannot unset reserved property: 'spark.query-column-names'");

    assertThatThrownBy(
            () ->
                sql(
                    "ALTER VIEW %s UNSET TBLPROPERTIES IF EXISTS ('spark.query-column-names')",
                    viewName))
        .isInstanceOf(UnsupportedOperationException.class)
        .hasMessageContaining("Cannot unset reserved property: 'spark.query-column-names'");
  }

  @Test
  public void createOrReplaceViewWithColumnAliases() throws NoSuchTableException {
    insertRows(6);
    String viewName = viewName("viewWithColumnAliases");

    sql(
        "CREATE VIEW %s (new_id COMMENT 'ID', new_data COMMENT 'DATA') AS SELECT id, data FROM %s WHERE id <= 3",
        viewName, tableName);

    View view = viewCatalog().loadView(TableIdentifier.of(NAMESPACE, viewName));
    assertThat(view.properties())
        .containsEntry(SparkView.QUERY_COLUMN_NAMES, "id,data")
        .containsEntry(QUERY_COLUMN_NAMES_JSON, "[\"id\",\"data\"]");

    assertThat(view.schema().columns()).hasSize(2);
    Types.NestedField first = view.schema().columns().get(0);
    assertThat(first.name()).isEqualTo("new_id");
    assertThat(first.doc()).isEqualTo("ID");

    Types.NestedField second = view.schema().columns().get(1);
    assertThat(second.name()).isEqualTo("new_data");
    assertThat(second.doc()).isEqualTo("DATA");

    assertThat(sql("SELECT new_id FROM %s", viewName))
        .hasSize(3)
        .containsExactlyInAnyOrder(row(1), row(2), row(3));

    sql(
        "CREATE OR REPLACE VIEW %s (data2 COMMENT 'new data', id2 COMMENT 'new ID') AS SELECT data, id FROM %s WHERE id <= 3",
        viewName, tableName);

    assertThat(sql("SELECT data2, id2 FROM %s", viewName))
        .hasSize(3)
        .containsExactlyInAnyOrder(row("2", 1), row("4", 2), row("6", 3));

    view = viewCatalog().loadView(TableIdentifier.of(NAMESPACE, viewName));
    assertThat(view.properties())
        .containsEntry(SparkView.QUERY_COLUMN_NAMES, "data,id")
        .containsEntry(QUERY_COLUMN_NAMES_JSON, "[\"data\",\"id\"]");

    assertThat(view.schema().columns()).hasSize(2);
    first = view.schema().columns().get(0);
    assertThat(first.name()).isEqualTo("data2");
    assertThat(first.doc()).isEqualTo("new data");

    second = view.schema().columns().get(1);
    assertThat(second.name()).isEqualTo("id2");
    assertThat(second.doc()).isEqualTo("new ID");
  }

  @Test
  public void alterViewIsNotSupported() throws NoSuchTableException {
    insertRows(6);
    String viewName = viewName("alteredView");

    sql("CREATE VIEW %s AS SELECT id, data FROM %s WHERE id <= 3", viewName, tableName);

    assertThat(sql("SELECT id FROM %s", viewName))
        .hasSize(3)
        .containsExactlyInAnyOrder(row(1), row(2), row(3));

    assertThatThrownBy(
            () -> sql("ALTER VIEW %s AS SELECT id FROM %s WHERE id > 3", viewName, tableName))
        .isInstanceOf(AnalysisException.class)
        .hasMessageContaining(
            "ALTER VIEW <viewName> AS is not supported. Use CREATE OR REPLACE VIEW instead");
  }

  @Test
  public void createOrReplaceViewKeepsViewHistory() {
    String viewName = viewName("viewWithHistoryAfterReplace");
    String sql = String.format("SELECT id, data FROM %s WHERE id <= 3", tableName);
    String updatedSql = String.format("SELECT id FROM %s WHERE id > 3", tableName);

    sql(
        "CREATE VIEW %s (new_id COMMENT 'some ID', new_data COMMENT 'some data') AS %s",
        viewName, sql);

    View view = viewCatalog().loadView(TableIdentifier.of(NAMESPACE, viewName));
    assertThat(view.history()).hasSize(1);
    assertThat(view.sqlFor("spark").sql()).isEqualTo(sql);
    assertThat(view.currentVersion().versionId()).isEqualTo(1);
    assertThat(view.currentVersion().schemaId()).isEqualTo(0);
    assertThat(view.schemas()).hasSize(1);
    assertThat(view.schema().asStruct())
        .isEqualTo(
            new Schema(
                    Types.NestedField.optional(0, "new_id", Types.IntegerType.get(), "some ID"),
                    Types.NestedField.optional(1, "new_data", Types.StringType.get(), "some data"))
                .asStruct());

    sql("CREATE OR REPLACE VIEW %s (updated_id COMMENT 'updated ID') AS %s", viewName, updatedSql);

    view = viewCatalog().loadView(TableIdentifier.of(NAMESPACE, viewName));
    assertThat(view.history()).hasSize(2);
    assertThat(view.sqlFor("spark").sql()).isEqualTo(updatedSql);
    assertThat(view.currentVersion().versionId()).isEqualTo(2);
    assertThat(view.currentVersion().schemaId()).isEqualTo(1);
    assertThat(view.schemas()).hasSize(2);
    assertThat(view.schema().asStruct())
        .isEqualTo(
            new Schema(
                    Types.NestedField.optional(
                        0, "updated_id", Types.IntegerType.get(), "updated ID"))
                .asStruct());
  }

  @Test
  public void replacingTrinoViewShouldFail() {
    String viewName = viewName("trinoView");
    String sql = String.format("SELECT id FROM %s", tableName);

    ViewCatalog viewCatalog = viewCatalog();

    viewCatalog
        .buildView(TableIdentifier.of(NAMESPACE, viewName))
        .withQuery("trino", sql)
        .withDefaultNamespace(NAMESPACE)
        .withDefaultCatalog(catalogName)
        .withSchema(schema(sql))
        .create();

    assertThatThrownBy(() -> sql("CREATE OR REPLACE VIEW %s AS %s", viewName, sql))
        .isInstanceOf(IllegalStateException.class)
        .hasMessage(
            "Cannot replace view due to loss of view dialects (replace.drop-dialect.allowed=false):\n"
                + "Previous dialects: [trino]\n"
                + "New dialects: [spark]");
  }

  @Test
  public void replacingTrinoAndSparkViewShouldFail() {
    String viewName = viewName("trinoAndSparkView");
    String sql = String.format("SELECT id FROM %s", tableName);

    ViewCatalog viewCatalog = viewCatalog();

    viewCatalog
        .buildView(TableIdentifier.of(NAMESPACE, viewName))
        .withQuery("trino", sql)
        .withQuery("spark", sql)
        .withDefaultNamespace(NAMESPACE)
        .withDefaultCatalog(catalogName)
        .withSchema(schema(sql))
        .create();

    assertThatThrownBy(() -> sql("CREATE OR REPLACE VIEW %s AS %s", viewName, sql))
        .isInstanceOf(IllegalStateException.class)
        .hasMessage(
            "Cannot replace view due to loss of view dialects (replace.drop-dialect.allowed=false):\n"
                + "Previous dialects: [trino, spark]\n"
                + "New dialects: [spark]");
  }

  @Test
  public void replacingViewWithDialectDropAllowed() {
    String viewName = viewName("trinoView");
    String sql = String.format("SELECT id FROM %s", tableName);

    ViewCatalog viewCatalog = viewCatalog();

    viewCatalog
        .buildView(TableIdentifier.of(NAMESPACE, viewName))
        .withQuery("trino", sql)
        .withDefaultNamespace(NAMESPACE)
        .withDefaultCatalog(catalogName)
        .withSchema(schema(sql))
        .create();

    // allowing to drop the trino dialect should replace the view
    sql(
        "CREATE OR REPLACE VIEW %s TBLPROPERTIES ('%s'='true') AS SELECT id FROM %s",
        viewName, ViewProperties.REPLACE_DROP_DIALECT_ALLOWED, tableName);

    View view = viewCatalog.loadView(TableIdentifier.of(NAMESPACE, viewName));
    assertThat(view.currentVersion().representations())
        .hasSize(1)
        .first()
        .asInstanceOf(InstanceOfAssertFactories.type(SQLViewRepresentation.class))
        .isEqualTo(ImmutableSQLViewRepresentation.builder().dialect("spark").sql(sql).build());

    // trino view should show up in the view versions & history
    assertThat(view.history()).hasSize(2);
    assertThat(view.history()).element(0).extracting(ViewHistoryEntry::versionId).isEqualTo(1);
    assertThat(view.history()).element(1).extracting(ViewHistoryEntry::versionId).isEqualTo(2);

    assertThat(view.versions()).hasSize(2);
    assertThat(view.versions()).element(0).extracting(ViewVersion::versionId).isEqualTo(1);
    assertThat(view.versions()).element(1).extracting(ViewVersion::versionId).isEqualTo(2);

    assertThat(Lists.newArrayList(view.versions()).get(0).representations())
        .hasSize(1)
        .first()
        .asInstanceOf(InstanceOfAssertFactories.type(SQLViewRepresentation.class))
        .isEqualTo(ImmutableSQLViewRepresentation.builder().dialect("trino").sql(sql).build());

    assertThat(Lists.newArrayList(view.versions()).get(1).representations())
        .hasSize(1)
        .first()
        .asInstanceOf(InstanceOfAssertFactories.type(SQLViewRepresentation.class))
        .isEqualTo(ImmutableSQLViewRepresentation.builder().dialect("spark").sql(sql).build());
  }

  @Test
  public void createViewWithRecursiveCycle() {
    String viewOne = viewName("viewOne");
    String viewTwo = viewName("viewTwo");

    sql("CREATE VIEW %s AS SELECT * FROM %s", viewOne, tableName);
    // viewTwo points to viewOne
    sql("CREATE VIEW %s AS SELECT * FROM %s", viewTwo, viewOne);

    // viewOne points to viewTwo points to viewOne, creating a recursive cycle
    String view1 = String.format("`%s`.`%s`.`%s`", catalogName, NAMESPACE, viewOne);
    String view2 = String.format("`%s`.`%s`.`%s`", catalogName, NAMESPACE, viewTwo);
    String cycle = String.format("%s -> %s -> %s", view1, view2, view1);
    assertThatThrownBy(() -> sql("CREATE OR REPLACE VIEW %s AS SELECT * FROM %s", viewOne, view2))
        .isInstanceOf(AnalysisException.class)
        .hasMessageContaining("Recursive view %s detected (cycle: %s)", view1, cycle);
  }

  @Test
  public void createViewWithRecursiveCycleToV1View() {
    assumeThat(catalogName).isNotEqualTo(SPARK_CATALOG);
    String viewOne = viewName("view_one");
    String viewTwo = viewName("view_two");

    sql("CREATE VIEW %s AS SELECT * FROM %s", viewOne, tableName);
    // viewTwo points to viewOne
    sql("USE spark_catalog");
    sql("CREATE VIEW %s AS SELECT * FROM %s.%s.%s", viewTwo, catalogName, NAMESPACE, viewOne);

    sql("USE %s", catalogName);
    // viewOne points to viewTwo points to viewOne, creating a recursive cycle
    String view1 = String.format("`%s`.`%s`.`%s`", catalogName, NAMESPACE, viewOne);
    String view2 = String.format("`%s`.`%s`.`%s`", SPARK_CATALOG, NAMESPACE, viewTwo);
    String cycle = String.format("%s -> %s -> %s", view1, view2, view1);
    assertThatThrownBy(() -> sql("CREATE OR REPLACE VIEW %s AS SELECT * FROM %s", viewOne, view2))
        .isInstanceOf(AnalysisException.class)
        .hasMessageContaining("Recursive view %s detected (cycle: %s)", view1, cycle);
  }

  @Test
  public void createViewWithRecursiveCycleAcrossMultiLevelNamespaceAndV1View() {
    assumeThat(catalogName).isNotEqualTo(SPARK_CATALOG);
    assumeThat(catalogConfig.get(CatalogUtil.ICEBERG_CATALOG_TYPE))
        .as("Hive does not support multi-level namespaces")
        .isNotEqualTo("hive");

    Namespace nestedNamespace = Namespace.of("multi_level", viewName("recursive_cycle_namespace"));
    String viewOne = viewName("view_one");
    String viewTwo = viewName("view_two");
    try {
      sql("CREATE NAMESPACE IF NOT EXISTS %s.%s", catalogName, nestedNamespace);
      sql(
          "CREATE VIEW %s.%s.%s AS SELECT * FROM %s.%s",
          catalogName, nestedNamespace, viewOne, NAMESPACE, tableName);

      sql("USE spark_catalog.%s", NAMESPACE);
      sql(
          "CREATE VIEW %s AS SELECT * FROM %s.%s.%s",
          viewTwo, catalogName, nestedNamespace, viewOne);

      String view1 =
          String.format(
              "`%s`.`%s`.`%s`.`%s`",
              catalogName, nestedNamespace.level(0), nestedNamespace.level(1), viewOne);
      String view2 = String.format("`%s`.`%s`.`%s`", SPARK_CATALOG, NAMESPACE, viewTwo);
      String cycle = String.format("%s -> %s -> %s", view1, view2, view1);
      assertThatThrownBy(
              () ->
                  sql(
                      "CREATE OR REPLACE VIEW %s.%s.%s AS SELECT * FROM %s",
                      catalogName, nestedNamespace, viewOne, view2))
          .isInstanceOf(AnalysisException.class)
          .hasMessageContaining("Recursive view %s detected (cycle: %s)", view1, cycle);
    } finally {
      sql("DROP VIEW IF EXISTS %s.%s.%s", SPARK_CATALOG, NAMESPACE, viewTwo);
      sql("DROP VIEW IF EXISTS %s.%s.%s", catalogName, nestedNamespace, viewOne);
      sql("DROP NAMESPACE IF EXISTS %s.%s", catalogName, nestedNamespace);
    }
  }

  @Test
  public void createViewWithRecursiveCycleInCTE() {
    String viewOne = viewName("viewOne");
    String viewTwo = viewName("viewTwo");

    sql("CREATE VIEW %s AS SELECT * FROM %s", viewOne, tableName);
    // viewTwo points to viewOne
    sql("CREATE VIEW %s AS SELECT * FROM %s", viewTwo, viewOne);

    // CTE points to viewTwo
    String sql =
        String.format(
            "WITH max_by_data AS (SELECT max(id) as max FROM %s) "
                + "SELECT max, count(1) AS count FROM max_by_data GROUP BY max",
            viewTwo);

    // viewOne points to CTE, creating a recursive cycle
    String view1 = String.format("`%s`.`%s`.`%s`", catalogName, NAMESPACE, viewOne);
    String view2 = String.format("`%s`.`%s`.`%s`", catalogName, NAMESPACE, viewTwo);
    String cycle = String.format("%s -> %s -> %s", view1, view2, view1);
    assertThatThrownBy(() -> sql("CREATE OR REPLACE VIEW %s AS %s", viewOne, sql))
        .isInstanceOf(AnalysisException.class)
        .hasMessageContaining("Recursive view %s detected (cycle: %s)", view1, cycle);
  }

  @Test
  public void createViewWithRecursiveCycleInSubqueryExpression() {
    String viewOne = viewName("viewOne");
    String viewTwo = viewName("viewTwo");

    sql("CREATE VIEW %s AS SELECT * FROM %s", viewOne, tableName);
    // viewTwo points to viewOne
    sql("CREATE VIEW %s AS SELECT * FROM %s", viewTwo, viewOne);

    // subquery expression points to viewTwo
    String sql =
        String.format("SELECT * FROM %s WHERE id = (SELECT id FROM %s)", tableName, viewTwo);

    // viewOne points to subquery expression, creating a recursive cycle
    String view1 = String.format("`%s`.`%s`.`%s`", catalogName, NAMESPACE, viewOne);
    String view2 = String.format("`%s`.`%s`.`%s`", catalogName, NAMESPACE, viewTwo);
    String cycle = String.format("%s -> %s -> %s", view1, view2, view1);
    assertThatThrownBy(() -> sql("CREATE OR REPLACE VIEW %s AS %s", viewOne, sql))
        .isInstanceOf(AnalysisException.class)
        .hasMessageContaining("Recursive view %s detected (cycle: %s)", view1, cycle);
  }

  @Test
  public void createViewWithCustomMetadataLocation() {
    String viewName = viewName("v");
    String customMetadataLocation =
        Paths.get(temp.toUri().toString(), "custom-metadata-location").toString();
    sql(
        "CREATE VIEW %s TBLPROPERTIES ('%s'='%s') AS SELECT * FROM %s",
        viewName, ViewProperties.WRITE_METADATA_LOCATION, customMetadataLocation, tableName);
    String location = viewCatalog().loadView(TableIdentifier.of(NAMESPACE, viewName)).location();

    assertThat(sql("DESCRIBE EXTENDED %s", viewName))
        .contains(
            row(
                "View Properties",
                String.format(
                    "['format-version' = '1', 'location' = '%s', 'provider' = 'iceberg', 'write.metadata.path' = '%s']",
                    location, customMetadataLocation),
                ""));
  }

  @Test
  public void createViewWithCustomMetadataLocationWithLocation() {
    String viewName = viewName("v");
    String customMetadataLocation =
        Paths.get(temp.toUri().toString(), "custom-metadata-location").toString();
    sql(
        "CREATE VIEW %s TBLPROPERTIES ('location'='%s') AS SELECT * FROM %s",
        viewName, customMetadataLocation, tableName);

    assertThat(sql("SHOW TBLPROPERTIES %s", viewName))
        .contains(row("location", customMetadataLocation));

    String location = viewCatalog().loadView(TableIdentifier.of(NAMESPACE, viewName)).location();
    assertThat(location).isEqualTo(customMetadataLocation);
  }

  @Test
  public void readFromViewWithNarrowedSchemaFailsUnderBinding() throws NoSuchTableException {
    insertRows(3);
    String viewName = viewName("narrowedSchemaView");
    createViewWithNarrowedSchema(viewName, "BINDING");

    assertThatThrownBy(() -> sql("SELECT * FROM %s", viewName))
        .isInstanceOf(AnalysisException.class)
        .hasMessageContaining("Cannot up cast id from \"DOUBLE\" to \"BIGINT\"");
  }

  @Test
  public void readFromViewWithNarrowedSchemaUnderCompensation() throws NoSuchTableException {
    insertRows(3);
    String viewName = viewName("compensatedSchemaView");
    createViewWithNarrowedSchema(viewName, "COMPENSATION");

    assertThat(spark.table(viewName).schema().fields()[0].dataType()).isEqualTo(DataTypes.LongType);
    assertThat(sql("SELECT * FROM %s ORDER BY id", viewName))
        .containsExactly(row(1L), row(2L), row(3L));
  }

  private void createViewWithNarrowedSchema(String viewName, String schemaMode) {
    String storedSchemaSQL = String.format("SELECT CAST(id AS bigint) AS id FROM %s", tableName);
    String viewSQL = String.format("SELECT CAST(id AS double) AS id FROM %s", tableName);

    viewCatalog()
        .buildView(TableIdentifier.of(NAMESPACE, viewName))
        .withQuery("spark", viewSQL)
        .withDefaultNamespace(NAMESPACE)
        .withDefaultCatalog(catalogName)
        .withSchema(schema(storedSchemaSQL))
        .withProperty(SparkView.VIEW_SCHEMA_MODE, schemaMode)
        .create();
  }

  private void insertRows(int numRows) throws NoSuchTableException {
    List<SimpleRecord> records = Lists.newArrayListWithCapacity(numRows);
    for (int i = 1; i <= numRows; i++) {
      records.add(new SimpleRecord(i, Integer.toString(i * 2)));
    }

    Dataset<Row> df = spark.createDataFrame(records, SimpleRecord.class);
    df.writeTo(tableName).append();
  }
}
