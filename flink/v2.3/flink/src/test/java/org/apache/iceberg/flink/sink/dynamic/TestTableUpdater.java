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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.file.Path;
import java.time.LocalDate;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Stream;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.iceberg.CachingCatalog;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SnapshotRef;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableOperations;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.SupportsNamespaces;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.NoSuchTableException;
import org.apache.iceberg.flink.sink.TestFlinkIcebergSinkBase;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.LocationProvider;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

public class TestTableUpdater extends TestFlinkIcebergSinkBase {

  private static final boolean CASE_SENSITIVE = true;
  private static final boolean CASE_INSENSITIVE = false;

  private static final boolean DROP_COLUMNS = true;
  private static final boolean PRESERVE_COLUMNS = false;

  static final Schema SCHEMA =
      new Schema(
          Types.NestedField.optional(1, "id", Types.IntegerType.get()),
          Types.NestedField.optional(2, "data", Types.StringType.get()));

  static final Schema SCHEMA2 =
      new Schema(
          Types.NestedField.optional(1, "id", Types.IntegerType.get()),
          Types.NestedField.optional(2, "data", Types.StringType.get()),
          Types.NestedField.optional(3, "extra", Types.StringType.get()));

  @Test
  void testTableCreation(@TempDir Path tempDir) {
    // Location for tables is not configurable for hadoop catalogs
    InMemoryCatalog catalog = new InMemoryCatalog();
    catalog.initialize("catalog", Map.of());
    catalog.createNamespace(Namespace.of("myNamespace"));
    TableIdentifier tableIdentifier = TableIdentifier.parse("myNamespace.myTable");
    TableMetadataCache cache =
        new TableMetadataCache(catalog, 10, Long.MAX_VALUE, 10, CASE_SENSITIVE, PRESERVE_COLUMNS);
    TableUpdater tableUpdater = new TableUpdater(cache, catalog, CASE_SENSITIVE, PRESERVE_COLUMNS);

    String locationOverride = tempDir.toString() + "/custom-path";
    Map<String, String> tableProperties = Map.of("key", "value");
    TableCreator tableCreator =
        (catalog1, identifier, schema, spec) ->
            catalog1.createTable(identifier, schema, spec, locationOverride, tableProperties);

    tableUpdater.update(
        tableIdentifier,
        SnapshotRef.MAIN_BRANCH,
        SCHEMA,
        PartitionSpec.unpartitioned(),
        tableCreator);
    assertThat(catalog.tableExists(tableIdentifier)).isTrue();
    assertThat(catalog.loadTable(tableIdentifier).properties().get("key")).isEqualTo("value");
    assertThat(catalog.loadTable(tableIdentifier).location()).isEqualTo(locationOverride);
    TableMetadataCache.ResolvedSchemaInfo cachedSchema = cache.schema(tableIdentifier, SCHEMA);
    assertThat(cachedSchema.resolvedTableSchema().sameSchema(SCHEMA)).isTrue();
  }

  @Test
  void testTableAlreadyExists() {
    Catalog catalog = CATALOG_EXTENSION.catalog();
    TableIdentifier tableIdentifier = TableIdentifier.parse("myTable");
    TableMetadataCache cache =
        new TableMetadataCache(catalog, 10, Long.MAX_VALUE, 10, CASE_SENSITIVE, PRESERVE_COLUMNS);
    TableUpdater tableUpdater = new TableUpdater(cache, catalog, CASE_SENSITIVE, PRESERVE_COLUMNS);

    // Make the table non-existent in cache
    cache.exists(tableIdentifier);
    // Create the table
    catalog.createTable(tableIdentifier, SCHEMA);
    // Make sure that the cache is invalidated and the table refreshed without an error
    Tuple2<TableMetadataCache.ResolvedSchemaInfo, PartitionSpec> result =
        tableUpdater.update(
            tableIdentifier,
            SnapshotRef.MAIN_BRANCH,
            SCHEMA,
            PartitionSpec.unpartitioned(),
            TableCreator.DEFAULT);
    assertThat(result.f0.resolvedTableSchema().sameSchema(SCHEMA)).isTrue();
    assertThat(result.f0.compareResult()).isEqualTo(CompareSchemasVisitor.Result.SAME);
    assertThat(result.f1).isEqualTo(PartitionSpec.unpartitioned());
  }

  @Test
  void testBranchConcurrentlyCreatedByAnotherWriter() {
    Catalog catalog = CATALOG_EXTENSION.catalog();
    TableIdentifier tableIdentifier = TableIdentifier.parse("myTable");
    catalog.createTable(tableIdentifier, SCHEMA);

    TableMetadataCache cache =
        new TableMetadataCache(catalog, 10, Long.MAX_VALUE, 10, CASE_SENSITIVE, PRESERVE_COLUMNS);
    TableUpdater tableUpdater = new TableUpdater(cache, catalog, CASE_SENSITIVE, PRESERVE_COLUMNS);

    // This writer's cache while the branch genuinely does not exist yet.
    assertThat(cache.branch(tableIdentifier, "myBranch")).isNull();

    // Simulate another writer subtask committing the branch
    catalog.loadTable(tableIdentifier).manageSnapshots().createBranch("myBranch").commit();

    // Must not throw: a branch concurrently created by another writer must be treated success
    tableUpdater.update(
        tableIdentifier, "myBranch", SCHEMA, PartitionSpec.unpartitioned(), TableCreator.DEFAULT);
    assertThat(cache.branch(tableIdentifier, "myBranch")).isNotNull();
  }

  @Test
  void testBranchCreationAndCaching() {
    Catalog catalog = CATALOG_EXTENSION.catalog();
    TableIdentifier tableIdentifier = TableIdentifier.parse("myTable");
    TableMetadataCache cache =
        new TableMetadataCache(catalog, 10, Long.MAX_VALUE, 10, CASE_SENSITIVE, PRESERVE_COLUMNS);
    TableUpdater tableUpdater = new TableUpdater(cache, catalog, CASE_SENSITIVE, PRESERVE_COLUMNS);

    catalog.createTable(tableIdentifier, SCHEMA);
    tableUpdater.update(
        tableIdentifier, "myBranch", SCHEMA, PartitionSpec.unpartitioned(), TableCreator.DEFAULT);
    TableMetadataCache.CacheItem cacheItem = cache.getInternalCache().get(tableIdentifier);
    assertThat(cacheItem).isNotNull();

    tableUpdater.update(
        tableIdentifier, "myBranch", SCHEMA, PartitionSpec.unpartitioned(), TableCreator.DEFAULT);
    assertThat(cache.getInternalCache()).contains(Map.entry(tableIdentifier, cacheItem));
  }

  @Test
  void testSpecCreation() {
    Catalog catalog = CATALOG_EXTENSION.catalog();
    TableIdentifier tableIdentifier = TableIdentifier.parse("myTable");
    TableMetadataCache cache =
        new TableMetadataCache(catalog, 10, Long.MAX_VALUE, 10, CASE_SENSITIVE, PRESERVE_COLUMNS);
    TableUpdater tableUpdater = new TableUpdater(cache, catalog, CASE_SENSITIVE, PRESERVE_COLUMNS);

    PartitionSpec spec = PartitionSpec.builderFor(SCHEMA).bucket("data", 10).build();
    tableUpdater.update(
        tableIdentifier, SnapshotRef.MAIN_BRANCH, SCHEMA, spec, TableCreator.DEFAULT);

    Table table = catalog.loadTable(tableIdentifier);
    assertThat(table).isNotNull();
    assertThat(table.spec()).isEqualTo(spec);
  }

  @Test
  void testInvalidateOldCacheEntryOnUpdate() {
    Catalog catalog = CATALOG_EXTENSION.catalog();
    TableIdentifier tableIdentifier = TableIdentifier.parse("default.myTable");
    catalog.createTable(tableIdentifier, SCHEMA);
    TableMetadataCache cache =
        new TableMetadataCache(catalog, 10, Long.MAX_VALUE, 10, CASE_SENSITIVE, PRESERVE_COLUMNS);
    cache.schema(tableIdentifier, SCHEMA);
    TableUpdater tableUpdater = new TableUpdater(cache, catalog, CASE_SENSITIVE, PRESERVE_COLUMNS);

    Schema updated =
        tableUpdater
            .update(
                tableIdentifier,
                SnapshotRef.MAIN_BRANCH,
                SCHEMA2,
                PartitionSpec.unpartitioned(),
                TableCreator.DEFAULT)
            .f0
            .resolvedTableSchema();
    assertThat(updated.sameSchema(SCHEMA2)).isTrue();
    assertThat(cache.schema(tableIdentifier, SCHEMA2).resolvedTableSchema().sameSchema(SCHEMA2))
        .isTrue();
  }

  @Test
  void testAddColumnWithDataConverterNarrowing() {
    Schema tableSchema =
        new Schema(
            Types.NestedField.optional(1, "id", Types.LongType.get()),
            Types.NestedField.optional(2, "data", Types.StringType.get()));
    Schema rowSchema =
        new Schema(
            Types.NestedField.optional(1, "id", Types.IntegerType.get()),
            Types.NestedField.optional(2, "data", Types.StringType.get()),
            Types.NestedField.optional(3, "extra", Types.StringType.get()));

    TableMetadataCache.ResolvedSchemaInfo result =
        updateWithAddedColumnAndConversion(tableSchema, rowSchema);

    RowData converted =
        (RowData)
            result
                .recordConverter()
                .convert(
                    GenericRowData.of(5, StringData.fromString("a"), StringData.fromString("x")));
    assertThat(converted.getLong(0)).isEqualTo(5L);
    assertThat(converted.getString(1)).hasToString("a");
    assertThat(converted.getString(2)).hasToString("x");
  }

  @Test
  void testAddColumnWithDateToTimestampConversion() {
    Schema tableSchema =
        new Schema(
            Types.NestedField.optional(1, "ts", Types.TimestampType.withoutZone()),
            Types.NestedField.optional(2, "data", Types.StringType.get()));
    Schema rowSchema =
        new Schema(
            Types.NestedField.optional(1, "ts", Types.DateType.get()),
            Types.NestedField.optional(2, "data", Types.StringType.get()),
            Types.NestedField.optional(3, "extra", Types.StringType.get()));

    TableMetadataCache.ResolvedSchemaInfo result =
        updateWithAddedColumnAndConversion(tableSchema, rowSchema);

    LocalDate date = LocalDate.of(2026, 6, 30);
    RowData converted =
        (RowData)
            result
                .recordConverter()
                .convert(
                    GenericRowData.of(
                        (int) date.toEpochDay(),
                        StringData.fromString("a"),
                        StringData.fromString("x")));
    assertThat(converted.getTimestamp(0, 6).toLocalDateTime()).isEqualTo(date.atStartOfDay());
    assertThat(converted.getString(1)).hasToString("a");
    assertThat(converted.getString(2)).hasToString("x");
  }

  private TableMetadataCache.ResolvedSchemaInfo updateWithAddedColumnAndConversion(
      Schema tableSchema, Schema rowSchema) {
    Catalog catalog = CATALOG_EXTENSION.catalog();
    TableIdentifier tableIdentifier = TableIdentifier.parse("default.myTable");
    catalog.createTable(tableIdentifier, tableSchema);

    TableMetadataCache cache =
        new TableMetadataCache(catalog, 10, Long.MAX_VALUE, 10, CASE_SENSITIVE, PRESERVE_COLUMNS);
    TableUpdater tableUpdater = new TableUpdater(cache, catalog, CASE_SENSITIVE, PRESERVE_COLUMNS);

    TableMetadataCache.ResolvedSchemaInfo result =
        tableUpdater.update(
                tableIdentifier,
                SnapshotRef.MAIN_BRANCH,
                rowSchema,
                PartitionSpec.unpartitioned(),
                TableCreator.DEFAULT)
            .f0;

    Schema evolved = catalog.loadTable(tableIdentifier).schema();
    Types.NestedField convertedColumn = tableSchema.columns().get(0);
    assertThat(evolved.findField(convertedColumn.name()).type()).isEqualTo(convertedColumn.type());
    assertThat(evolved.findField("extra")).isNotNull();
    assertThat(result.compareResult())
        .isEqualTo(CompareSchemasVisitor.Result.DATA_CONVERSION_NEEDED);
    return result;
  }

  @Test
  void testLastResultInvalidation() {
    Catalog catalog = CATALOG_EXTENSION.catalog();
    TableIdentifier tableIdentifier = TableIdentifier.parse("default.myTable");
    catalog.createTable(tableIdentifier, SCHEMA);
    TableMetadataCache cache =
        new TableMetadataCache(catalog, 10, Long.MAX_VALUE, 10, CASE_SENSITIVE, PRESERVE_COLUMNS);
    TableUpdater tableUpdater = new TableUpdater(cache, catalog, CASE_SENSITIVE, PRESERVE_COLUMNS);

    // Initialize cache
    tableUpdater.update(
        tableIdentifier,
        SnapshotRef.MAIN_BRANCH,
        SCHEMA,
        PartitionSpec.unpartitioned(),
        TableCreator.DEFAULT);

    // Update table behind the scenes
    catalog.dropTable(tableIdentifier);
    catalog.createTable(tableIdentifier, SCHEMA2);

    // Cache still stores the old information
    assertThat(cache.schema(tableIdentifier, SCHEMA2).compareResult())
        .isEqualTo(CompareSchemasVisitor.Result.SCHEMA_UPDATE_NEEDED);

    assertThat(
            tableUpdater
                .update(
                    tableIdentifier,
                    SnapshotRef.MAIN_BRANCH,
                    SCHEMA2,
                    PartitionSpec.unpartitioned(),
                    TableCreator.DEFAULT)
                .f0
                .compareResult())
        .isEqualTo(CompareSchemasVisitor.Result.SAME);

    // Last result cache should be cleared
    assertThat(cache.getInternalCache().get(tableIdentifier).inputSchemas())
        .doesNotContainKey(SCHEMA2);
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void testCaseSensitivity(boolean caseSensitive) {
    Catalog catalog = CATALOG_EXTENSION.catalog();
    TableIdentifier tableIdentifier = TableIdentifier.parse("myTable");
    TableMetadataCache cache =
        new TableMetadataCache(catalog, 10, Long.MAX_VALUE, 10, caseSensitive, DROP_COLUMNS);

    TableUpdater tableUpdater = new TableUpdater(cache, catalog, caseSensitive, DROP_COLUMNS);

    Schema schema =
        new Schema(
            Types.NestedField.optional(1, "id", Types.IntegerType.get()),
            Types.NestedField.optional(2, "data", Types.StringType.get()),
            Types.NestedField.optional(3, "extra", Types.StringType.get()));

    catalog.createTable(tableIdentifier, schema);

    Schema schemaWithUpperCase =
        new Schema(
            Types.NestedField.optional(1, "Id", Types.IntegerType.get()),
            Types.NestedField.optional(2, "Data", Types.StringType.get()),
            Types.NestedField.optional(3, "Extra", Types.StringType.get()));

    Tuple2<TableMetadataCache.ResolvedSchemaInfo, PartitionSpec> result =
        tableUpdater.update(
            tableIdentifier,
            SnapshotRef.MAIN_BRANCH,
            schemaWithUpperCase,
            PartitionSpec.unpartitioned(),
            TableCreator.DEFAULT);

    assertThat(result.f0.compareResult()).isEqualTo(CompareSchemasVisitor.Result.SAME);

    Schema tableSchema = catalog.loadTable(tableIdentifier).schema();
    if (caseSensitive) {
      assertThat(tableSchema.columns()).hasSize(3);
      assertThat(tableSchema.findField("Id")).isNotNull();
      assertThat(tableSchema.findField("Data")).isNotNull();
      assertThat(tableSchema.findField("Extra")).isNotNull();
    } else {
      assertThat(tableSchema.sameSchema(schema)).isTrue();
    }
  }

  @Test
  void testDropUnusedColumns() {
    Catalog catalog = CATALOG_EXTENSION.catalog();
    TableIdentifier tableIdentifier = TableIdentifier.parse("myTable");
    TableMetadataCache cache =
        new TableMetadataCache(catalog, 10, Long.MAX_VALUE, 10, CASE_SENSITIVE, DROP_COLUMNS);

    TableUpdater tableUpdater = new TableUpdater(cache, catalog, CASE_SENSITIVE, DROP_COLUMNS);

    catalog.createTable(tableIdentifier, SCHEMA2);

    Tuple2<TableMetadataCache.ResolvedSchemaInfo, PartitionSpec> result =
        tableUpdater.update(
            tableIdentifier,
            SnapshotRef.MAIN_BRANCH,
            SCHEMA,
            PartitionSpec.unpartitioned(),
            TableCreator.DEFAULT);

    assertThat(result.f0.compareResult()).isEqualTo(CompareSchemasVisitor.Result.SAME);
    Schema tableSchema = catalog.loadTable(tableIdentifier).schema();
    assertThat(tableSchema.columns()).hasSize(2);
    assertThat(tableSchema.findField("id")).isNotNull();
    assertThat(tableSchema.findField("data")).isNotNull();
    assertThat(tableSchema.findField("extra")).isNull();
  }

  @Test
  void testNamespaceAndTableCreation() {
    Catalog catalog = CATALOG_EXTENSION.catalog();
    SupportsNamespaces namespaceCatalog = (SupportsNamespaces) catalog;
    TableIdentifier tableIdentifier = TableIdentifier.of("new_namespace", "myTable");
    TableMetadataCache cache =
        new TableMetadataCache(catalog, 10, Long.MAX_VALUE, 10, CASE_SENSITIVE, PRESERVE_COLUMNS);
    TableUpdater tableUpdater = new TableUpdater(cache, catalog, CASE_SENSITIVE, PRESERVE_COLUMNS);

    assertThat(namespaceCatalog.namespaceExists(Namespace.of("new_namespace"))).isFalse();
    assertThat(catalog.tableExists(tableIdentifier)).isFalse();

    Tuple2<TableMetadataCache.ResolvedSchemaInfo, PartitionSpec> result =
        tableUpdater.update(
            tableIdentifier,
            SnapshotRef.MAIN_BRANCH,
            SCHEMA,
            PartitionSpec.unpartitioned(),
            TableCreator.DEFAULT);

    assertThat(namespaceCatalog.namespaceExists(Namespace.of("new_namespace"))).isTrue();

    assertThat(catalog.tableExists(tableIdentifier)).isTrue();
    assertThat(result.f0.resolvedTableSchema().sameSchema(SCHEMA)).isTrue();
    assertThat(result.f0.compareResult()).isEqualTo(CompareSchemasVisitor.Result.SAME);
  }

  @Test
  void testTableCreationWithExistingNamespace() {
    Catalog catalog = CATALOG_EXTENSION.catalog();
    SupportsNamespaces namespaceCatalog = (SupportsNamespaces) catalog;
    Namespace namespace = Namespace.of("existing_namespace");
    namespaceCatalog.createNamespace(namespace);

    TableIdentifier tableIdentifier = TableIdentifier.of("existing_namespace", "myTable");
    TableMetadataCache cache =
        new TableMetadataCache(catalog, 10, Long.MAX_VALUE, 10, CASE_SENSITIVE, PRESERVE_COLUMNS);
    TableUpdater tableUpdater = new TableUpdater(cache, catalog, CASE_SENSITIVE, PRESERVE_COLUMNS);

    assertThat(namespaceCatalog.namespaceExists(namespace)).isTrue();
    assertThat(catalog.tableExists(tableIdentifier)).isFalse();

    Tuple2<TableMetadataCache.ResolvedSchemaInfo, PartitionSpec> result =
        tableUpdater.update(
            tableIdentifier,
            SnapshotRef.MAIN_BRANCH,
            SCHEMA,
            PartitionSpec.unpartitioned(),
            TableCreator.DEFAULT);

    assertThat(namespaceCatalog.namespaceExists(namespace)).isTrue();
    assertThat(catalog.tableExists(tableIdentifier)).isTrue();
    assertThat(result.f0.resolvedTableSchema().sameSchema(SCHEMA)).isTrue();
    assertThat(result.f0.compareResult()).isEqualTo(CompareSchemasVisitor.Result.SAME);
  }

  @Test
  void testNamespaceCreatedWhenCatalogReportsMissingNamespaceAsMissingTable() {
    // Like the Glue catalog, which throws NoSuchTableException for a table in a missing namespace
    InMemoryCatalog catalog =
        new InMemoryCatalog() {
          @Override
          public Table loadTable(TableIdentifier identifier) {
            if (!namespaceExists(identifier.namespace())) {
              throw new NoSuchTableException("Table does not exist: %s", identifier);
            }

            return super.loadTable(identifier);
          }
        };
    catalog.initialize("catalog", Map.of());
    Namespace namespace = Namespace.of("glue_like_namespace");
    TableIdentifier tableIdentifier = TableIdentifier.of(namespace, "myTable");
    TableMetadataCache cache =
        new TableMetadataCache(catalog, 10, Long.MAX_VALUE, 10, CASE_SENSITIVE, PRESERVE_COLUMNS);
    TableUpdater tableUpdater = new TableUpdater(cache, catalog, CASE_SENSITIVE, PRESERVE_COLUMNS);

    // The record processor looks the table up before calling the updater, so the updater only
    // sees the cached answer, which carries no exception
    cache.exists(tableIdentifier);

    tableUpdater.update(
        tableIdentifier,
        SnapshotRef.MAIN_BRANCH,
        SCHEMA,
        PartitionSpec.unpartitioned(),
        TableCreator.DEFAULT);

    assertThat(catalog.namespaceExists(namespace)).isTrue();
    assertThat(catalog.tableExists(tableIdentifier)).isTrue();
  }

  @Test
  void testTableCreatedForCatalogWithoutNamespaceSupport() {
    InMemoryCatalog inMemoryCatalog = new InMemoryCatalog();
    inMemoryCatalog.initialize("catalog", Map.of());
    Namespace namespace = Namespace.of("some_namespace");
    inMemoryCatalog.createNamespace(namespace);
    Catalog catalog = CachingCatalog.wrap(inMemoryCatalog);
    assertThat(catalog).isNotInstanceOf(SupportsNamespaces.class);
    TableIdentifier tableIdentifier = TableIdentifier.of(namespace, "myTable");
    TableMetadataCache cache =
        new TableMetadataCache(catalog, 10, Long.MAX_VALUE, 10, CASE_SENSITIVE, PRESERVE_COLUMNS);
    TableUpdater tableUpdater = new TableUpdater(cache, catalog, CASE_SENSITIVE, PRESERVE_COLUMNS);

    tableUpdater.update(
        tableIdentifier,
        SnapshotRef.MAIN_BRANCH,
        SCHEMA,
        PartitionSpec.unpartitioned(),
        TableCreator.DEFAULT);

    assertThat(catalog.tableExists(tableIdentifier)).isTrue();
  }

  @ParameterizedTest
  @ValueSource(booleans = {DROP_COLUMNS, PRESERVE_COLUMNS})
  void omittingIdentifierColumnIsRecordException(boolean dropUnusedColumns) {
    Catalog catalog = CATALOG_EXTENSION.catalog();
    TableIdentifier tableIdentifier = TableIdentifier.parse("myTable");
    catalog.createTable(
        tableIdentifier,
        new Schema(
            List.of(
                Types.NestedField.required(1, "id", Types.IntegerType.get()),
                Types.NestedField.required(2, "data", Types.StringType.get())),
            Set.of(2)));
    TableUpdater tableUpdater = tableUpdater(catalog, dropUnusedColumns);

    assertThatThrownBy(
            () ->
                tableUpdater.update(
                    tableIdentifier,
                    SnapshotRef.MAIN_BRANCH,
                    new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get())),
                    PartitionSpec.unpartitioned(),
                    TableCreator.DEFAULT))
        .isInstanceOf(DynamicRecordException.class)
        .hasMessageContaining("identifier field");
  }

  @Test
  void makingIdentifierColumnOptionalIsRecordException() {
    Catalog catalog = CATALOG_EXTENSION.catalog();
    TableIdentifier tableIdentifier = TableIdentifier.parse("myTable");
    catalog.createTable(
        tableIdentifier,
        new Schema(
            List.of(
                Types.NestedField.required(1, "id", Types.IntegerType.get()),
                Types.NestedField.optional(2, "data", Types.StringType.get())),
            Set.of(1)));
    TableUpdater tableUpdater = tableUpdater(catalog, PRESERVE_COLUMNS);

    assertThatThrownBy(
            () ->
                tableUpdater.update(
                    tableIdentifier,
                    SnapshotRef.MAIN_BRANCH,
                    SCHEMA,
                    PartitionSpec.unpartitioned(),
                    TableCreator.DEFAULT))
        .isInstanceOf(DynamicRecordException.class)
        .hasMessageContaining("not a required field");
  }

  @Test
  void changingMapKeyTypeIsRecordException() {
    Catalog catalog = CATALOG_EXTENSION.catalog();
    TableIdentifier tableIdentifier = TableIdentifier.parse("myTable");
    catalog.createTable(
        tableIdentifier,
        new Schema(
            Types.NestedField.optional(
                1,
                "a",
                Types.MapType.ofOptional(2, 3, Types.IntegerType.get(), Types.IntegerType.get()))));
    TableUpdater tableUpdater = tableUpdater(catalog, PRESERVE_COLUMNS);

    assertThatThrownBy(
            () ->
                tableUpdater.update(
                    tableIdentifier,
                    SnapshotRef.MAIN_BRANCH,
                    new Schema(
                        Types.NestedField.optional(
                            1,
                            "a",
                            Types.MapType.ofOptional(
                                2, 3, Types.LongType.get(), Types.IntegerType.get()))),
                    PartitionSpec.unpartitioned(),
                    TableCreator.DEFAULT))
        .isInstanceOf(DynamicRecordException.class)
        .hasMessageContaining("Cannot update map keys");
  }

  @Test
  void addingColumnOfTypeNotSupportedByFormatVersionIsRecordException() {
    Catalog catalog = CATALOG_EXTENSION.catalog();
    TableIdentifier tableIdentifier = TableIdentifier.parse("myTable");
    catalog.createTable(
        tableIdentifier,
        new Schema(Types.NestedField.optional(1, "id", Types.IntegerType.get())),
        PartitionSpec.unpartitioned(),
        Map.of(TableProperties.FORMAT_VERSION, "2"));
    TableUpdater tableUpdater = tableUpdater(catalog, PRESERVE_COLUMNS);

    assertThatThrownBy(
            () ->
                tableUpdater.update(
                    tableIdentifier,
                    SnapshotRef.MAIN_BRANCH,
                    new Schema(
                        Types.NestedField.optional(1, "id", Types.IntegerType.get()),
                        Types.NestedField.optional(2, "payload", Types.VariantType.get())),
                    PartitionSpec.unpartitioned(),
                    TableCreator.DEFAULT))
        .isInstanceOf(DynamicRecordException.class)
        .hasMessageContaining("Invalid schema for v2");
  }

  @Test
  void specOnColumnMissingFromTableIsRecordException() {
    Catalog catalog = CATALOG_EXTENSION.catalog();
    TableIdentifier tableIdentifier = TableIdentifier.parse("myTable");
    catalog.createTable(tableIdentifier, SCHEMA);
    Schema schemaWithExtra =
        new Schema(
            Types.NestedField.optional(1, "id", Types.IntegerType.get()),
            Types.NestedField.optional(2, "data", Types.StringType.get()),
            Types.NestedField.optional(3, "extra", Types.StringType.get()));
    TableUpdater tableUpdater = tableUpdater(catalog, PRESERVE_COLUMNS);

    assertThatThrownBy(
            () ->
                tableUpdater.update(
                    tableIdentifier,
                    SnapshotRef.MAIN_BRANCH,
                    SCHEMA,
                    PartitionSpec.builderFor(schemaWithExtra).identity("extra").build(),
                    TableCreator.DEFAULT))
        .isInstanceOf(DynamicRecordException.class)
        .hasMessageContaining("Cannot find field 'extra'");
  }

  @Test
  void droppingPartitionSourceColumnIsRecordException() {
    Catalog catalog = CATALOG_EXTENSION.catalog();
    TableIdentifier tableIdentifier = TableIdentifier.parse("myTable");
    catalog.createTable(
        tableIdentifier, SCHEMA, PartitionSpec.builderFor(SCHEMA).identity("data").build());
    TableUpdater tableUpdater = tableUpdater(catalog, DROP_COLUMNS);

    assertThatThrownBy(
            () ->
                tableUpdater.update(
                    tableIdentifier,
                    SnapshotRef.MAIN_BRANCH,
                    new Schema(Types.NestedField.optional(1, "id", Types.IntegerType.get())),
                    PartitionSpec.unpartitioned(),
                    TableCreator.DEFAULT))
        .isInstanceOf(DynamicRecordException.class)
        .hasMessageContaining("Cannot find source column for partition field");
  }

  @Test
  void droppingSortSourceColumnIsRecordException() {
    Catalog catalog = CATALOG_EXTENSION.catalog();
    TableIdentifier tableIdentifier = TableIdentifier.parse("myTable");
    catalog.createTable(tableIdentifier, SCHEMA).replaceSortOrder().asc("data").commit();
    TableUpdater tableUpdater = tableUpdater(catalog, DROP_COLUMNS);

    assertThatThrownBy(
            () ->
                tableUpdater.update(
                    tableIdentifier,
                    SnapshotRef.MAIN_BRANCH,
                    new Schema(Types.NestedField.optional(1, "id", Types.IntegerType.get())),
                    PartitionSpec.unpartitioned(),
                    TableCreator.DEFAULT))
        .isInstanceOf(DynamicRecordException.class)
        .hasMessageContaining("Cannot find source column for sort field");
  }

  @ParameterizedTest
  @MethodSource("commitFailures")
  void commitFailureIsNotRecordException(RuntimeException commitFailure) {
    CommitFailingCatalog catalog = new CommitFailingCatalog();
    catalog.initialize("catalog", Map.of());
    TableIdentifier tableIdentifier = TableIdentifier.of(Namespace.of("db"), "myTable");
    catalog.createNamespace(tableIdentifier.namespace());
    catalog.createTable(tableIdentifier, SCHEMA);
    catalog.commitFailure = commitFailure;
    TableUpdater tableUpdater = tableUpdater(catalog, PRESERVE_COLUMNS);

    assertThatThrownBy(
            () ->
                tableUpdater.update(
                    tableIdentifier,
                    SnapshotRef.MAIN_BRANCH,
                    SCHEMA2,
                    PartitionSpec.unpartitioned(),
                    TableCreator.DEFAULT))
        .isSameAs(catalog.commitFailure);
  }

  // an HTTP 400 of the REST client and a closed client pool of the Glue catalog
  private static Stream<RuntimeException> commitFailures() {
    return Stream.of(
        new IllegalArgumentException("Malformed request"),
        new IllegalStateException("Connection pool shut down"));
  }

  private static TableUpdater tableUpdater(Catalog catalog, boolean dropUnusedColumns) {
    TableMetadataCache cache =
        new TableMetadataCache(catalog, 10, Long.MAX_VALUE, 10, CASE_SENSITIVE, dropUnusedColumns);
    return new TableUpdater(cache, catalog, CASE_SENSITIVE, dropUnusedColumns);
  }

  private static class CommitFailingCatalog extends InMemoryCatalog {
    private RuntimeException commitFailure;

    @Override
    protected TableOperations newTableOps(TableIdentifier tableIdentifier) {
      TableOperations delegate = super.newTableOps(tableIdentifier);
      return new TableOperations() {
        @Override
        public TableMetadata current() {
          return delegate.current();
        }

        @Override
        public TableMetadata refresh() {
          return delegate.refresh();
        }

        @Override
        public void commit(TableMetadata base, TableMetadata metadata) {
          if (commitFailure != null && metadata.schemas().size() > base.schemas().size()) {
            throw commitFailure;
          }

          delegate.commit(base, metadata);
        }

        @Override
        public FileIO io() {
          return delegate.io();
        }

        @Override
        public String metadataFileLocation(String fileName) {
          return delegate.metadataFileLocation(fileName);
        }

        @Override
        public LocationProvider locationProvider() {
          return delegate.locationProvider();
        }
      };
    }
  }
}
