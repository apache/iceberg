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

import static org.apache.iceberg.TableProperties.GC_ENABLED;
import static org.apache.iceberg.TableProperties.GC_ENABLED_DEFAULT;

import java.io.UncheckedIOException;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.CachingCatalog;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.EnvironmentContext;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.MetadataTableType;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SortField;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.TableUtil;
import org.apache.iceberg.Transaction;
import org.apache.iceberg.UnboundPartitionSpec;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.LoadContext;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.SupportsNamespaces;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.catalog.ViewCatalog;
import org.apache.iceberg.exceptions.AlreadyExistsException;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.apache.iceberg.hadoop.HadoopTables;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.relocated.com.google.common.base.Splitter;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableList;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableSet;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.relocated.com.google.common.collect.Sets;
import org.apache.iceberg.rest.RESTCatalog;
import org.apache.iceberg.spark.actions.SparkActions;
import org.apache.iceberg.spark.source.HasIcebergCatalog;
import org.apache.iceberg.spark.source.SparkChangelogTable;
import org.apache.iceberg.spark.source.SparkMaterializedView;
import org.apache.iceberg.spark.source.SparkTable;
import org.apache.iceberg.spark.source.SparkView;
import org.apache.iceberg.spark.source.StagedSparkTable;
import org.apache.iceberg.util.Pair;
import org.apache.iceberg.util.PropertyUtil;
import org.apache.iceberg.view.RefreshState;
import org.apache.iceberg.view.RefreshStateParser;
import org.apache.iceberg.view.SourceState;
import org.apache.iceberg.view.SourceTableState;
import org.apache.iceberg.view.SourceViewState;
import org.apache.iceberg.view.UpdateViewProperties;
import org.apache.iceberg.view.ViewBuilder;
import org.apache.iceberg.view.ViewProperties;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.catalyst.analysis.NamespaceAlreadyExistsException;
import org.apache.spark.sql.catalyst.analysis.NoSuchNamespaceException;
import org.apache.spark.sql.catalyst.analysis.NoSuchTableException;
import org.apache.spark.sql.catalyst.analysis.NoSuchViewException;
import org.apache.spark.sql.catalyst.analysis.TableAlreadyExistsException;
import org.apache.spark.sql.catalyst.analysis.ViewAlreadyExistsException;
import org.apache.spark.sql.catalyst.analysis.ViewUtil;
import org.apache.spark.sql.connector.catalog.CatalogPlugin;
import org.apache.spark.sql.connector.catalog.Identifier;
import org.apache.spark.sql.connector.catalog.NamespaceChange;
import org.apache.spark.sql.connector.catalog.StagedTable;
import org.apache.spark.sql.connector.catalog.Table;
import org.apache.spark.sql.connector.catalog.TableCatalog;
import org.apache.spark.sql.connector.catalog.TableChange;
import org.apache.spark.sql.connector.catalog.TableChange.ColumnChange;
import org.apache.spark.sql.connector.catalog.TableChange.RemoveProperty;
import org.apache.spark.sql.connector.catalog.TableChange.SetProperty;
import org.apache.spark.sql.connector.catalog.TableInfo;
import org.apache.spark.sql.connector.catalog.TableSummary;
import org.apache.spark.sql.connector.catalog.View;
import org.apache.spark.sql.util.CaseInsensitiveStringMap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * A Spark TableCatalog implementation that wraps an Iceberg {@link Catalog}.
 *
 * <p>This supports the following catalog configuration options:
 *
 * <ul>
 *   <li><code>type</code> - catalog type, "hive" or "hadoop" or "rest". To specify a non-hive or
 *       hadoop catalog, use the <code>catalog-impl</code> option.
 *   <li><code>uri</code> - the Hive Metastore URI for Hive catalog or REST URI for REST catalog
 *   <li><code>warehouse</code> - the warehouse path (Hadoop catalog only)
 *   <li><code>catalog-impl</code> - a custom {@link Catalog} implementation to use
 *   <li><code>io-impl</code> - a custom {@link org.apache.iceberg.io.FileIO} implementation to use
 *   <li><code>metrics-reporter-impl</code> - a custom {@link
 *       org.apache.iceberg.metrics.MetricsReporter} implementation to use
 *   <li><code>default-namespace</code> - a namespace to use as the default
 *   <li><code>cache-enabled</code> - whether to enable catalog cache
 *   <li><code>cache.case-sensitive</code> - whether the catalog cache should compare table
 *       identifiers in a case sensitive way
 *   <li><code>cache.expiration-interval-ms</code> - interval in millis before expiring tables from
 *       catalog cache. Refer to {@link CatalogProperties#CACHE_EXPIRATION_INTERVAL_MS} for further
 *       details and significant values.
 *   <li><code>table-default.$tablePropertyKey</code> - table property $tablePropertyKey default at
 *       catalog level
 *   <li><code>table-override.$tablePropertyKey</code> - table property $tablePropertyKey enforced
 *       at catalog level
 * </ul>
 *
 * <p>
 */
public class SparkCatalog extends BaseCatalog implements SparkSupportsLoadContext {

  private static final Logger LOG = LoggerFactory.getLogger(SparkCatalog.class);
  private static final Set<String> DEFAULT_NS_KEYS = ImmutableSet.of(TableCatalog.PROP_OWNER);
  private static final Splitter COMMA = Splitter.on(",");
  private static final Pattern AT_TIMESTAMP = Pattern.compile("at_timestamp_(\\d+)");
  private static final Pattern SNAPSHOT_ID = Pattern.compile("snapshot_id_(\\d+)");
  private static final Pattern BRANCH = Pattern.compile("branch_(.*)");
  private static final Pattern TAG = Pattern.compile("tag_(.*)");
  private static final Set<String> ICEBERG_MANAGED_VIEW_PROPERTIES =
      ImmutableSet.of(
          ViewProperties.VERSION_HISTORY_SIZE,
          ViewProperties.METADATA_COMPRESSION,
          ViewProperties.WRITE_METADATA_LOCATION,
          ViewProperties.REPLACE_DROP_DIALECT_ALLOWED);

  private enum ViewCommit {
    CREATE,
    REPLACE,
    CREATE_OR_REPLACE
  }

  private String catalogName = null;
  private Catalog icebergCatalog = null;
  private SupportsNamespaces asNamespaceCatalog = null;
  private ViewCatalog asViewCatalog = null;
  private String[] defaultNamespace = null;
  private HadoopTables tables;
  private boolean restCatalogPurge;
  private boolean isRestCatalog;
  private Set<String> catalogManagedViewProperties = ImmutableSet.of();

  /**
   * Build an Iceberg {@link Catalog} to be used by this Spark catalog adapter.
   *
   * @param name Spark's catalog name
   * @param options Spark's catalog options
   * @return an Iceberg catalog
   */
  protected Catalog buildIcebergCatalog(String name, CaseInsensitiveStringMap options) {
    Configuration conf = SparkUtil.hadoopConfCatalogOverrides(SparkSession.active(), name);
    Map<String, String> optionsMap = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
    optionsMap.putAll(options.asCaseSensitiveMap());
    optionsMap.put(CatalogProperties.APP_ID, SparkSession.active().sparkContext().applicationId());
    optionsMap.put(CatalogProperties.USER, SparkSession.active().sparkContext().sparkUser());
    return CatalogUtil.buildIcebergCatalog(name, optionsMap, conf);
  }

  /**
   * Build an Iceberg {@link TableIdentifier} for the given Spark identifier.
   *
   * @param identifier Spark's identifier
   * @return an Iceberg identifier
   */
  protected TableIdentifier buildIdentifier(Identifier identifier) {
    return Spark3Util.identifierToTableIdentifier(identifier);
  }

  @Override
  public Table loadTable(Identifier ident) throws NoSuchTableException {
    return loadTable(ident, LoadContext.empty());
  }

  @Override
  public Table loadTable(Identifier ident, LoadContext context) throws NoSuchTableException {
    return load(ident, null /* no time travel */, context);
  }

  @Override
  public Table loadTable(Identifier ident, String version) throws NoSuchTableException {
    return loadTable(ident, version, LoadContext.empty());
  }

  @Override
  public Table loadTable(Identifier ident, String version, LoadContext context)
      throws NoSuchTableException {
    return load(ident, TimeTravel.version(version), context);
  }

  @Override
  public Table loadTable(Identifier ident, long timestampMicros) throws NoSuchTableException {
    return loadTable(ident, timestampMicros, LoadContext.empty());
  }

  @Override
  public Table loadTable(Identifier ident, long timestampMicros, LoadContext context)
      throws NoSuchTableException {
    return load(ident, TimeTravel.timestampMicros(timestampMicros), context);
  }

  @Override
  public boolean tableExists(Identifier ident) {
    if (isPathIdentifier(ident)) {
      return tables.exists(((PathIdentifier) ident).location());
    } else {
      return icebergCatalog.tableExists(buildIdentifier(ident));
    }
  }

  @Override
  public Table createTable(Identifier ident, TableInfo tableInfo)
      throws TableAlreadyExistsException, NoSuchNamespaceException {
    Schema icebergSchema = SparkSchemaUtil.convertWithDefaults(tableInfo);
    return createTable(
        ident,
        icebergSchema,
        Spark3Util.toPartitionSpec(icebergSchema, tableInfo.partitions()),
        tableInfo.properties(),
        SortOrder.unsorted());
  }

  @Override
  public Table createTableLike(Identifier ident, TableInfo tableInfo, Table sourceTable)
      throws TableAlreadyExistsException, NoSuchNamespaceException {
    // Spark intentionally excludes the source table's properties from tableInfo and leaves it to
    // the connector to decide which to clone via sourceTable. Clone the source Iceberg table's
    // schema, partition spec, properties and sort order, then let user-specified LIKE options (in
    // tableInfo) take precedence.
    Schema icebergSchema;
    PartitionSpec spec;
    Map<String, String> properties = Maps.newHashMap();
    SortOrder sortOrder = SortOrder.unsorted();

    if (sourceTable instanceof SparkTable sparkTable) {
      org.apache.iceberg.Table sourceIcebergTable = sparkTable.table();
      icebergSchema = sparkTable.icebergSchema();
      spec = copyPartitionSpec(icebergSchema, sourceIcebergTable.spec());
      // column properties name columns of the current schema, which can differ from the schema of
      // a pinned snapshot
      properties.putAll(
          PropertyUtil.applySchemaChanges(
              sourceIcebergTable.properties(), sourceIcebergTable.schema(), icebergSchema));
      properties.remove(TableProperties.WRITE_METADATA_LOCATION);
      properties.remove(TableProperties.WRITE_DATA_LOCATION);
      properties.remove(TableProperties.OBJECT_STORE_PATH);
      properties.remove(TableProperties.WRITE_FOLDER_STORAGE_LOCATION);
      properties.remove(TableProperties.DEFAULT_NAME_MAPPING);
      properties.put(
          TableProperties.FORMAT_VERSION,
          String.valueOf(TableUtil.formatVersion(sourceIcebergTable)));
      sortOrder = copySortOrder(icebergSchema, sourceIcebergTable.sortOrder());
    } else {
      // Spark passes the column defaults of a non-Iceberg source as SQL text only, which
      // convertWithDefaults rejects, so cloning a source column with a default fails for now
      icebergSchema = SparkSchemaUtil.convertWithDefaults(tableInfo);
      spec = Spark3Util.toPartitionSpec(icebergSchema, tableInfo.partitions());
    }

    String provider = tableInfo.properties().get(TableCatalog.PROP_PROVIDER);
    if (provider != null && !"iceberg".equalsIgnoreCase(provider)) {
      properties.remove(TableProperties.DEFAULT_FILE_FORMAT);
    }

    properties.putAll(tableInfo.properties());

    return createTable(ident, icebergSchema, spec, properties, sortOrder);
  }

  private Table createTable(
      Identifier ident,
      Schema icebergSchema,
      PartitionSpec spec,
      Map<String, String> properties,
      SortOrder sortOrder)
      throws TableAlreadyExistsException {
    try {
      Catalog.TableBuilder builder = newBuilder(ident, icebergSchema);
      org.apache.iceberg.Table icebergTable =
          builder
              .withPartitionSpec(spec)
              .withSortOrder(sortOrder)
              .withLocation(properties.get("location"))
              .withProperties(Spark3Util.rebuildCreateProperties(properties))
              .create();
      return new SparkTable(icebergTable);
    } catch (AlreadyExistsException e) {
      throw new TableAlreadyExistsException(ident);
    }
  }

  private static PartitionSpec copyPartitionSpec(Schema schema, PartitionSpec sourceSpec) {
    UnboundPartitionSpec spec = sourceSpec.toUnbound();
    for (int index = sourceSpec.fields().size() - 1; index >= 0; index -= 1) {
      if (schema.findField(sourceSpec.fields().get(index).sourceId()) == null) {
        spec.fields().remove(index);
      }
    }

    return spec.bind(schema);
  }

  private static SortOrder copySortOrder(Schema schema, SortOrder sourceSortOrder) {
    if (sourceSortOrder.isUnsorted()) {
      return SortOrder.unsorted();
    }

    SortOrder.Builder builder = SortOrder.builderFor(schema);
    for (SortField field : sourceSortOrder.fields()) {
      String sourceName = schema.findColumnName(field.sourceId());
      if (sourceName == null) {
        continue;
      }

      builder.sortBy(
          Expressions.transform(sourceName, field.transform()),
          field.direction(),
          field.nullOrder());
    }

    return builder.build();
  }

  @Override
  public StagedTable stageCreate(Identifier ident, TableInfo tableInfo)
      throws TableAlreadyExistsException {
    Schema icebergSchema = SparkSchemaUtil.convert(tableInfo);
    try {
      Catalog.TableBuilder builder = newBuilder(ident, icebergSchema);
      Transaction transaction =
          builder
              .withPartitionSpec(Spark3Util.toPartitionSpec(icebergSchema, tableInfo.partitions()))
              .withLocation(tableInfo.properties().get("location"))
              .withProperties(Spark3Util.rebuildCreateProperties(tableInfo.properties()))
              .createTransaction();
      return new StagedSparkTable(transaction);
    } catch (AlreadyExistsException e) {
      throw new TableAlreadyExistsException(ident);
    }
  }

  @Override
  public StagedTable stageReplace(Identifier ident, TableInfo tableInfo)
      throws NoSuchTableException {
    Schema icebergSchema = SparkSchemaUtil.convert(tableInfo);
    try {
      Catalog.TableBuilder builder = newBuilder(ident, icebergSchema);
      Transaction transaction =
          builder
              .withPartitionSpec(Spark3Util.toPartitionSpec(icebergSchema, tableInfo.partitions()))
              .withLocation(tableInfo.properties().get("location"))
              .withProperties(Spark3Util.rebuildCreateProperties(tableInfo.properties()))
              .replaceTransaction();
      return new StagedSparkTable(transaction);
    } catch (org.apache.iceberg.exceptions.NoSuchTableException e) {
      throw new NoSuchTableException(ident);
    }
  }

  @Override
  public StagedTable stageCreateOrReplace(Identifier ident, TableInfo tableInfo) {
    Schema icebergSchema = SparkSchemaUtil.convert(tableInfo);
    Catalog.TableBuilder builder = newBuilder(ident, icebergSchema);
    Transaction transaction =
        builder
            .withPartitionSpec(Spark3Util.toPartitionSpec(icebergSchema, tableInfo.partitions()))
            .withLocation(tableInfo.properties().get("location"))
            .withProperties(Spark3Util.rebuildCreateProperties(tableInfo.properties()))
            .createOrReplaceTransaction();
    return new StagedSparkTable(transaction);
  }

  @Override
  public Table alterTable(Identifier ident, TableChange... changes) throws NoSuchTableException {
    SetProperty setLocation = null;
    SetProperty setSnapshotId = null;
    SetProperty pickSnapshotId = null;
    List<TableChange> propertyChanges = Lists.newArrayList();
    List<TableChange> schemaChanges = Lists.newArrayList();

    for (TableChange change : changes) {
      if (change instanceof SetProperty) {
        SetProperty set = (SetProperty) change;
        if (TableCatalog.PROP_LOCATION.equalsIgnoreCase(set.property())) {
          setLocation = set;
        } else if ("current-snapshot-id".equalsIgnoreCase(set.property())) {
          setSnapshotId = set;
        } else if ("cherry-pick-snapshot-id".equalsIgnoreCase(set.property())) {
          pickSnapshotId = set;
        } else if ("sort-order".equalsIgnoreCase(set.property())) {
          throw new UnsupportedOperationException(
              "Cannot specify the 'sort-order' because it's a reserved table "
                  + "property. Please use the command 'ALTER TABLE ... WRITE ORDERED BY' to specify write sort-orders.");
        } else if ("identifier-fields".equalsIgnoreCase(set.property())) {
          throw new UnsupportedOperationException(
              "Cannot specify the 'identifier-fields' because it's a reserved table property. "
                  + "Please use the command 'ALTER TABLE ... SET IDENTIFIER FIELDS' to specify identifier fields.");
        } else {
          propertyChanges.add(set);
        }
      } else if (change instanceof RemoveProperty) {
        propertyChanges.add(change);
      } else if (change instanceof ColumnChange) {
        schemaChanges.add(change);
      } else {
        throw new UnsupportedOperationException("Cannot apply unknown table change: " + change);
      }
    }

    try {
      org.apache.iceberg.Table table = icebergCatalog.loadTable(buildIdentifier(ident));
      commitChanges(
          table, setLocation, setSnapshotId, pickSnapshotId, propertyChanges, schemaChanges);
      return new SparkTable(table);
    } catch (org.apache.iceberg.exceptions.NoSuchTableException e) {
      throw new NoSuchTableException(ident);
    }
  }

  @Override
  public boolean dropTable(Identifier ident) {
    return catalogDropTable(ident);
  }

  @Override
  public boolean purgeTable(Identifier ident) {
    try {
      org.apache.iceberg.Table table = icebergCatalog.loadTable(buildIdentifier(ident));
      ValidationException.check(
          PropertyUtil.propertyAsBoolean(table.properties(), GC_ENABLED, GC_ENABLED_DEFAULT),
          "Cannot purge table: GC is disabled (deleting files may corrupt other tables)");
      String metadataFileLocation =
          ((HasTableOperations) table).operations().current().metadataFileLocation();

      if (isRestCatalog && !isPathIdentifier(ident)) {
        if (restCatalogPurge) {
          return icebergCatalog.dropTable(buildIdentifier(ident), true);
        } else {
          LOG.info(
              "Set '{}' to true to use the REST catalog's capabilities to purge the table.",
              SparkCatalogProperties.REST_CATALOG_PURGE);
        }
      }

      boolean dropped = catalogDropTable(ident);

      if (dropped) {
        // check whether the metadata file exists because HadoopCatalog/HadoopTables
        // will drop the warehouse directly and ignore the `purge` argument
        boolean metadataFileExists = table.io().newInputFile(metadataFileLocation).exists();

        if (metadataFileExists) {
          SparkActions.get().deleteReachableFiles(metadataFileLocation).io(table.io()).execute();
        }
      }

      return dropped;
    } catch (org.apache.iceberg.exceptions.NoSuchTableException e) {
      return false;
    }
  }

  private boolean catalogDropTable(Identifier ident) {
    if (isPathIdentifier(ident)) {
      return tables.dropTable(((PathIdentifier) ident).location(), false /* don't purge data */);
    } else {
      return icebergCatalog.dropTable(buildIdentifier(ident), false /* don't purge data */);
    }
  }

  @Override
  public void renameTable(Identifier from, Identifier to)
      throws NoSuchTableException, TableAlreadyExistsException {
    try {
      checkNotPathIdentifier(from, "renameTable");
      checkNotPathIdentifier(to, "renameTable");
      icebergCatalog.renameTable(buildIdentifier(from), buildIdentifier(to));
    } catch (org.apache.iceberg.exceptions.NoSuchTableException e) {
      throw new NoSuchTableException(from);
    } catch (AlreadyExistsException e) {
      throw new TableAlreadyExistsException(to);
    }
  }

  @Override
  public void invalidateTable(Identifier ident) {
    if (!isPathIdentifier(ident)) {
      icebergCatalog.invalidateTable(buildIdentifier(ident));
    }
  }

  @Override
  public Identifier[] listTables(String[] namespace) {
    return icebergCatalog.listTables(Namespace.of(namespace)).stream()
        .map(ident -> Identifier.of(ident.namespace().levels(), ident.name()))
        .toArray(Identifier[]::new);
  }

  @Override
  public TableSummary[] listTableSummaries(String[] namespace) {
    // Build summaries directly from the catalog listings to avoid loading every table, which the
    // default TableCatalog.listTableSummaries implementation would do. Iceberg tables are always
    // reported as EXTERNAL (see BaseSparkTable#properties).
    List<TableSummary> summaries = Lists.newArrayList();

    // Most catalogs return only tables from listTables, but HiveCatalog with list-all-tables=true
    // returns every metastore entry, including views. RelationCatalog requires this method to
    // return tables only; listRelationSummaries adds views to this result.
    Set<Identifier> viewIdents = Sets.newHashSet(listViews(namespace));

    for (Identifier ident : listTables(namespace)) {
      if (!viewIdents.contains(ident)) {
        summaries.add(TableSummary.of(ident, TableSummary.EXTERNAL_TABLE_TYPE));
      }
    }

    return summaries.toArray(new TableSummary[0]);
  }

  @Override
  public String[] defaultNamespace() {
    if (defaultNamespace != null) {
      return defaultNamespace;
    }

    return new String[0];
  }

  @Override
  public String[][] listNamespaces() {
    if (asNamespaceCatalog != null) {
      return asNamespaceCatalog.listNamespaces().stream()
          .map(Namespace::levels)
          .toArray(String[][]::new);
    }

    return new String[0][];
  }

  @Override
  public String[][] listNamespaces(String[] namespace) throws NoSuchNamespaceException {
    if (asNamespaceCatalog != null) {
      try {
        return asNamespaceCatalog.listNamespaces(Namespace.of(namespace)).stream()
            .map(Namespace::levels)
            .toArray(String[][]::new);
      } catch (org.apache.iceberg.exceptions.NoSuchNamespaceException e) {
        throw new NoSuchNamespaceException(namespace);
      }
    }

    throw new NoSuchNamespaceException(namespace);
  }

  @Override
  public boolean namespaceExists(String[] namespace) {
    return asNamespaceCatalog != null
        && asNamespaceCatalog.namespaceExists(Namespace.of(namespace));
  }

  @Override
  public Map<String, String> loadNamespaceMetadata(String[] namespace)
      throws NoSuchNamespaceException {
    if (asNamespaceCatalog != null) {
      try {
        return asNamespaceCatalog.loadNamespaceMetadata(Namespace.of(namespace));
      } catch (org.apache.iceberg.exceptions.NoSuchNamespaceException e) {
        throw new NoSuchNamespaceException(namespace);
      }
    }

    throw new NoSuchNamespaceException(namespace);
  }

  @Override
  public void createNamespace(String[] namespace, Map<String, String> metadata)
      throws NamespaceAlreadyExistsException {
    if (asNamespaceCatalog != null) {
      try {
        if (asNamespaceCatalog instanceof HadoopCatalog
            && DEFAULT_NS_KEYS.equals(metadata.keySet())) {
          // Hadoop catalog will reject metadata properties, but Spark automatically adds "owner".
          // If only the automatic properties are present, replace metadata with an empty map.
          asNamespaceCatalog.createNamespace(Namespace.of(namespace), ImmutableMap.of());
        } else {
          asNamespaceCatalog.createNamespace(Namespace.of(namespace), metadata);
        }
      } catch (AlreadyExistsException e) {
        throw new NamespaceAlreadyExistsException(namespace);
      }
    } else {
      throw new UnsupportedOperationException(
          "Namespaces are not supported by catalog: " + catalogName);
    }
  }

  @Override
  public void alterNamespace(String[] namespace, NamespaceChange... changes)
      throws NoSuchNamespaceException {
    if (asNamespaceCatalog != null) {
      Map<String, String> updates = Maps.newHashMap();
      Set<String> removals = Sets.newHashSet();
      for (NamespaceChange change : changes) {
        if (change instanceof NamespaceChange.SetProperty) {
          NamespaceChange.SetProperty set = (NamespaceChange.SetProperty) change;
          updates.put(set.property(), set.value());
        } else if (change instanceof NamespaceChange.RemoveProperty) {
          removals.add(((NamespaceChange.RemoveProperty) change).property());
        } else {
          throw new UnsupportedOperationException(
              "Cannot apply unknown namespace change: " + change);
        }
      }

      try {
        if (!updates.isEmpty()) {
          asNamespaceCatalog.setProperties(Namespace.of(namespace), updates);
        }

        if (!removals.isEmpty()) {
          asNamespaceCatalog.removeProperties(Namespace.of(namespace), removals);
        }

      } catch (org.apache.iceberg.exceptions.NoSuchNamespaceException e) {
        throw new NoSuchNamespaceException(namespace);
      }
    } else {
      throw new NoSuchNamespaceException(namespace);
    }
  }

  @Override
  public boolean dropNamespace(String[] namespace, boolean cascade)
      throws NoSuchNamespaceException {
    if (asNamespaceCatalog != null) {
      try {
        return asNamespaceCatalog.dropNamespace(Namespace.of(namespace));
      } catch (org.apache.iceberg.exceptions.NoSuchNamespaceException e) {
        throw new NoSuchNamespaceException(namespace);
      }
    }

    return false;
  }

  @Override
  public Identifier[] listViews(String... namespace) {
    if (null != asViewCatalog) {
      return asViewCatalog.listViews(Namespace.of(namespace)).stream()
          .map(ident -> Identifier.of(ident.namespace().levels(), ident.name()))
          .toArray(Identifier[]::new);
    }

    return new Identifier[0];
  }

  @Override
  public boolean viewExists(Identifier ident) {
    return asViewCatalog != null && asViewCatalog.viewExists(buildIdentifier(ident));
  }

  @Override
  public View loadView(Identifier ident) throws NoSuchViewException {
    return loadView(ident, LoadContext.empty());
  }

  @Override
  public View loadView(Identifier ident, LoadContext context) throws NoSuchViewException {
    if (null != asViewCatalog) {
      org.apache.iceberg.view.View view = findIcebergView(ident, context);
      if (null != view) {
        return SparkView.toView(catalogName, view);
      }

      throw new NoSuchViewException(ident);
    }

    throw new NoSuchViewException(ident);
  }

  /** Loads the Iceberg view for an identifier, or returns null when no such view exists. */
  private org.apache.iceberg.view.View findIcebergView(Identifier ident, LoadContext context) {
    if (null == asViewCatalog) {
      return null;
    }

    try {
      return asViewCatalog.loadView(buildIdentifier(ident), context);
    } catch (org.apache.iceberg.exceptions.NoSuchViewException e) {
      return null;
    }
  }

  /**
   * Returns a materialized view backed by its storage table if the identifier names a fresh
   * materialized view, or null otherwise.
   *
   * <p>A stale materialized view is then reported as missing by {@link #loadTable(Identifier)}, so
   * {@link BaseCatalog#loadRelation(Identifier)} resolves it as a view, the same way as other
   * views.
   *
   * <p>Time travel is rejected for a materialized view, fresh or stale: the storage table's
   * snapshots are the results of past refreshes, so a snapshot of it doesn't give the view's result
   * at that version or time.
   */
  private SparkMaterializedView loadFreshMaterializedView(
      Identifier ident, TimeTravel timeTravel, LoadContext context) {
    org.apache.iceberg.view.View view = findIcebergView(ident, context);
    if (null == view || !isMaterializedView(view)) {
      return null;
    }

    Preconditions.checkArgument(timeTravel == null, "Can't time travel in materialized view");
    return loadIfFresh(ident, view, context);
  }

  private boolean isMaterializedView(org.apache.iceberg.view.View view) {
    return view.currentVersion().storageTable() != null;
  }

  private org.apache.iceberg.catalog.TableIdentifier getStorageTableId(
      org.apache.iceberg.view.View view) {
    org.apache.iceberg.catalog.TableIdentifier storageTable = view.currentVersion().storageTable();
    Preconditions.checkState(
        storageTable != null, "Storage table identifier is not set for materialized view.");
    return storageTable;
  }

  /**
   * Returns the materialized view backed by its storage table if it is fresh, or null if it is
   * stale.
   *
   * <p>The storage table holds the view's own data, so it is loaded with the context that the view
   * was loaded with. The sources are what the view's query reads, so the freshness check loads them
   * with the context that the view's expansion would give them.
   */
  private SparkMaterializedView loadIfFresh(
      Identifier ident, org.apache.iceberg.view.View view, LoadContext context) {
    Table storageTable = loadStorageTable(view, context);
    if (null == storageTable) {
      return null;
    }

    return isFresh(view, storageTable, referencedByContext(ident, context))
        ? new SparkMaterializedView(catalogName, view, storageTable)
        : null;
  }

  /**
   * Returns the context for loading what a view's query reads: with referenced-by enabled, the view
   * is appended to the chain that the view was loaded with.
   */
  private LoadContext referencedByContext(Identifier ident, LoadContext context) {
    if (!ViewUtil.referencedByEnabled()) {
      return context;
    }

    List<TableIdentifier> referencedBy = Lists.newArrayList(context.referencedBy());
    referencedBy.add(buildIdentifier(ident));
    return LoadContext.builder().referencedBy(referencedBy).build();
  }

  /**
   * Returns the storage table of a materialized view, or null if it doesn't exist.
   *
   * <p>The view's query still gives the view's result without a storage table, so a missing storage
   * table makes the view stale rather than unreadable.
   */
  private Table loadStorageTable(org.apache.iceberg.view.View view, LoadContext context) {
    org.apache.iceberg.catalog.TableIdentifier storageTableId = getStorageTableId(view);
    try {
      Identifier sparkIdent =
          Identifier.of(storageTableId.namespace().levels(), storageTableId.name());
      return loadTable(sparkIdent, context);
    } catch (NoSuchTableException e) {
      LOG.warn(
          "Cannot find storage table {} of materialized view {}, treating the view as stale",
          storageTableId,
          view.name());
      return null;
    }
  }

  private boolean isFresh(
      org.apache.iceberg.view.View view, Table sparkStorageTable, LoadContext context) {
    org.apache.iceberg.Table storageTable = ((SparkTable) sparkStorageTable).table();
    if (storageTable.currentSnapshot() == null) {
      return false;
    }

    String refreshStateJson =
        storageTable.currentSnapshot().summary().get(RefreshState.REFRESH_STATE_SUMMARY_KEY);
    if (refreshStateJson == null) {
      return false;
    }

    RefreshState refreshState;
    try {
      refreshState = RefreshStateParser.fromJson(refreshStateJson);
    } catch (IllegalArgumentException | UncheckedIOException e) {
      // A refresh state that this reader can't parse, such as one that a newer writer recorded
      // with a source type this reader doesn't know, leaves the view's query as the only way to
      // read the view's current result.
      LOG.warn(
          "Cannot parse the refresh state of materialized view {}, treating it as stale",
          view.name(),
          e);
      return false;
    }

    if (refreshState.viewVersionId() != view.currentVersion().versionId()) {
      return false;
    }

    for (SourceState sourceState : refreshState.sourceStates()) {
      if (sourceState instanceof SourceTableState) {
        if (!isSourceFresh((SourceTableState) sourceState, context)) {
          return false;
        }
      } else if (sourceState instanceof SourceViewState) {
        if (!isSourceFresh((SourceViewState) sourceState, context)) {
          return false;
        }
      }
    }

    return true;
  }

  /**
   * Returns whether a source table still matches the state captured by the last refresh.
   *
   * <p>A source is identified by its UUID as well as by its name because a table that was dropped
   * and recreated, or replaced by an unrelated table with the same name, is not the table that was
   * read. Snapshot ids alone cannot detect that: a recreated table restarts its history and an
   * empty table records {@link RefreshState#NO_SNAPSHOT_ID} both before and after.
   */
  private boolean isSourceFresh(SourceTableState tableState, LoadContext context) {
    LoadContext sourceContext = sourceContext(tableState, context);
    if (null == sourceContext) {
      return false;
    }

    try {
      org.apache.iceberg.Table sourceTable =
          sourceCatalog(tableState).loadTable(sourceIdentifier(tableState), sourceContext);
      if (!sourceTable.uuid().toString().equals(tableState.uuid())) {
        return false;
      }

      Snapshot snapshot =
          tableState.ref() == null
              ? sourceTable.currentSnapshot()
              : sourceTable.snapshot(tableState.ref());
      long snapshotId = snapshot == null ? RefreshState.NO_SNAPSHOT_ID : snapshot.snapshotId();
      return snapshotId == tableState.snapshotId();
    } catch (org.apache.iceberg.exceptions.NoSuchTableException e) {
      return false;
    } catch (Exception e) {
      LOG.warn(
          "Cannot load source table {} of a materialized view, treating it as changed",
          sourceIdentifier(tableState),
          e);
      return false;
    }
  }

  /**
   * Returns whether a source view still matches the state captured by the last refresh.
   *
   * <p>The UUID check is essential here: view version ids restart at 1, so a view that was dropped
   * and recreated with an unrelated definition would otherwise report the recorded version.
   */
  private boolean isSourceFresh(SourceViewState viewState, LoadContext context) {
    LoadContext sourceContext = sourceContext(viewState, context);
    if (null == sourceContext) {
      return false;
    }

    try {
      org.apache.iceberg.view.View sourceView =
          ((ViewCatalog) sourceCatalog(viewState))
              .loadView(sourceIdentifier(viewState), sourceContext);
      return sourceView.uuid().toString().equals(viewState.uuid())
          && sourceView.currentVersion().versionId() == viewState.versionId();
    } catch (org.apache.iceberg.exceptions.NoSuchViewException e) {
      return false;
    } catch (Exception e) {
      LOG.warn(
          "Cannot load source view {} of a materialized view, treating it as changed",
          sourceIdentifier(viewState),
          e);
      return false;
    }
  }

  /**
   * Returns the Iceberg catalog that holds a source object.
   *
   * <p>A materialized view may read sources from a catalog other than its own, so a recorded
   * catalog name is resolved through Spark's catalog manager rather than assumed to be this
   * catalog. Callers treat a failure to resolve as "not fresh", since a source that cannot be
   * reached cannot be shown to be unchanged.
   */
  private Catalog sourceCatalog(SourceState sourceState) {
    if (catalogName.equals(sourceState.catalog())) {
      return icebergCatalog();
    }

    CatalogPlugin plugin =
        SparkSession.active().sessionState().catalogManager().catalog(sourceState.catalog());
    Preconditions.checkArgument(
        plugin instanceof HasIcebergCatalog,
        "Cannot resolve source catalog %s: not an Iceberg catalog",
        sourceState.catalog());
    return ((HasIcebergCatalog) plugin).icebergCatalog();
  }

  /**
   * Returns the context for loading a source of a materialized view, or null if the source can't be
   * loaded with it.
   *
   * <p>A referenced-by chain names views in this catalog, so only sources in this catalog receive
   * it. With a chain, a source in another catalog counts as changed, and the view's expansion then
   * rejects the cross-catalog reference, as it does for views.
   */
  private LoadContext sourceContext(SourceState sourceState, LoadContext context) {
    if (catalogName.equals(sourceState.catalog()) || context.referencedBy().isEmpty()) {
      return context;
    }

    return null;
  }

  private TableIdentifier sourceIdentifier(SourceState sourceState) {
    return TableIdentifier.of(
        Namespace.of(sourceState.namespace().toArray(new String[0])), sourceState.name());
  }

  @Override
  public View createView(Identifier ident, View view)
      throws ViewAlreadyExistsException, NoSuchNamespaceException {
    try {
      return commitView(ident, view, ViewCommit.CREATE);
    } catch (NoSuchViewException e) {
      throw unexpectedViewCommitException("create", ident, "reported that the view is missing", e);
    }
  }

  @Override
  public View replaceView(Identifier ident, View view) throws NoSuchViewException {
    try {
      return commitView(ident, view, ViewCommit.REPLACE);
    } catch (NoSuchNamespaceException e) {
      throw unexpectedViewCommitException(
          "replace", ident, "reported that the namespace is missing", e);
    } catch (ViewAlreadyExistsException e) {
      throw unexpectedViewCommitException(
          "replace", ident, "reported that the view already exists", e);
    }
  }

  @Override
  public View createOrReplaceView(Identifier ident, View view)
      throws ViewAlreadyExistsException, NoSuchNamespaceException {
    try {
      return commitView(ident, view, ViewCommit.CREATE_OR_REPLACE);
    } catch (NoSuchViewException e) {
      throw unexpectedViewCommitException(
          "create or replace", ident, "reported that the view is missing", e);
    }
  }

  private static RuntimeException unexpectedViewCommitException(
      String operation, Identifier ident, String failure, Exception cause) {
    return new IllegalStateException(
        String.format(
            "Cannot %s view %s because the underlying catalog %s", operation, ident, failure),
        cause);
  }

  private View commitView(Identifier ident, View view, ViewCommit viewCommit)
      throws ViewAlreadyExistsException, NoSuchNamespaceException, NoSuchViewException {
    Preconditions.checkArgument(view != null, "Invalid view metadata: null");

    if (null == asViewCatalog) {
      if (viewCommit == ViewCommit.REPLACE && tableExists(ident)) {
        throw new NoSuchViewException(ident);
      }

      throw new UnsupportedOperationException(
          "View operations are not supported by catalog: " + catalogName);
    }

    String[] currentNamespace = view.currentNamespace();
    Map<String, String> properties = view.properties();
    Schema icebergSchema = SparkSchemaUtil.convert(view.schema());
    Map<String, String> props = ViewUtil.createProperties(view);
    TableIdentifier viewIdentifier = buildIdentifier(ident);

    checkNotMaterializedView(viewIdentifier, viewCommit);

    try {
      ViewBuilder builder =
          asViewCatalog
              .buildView(viewIdentifier)
              .withDefaultCatalog(view.currentCatalog())
              .withDefaultNamespace(Namespace.of(currentNamespace))
              .withQuery("spark", view.queryText())
              .withSchema(icebergSchema)
              .withLocation(properties.get(TableCatalog.PROP_LOCATION))
              .withProperties(props);

      org.apache.iceberg.view.View icebergView;
      Set<String> replacedProperties = null;
      switch (viewCommit) {
        case CREATE:
          icebergView = builder.create();
          break;
        case REPLACE:
          replacedProperties = propertiesReplacedBySpark(viewIdentifier);
          icebergView = builder.replace();
          break;
        case CREATE_OR_REPLACE:
          Pair<Set<String>, org.apache.iceberg.view.View> replacement =
              createOrReplaceView(viewIdentifier, builder);
          replacedProperties = replacement.first();
          icebergView = replacement.second();
          break;
        default:
          throw new IllegalArgumentException("Unsupported view commit operation: " + viewCommit);
      }

      if (replacedProperties != null) {
        removeDroppedViewProperties(icebergView, replacedProperties, props.keySet());
      }

      return SparkView.toView(catalogName, icebergView);
    } catch (org.apache.iceberg.exceptions.NoSuchNamespaceException e) {
      throw new NoSuchNamespaceException(ident.namespace());
    } catch (AlreadyExistsException e) {
      if (viewCommit == ViewCommit.REPLACE && tableExists(ident)) {
        throw new NoSuchViewException(ident);
      } else if (viewCommit == ViewCommit.REPLACE) {
        // A table collision was handled above. Spark has no equivalent exception for other
        // Iceberg replacement conflicts, so preserve the original failure.
        throw e;
      }

      throw new ViewAlreadyExistsException(ident);
    } catch (org.apache.iceberg.exceptions.NoSuchViewException e) {
      throw new NoSuchViewException(ident);
    }
  }

  private void checkNotMaterializedView(TableIdentifier viewIdentifier, ViewCommit viewCommit) {
    if (viewCommit == ViewCommit.CREATE) {
      return;
    }

    org.apache.iceberg.view.View existingView;
    try {
      existingView = asViewCatalog.loadView(viewIdentifier);
    } catch (org.apache.iceberg.exceptions.NoSuchViewException e) {
      // there is nothing to replace, so the commit is a plain create
      return;
    }

    if (existingView.currentVersion().storageTable() != null) {
      throw new UnsupportedOperationException(
          String.format(
              "Cannot replace materialized view %s with a view: "
                  + "drop the materialized view and create it again",
              viewIdentifier));
    }
  }

  private Pair<Set<String>, org.apache.iceberg.view.View> createOrReplaceView(
      TableIdentifier viewIdentifier, ViewBuilder builder) {
    try {
      Set<String> replacedProperties = propertiesReplacedBySpark(viewIdentifier);
      return Pair.of(replacedProperties, builder.replace());
    } catch (org.apache.iceberg.exceptions.NoSuchViewException e) {
      return createViewAfterMissing(viewIdentifier, builder);
    }
  }

  private Pair<Set<String>, org.apache.iceberg.view.View> createViewAfterMissing(
      TableIdentifier viewIdentifier, ViewBuilder builder) {
    try {
      return Pair.of(null, builder.create());
    } catch (AlreadyExistsException concurrentCreate) {
      return replaceConcurrentlyCreatedView(viewIdentifier, builder, concurrentCreate);
    }
  }

  private Pair<Set<String>, org.apache.iceberg.view.View> replaceConcurrentlyCreatedView(
      TableIdentifier viewIdentifier,
      ViewBuilder builder,
      AlreadyExistsException concurrentCreate) {
    Set<String> replacedProperties;
    try {
      replacedProperties = propertiesReplacedBySpark(viewIdentifier);
    } catch (org.apache.iceberg.exceptions.NoSuchViewException missingView) {
      concurrentCreate.addSuppressed(missingView);
      throw concurrentCreate;
    }

    return Pair.of(replacedProperties, builder.replace());
  }

  private Set<String> propertiesReplacedBySpark(TableIdentifier identifier) {
    org.apache.iceberg.view.View icebergView = asViewCatalog.loadView(identifier);
    View sparkView = SparkView.toView(catalogName, icebergView);
    Set<String> properties = Sets.newHashSet(sparkView.properties().keySet());
    properties.removeIf(SparkView::isReservedProperty);

    // Avoid treating defaults synthesized by SparkView as previously persisted metadata.
    SparkView.internalProperties(sparkView).keySet().stream()
        .filter(icebergView.properties()::containsKey)
        .forEach(properties::add);
    return properties;
  }

  private void removeDroppedViewProperties(
      org.apache.iceberg.view.View view,
      Set<String> previousProperties,
      Set<String> replacementProperties) {
    // Iceberg replacements merge properties, while Spark replacement views carry the complete
    // property set. ViewBuilder does not support property removals, so this is a separate retrying
    // metadata commit and can fail after the view version has already been replaced.
    Set<String> removals = Sets.newHashSet(previousProperties);
    removals.removeAll(replacementProperties);
    removals.removeAll(ICEBERG_MANAGED_VIEW_PROPERTIES);
    removals.removeAll(catalogManagedViewProperties);
    if (!removals.isEmpty()) {
      UpdateViewProperties update = view.updateProperties();
      removals.forEach(update::remove);
      try {
        update.commit();
      } catch (RuntimeException e) {
        // TODO: Remove this best-effort follow-up when ViewBuilder supports atomic removals.
        LOG.warn(
            "Failed to remove dropped properties {} from replaced view {}",
            removals,
            view.name(),
            e);
      }
    }
  }

  @Override
  public boolean dropView(Identifier ident) {
    if (null != asViewCatalog) {
      return asViewCatalog.dropView(buildIdentifier(ident));
    }

    return false;
  }

  @Override
  public void renameView(Identifier fromIdentifier, Identifier toIdentifier)
      throws NoSuchViewException, ViewAlreadyExistsException {
    if (null != asViewCatalog) {
      try {
        asViewCatalog.renameView(buildIdentifier(fromIdentifier), buildIdentifier(toIdentifier));
      } catch (org.apache.iceberg.exceptions.NoSuchViewException e) {
        throw new NoSuchViewException(fromIdentifier);
      } catch (org.apache.iceberg.exceptions.AlreadyExistsException e) {
        throw new ViewAlreadyExistsException(toIdentifier);
      }
    } else {
      throw new UnsupportedOperationException(
          "Renaming a view is not supported by catalog: " + catalogName);
    }
  }

  @Override
  public final void initialize(String name, CaseInsensitiveStringMap options) {
    super.initialize(name, options);

    boolean cacheEnabled =
        PropertyUtil.propertyAsBoolean(
            options, CatalogProperties.CACHE_ENABLED, CatalogProperties.CACHE_ENABLED_DEFAULT);

    boolean cacheCaseSensitive =
        PropertyUtil.propertyAsBoolean(
            options,
            CatalogProperties.CACHE_CASE_SENSITIVE,
            CatalogProperties.CACHE_CASE_SENSITIVE_DEFAULT);

    long cacheExpirationIntervalMs =
        PropertyUtil.propertyAsLong(
            options,
            CatalogProperties.CACHE_EXPIRATION_INTERVAL_MS,
            CatalogProperties.CACHE_EXPIRATION_INTERVAL_MS_DEFAULT);

    this.restCatalogPurge =
        PropertyUtil.propertyAsBoolean(
            options,
            SparkCatalogProperties.REST_CATALOG_PURGE,
            SparkCatalogProperties.REST_CATALOG_PURGE_DEFAULT);

    Set<String> configuredViewProperties = Sets.newHashSet();
    configuredViewProperties.addAll(
        PropertyUtil.propertiesWithPrefix(
                options.asCaseSensitiveMap(), CatalogProperties.VIEW_DEFAULT_PREFIX)
            .keySet());
    configuredViewProperties.addAll(
        PropertyUtil.propertiesWithPrefix(
                options.asCaseSensitiveMap(), CatalogProperties.VIEW_OVERRIDE_PREFIX)
            .keySet());
    this.catalogManagedViewProperties = ImmutableSet.copyOf(configuredViewProperties);

    // An expiration interval of 0ms effectively disables caching.
    // Do not wrap with CachingCatalog.
    if (cacheExpirationIntervalMs == 0) {
      cacheEnabled = false;
    }

    Catalog catalog = buildIcebergCatalog(name, options);
    this.isRestCatalog = catalog instanceof RESTCatalog;

    Preconditions.checkArgument(
        !restCatalogPurge || isRestCatalog,
        "Cannot enable '%s': the configured catalog is not a REST catalog: %s",
        SparkCatalogProperties.REST_CATALOG_PURGE,
        catalog.getClass().getName());

    this.catalogName = name;
    SparkSession sparkSession = SparkSession.getActiveSession().get();
    this.tables =
        new HadoopTables(
            SparkUtil.hadoopConfCatalogOverrides(SparkSession.getActiveSession().get(), name));
    this.icebergCatalog =
        cacheEnabled
            ? CachingCatalog.wrap(catalog, cacheCaseSensitive, cacheExpirationIntervalMs)
            : catalog;
    if (catalog instanceof SupportsNamespaces) {
      this.asNamespaceCatalog = (SupportsNamespaces) catalog;
      if (options.containsKey("default-namespace")) {
        this.defaultNamespace =
            Splitter.on('.').splitToList(options.get("default-namespace")).toArray(new String[0]);
      }
    }

    if (catalog instanceof ViewCatalog) {
      this.asViewCatalog = (ViewCatalog) catalog;
    }

    EnvironmentContext.put(EnvironmentContext.ENGINE_NAME, "spark");
    EnvironmentContext.put(
        EnvironmentContext.ENGINE_VERSION, sparkSession.sparkContext().version());
    EnvironmentContext.put(CatalogProperties.APP_ID, sparkSession.sparkContext().applicationId());
    EnvironmentContext.put(CatalogProperties.APP_NAME, sparkSession.sparkContext().appName());
  }

  @Override
  public String name() {
    return catalogName;
  }

  private static void commitChanges(
      org.apache.iceberg.Table table,
      SetProperty setLocation,
      SetProperty setSnapshotId,
      SetProperty pickSnapshotId,
      List<TableChange> propertyChanges,
      List<TableChange> schemaChanges) {
    // don't allow setting the snapshot and picking a commit at the same time because order is
    // ambiguous and choosing one order leads to different results
    Preconditions.checkArgument(
        setSnapshotId == null || pickSnapshotId == null,
        "Cannot set the current the current snapshot ID and cherry-pick snapshot changes");

    if (setSnapshotId != null) {
      long newSnapshotId = Long.parseLong(setSnapshotId.value());
      table.manageSnapshots().setCurrentSnapshot(newSnapshotId).commit();
    }

    // if updating the table snapshot, perform that update first in case it fails
    if (pickSnapshotId != null) {
      long newSnapshotId = Long.parseLong(pickSnapshotId.value());
      table.manageSnapshots().cherrypick(newSnapshotId).commit();
    }

    Transaction transaction = table.newTransaction();

    if (setLocation != null) {
      transaction.updateLocation().setLocation(setLocation.value()).commit();
    }

    if (!propertyChanges.isEmpty()) {
      Spark3Util.applyPropertyChanges(transaction.updateProperties(), propertyChanges).commit();
    }

    if (!schemaChanges.isEmpty()) {
      Spark3Util.applySchemaChanges(transaction.updateSchema(), schemaChanges).commit();
    }

    transaction.commitTransaction();
  }

  private static boolean isPathIdentifier(Identifier ident) {
    return ident instanceof PathIdentifier;
  }

  private static void checkNotPathIdentifier(Identifier identifier, String method) {
    if (identifier instanceof PathIdentifier) {
      throw new IllegalArgumentException(
          String.format(
              "Cannot pass path based identifier to %s method. %s is a path.", method, identifier));
    }
  }

  private Table load(Identifier ident, TimeTravel timeTravel, LoadContext context)
      throws NoSuchTableException {
    if (isPathIdentifier(ident)) {
      return loadPath((PathIdentifier) ident, timeTravel);
    }

    try {
      org.apache.iceberg.Table table = icebergCatalog.loadTable(buildIdentifier(ident), context);
      return SparkTable.create(table, timeTravel);

    } catch (org.apache.iceberg.exceptions.NoSuchTableException e) {
      // A fresh materialized view is readable as its storage table. It is looked up after the
      // table, so that reading a table makes a single catalog lookup.
      SparkMaterializedView freshView = loadFreshMaterializedView(ident, timeTravel, context);
      if (null != freshView) {
        return freshView;
      }

      if (ident.namespace().length == 0) {
        throw new NoSuchTableException(ident);
      }

      // if the original load didn't work, try using the namespace as an identifier because
      // the original identifier may include a snapshot selector or may point to the changelog
      TableIdentifier namespaceAsIdent = buildIdentifier(namespaceToIdentifier(ident.namespace()));
      org.apache.iceberg.Table table;
      try {
        table = icebergCatalog.loadTable(namespaceAsIdent, context);
      } catch (Exception ignored) {
        // the namespace does not identify a table, so it cannot be a table with a snapshot selector
        // throw an exception for the original identifier
        throw new NoSuchTableException(ident);
      }

      // loading the namespace as a table worked, check the name to see if it is a valid selector
      // or if the name points to the changelog

      if (ident.name().equalsIgnoreCase(SparkChangelogTable.TABLE_NAME)) {
        Preconditions.checkArgument(timeTravel == null, "Can't time travel in changelog");
        return new SparkChangelogTable(table);
      }

      Matcher branch = BRANCH.matcher(ident.name());
      if (branch.matches()) {
        Preconditions.checkArgument(timeTravel == null, "Can't time travel in branch");
        return SparkTable.create(table, branch.group(1));
      }

      TimeTravel timeTravelSelector = parseTimeTravelSelector(ident.name());
      if (timeTravelSelector != null) {
        Preconditions.checkArgument(
            timeTravel == null,
            "Can't time travel using selector and Spark time travel spec at the same time");
        return SparkTable.create(table, timeTravelSelector);
      }

      // the name wasn't a valid snapshot selector and did not point to the changelog
      // throw an exception for the original identifier
      throw new NoSuchTableException(ident);
    }
  }

  private Pair<String, List<String>> parseLocationString(String location) {
    int hashIndex = location.lastIndexOf('#');
    if (hashIndex != -1 && !location.endsWith("#")) {
      String baseLocation = location.substring(0, hashIndex);
      List<String> metadata = COMMA.splitToList(location.substring(hashIndex + 1));
      return Pair.of(baseLocation, metadata);
    } else {
      return Pair.of(location, ImmutableList.of());
    }
  }

  @SuppressWarnings("CyclomaticComplexity")
  private Table loadPath(PathIdentifier ident, TimeTravel timeTravel) throws NoSuchTableException {
    Pair<String, List<String>> parsed = parseLocationString(ident.location());

    String metadataTableName = null;
    String branch = null;
    TimeTravel effectiveTimeTravel = timeTravel;
    boolean isChangelog = false;

    for (String meta : parsed.second()) {
      if (meta.equalsIgnoreCase(SparkChangelogTable.TABLE_NAME)) {
        isChangelog = true;
        continue;
      }

      if (MetadataTableType.from(meta) != null) {
        metadataTableName = meta;
        continue;
      }

      Matcher branchSelector = BRANCH.matcher(meta);
      if (branchSelector.matches()) {
        branch = branchSelector.group(1);
        continue;
      }

      TimeTravel timeTravelSelector = parseTimeTravelSelector(meta);
      if (timeTravelSelector != null) {
        Preconditions.checkArgument(
            timeTravel == null,
            "Can't time travel using selector and Spark time travel spec at the same time");
        Preconditions.checkArgument(
            effectiveTimeTravel == null,
            "Can't time travel using multiple time travel selectors: (%s, %s)",
            effectiveTimeTravel,
            timeTravelSelector);
        effectiveTimeTravel = timeTravelSelector;
      }
    }

    org.apache.iceberg.Table table;
    try {
      String qualifier = metadataTableName != null ? "#" + metadataTableName : "";
      table = tables.load(parsed.first() + qualifier);
    } catch (org.apache.iceberg.exceptions.NoSuchTableException e) {
      throw new NoSuchTableException(ident);
    }

    if (isChangelog) {
      Preconditions.checkArgument(branch == null, "Cannot specify branch for changelogs");
      Preconditions.checkArgument(effectiveTimeTravel == null, "Cannot time travel in changelogs");
      return new SparkChangelogTable(table);

    } else if (branch != null) {
      Preconditions.checkArgument(effectiveTimeTravel == null, "Cannot time travel in branch");
      return SparkTable.create(table, branch);

    } else {
      return SparkTable.create(table, effectiveTimeTravel);
    }
  }

  private TimeTravel parseTimeTravelSelector(String selector) {
    Matcher at = AT_TIMESTAMP.matcher(selector);
    if (at.matches()) {
      return TimeTravel.timestampMillis(Long.parseLong(at.group(1)));
    }

    Matcher id = SNAPSHOT_ID.matcher(selector);
    if (id.matches()) {
      return TimeTravel.version(id.group(1));
    }

    Matcher tag = TAG.matcher(selector);
    if (tag.matches()) {
      return TimeTravel.version(tag.group(1));
    }

    return null;
  }

  private Identifier namespaceToIdentifier(String[] namespace) {
    Preconditions.checkArgument(
        namespace.length > 0, "Cannot convert empty namespace to identifier");
    String[] ns = Arrays.copyOf(namespace, namespace.length - 1);
    String name = namespace[ns.length];
    return Identifier.of(ns, name);
  }

  private Catalog.TableBuilder newBuilder(Identifier ident, Schema schema) {
    return isPathIdentifier(ident)
        ? tables.buildTable(((PathIdentifier) ident).location(), schema)
        : icebergCatalog.buildTable(buildIdentifier(ident), schema);
  }

  @Override
  public Catalog icebergCatalog() {
    return icebergCatalog;
  }

  @Override
  public TableIdentifier icebergIdentifier(Identifier identifier) {
    return buildIdentifier(identifier);
  }

  @Override
  public ViewCatalog icebergViewCatalog() {
    return asViewCatalog;
  }
}
