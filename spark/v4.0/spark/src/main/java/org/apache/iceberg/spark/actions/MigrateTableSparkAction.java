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
package org.apache.iceberg.spark.actions;

import java.util.Collections;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import org.apache.iceberg.BaseMetastoreTableOperations;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SnapshotSummary;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableMetadataParser;
import org.apache.iceberg.TableOperations;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.actions.ImmutableMigrateTable;
import org.apache.iceberg.actions.MigrateTable;
import org.apache.iceberg.exceptions.AlreadyExistsException;
import org.apache.iceberg.exceptions.CommitStateUnknownException;
import org.apache.iceberg.exceptions.NoSuchTableException;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.spark.JobGroupInfo;
import org.apache.iceberg.spark.SparkSessionCatalog;
import org.apache.iceberg.spark.SparkTableUtil;
import org.apache.iceberg.spark.source.StagedSparkTable;
import org.apache.iceberg.util.LocationUtil;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.catalyst.TableIdentifier;
import org.apache.spark.sql.connector.catalog.CatalogPlugin;
import org.apache.spark.sql.connector.catalog.Identifier;
import org.apache.spark.sql.connector.catalog.StagingTableCatalog;
import org.apache.spark.sql.connector.catalog.TableCatalog;
import org.apache.spark.sql.connector.catalog.TableChange;
import org.apache.spark.sql.connector.catalog.V1Table;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import scala.Some;
import scala.collection.JavaConverters;

/**
 * Takes a Spark table in the source catalog and attempts to transform it into an Iceberg table in
 * the same location with the same identifier. Once complete the identifier which previously
 * referred to a non-Iceberg table will refer to the newly migrated Iceberg table.
 */
public class MigrateTableSparkAction extends BaseTableCreationSparkAction<MigrateTableSparkAction>
    implements MigrateTable {

  private static final Logger LOG = LoggerFactory.getLogger(MigrateTableSparkAction.class);
  private static final String BACKUP_SUFFIX = "_BACKUP_";

  private final StagingTableCatalog destCatalog;
  private final Identifier destTableIdent;

  private Identifier backupIdent;
  private boolean inPlace = false;
  private boolean dropBackup = false;
  private ExecutorService executorService;
  private boolean ignoreMissingFiles = false;

  MigrateTableSparkAction(
      SparkSession spark, CatalogPlugin sourceCatalog, Identifier sourceTableIdent) {
    super(spark, sourceCatalog, sourceTableIdent);
    this.destCatalog = checkDestinationCatalog(sourceCatalog);
    this.destTableIdent = sourceTableIdent;
  }

  @Override
  protected MigrateTableSparkAction self() {
    return this;
  }

  @Override
  protected StagingTableCatalog destCatalog() {
    return destCatalog;
  }

  @Override
  protected Identifier destTableIdent() {
    return destTableIdent;
  }

  @Override
  public MigrateTableSparkAction tableProperties(Map<String, String> properties) {
    setProperties(properties);
    return this;
  }

  @Override
  public MigrateTableSparkAction tableProperty(String property, String value) {
    setProperty(property, value);
    return this;
  }

  /**
   * Migrates the existing Hive Metastore entry without renaming the source or creating a backup.
   * Writers and DDL must be paused until the migration completes.
   *
   * @return this for method chaining
   */
  public MigrateTableSparkAction inPlace() {
    this.inPlace = true;
    return this;
  }

  @Override
  public MigrateTableSparkAction dropBackup() {
    this.dropBackup = true;
    return this;
  }

  @Override
  public MigrateTableSparkAction backupTableName(String tableName) {
    this.backupIdent = Identifier.of(sourceTableIdent().namespace(), tableName);
    return this;
  }

  @Override
  public MigrateTableSparkAction executeWith(ExecutorService service) {
    this.executorService = service;
    return this;
  }

  @Override
  public MigrateTableSparkAction ignoreMissingFiles() {
    this.ignoreMissingFiles = true;
    return this;
  }

  @Override
  public MigrateTable.Result execute() {
    String desc = String.format("Migrating table %s", destTableIdent().toString());
    JobGroupInfo info = newJobGroupInfo("MIGRATE-TABLE", desc);
    return withJobGroupInfo(info, this::doExecute);
  }

  private MigrateTable.Result doExecute() {
    LOG.info("Starting the migration of {} to Iceberg", sourceTableIdent());

    if (inPlace) {
      return migrateInPlace();
    }

    if (backupIdent == null) {
      this.backupIdent =
          Identifier.of(sourceTableIdent().namespace(), sourceTableIdent().name() + BACKUP_SUFFIX);
    }

    // move the source table to a new name, halting all modifications and allowing us to stage
    // the creation of a new Iceberg table in its place
    renameAndBackupSourceTable();

    StagedSparkTable stagedTable = null;
    Table icebergTable;
    boolean threw = true;
    try {
      LOG.info("Staging a new Iceberg table {}", destTableIdent());
      stagedTable = stageDestTable();
      icebergTable = stagedTable.table();

      Some<String> backupNamespace = Some.apply(backupIdent.namespace()[0]);
      importFiles(new TableIdentifier(backupIdent.name(), backupNamespace), icebergTable);

      LOG.info("Committing staged changes to {}", destTableIdent());
      stagedTable.commitStagedChanges();
      threw = false;
    } finally {
      if (threw) {
        LOG.error(
            "Failed to perform the migration, aborting table creation and restoring the original table");

        restoreSourceTable();

        if (stagedTable != null) {
          try {
            stagedTable.abortStagedChanges();
          } catch (Exception abortException) {
            LOG.error("Cannot abort staged changes", abortException);
          }
        }
      } else if (dropBackup) {
        dropBackupTable();
      }
    }

    return result(icebergTable);
  }

  private MigrateTable.Result migrateInPlace() {
    validateInPlaceMigration();

    // The staged identifier is never registered. The source name remains available to readers.
    Identifier stagingId =
        Identifier.of(
            sourceTableIdent().namespace(),
            "migration_" + UUID.randomUUID().toString().replace("-", ""));
    Table table = stageDestTable(stagingId).table();
    Preconditions.checkArgument(
        !table.properties().containsKey(TableProperties.ENCRYPTION_TABLE_KEY),
        "Cannot enable encryption during in-place migration");
    importFiles(v1SourceTable().identifier(), table);
    MigrateTable.Result result = result(table);
    String location = writeMetadata(table);
    publishMetadata(location);
    LOG.info("Migrated {} in place using {}", sourceTableIdent(), location);
    return result;
  }

  private void validateInPlaceMigration() {
    Preconditions.checkArgument(
        !dropBackup && backupIdent == null, "Cannot use backup options with in-place migration");
    Preconditions.checkArgument(
        "spark_catalog".equalsIgnoreCase(sourceCatalog().name())
            && "hive".equalsIgnoreCase(spark().conf().get("spark.sql.catalogImplementation"))
            && "hive"
                .equalsIgnoreCase(spark().conf().get("spark.sql.catalog.spark_catalog.type", "")),
        "In-place migration requires a Hive-backed Spark session catalog");
    Preconditions.checkArgument(
        !Boolean.parseBoolean(
            v1SourceTable().properties().getOrElse("transactional", () -> "false")),
        "Cannot migrate transactional Hive table in place: %s",
        sourceTableIdent());
    for (String key : additionalProperties().keySet()) {
      Preconditions.checkArgument(
          !LOCATION.equalsIgnoreCase(key)
              && !TableCatalog.PROP_PROVIDER.equalsIgnoreCase(key)
              && !TableProperties.WRITE_METADATA_LOCATION.equalsIgnoreCase(key),
          "Cannot override %s for in-place migration",
          key);
    }
  }

  private String writeMetadata(Table table) {
    TableOperations ops = ((HasTableOperations) table).operations();
    TableMetadata metadata = ops.current();
    String codec =
        metadata.property(
            TableProperties.METADATA_COMPRESSION, TableProperties.METADATA_COMPRESSION_DEFAULT);
    String location =
        ops.metadataFileLocation(
            "00000-" + UUID.randomUUID() + TableMetadataParser.getFileExtension(codec));
    TableMetadataParser.write(metadata, ops.io().newOutputFile(location));
    return location;
  }

  private void publishMetadata(String location) {
    try {
      var current = sourceCatalog().loadTable(sourceTableIdent());
      Preconditions.checkState(
          current instanceof V1Table v1 && v1SourceTable().equals(v1.v1Table()),
          "Source table changed during migration: %s",
          sourceTableIdent());
    } catch (org.apache.spark.sql.catalyst.analysis.NoSuchTableException e) {
      throw new NoSuchTableException(e, "Cannot find source table %s", sourceTableIdent());
    }

    try {
      sourceCatalog()
          .alterTable(
              sourceTableIdent(),
              TableChange.setProperty(
                  BaseMetastoreTableOperations.METADATA_LOCATION_PROP, location),
              TableChange.setProperty(BaseMetastoreTableOperations.TABLE_TYPE_PROP, "ICEBERG"));
    } catch (Exception e) {
      throw new CommitStateUnknownException(
          "Check the metadata location of " + sourceTableIdent() + " before retrying: " + location,
          e);
    }

    try {
      sourceCatalog().invalidateTable(sourceTableIdent());
    } catch (RuntimeException e) {
      LOG.warn("Migrated {} but could not invalidate the cached table", sourceTableIdent(), e);
    }
  }

  private void importFiles(TableIdentifier source, Table table) {
    ensureNameMappingPresent(table);
    String stagingLocation = getMetadataLocation(table);
    LOG.info("Generating Iceberg metadata for {} in {}", destTableIdent(), stagingLocation);
    SparkTableUtil.importSparkTable(
        spark(),
        source,
        table,
        stagingLocation,
        Collections.emptyMap(),
        false,
        ignoreMissingFiles,
        executorService);
  }

  private MigrateTable.Result result(Table icebergTable) {
    Snapshot snapshot = icebergTable.currentSnapshot();
    long migratedDataFilesCount =
        Long.parseLong(snapshot.summary().get(SnapshotSummary.TOTAL_DATA_FILES_PROP));
    LOG.info(
        "Successfully loaded Iceberg metadata for {} files to {}",
        migratedDataFilesCount,
        destTableIdent());
    return ImmutableMigrateTable.Result.builder()
        .migratedDataFilesCount(migratedDataFilesCount)
        .build();
  }

  @Override
  protected Map<String, String> destTableProps() {
    Map<String, String> properties = Maps.newHashMap();

    // copy over relevant source table props
    properties.putAll(JavaConverters.mapAsJavaMapConverter(v1SourceTable().properties()).asJava());
    EXCLUDED_PROPERTIES.forEach(properties::remove);

    // set default and user-provided props
    properties.put(TableCatalog.PROP_PROVIDER, "iceberg");
    properties.putAll(additionalProperties());

    // make sure we mark this table as migrated
    properties.put("migrated", "true");

    if (inPlace) {
      // Hive readers must skip manifests and metadata while the source is still a file table.
      properties.put(LOCATION, sourceTableLocation());
      properties.put(
          TableProperties.WRITE_METADATA_LOCATION,
          LocationUtil.stripTrailingSlash(sourceTableLocation()) + "/_iceberg_metadata");
    } else {
      properties.putIfAbsent(LOCATION, sourceTableLocation());
    }

    return properties;
  }

  @Override
  protected TableCatalog checkSourceCatalog(CatalogPlugin catalog) {
    // currently the import code relies on being able to look up the table in the session catalog
    Preconditions.checkArgument(
        catalog instanceof SparkSessionCatalog,
        "Cannot migrate a table from a non-Iceberg Spark Session Catalog. Found %s of class %s as the source catalog.",
        catalog.name(),
        catalog.getClass().getName());

    return (TableCatalog) catalog;
  }

  private void renameAndBackupSourceTable() {
    try {
      LOG.info("Renaming {} as {} for backup", sourceTableIdent(), backupIdent);
      destCatalog().renameTable(sourceTableIdent(), backupIdent);

    } catch (org.apache.spark.sql.catalyst.analysis.NoSuchTableException e) {
      throw new NoSuchTableException("Cannot find source table %s", sourceTableIdent());

    } catch (org.apache.spark.sql.catalyst.analysis.TableAlreadyExistsException e) {
      throw new AlreadyExistsException(
          "Cannot rename %s as %s for backup. The backup table already exists.",
          sourceTableIdent(), backupIdent);
    }
  }

  private void restoreSourceTable() {
    try {
      LOG.info("Restoring {} from {}", sourceTableIdent(), backupIdent);
      destCatalog().renameTable(backupIdent, sourceTableIdent());

    } catch (org.apache.spark.sql.catalyst.analysis.NoSuchTableException e) {
      LOG.error(
          "Cannot restore the original table, the backup table {} cannot be found", backupIdent, e);

    } catch (org.apache.spark.sql.catalyst.analysis.TableAlreadyExistsException e) {
      LOG.error(
          "Cannot restore the original table, a table with the original name exists. "
              + "Use the backup table {} to restore the original table manually.",
          backupIdent,
          e);
    }
  }

  private void dropBackupTable() {
    try {
      destCatalog().dropTable(backupIdent);
    } catch (Exception e) {
      LOG.error(
          "Cannot drop the backup table {}, after the migration is completed.", backupIdent, e);
    }
  }
}
