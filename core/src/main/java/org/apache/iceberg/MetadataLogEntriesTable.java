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
package org.apache.iceberg;

import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentMap;
import org.apache.iceberg.exceptions.NotFoundException;
import org.apache.iceberg.expressions.Evaluator;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.ExpressionUtil;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.LocationUtil;
import org.apache.iceberg.util.SnapshotUtil;
import org.apache.iceberg.util.Tasks;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * A {@link Table} implementation that exposes a table's metadata log as rows.
 *
 * <p>Each row represents a historical or current metadata file and includes the snapshot details
 * and table properties recorded in that file. The current metadata is included as the latest row.
 *
 * <p>Queries that reference {@code properties} read each retained historical metadata file that
 * matches any {@code file} or {@code timestamp} filter. These additional reads are skipped when
 * {@code properties} is not referenced, and the already loaded current metadata is reused.
 */
public class MetadataLogEntriesTable extends BaseMetadataTable {

  private static final Logger LOG = LoggerFactory.getLogger(MetadataLogEntriesTable.class);

  private static final Types.NestedField TIMESTAMP =
      Types.NestedField.required(1, "timestamp", Types.TimestampType.withZone());
  private static final Types.NestedField FILE =
      Types.NestedField.required(2, "file", Types.StringType.get());
  private static final Types.NestedField PROPERTIES =
      Types.NestedField.optional(
          6,
          "properties",
          Types.MapType.ofRequired(7, 8, Types.StringType.get(), Types.StringType.get()));

  private static final Schema METADATA_LOG_ENTRIES_SCHEMA =
      new Schema(
          TIMESTAMP,
          FILE,
          Types.NestedField.optional(3, "latest_snapshot_id", Types.LongType.get()),
          Types.NestedField.optional(4, "latest_schema_id", Types.IntegerType.get()),
          Types.NestedField.optional(5, "latest_sequence_number", Types.LongType.get()),
          PROPERTIES);

  // Reused subset struct for pre-filtering entries without rebuilding it per task.
  private static final Types.StructType ENTRY_STRUCT = Types.StructType.of(TIMESTAMP, FILE);

  MetadataLogEntriesTable(Table table) {
    this(table, table.name() + ".metadata_log_entries");
  }

  MetadataLogEntriesTable(Table table, String name) {
    super(table, name);
  }

  @Override
  MetadataTableType metadataTableType() {
    return MetadataTableType.METADATA_LOG_ENTRIES;
  }

  @Override
  public TableScan newScan() {
    return new MetadataLogScan(table());
  }

  @Override
  public Schema schema() {
    return METADATA_LOG_ENTRIES_SCHEMA;
  }

  private DataTask task(StaticTableScan scan) {
    TableMetadata current = table().operations().current();
    List<TableMetadata.MetadataLogEntry> metadataLogEntries =
        Lists.newArrayList(current.previousFiles().listIterator());
    metadataLogEntries.add(
        new TableMetadata.MetadataLogEntry(
            current.lastUpdatedMillis(), current.metadataFileLocation()));

    // Pre-filter log entries using file and timestamp predicates before loading properties.
    Expression entryFilter =
        ExpressionUtil.extractByIdInclusive(
            scan.filter(), schema(), scan.isCaseSensitive(), TIMESTAMP.fieldId(), FILE.fieldId());
    if (entryFilter != Expressions.alwaysTrue()) {
      Evaluator evaluator = new Evaluator(ENTRY_STRUCT, entryFilter, scan.isCaseSensitive());
      metadataLogEntries.removeIf(
          entry ->
              !evaluator.eval(StaticDataTask.Row.of(entry.timestampMillis() * 1000, entry.file())));
    }

    FileIO io = table().io();
    Schema projectedSchema = scan.schema();
    boolean shouldLoadProperties = projectedSchema.findField(PROPERTIES.fieldId()) != null;
    ConcurrentMap<String, Map<String, String>> propertiesByMetadataFile = Maps.newConcurrentMap();

    // Reuse current metadata properties and load only matching historical files.
    if (shouldLoadProperties && !metadataLogEntries.isEmpty()) {
      propertiesByMetadataFile.put(current.metadataFileLocation(), current.properties());

      List<TableMetadata.MetadataLogEntry> historicalEntries = Lists.newArrayList();
      for (TableMetadata.MetadataLogEntry entry : metadataLogEntries) {
        if (!current.metadataFileLocation().equals(entry.file())) {
          historicalEntries.add(entry);
        }
      }

      if (!historicalEntries.isEmpty()) {
        Tasks.Builder<TableMetadata.MetadataLogEntry> propertyLoadTasks =
            Tasks.foreach(historicalEntries).stopOnFailure();
        if (scan.shouldPlanWithExecutor()) {
          propertyLoadTasks.executeWith(scan.planExecutor());
        }

        propertyLoadTasks.run(
            metadataLogEntry -> {
              String location =
                  current.formatVersion() >= 4
                      ? LocationUtil.resolveLocation(current.location(), metadataLogEntry.file())
                      : metadataLogEntry.file();
              Map<String, String> properties = loadTableProperties(location, io);
              if (properties != null) {
                propertiesByMetadataFile.put(metadataLogEntry.file(), properties);
              }
            });
      }
    }

    return StaticDataTask.of(
        io.newInputFile(current.metadataFileLocation()),
        schema(),
        projectedSchema,
        metadataLogEntries,
        metadataLogEntry ->
            MetadataLogEntriesTable.metadataLogEntryToRow(
                metadataLogEntry, table(), propertiesByMetadataFile.get(metadataLogEntry.file())));
  }

  private class MetadataLogScan extends StaticTableScan {
    MetadataLogScan(Table table) {
      super(
          table,
          METADATA_LOG_ENTRIES_SCHEMA,
          MetadataTableType.METADATA_LOG_ENTRIES,
          MetadataLogEntriesTable.this::task);
    }

    MetadataLogScan(Table table, TableScanContext context) {
      super(
          table,
          METADATA_LOG_ENTRIES_SCHEMA,
          MetadataTableType.METADATA_LOG_ENTRIES,
          MetadataLogEntriesTable.this::task,
          context);
    }

    @Override
    protected TableScan newRefinedScan(Table table, Schema schema, TableScanContext context) {
      return new MetadataLogScan(table, context);
    }

    @Override
    public CloseableIterable<FileScanTask> planFiles() {
      return CloseableIterable.withNoopClose(MetadataLogEntriesTable.this.task(this));
    }
  }

  private static StaticDataTask.Row metadataLogEntryToRow(
      TableMetadata.MetadataLogEntry metadataLogEntry,
      Table table,
      Map<String, String> properties) {
    Long latestSnapshotId = null;
    Snapshot latestSnapshot = null;
    try {
      latestSnapshotId = SnapshotUtil.snapshotIdAsOfTime(table, metadataLogEntry.timestampMillis());
      latestSnapshot = table.snapshot(latestSnapshotId);
    } catch (IllegalArgumentException ignored) {
      // implies this metadata file was created at table creation
    }

    return StaticDataTask.Row.of(
        metadataLogEntry.timestampMillis() * 1000,
        metadataLogEntry.file(),
        // latest snapshot in this file corresponding to the log entry
        latestSnapshotId,
        latestSnapshot != null ? latestSnapshot.schemaId() : null,
        latestSnapshot != null ? latestSnapshot.sequenceNumber() : null,
        properties);
  }

  private static Map<String, String> loadTableProperties(String location, FileIO io) {
    try {
      return TableMetadataParser.read(io, location).properties();
    } catch (NotFoundException e) {
      // Preserve access to the metadata log when a historical file has been deleted.
      LOG.warn("Metadata file {} was not found, setting properties to null", location, e);
      return null;
    }
  }
}
