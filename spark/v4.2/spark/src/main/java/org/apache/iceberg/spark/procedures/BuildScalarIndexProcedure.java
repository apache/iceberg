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
package org.apache.iceberg.spark.procedures;

import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.input_file_name;
import static org.apache.spark.sql.functions.monotonically_increasing_id;
import static org.apache.spark.sql.functions.row_number;

import java.io.IOException;
import java.io.Serializable;
import java.io.UncheckedIOException;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SnapshotSummary;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.index.DataFileDictionary;
import org.apache.iceberg.index.IndexCatalog;
import org.apache.iceberg.index.IndexIdentifier;
import org.apache.iceberg.index.IndexMetadata;
import org.apache.iceberg.index.IndexSnapshot;
import org.apache.iceberg.index.LeafFileEntry;
import org.apache.iceberg.index.LeafFileMetadata;
import org.apache.iceberg.index.LeafFileWriter;
import org.apache.iceberg.index.ScalarIndexCommitter;
import org.apache.iceberg.index.TrackingFileEntry;
import org.apache.iceberg.index.TrackingFileReader;
import org.apache.iceberg.index.TransformFunction;
import org.apache.iceberg.index.TransformFunctions;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableList;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableSet;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.relocated.com.google.common.collect.Sets;
import org.apache.iceberg.spark.IndexSnapshotUtil;
import org.apache.iceberg.spark.Spark3Util;
import org.apache.iceberg.spark.SparkIndexCatalogs;
import org.apache.iceberg.spark.SparkReadOptions;
import org.apache.iceberg.spark.procedures.SparkProcedures.ProcedureBuilder;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.PropertyUtil;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.api.java.function.MapPartitionsFunction;
import org.apache.spark.broadcast.Broadcast;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.api.java.UDF1;
import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.connector.catalog.Identifier;
import org.apache.spark.sql.connector.catalog.TableCatalog;
import org.apache.spark.sql.connector.catalog.procedures.BoundProcedure;
import org.apache.spark.sql.connector.catalog.procedures.ProcedureParameter;
import org.apache.spark.sql.connector.read.Scan;
import org.apache.spark.sql.expressions.UserDefinedFunction;
import org.apache.spark.sql.expressions.Window;
import org.apache.spark.sql.functions;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.Metadata;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.unsafe.types.UTF8String;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * A procedure that builds a SCALAR index on one or more key columns.
 *
 * <p>Builds the index by reading the source table, computing each row's position within its source
 * file (before any shuffle, so file-scan order is preserved), computing the transform value (the
 * HASH bucket, the key value itself for IDENTITY, or the Z-order value of all key columns for
 * ZORDER), sorting by {@code (transform_value, key_value)}, and writing one leaf file per resulting
 * Spark partition. Commits the result through {@link ScalarIndexCommitter} into a session-scoped
 * {@link IndexCatalog} ({@link SparkIndexCatalogs}) -- see that class's javadoc for the persistence
 * limitation this implies.
 *
 * <p>Key columns must be string, int or long. {@code HASH} and {@code IDENTITY} take exactly one
 * key column; {@code IDENTITY} additionally requires a numeric (long or int) key column, since the
 * transform value is a {@code long} and a string cannot be cast to one meaningfully. {@code ZORDER}
 * builds a composite index over several key columns.
 *
 * <p>Each entry records the row's position in its source file unless {@code include-position} is
 * {@code false}. Nothing needs the position to find the data files that may hold a key, so leaving
 * it out makes the index smaller and the build faster. Pass the option on incremental builds too.
 *
 * <p>Leaf files are compressed with gzip unless {@code leaf.compression-codec} names another codec
 * ({@code zstd}, {@code snappy} or {@code uncompressed}). Readers need the codec's library: gzip is
 * always available, zstd needs the zstd library on the reader's classpath.
 *
 * <p>The number of leaf files is derived from the table's record count, aiming for about 64 MiB
 * each (option {@code target-leaf-file-size-bytes}). Option {@code target-leaf-files} sets the
 * count directly.
 *
 * <p>Defaults to a full rebuild -- reading the entire source table and rewriting every leaf file --
 * every time it is called. Passing {@code options => map('mode', 'incremental')} builds only the
 * leaf files for data files added since the existing index's last snapshot, appending them to the
 * existing leaf files rather than rewriting everything (the append-only option from Huaxin Gao's
 * Primary Key Index for Apache Iceberg proposal, Section 7.2). Falls back to a full rebuild if
 * there is no existing index to build on incrementally, or if anything about determining the added
 * files fails (for example, a compaction/rewrite happened since the index was last built -- see
 * {@link org.apache.iceberg.spark.IndexSnapshotUtil#addedFilePathsSince}).
 */
class BuildScalarIndexProcedure extends BaseProcedure {

  static final String NAME = "build_scalar_index";

  private static final String INDEX_TYPE = "scalar";

  static final String TARGET_LEAF_FILES_OPTION = "target-leaf-files";
  static final String TARGET_LEAF_FILE_SIZE_OPTION = "target-leaf-file-size-bytes";
  static final String INCLUDE_POSITION_OPTION = "include-position";
  static final String LEAF_COMPRESSION_CODEC_OPTION = "leaf.compression-codec";
  // "id" stores a data file ID per leaf entry plus a data file dictionary per snapshot
  static final String LEAF_FILE_REFERENCE_OPTION = "leaf.file-reference";
  static final String FILE_REFERENCE_PATH = "path";
  static final String FILE_REFERENCE_ID = "id";
  static final Set<String> SUPPORTED_LEAF_COMPRESSION_CODECS =
      ImmutableSet.of("gzip", "zstd", "snappy", "uncompressed");
  static final int DEFAULT_TARGET_LEAF_FILES = 4;
  static final long DEFAULT_TARGET_LEAF_FILE_SIZE_BYTES = 64L * 1024 * 1024;
  // Deliberately above the measured 19-23 bytes per entry, so leaf files come out smaller than the
  // target size rather than larger.
  static final long ESTIMATED_ENTRY_SIZE_BYTES = 32L;
  static final long MAX_DERIVED_LEAF_FILES = 100_000L;
  private static final Logger LOG = LoggerFactory.getLogger(BuildScalarIndexProcedure.class);

  private static final ProcedureParameter TABLE_PARAM =
      requiredInParameter("table", DataTypes.StringType);
  private static final ProcedureParameter COLUMNS_PARAM =
      requiredInParameter("columns", STRING_ARRAY);
  private static final ProcedureParameter TRANSFORM_PARAM =
      requiredInParameter("transform", DataTypes.StringType);
  private static final ProcedureParameter OPTIONS_PARAM =
      optionalInParameter("options", STRING_MAP);

  private static final ProcedureParameter[] PARAMETERS =
      new ProcedureParameter[] {TABLE_PARAM, COLUMNS_PARAM, TRANSFORM_PARAM, OPTIONS_PARAM};

  private static final StructType OUTPUT_TYPE =
      new StructType(
          new StructField[] {
            new StructField("index_location", DataTypes.StringType, false, Metadata.empty()),
            new StructField("leaf_file_count", DataTypes.IntegerType, false, Metadata.empty()),
            new StructField("record_count", DataTypes.LongType, false, Metadata.empty())
          });

  public static ProcedureBuilder builder() {
    return new BaseProcedure.Builder<BuildScalarIndexProcedure>() {
      @Override
      protected BuildScalarIndexProcedure doBuild() {
        return new BuildScalarIndexProcedure(tableCatalog());
      }
    };
  }

  private BuildScalarIndexProcedure(TableCatalog tableCatalog) {
    super(tableCatalog);
  }

  @Override
  public BoundProcedure bind(StructType inputType) {
    return this;
  }

  @Override
  public ProcedureParameter[] parameters() {
    return PARAMETERS;
  }

  @Override
  public Iterator<Scan> call(InternalRow args) {
    ProcedureInput input = new ProcedureInput(spark(), tableCatalog(), PARAMETERS, args);
    Identifier tableIdent = input.ident(TABLE_PARAM);
    String[] columns = input.asStringArray(COLUMNS_PARAM);
    String transformName = input.asString(TRANSFORM_PARAM);
    Map<String, String> options = input.asStringMap(OPTIONS_PARAM, ImmutableMap.of());

    Preconditions.checkArgument(
        columns != null && columns.length >= 1,
        "build_scalar_index requires at least one key column, got: %s",
        columns == null ? 0 : columns.length);
    List<String> keyColumnNames = ImmutableList.copyOf(columns);

    return withIcebergTable(
        tableIdent,
        table -> {
          BuildResult result =
              buildAndCommit(tableIdent, table, keyColumnNames, transformName, options);
          return asScanIterator(OUTPUT_TYPE, toOutputRows(result));
        });
  }

  private BuildResult buildAndCommit(
      Identifier tableIdent,
      Table table,
      List<String> keyColumnNames,
      String transformName,
      Map<String, String> options) {
    Schema schema = table.schema();
    List<Types.NestedField> keyFields = Lists.newArrayListWithExpectedSize(keyColumnNames.size());
    for (String keyColumnName : keyColumnNames) {
      Types.NestedField keyField = schema.findField(keyColumnName);
      Preconditions.checkArgument(
          keyField != null, "Column '%s' does not exist in table schema", keyColumnName);
      keyFields.add(keyField);
    }

    boolean anyPartitionColumn =
        keyFields.stream()
            .anyMatch(
                keyField ->
                    table.spec().fields().stream()
                        .anyMatch(f -> f.sourceId() == keyField.fieldId()));
    if (anyPartitionColumn) {
      // Open Question 5 in the design doc: should this be rejected outright rather than just
      // warned about? Warning for now, not rejecting -- partitioning already provides some
      // pruning for such a column, making a SCALAR index here redundant overhead rather than
      // wrong, and the index's own "always advisory" guarantee holds regardless.
      LOG.warn(
          "Building a SCALAR index whose key columns {} include a partition column on table {} -- "
              + "partitioning already provides pruning for it, so this index is likely redundant "
              + "overhead",
          keyColumnNames,
          table.name());
    }

    String upperTransform = transformName.toUpperCase(Locale.ROOT);
    Column transformValueCol = transformValueColumn(upperTransform, keyFields, options);

    // Derived from the core Table's own name, not the Spark catalog Identifier -- must match
    // exactly how SparkScanBuilder derives it on the read side, or indexExists() there silently
    // and permanently returns false.
    TableIdentifier icebergTableIdent = TableIdentifier.parse(table.name());
    IndexIdentifier indexIdent =
        IndexIdentifier.of(icebergTableIdent, String.join("_", keyColumnNames) + "_idx");
    IndexCatalog catalog = SparkIndexCatalogs.get().catalogFor(table);

    IndexMetadata existing = catalog.indexExists(indexIdent) ? catalog.loadIndex(indexIdent) : null;
    String fileReference = fileReference(options, existing);
    boolean sameFileReference =
        existing == null || fileReference(existing.properties()).equals(fileReference);

    String mode = options.getOrDefault("mode", "full").toLowerCase(Locale.ROOT);
    if ("incremental".equals(mode) && existing != null && sameFileReference) {
      try {
        return buildIncremental(
            catalog,
            indexIdent,
            tableIdent,
            table,
            keyFields,
            upperTransform,
            transformValueCol,
            keyColumnNames,
            options);
      } catch (Exception e) {
        LOG.warn(
            "Incremental build failed for index {}, falling back to full rebuild: {}",
            indexIdent,
            e.getMessage());
      }
    }

    if (existing != null && !sameFileReference) {
      // A commit onto an existing index keeps its metadata, so an index whose leaf entries refer
      // to data files the other way is replaced instead of updated.
      LOG.info(
          "Index {} refers to data files by {}, replacing it with one that refers to them by {}",
          indexIdent,
          fileReference(existing.properties()),
          fileReference);
      catalog.dropIndex(indexIdent);
    }

    return buildFull(
        catalog,
        indexIdent,
        tableIdent,
        table,
        keyFields,
        upperTransform,
        transformValueCol,
        keyColumnNames,
        options,
        fileReference);
  }

  private BuildResult buildFull(
      IndexCatalog catalog,
      IndexIdentifier indexIdent,
      Identifier tableIdent,
      Table table,
      List<Types.NestedField> keyFields,
      String upperTransform,
      Column transformValueCol,
      List<String> keyColumnNames,
      Map<String, String> options,
      String fileReference) {
    Preconditions.checkArgument(
        table.currentSnapshot() != null, "Cannot build an index on a table without snapshots");
    // Read exactly the snapshot recorded as the index's source snapshot: a pruned scan trusts the
    // index to cover every row of that snapshot, so a concurrent commit must not leak in here.
    long sourceSnapshotId = table.currentSnapshot().snapshotId();
    String tableName = Spark3Util.quotedFullIdentifier(tableCatalog().name(), tableIdent);
    Dataset<Row> sourceDf =
        spark()
            .read()
            .option(SparkReadOptions.VERSION_AS_OF, String.valueOf(sourceSnapshotId))
            .table(tableName);

    int targetLeafFiles = leafFileCount(options, totalRecords(table));
    String indexLocation =
        options.getOrDefault(
            "location",
            stripTrailingSlash(table.location())
                + "/index/"
                + String.join("_", keyColumnNames)
                + "_idx");
    String leafDataLocation = indexLocation + "/data";
    FileIO io = table.io();

    boolean fileIds = FILE_REFERENCE_ID.equals(fileReference);
    List<String> dataFilePaths = fileIds ? dataFilePaths(table, sourceSnapshotId) : null;
    String dictionary = fileIds ? writeDictionary(io, indexLocation, dataFilePaths) : null;
    List<LeafFileWriteResult> writeResults =
        buildLeafFiles(
            sourceDf,
            keyColumnNames,
            transformValueCol,
            keyFields,
            io,
            leafDataLocation,
            targetLeafFiles,
            leafWriteOptions(options, dataFilePaths));
    List<LeafFileMetadata> leafFiles = toLeafFileMetadata(writeResults);

    Preconditions.checkArgument(
        !leafFiles.isEmpty(),
        "build_scalar_index produced no leaf files -- source table is empty?");

    ScalarIndexCommitter committer = new ScalarIndexCommitter(catalog, io);
    committer.commit(
        indexIdent,
        table.uuid().toString(),
        sourceSnapshotId,
        INDEX_TYPE,
        upperTransform,
        keyColumnIds(keyFields),
        ImmutableList.of(),
        // The default is not written, so path-based indexes keep their metadata unchanged
        fileIds
            ? ImmutableMap.of(LEAF_FILE_REFERENCE_OPTION, FILE_REFERENCE_ID)
            : ImmutableMap.of(),
        indexLocation,
        leafFiles,
        dictionary,
        fileIds ? dataFilePaths.size() : null);

    return new BuildResult(indexLocation, leafFiles.size(), sumRecordCount(leafFiles));
  }

  /**
   * Builds only the leaf files for data files added to the table since the existing index's last
   * snapshot, and appends them to the existing leaf files rather than rewriting everything -- the
   * append-only option from Huaxin Gao's Primary Key Index for Apache Iceberg proposal (Section
   * 7.2). Stale entries (e.g. from rows since updated or deleted) are not removed here; a full
   * rebuild is what cleans those up, matching that same proposal's recommendation.
   *
   * <p>Throws (letting {@link #buildAndCommit} fall back to a full rebuild) if the existing index's
   * key column doesn't match, has no committed snapshot, or if {@link
   * IndexSnapshotUtil#addedFilePathsSince} can't safely determine the added files (for example, a
   * compaction/rewrite happened since the index was last built).
   */
  private BuildResult buildIncremental(
      IndexCatalog catalog,
      IndexIdentifier indexIdent,
      Identifier tableIdent,
      Table table,
      List<Types.NestedField> keyFields,
      String upperTransform,
      Column transformValueCol,
      List<String> keyColumnNames,
      Map<String, String> options) {
    Preconditions.checkArgument(
        table.currentSnapshot() != null, "Cannot incrementally build an index on an empty table");

    IndexMetadata existing = catalog.loadIndex(indexIdent);
    Preconditions.checkArgument(
        existing.keyColumnIds().equals(keyColumnIds(keyFields)),
        "Existing index %s is on different key columns; incremental build requires the same"
            + " key columns",
        indexIdent);
    IndexSnapshot existingSnapshot = existing.currentSnapshot();
    Preconditions.checkArgument(
        existingSnapshot != null,
        "Existing index %s has no committed snapshot to build on incrementally",
        indexIdent);

    long currentTableSnapshotId = table.currentSnapshot().snapshotId();
    long sourceTableSnapshotId = existingSnapshot.sourceTableSnapshotId();
    FileIO io = table.io();

    List<LeafFileMetadata> existingLeafFiles =
        TrackingFileReader.readAll(io.newInputFile(existingSnapshot.trackingFile())).stream()
            .map(BuildScalarIndexProcedure::toLeafFileMetadata)
            .collect(Collectors.toList());

    ScalarIndexCommitter committer = new ScalarIndexCommitter(catalog, io);
    boolean fileIds = FILE_REFERENCE_ID.equals(fileReference(existing.properties()));
    Preconditions.checkArgument(
        !fileIds || existingSnapshot.dataFileDictionary() != null,
        "Existing index %s uses file IDs but its snapshot has no data file dictionary",
        indexIdent);

    if (sourceTableSnapshotId == currentTableSnapshotId) {
      // Already fresh -- nothing new to index. Commit is a no-op in effect (same leaf files,
      // same source snapshot), so just report the existing state back rather than churn a new
      // index snapshot for no reason.
      return new BuildResult(
          existing.location(), existingLeafFiles.size(), sumRecordCount(existingLeafFiles));
    }

    Set<String> addedFilePaths =
        IndexSnapshotUtil.addedFilePathsSince(table, sourceTableSnapshotId, currentTableSnapshotId);

    if (addedFilePaths.isEmpty()) {
      // No new data files since the index was last built -- just refresh the snapshot pointer,
      // no new leaf files needed.
      committer.commit(
          indexIdent,
          table.uuid().toString(),
          currentTableSnapshotId,
          INDEX_TYPE,
          upperTransform,
          keyColumnIds(keyFields),
          ImmutableList.of(),
          existing.properties(),
          existing.location(),
          existingLeafFiles,
          existingSnapshot.dataFileDictionary(),
          existingSnapshot.dataFileCount());
      return new BuildResult(
          existing.location(), existingLeafFiles.size(), sumRecordCount(existingLeafFiles));
    }

    String tableName = Spark3Util.quotedFullIdentifier(tableCatalog().name(), tableIdent);
    Dataset<Row> newRowsDf =
        spark()
            .read()
            .option(SparkReadOptions.VERSION_AS_OF, String.valueOf(currentTableSnapshotId))
            .table(tableName)
            .filter(input_file_name().isInCollection(addedFilePaths));

    int targetLeafFiles = leafFileCount(options, addedRecords(table, existingLeafFiles));
    String leafDataLocation = existing.location() + "/data";

    // Existing IDs never change: new data files get the next IDs in a new dictionary
    List<String> dataFilePaths = null;
    String dictionary = null;
    if (fileIds) {
      dataFilePaths =
          Lists.newArrayList(
              DataFileDictionary.read(io.newInputFile(existingSnapshot.dataFileDictionary())));
      Set<String> known = Sets.newHashSet(dataFilePaths);
      addedFilePaths.stream()
          .filter(path -> !known.contains(path))
          .sorted()
          .forEach(dataFilePaths::add);
      dictionary = writeDictionary(io, existing.location(), dataFilePaths);
    }

    List<LeafFileWriteResult> newWriteResults =
        buildLeafFiles(
            newRowsDf,
            keyColumnNames,
            transformValueCol,
            keyFields,
            io,
            leafDataLocation,
            targetLeafFiles,
            leafWriteOptions(options, dataFilePaths));
    List<LeafFileMetadata> newLeafFiles = toLeafFileMetadata(newWriteResults);
    Preconditions.checkArgument(
        !newLeafFiles.isEmpty(),
        "Incremental build found added files but produced no leaf files -- this should not happen");

    List<LeafFileMetadata> allLeafFiles = Lists.newArrayList(existingLeafFiles);
    allLeafFiles.addAll(newLeafFiles);

    committer.commit(
        indexIdent,
        table.uuid().toString(),
        currentTableSnapshotId,
        INDEX_TYPE,
        upperTransform,
        keyColumnIds(keyFields),
        ImmutableList.of(),
        existing.properties(),
        existing.location(),
        allLeafFiles,
        dictionary,
        fileIds ? dataFilePaths.size() : null);

    return new BuildResult(existing.location(), allLeafFiles.size(), sumRecordCount(allLeafFiles));
  }

  /** The requested leaf file reference; without the option, an existing index keeps its own. */
  static String fileReference(Map<String, String> options, IndexMetadata existing) {
    String requested = options.get(LEAF_FILE_REFERENCE_OPTION);
    if (requested == null) {
      return existing != null ? fileReference(existing.properties()) : FILE_REFERENCE_PATH;
    }

    String normalized = requested.toLowerCase(Locale.ROOT);
    Preconditions.checkArgument(
        FILE_REFERENCE_PATH.equals(normalized) || FILE_REFERENCE_ID.equals(normalized),
        "Invalid %s: %s (expected %s or %s)",
        LEAF_FILE_REFERENCE_OPTION,
        requested,
        FILE_REFERENCE_PATH,
        FILE_REFERENCE_ID);
    return normalized;
  }

  private static String fileReference(Map<String, String> properties) {
    return properties
        .getOrDefault(LEAF_FILE_REFERENCE_OPTION, FILE_REFERENCE_PATH)
        .toLowerCase(Locale.ROOT);
  }

  /**
   * The snapshot's data file paths, sorted so that file IDs are deterministic. The paths are the
   * ones planning reports, which are also what the build reads through input_file_name().
   */
  private static List<String> dataFilePaths(Table table, long snapshotId) {
    Set<String> paths = Sets.newTreeSet();
    try (CloseableIterable<FileScanTask> tasks =
        table.newScan().useSnapshot(snapshotId).planFiles()) {
      tasks.forEach(task -> paths.add(task.file().location()));
    } catch (IOException e) {
      throw new UncheckedIOException("Failed to list the data files of snapshot " + snapshotId, e);
    }

    return ImmutableList.copyOf(paths);
  }

  private static String writeDictionary(FileIO io, String indexLocation, List<String> paths) {
    String location =
        stripTrailingSlash(indexLocation) + "/metadata/data-files-" + UUID.randomUUID() + ".avro";
    DataFileDictionary.write(io.newOutputFile(location), paths);
    return location;
  }

  private LeafWriteOptions leafWriteOptions(
      Map<String, String> options, List<String> dataFilePaths) {
    LeafWriteOptions writeOptions = LeafWriteOptions.from(options);
    if (dataFilePaths == null) {
      return writeOptions;
    }

    Map<String, Integer> fileIds = Maps.newHashMapWithExpectedSize(dataFilePaths.size());
    for (int id = 0; id < dataFilePaths.size(); id++) {
      fileIds.put(dataFilePaths.get(id), id);
    }

    // Broadcast once instead of shipping the map with every leaf write task
    JavaSparkContext sparkContext = JavaSparkContext.fromSparkContext(spark().sparkContext());
    return writeOptions.withFileIds(sparkContext.broadcast(fileIds));
  }

  private static List<Integer> keyColumnIds(List<Types.NestedField> keyFields) {
    return keyFields.stream().map(Types.NestedField::fieldId).collect(Collectors.toList());
  }

  /**
   * Parquet row-group size for leaf files. Defaults small ({@link
   * LeafFileWriter#DEFAULT_ROW_GROUP_SIZE_BYTES}) so point/range lookups prune to a tight slice;
   * override with the {@code leaf.row-group-size-bytes} build option.
   */
  private static long leafRowGroupSizeBytes(Map<String, String> options) {
    return Long.parseLong(
        options.getOrDefault(
            "leaf.row-group-size-bytes",
            Long.toString(LeafFileWriter.DEFAULT_ROW_GROUP_SIZE_BYTES)));
  }

  /**
   * The compression codec for leaf files, lower case, or null to use the Parquet writer's default
   * (gzip).
   */
  static String leafCompressionCodec(Map<String, String> options) {
    String codec = options.get(LEAF_COMPRESSION_CODEC_OPTION);
    if (codec == null) {
      return null;
    }

    String normalized = codec.toLowerCase(Locale.ROOT);
    Preconditions.checkArgument(
        SUPPORTED_LEAF_COMPRESSION_CODECS.contains(normalized),
        "Unsupported %s: %s (supported: %s)",
        LEAF_COMPRESSION_CODEC_OPTION,
        codec,
        SUPPORTED_LEAF_COMPRESSION_CODECS);
    return normalized;
  }

  /** How leaf files are written. Serializable because the Spark write closure captures it. */
  static final class LeafWriteOptions implements Serializable {
    private final long rowGroupSizeBytes;
    private final boolean includePosition;
    private final String compressionCodec;
    // Data file path to file ID; null when entries store paths
    private final Broadcast<Map<String, Integer>> fileIds;

    private LeafWriteOptions(
        long rowGroupSizeBytes,
        boolean includePosition,
        String compressionCodec,
        Broadcast<Map<String, Integer>> fileIds) {
      this.rowGroupSizeBytes = rowGroupSizeBytes;
      this.includePosition = includePosition;
      this.compressionCodec = compressionCodec;
      this.fileIds = fileIds;
    }

    static LeafWriteOptions from(Map<String, String> options) {
      return new LeafWriteOptions(
          leafRowGroupSizeBytes(options),
          PropertyUtil.propertyAsBoolean(options, INCLUDE_POSITION_OPTION, true),
          leafCompressionCodec(options),
          null);
    }

    LeafWriteOptions withFileIds(Broadcast<Map<String, Integer>> ids) {
      return new LeafWriteOptions(rowGroupSizeBytes, includePosition, compressionCodec, ids);
    }
  }

  /**
   * Computes position/transform-value/leaf-file assignment and writes leaf files for {@code
   * sourceDf}'s rows, shared between {@link #buildFull} (the whole source table) and {@link
   * #buildIncremental} (only newly added rows).
   */
  private List<LeafFileWriteResult> buildLeafFiles(
      Dataset<Row> sourceDf,
      List<String> keyColumnNames,
      Column transformValueCol,
      List<Types.NestedField> keyFields,
      FileIO io,
      String leafDataLocation,
      int targetLeafFiles,
      LeafWriteOptions writeOptions) {
    int dimensions = keyColumnNames.size();
    // Select each key column as __key_0..__key_{n-1}, plus the source file path.
    Column[] selected = new Column[dimensions + 1];
    for (int i = 0; i < dimensions; i++) {
      selected[i] = col(keyColumnNames.get(i)).as("__key_" + i);
    }
    selected[dimensions] = input_file_name().as("__source_file_path");

    Dataset<Row> projected = sourceDf.select(selected);
    Dataset<Row> withPosition = writeOptions.includePosition ? addPosition(projected) : projected;

    Dataset<Row> withTransform = withPosition.withColumn("__transform_value", transformValueCol);

    // Sort by (transform_value, key_0..key_{n-1}) for non-overlapping, binary-searchable leaves.
    Column[] sortColumns = new Column[dimensions + 1];
    sortColumns[0] = col("__transform_value");
    for (int i = 0; i < dimensions; i++) {
      sortColumns[i + 1] = col("__key_" + i);
    }
    Dataset<Row> sorted =
        withTransform
            .repartitionByRange(targetLeafFiles, col("__transform_value"))
            .sortWithinPartitions(sortColumns);

    return sorted
        .mapPartitions(
            (MapPartitionsFunction<Row, LeafFileWriteResult>)
                rows -> writeLeafFilePartition(rows, io, keyFields, leafDataLocation, writeOptions),
            Encoders.javaSerialization(LeafFileWriteResult.class))
        .collectAsList();
  }

  /**
   * Adds each row's position within its source file. It is computed before any shuffle, so it
   * reflects physical file-scan order. row_number() returns IntegerType, not LongType, so it is
   * cast explicitly: reading an Integer-backed column via row.getAs() with an inferred Long type
   * throws ClassCastException at runtime, not a compile error, so this must be fixed at the source.
   */
  private static Dataset<Row> addPosition(Dataset<Row> rows) {
    return rows.withColumn(
        "__position",
        row_number()
            .over(Window.partitionBy("__source_file_path").orderBy(monotonically_increasing_id()))
            .minus(1)
            .cast(DataTypes.LongType));
  }

  private static List<LeafFileMetadata> toLeafFileMetadata(List<LeafFileWriteResult> writeResults) {
    List<LeafFileMetadata> leafFiles = Lists.newArrayList();
    for (LeafFileWriteResult r : writeResults) {
      leafFiles.add(
          new LeafFileMetadata(
              r.path,
              "parquet",
              r.recordCount,
              r.sizeBytes,
              r.transformValueMin,
              r.transformValueMax));
    }
    return leafFiles;
  }

  private static LeafFileMetadata toLeafFileMetadata(TrackingFileEntry entry) {
    return new LeafFileMetadata(
        entry.location(),
        entry.fileFormat(),
        entry.recordCount(),
        entry.fileSizeInBytes(),
        entry.transformValueLowerBound(),
        entry.transformValueUpperBound());
  }

  /**
   * The number of leaf files to write. An explicit {@code target-leaf-files} always wins. Otherwise
   * enough files are written for {@code records} entries to come to about {@code
   * target-leaf-file-size-bytes} each (default 64 MiB), and never fewer than the default of 4. The
   * size is bounded, not the count, because a leaf file's footer grows with its size and a very
   * large leaf is slow to open.
   *
   * @param records the number of entries to index, or null when unknown
   */
  static int leafFileCount(Map<String, String> options, Long records) {
    String explicit = options.get(TARGET_LEAF_FILES_OPTION);
    if (explicit != null) {
      int count = Integer.parseInt(explicit);
      Preconditions.checkArgument(
          count > 0, "%s must be positive, got: %s", TARGET_LEAF_FILES_OPTION, count);
      return count;
    }

    long targetBytes =
        Long.parseLong(
            options.getOrDefault(
                TARGET_LEAF_FILE_SIZE_OPTION, Long.toString(DEFAULT_TARGET_LEAF_FILE_SIZE_BYTES)));
    Preconditions.checkArgument(
        targetBytes > 0, "%s must be positive, got: %s", TARGET_LEAF_FILE_SIZE_OPTION, targetBytes);
    if (records == null) {
      return DEFAULT_TARGET_LEAF_FILES;
    }

    long derived = (records * ESTIMATED_ENTRY_SIZE_BYTES + targetBytes - 1) / targetBytes;
    Preconditions.checkArgument(
        derived <= MAX_DERIVED_LEAF_FILES,
        "%s=%s would write %s leaf files for %s entries; use a larger value or set %s",
        TARGET_LEAF_FILE_SIZE_OPTION,
        targetBytes,
        derived,
        records,
        TARGET_LEAF_FILES_OPTION);
    return (int) Math.max(DEFAULT_TARGET_LEAF_FILES, derived);
  }

  /** The table's record count from the snapshot summary, or null when it is not recorded. */
  private static Long totalRecords(Table table) {
    Snapshot snapshot = table.currentSnapshot();
    if (snapshot == null || snapshot.summary() == null) {
      return null;
    }

    return PropertyUtil.propertyAsNullableLong(
        snapshot.summary(), SnapshotSummary.TOTAL_RECORDS_PROP);
  }

  /**
   * Estimates the records added since the index was built: the table's record count less the
   * entries the index already holds. Null when the table's record count is unknown.
   */
  private static Long addedRecords(Table table, List<LeafFileMetadata> existingLeafFiles) {
    Long total = totalRecords(table);
    return total == null ? null : Math.max(0L, total - sumRecordCount(existingLeafFiles));
  }

  private static long sumRecordCount(List<LeafFileMetadata> leafFiles) {
    long total = 0;
    for (LeafFileMetadata leafFile : leafFiles) {
      total += leafFile.recordCount();
    }
    return total;
  }

  private Column transformValueColumn(
      String upperTransform, List<Types.NestedField> keyFields, Map<String, String> options) {
    // Key columns are aliased __key_0..__key_{n-1} by buildLeafFiles' earlier .select(); the
    // original column names no longer exist in the DataFrame's schema by the time this runs.
    for (Types.NestedField keyField : keyFields) {
      Type.TypeID typeId = keyField.type().typeId();
      Preconditions.checkArgument(
          typeId == Type.TypeID.STRING
              || typeId == Type.TypeID.LONG
              || typeId == Type.TypeID.INTEGER,
          "SCALAR index key column '%s' must be string, int, or long, got: %s",
          keyField.name(),
          keyField.type());
    }

    if ("IDENTITY".equals(upperTransform)) {
      Preconditions.checkArgument(
          keyFields.size() == 1,
          "IDENTITY transform requires exactly one key column, got: %s",
          keyFields.size());
      Type.TypeID keyType = keyFields.get(0).type().typeId();
      Preconditions.checkArgument(
          keyType == Type.TypeID.LONG || keyType == Type.TypeID.INTEGER,
          "IDENTITY transform requires a numeric (long or int) key column, got: %s",
          keyFields.get(0).type());
      return col("__key_0").cast(DataTypes.LongType);
    }

    if ("HASH".equals(upperTransform)) {
      Preconditions.checkArgument(
          keyFields.size() == 1,
          "HASH transform requires exactly one key column, got: %s",
          keyFields.size());
    }

    TransformFunction transform = TransformFunctions.forName(upperTransform, options);
    // HASH (single column), ZORDER, and later HILBERT: compute the transform value from the key
    // column(s) via a struct + Row UDF, which preserves each column's own type. The transform
    // itself enforces its arity (HASH rejects more than one key column).
    int dimensions = keyFields.size();
    Column[] keyColumns = new Column[dimensions];
    for (int i = 0; i < dimensions; i++) {
      keyColumns[i] = col("__key_" + i);
    }
    UserDefinedFunction udf =
        functions.udf(
            (UDF1<Row, Long>) row -> transform.transform(rowToKeyValues(row, dimensions)),
            DataTypes.LongType);
    return udf.apply(functions.struct(keyColumns));
  }

  private static List<Object> rowToKeyValues(Row row, int dimensions) {
    List<Object> values = Lists.newArrayListWithExpectedSize(dimensions);
    for (int i = 0; i < dimensions; i++) {
      values.add(row.get(i));
    }
    return values;
  }

  private static Iterator<LeafFileWriteResult> writeLeafFilePartition(
      Iterator<Row> rows,
      FileIO io,
      List<Types.NestedField> keyFields,
      String leafDataLocation,
      LeafWriteOptions writeOptions) {
    if (!rows.hasNext()) {
      return Collections.emptyIterator();
    }

    int dimensions = keyFields.size();
    String path = leafDataLocation + "/leaf-" + UUID.randomUUID() + ".parquet";
    long recordCount = 0;
    long tvMin = Long.MAX_VALUE;
    long tvMax = Long.MIN_VALUE;

    try (LeafFileWriter writer =
        new LeafFileWriter(
            io.newOutputFile(path),
            keyFields,
            writeOptions.rowGroupSizeBytes,
            writeOptions.includePosition,
            writeOptions.compressionCodec,
            writeOptions.fileIds != null)) {
      Map<String, Integer> fileIds =
          writeOptions.fileIds != null ? writeOptions.fileIds.value() : null;
      while (rows.hasNext()) {
        Row row = rows.next();
        List<Object> keyValues = Lists.newArrayListWithExpectedSize(dimensions);
        for (int i = 0; i < dimensions; i++) {
          keyValues.add(row.getAs("__key_" + i));
        }
        long transformValue = row.getAs("__transform_value");
        String sourceFilePath = row.getAs("__source_file_path");
        LeafFileEntry.Builder entry =
            LeafFileEntry.builder().keyValues(keyValues).transformValue(transformValue);
        if (fileIds != null) {
          Integer fileId = fileIds.get(sourceFilePath);
          // A path missing from the dictionary must fail the build, not write a wrong file ID
          Preconditions.checkState(
              fileId != null, "Data file %s is not in the data file dictionary", sourceFilePath);
          entry.fileId(fileId);
        } else {
          entry.filePath(sourceFilePath);
        }
        if (writeOptions.includePosition) {
          long position = row.getAs("__position");
          entry.position(position);
        }

        writer.add(entry.build());

        recordCount++;
        tvMin = Math.min(tvMin, transformValue);
        tvMax = Math.max(tvMax, transformValue);
      }
    }

    long sizeBytes = io.newInputFile(path).getLength();
    return Collections.singletonList(
            new LeafFileWriteResult(path, recordCount, sizeBytes, tvMin, tvMax))
        .iterator();
  }

  private static String stripTrailingSlash(String path) {
    return path.endsWith("/") ? path.substring(0, path.length() - 1) : path;
  }

  private InternalRow[] toOutputRows(BuildResult result) {
    InternalRow row =
        newInternalRow(
            UTF8String.fromString(result.indexLocation), result.leafFileCount, result.recordCount);
    return new InternalRow[] {row};
  }

  /**
   * Per-partition leaf-file write result, passed back to the driver via {@code
   * Encoders.javaSerialization} since it needs no further Spark-side column operations.
   */
  public static final class LeafFileWriteResult implements Serializable {
    private final String path;
    private final long recordCount;
    private final long sizeBytes;
    private final long transformValueMin;
    private final long transformValueMax;

    LeafFileWriteResult(
        String path,
        long recordCount,
        long sizeBytes,
        long transformValueMin,
        long transformValueMax) {
      this.path = path;
      this.recordCount = recordCount;
      this.sizeBytes = sizeBytes;
      this.transformValueMin = transformValueMin;
      this.transformValueMax = transformValueMax;
    }
  }

  private static final class BuildResult {
    private final String indexLocation;
    private final int leafFileCount;
    private final long recordCount;

    BuildResult(String indexLocation, int leafFileCount, long recordCount) {
      this.indexLocation = indexLocation;
      this.leafFileCount = leafFileCount;
      this.recordCount = recordCount;
    }
  }

  @Override
  public String name() {
    return NAME;
  }

  @Override
  public String description() {
    return "BuildScalarIndexProcedure";
  }
}
