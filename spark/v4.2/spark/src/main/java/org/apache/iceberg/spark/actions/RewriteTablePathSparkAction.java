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

import java.io.BufferedWriter;
import java.io.IOException;
import java.io.OutputStreamWriter;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.stream.Collectors;
import org.apache.iceberg.ContentFile;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileContent;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.ManifestContent;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.ManifestFiles;
import org.apache.iceberg.ManifestReader;
import org.apache.iceberg.MetadataTableType;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.PartitionStatisticsFile;
import org.apache.iceberg.ReachableFileUtil;
import org.apache.iceberg.RewriteTablePathUtil;
import org.apache.iceberg.RewriteTablePathUtil.PositionDeleteReaderWriter;
import org.apache.iceberg.RewriteTablePathUtil.PrefixMapping;
import org.apache.iceberg.RewriteTablePathUtil.RewriteResult;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.StaticTableOperations;
import org.apache.iceberg.StatisticsFile;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableMetadata.MetadataLogEntry;
import org.apache.iceberg.TableMetadataParser;
import org.apache.iceberg.TableUtil;
import org.apache.iceberg.actions.ImmutableRewriteTablePath;
import org.apache.iceberg.actions.RewriteTablePath;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.deletes.PositionDeleteWriter;
import org.apache.iceberg.encryption.EncryptedFiles;
import org.apache.iceberg.encryption.EncryptingFileIO;
import org.apache.iceberg.exceptions.RuntimeIOException;
import org.apache.iceberg.formats.FormatModelRegistry;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.DeleteSchemaUtil;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.relocated.com.google.common.annotations.VisibleForTesting;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.relocated.com.google.common.collect.Sets;
import org.apache.iceberg.spark.JobGroupInfo;
import org.apache.iceberg.spark.source.SerializableTableWithSize;
import org.apache.iceberg.util.DeleteFileSet;
import org.apache.iceberg.util.Pair;
import org.apache.iceberg.util.Tasks;
import org.apache.spark.api.java.function.FlatMapFunction;
import org.apache.spark.api.java.function.MapFunction;
import org.apache.spark.api.java.function.ReduceFunction;
import org.apache.spark.broadcast.Broadcast;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoder;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import scala.Tuple2;

public class RewriteTablePathSparkAction extends BaseSparkAction<RewriteTablePath>
    implements RewriteTablePath {

  private static final Logger LOG = LoggerFactory.getLogger(RewriteTablePathSparkAction.class);
  private static final String RESULT_LOCATION = "file-list";
  static final String NOT_APPLICABLE = "N/A";

  private String sourcePrefix;
  private String targetPrefix;
  private Map<String, String> locationPrefixes;
  private PrefixMapping prefixes;
  private String startVersionName;
  private String endVersionName;
  private String stagingDir;
  private boolean createFileList = true;
  private ExecutorService executorService;
  private Table targetTable;

  private final Table table;
  private Broadcast<Table> tableBroadcast = null;

  RewriteTablePathSparkAction(SparkSession spark, Table table) {
    super(spark);
    this.table = table;
  }

  @Override
  protected RewriteTablePath self() {
    return this;
  }

  @Override
  public RewriteTablePath rewriteLocationPrefix(String sPrefix, String tPrefix) {
    Preconditions.checkArgument(
        sPrefix != null && !sPrefix.isEmpty(), "Source prefix('%s') cannot be empty.", sPrefix);
    this.sourcePrefix = sPrefix;
    this.targetPrefix = tPrefix;
    return this;
  }

  @Override
  public RewriteTablePath rewriteLocationPrefixes(Map<String, String> prefixMap) {
    this.prefixes = PrefixMapping.of(prefixMap);
    this.locationPrefixes = ImmutableMap.copyOf(prefixMap);
    return this;
  }

  @Override
  public RewriteTablePath startVersion(String sVersion) {
    Preconditions.checkArgument(
        sVersion != null && !sVersion.trim().isEmpty(),
        "Start version('%s') cannot be empty.",
        sVersion);
    this.startVersionName = sVersion;
    return this;
  }

  @Override
  public RewriteTablePath endVersion(String eVersion) {
    Preconditions.checkArgument(
        eVersion != null && !eVersion.trim().isEmpty(),
        "End version('%s') cannot be empty.",
        eVersion);
    this.endVersionName = eVersion;
    return this;
  }

  @Override
  public RewriteTablePath stagingLocation(String stagingLocation) {
    Preconditions.checkArgument(
        stagingLocation != null && !stagingLocation.isEmpty(),
        "Staging location('%s') cannot be empty.",
        stagingLocation);
    this.stagingDir = stagingLocation;
    return this;
  }

  @Override
  public RewriteTablePath createFileList(boolean createFileListFlag) {
    this.createFileList = createFileListFlag;
    return this;
  }

  @Override
  public RewriteTablePath targetTable(Table tgtTable) {
    Preconditions.checkArgument(tgtTable != null, "Invalid target table: null");
    this.targetTable = tgtTable;
    return this;
  }

  @Override
  public RewriteTablePath executeWith(ExecutorService service) {
    this.executorService = service;
    return this;
  }

  @Override
  public Result execute() {
    validateInputs();
    JobGroupInfo info = newJobGroupInfo("REWRITE-TABLE-PATH", jobDesc());
    return withJobGroupInfo(info, this::doExecute);
  }

  private Result doExecute() {
    return rebuildMetadata();
  }

  private void validateInputs() {
    if (locationPrefixes != null) {
      Preconditions.checkArgument(
          sourcePrefix == null,
          "Cannot set both location prefix (%s) and location prefixes (%s)",
          sourcePrefix,
          locationPrefixes);
    } else {
      Preconditions.checkArgument(
          sourcePrefix != null && !sourcePrefix.isEmpty(),
          "Source prefix('%s') cannot be empty.",
          sourcePrefix);
      Preconditions.checkArgument(
          targetPrefix != null && !targetPrefix.isEmpty(),
          "Target prefix('%s') cannot be empty.",
          targetPrefix);
      Preconditions.checkArgument(
          !sourcePrefix.equals(targetPrefix),
          "Source prefix cannot be the same as target prefix (%s)",
          sourcePrefix);
      this.prefixes = PrefixMapping.of(sourcePrefix, targetPrefix);
    }

    // Reject encrypted tables because this action does not propagate encryption metadata for
    // rewritten files through manifests, manifest lists, snapshots, and table metadata.
    // TODO: Add encrypted table support.
    Preconditions.checkArgument(
        !(table.io() instanceof EncryptingFileIO),
        "Cannot rewrite table paths for encrypted tables");

    validateAndSetEndVersion();
    validateAndSetStartVersion();

    if (stagingDir == null) {
      stagingDir =
          getMetadataLocation(table)
              + "copy-table-staging-"
              + UUID.randomUUID()
              + RewriteTablePathUtil.FILE_SEPARATOR;
    } else {
      stagingDir = RewriteTablePathUtil.maybeAppendFileSeparator(stagingDir);
    }

    if (locationPrefixes != null) {
      for (String source : locationPrefixes.keySet()) {
        Preconditions.checkArgument(
            !RewriteTablePathUtil.maybeAppendFileSeparator(source).startsWith(stagingDir),
            "Invalid staging location: %s contains source prefix %s",
            stagingDir,
            source);
      }
    }
  }

  private void validateAndSetEndVersion() {
    TableMetadata tableMetadata = ((HasTableOperations) table).operations().current();

    if (endVersionName == null) {
      LOG.info("No end version specified. Will stage all files to the latest table version.");
      Preconditions.checkNotNull(
          tableMetadata.metadataFileLocation(), "Metadata file location should not be null");
      this.endVersionName = tableMetadata.metadataFileLocation();
    } else {
      this.endVersionName = validateVersion(tableMetadata, endVersionName);
    }
  }

  private void validateAndSetStartVersion() {
    TableMetadata tableMetadata = ((HasTableOperations) table).operations().current();

    if (targetTable != null) {
      this.startVersionName = validateTargetTable(tableMetadata);
    } else if (startVersionName != null) {
      this.startVersionName = validateVersion(tableMetadata, startVersionName);
    }
  }

  private String validateTargetTable(TableMetadata tableMetadata) {
    Preconditions.checkArgument(
        startVersionName == null,
        "Cannot set both start version (%s) and target table (%s)",
        startVersionName,
        targetTable.name());
    String targetMetadataLocation = TableUtil.metadataFileLocation(targetTable);
    Preconditions.checkArgument(
        targetMetadataLocation != null,
        "Cannot resume from target table %s: no committed metadata version",
        targetTable.name());
    Preconditions.checkArgument(
        targetTable.uuid().equals(table.uuid()),
        "Cannot resume from target table %s: UUID %s does not match the source table UUID %s",
        targetTable.name(),
        targetTable.uuid(),
        table.uuid());
    String rewrittenLocation = prefixes.newPath(tableMetadata.location());
    Preconditions.checkArgument(
        RewriteTablePathUtil.maybeAppendFileSeparator(rewrittenLocation)
            .equals(RewriteTablePathUtil.maybeAppendFileSeparator(targetTable.location())),
        "Cannot resume from target table %s: location %s does not match the rewritten source"
            + " location %s",
        targetTable.name(),
        targetTable.location(),
        rewrittenLocation);
    String targetVersion = RewriteTablePathUtil.fileName(targetMetadataLocation);
    String startVersion = findVersion(tableMetadata, targetVersion);
    if (startVersion != null) {
      Long sourceSnapshotId = currentSnapshotId(newStaticTable(startVersion, table.io()));
      Long targetSnapshotId = currentSnapshotId(targetTable);
      Preconditions.checkArgument(
          Objects.equals(targetSnapshotId, sourceSnapshotId),
          "Cannot resume from target table %s: current snapshot %s does not match %s in source"
              + " version %s",
          targetTable.name(),
          targetSnapshotId,
          sourceSnapshotId,
          targetVersion);
    }

    // null when a long gap between copies aged the target's version out of the source metadata
    // log; the copy is still incremental, because the target's metadata takes the place of the
    // start version in selecting which snapshots, manifests, and statistics files to copy
    return startVersion;
  }

  private static Long currentSnapshotId(Table tbl) {
    Snapshot snapshot = tbl.currentSnapshot();
    return snapshot != null ? snapshot.snapshotId() : null;
  }

  private String validateVersion(TableMetadata tableMetadata, String versionFileName) {
    String versionFile = findVersion(tableMetadata, versionFileName);
    Preconditions.checkArgument(
        versionFile != null,
        "Cannot find provided version file %s in metadata log.",
        versionFileName);
    Preconditions.checkArgument(
        fileExist(versionFile), "Version file %s does not exist.", versionFile);
    return versionFile;
  }

  private static String findVersion(TableMetadata tableMetadata, String versionFileName) {
    String versionFile = null;
    if (versionInFilePath(tableMetadata.metadataFileLocation(), versionFileName)) {
      versionFile = tableMetadata.metadataFileLocation();
    }

    for (MetadataLogEntry log : tableMetadata.previousFiles()) {
      if (versionInFilePath(log.file(), versionFileName)) {
        versionFile = log.file();
      }
    }

    return versionFile;
  }

  private static boolean versionInFilePath(String path, String version) {
    return RewriteTablePathUtil.fileName(path).equals(version);
  }

  private String jobDesc() {
    String replacedPrefixes =
        locationPrefixes != null
            ? locationPrefixes.toString()
            : String.format("'%s' with '%s'", sourcePrefix, targetPrefix);
    if (startVersionName == null) {
      return String.format(
          "Replacing path prefixes %s in the metadata files of table %s,up to version '%s'.",
          replacedPrefixes, table.name(), endVersionName);
    } else {
      return String.format(
          "Replacing path prefixes %s in the metadata files of table %s,"
              + "from version '%s' to '%s'.",
          replacedPrefixes, table.name(), startVersionName, endVersionName);
    }
  }

  /**
   * Rebuild metadata in a staging location, with paths rewritten.
   *
   * <ul>
   *   <li>Rebuild version files to staging
   *   <li>Read the manifest lists of all valid snapshots
   *   <li>Rewrite referenced position delete files to staging
   *   <li>Rebuild manifests to staging
   *   <li>Rebuild manifest list files to staging, recording each rewritten manifest's length
   *   <li>Get all files needed to move
   * </ul>
   */
  private Result rebuildMetadata() {
    TableMetadata startMetadata = startMetadata();
    TableMetadata endMetadata =
        ((HasTableOperations) newStaticTable(endVersionName, table.io())).operations().current();

    // rebuild version files
    RewriteResult<Snapshot> rewriteVersionResult = rewriteVersionFiles(endMetadata);
    long startSequenceNumber = startMetadata != null ? startMetadata.lastSequenceNumber() : 0;
    Set<Snapshot> startSnapshots = snapshotSet(startMetadata);
    Set<Long> startSnapshotIds = Sets.newHashSet();
    startSnapshots.forEach(snapshot -> startSnapshotIds.add(snapshot.snapshotId()));
    if (startMetadata != null && startSequenceNumber == 0) {
      // without sequence numbers, entries whose snapshot expired before the start look new
      startSnapshotIds.addAll(snapshotIdsCommittedBeforeStart(startSnapshotIds));
    }

    Set<Snapshot> validSnapshots = Sets.difference(snapshotSet(endMetadata), startSnapshots);

    // read the manifest lists of all valid snapshots
    Set<ManifestFile> manifestFiles = Sets.newConcurrentHashSet();
    Set<String> carriedOverManifests = Sets.newConcurrentHashSet();
    Tasks.foreach(validSnapshots)
        .noRetry()
        .throwFailureWhenFinished()
        .executeWith(executorService)
        .run(
            snapshot -> {
              for (ManifestFile manifest : snapshot.allManifests(table.io())) {
                if (committedAfter(manifest, startSequenceNumber, startSnapshotIds)) {
                  manifestFiles.add(manifest);
                } else {
                  carriedOverManifests.add(manifest.path());
                }
              }
            });
    Map<String, Long> targetManifestLengths =
        targetTable != null ? targetManifestLengths(carriedOverManifests) : Collections.emptyMap();

    // rebuild position delete files
    Set<ManifestFile> deleteManifests =
        manifestFiles.stream()
            .filter(manifest -> manifest.content() == ManifestContent.DELETES)
            .collect(Collectors.toSet());
    Set<DeleteFile> deleteFilesToRewrite = positionDeletesToRewrite(deleteManifests);
    Map<String, Long> rewrittenDeleteFileSizes = rewritePositionDeletes(deleteFilesToRewrite);

    // rebuild manifest files
    RewriteContentFileResult rewriteManifestResult =
        rewriteManifests(
            startSequenceNumber,
            startSnapshotIds,
            endMetadata,
            manifestFiles,
            sparkContext().broadcast(rewrittenDeleteFileSizes));

    // rebuild manifest-list files
    Set<RewriteResult<ManifestFile>> manifestListResults = Sets.newConcurrentHashSet();
    Tasks.foreach(validSnapshots)
        .noRetry()
        .throwFailureWhenFinished()
        .executeWith(executorService)
        .run(
            snapshot ->
                manifestListResults.add(
                    rewriteManifestList(
                        snapshot,
                        endMetadata.formatVersion(),
                        rewriteManifestResult.rewrittenManifestLengths(),
                        targetManifestLengths)));

    RewriteResult<ManifestFile> rewriteManifestListResult = new RewriteResult<>();
    manifestListResults.forEach(rewriteManifestListResult::append);

    ImmutableRewriteTablePath.Result.Builder builder =
        ImmutableRewriteTablePath.Result.builder()
            .stagingLocation(stagingDir)
            .rewrittenDeleteFilePathsCount(deleteFilesToRewrite.size())
            .rewrittenManifestFilePathsCount(manifestFiles.size())
            .latestVersion(RewriteTablePathUtil.fileName(endVersionName));

    if (!createFileList) {
      return builder.fileListLocation(NOT_APPLICABLE).build();
    }

    Set<Pair<String, String>> copyPlan = Sets.newHashSet();
    copyPlan.addAll(rewriteVersionResult.copyPlan());
    copyPlan.addAll(endVersionStatisticsCopyPlan(startMetadata, endMetadata));
    copyPlan.addAll(rewriteManifestListResult.copyPlan());
    copyPlan.addAll(rewriteManifestResult.copyPlan());
    String fileListLocation = saveFileList(copyPlan);

    return builder.fileListLocation(fileListLocation).build();
  }

  private TableMetadata startMetadata() {
    if (targetTable != null) {
      return new StaticTableOperations(
              TableUtil.metadataFileLocation(targetTable), targetTable.io())
          .current();
    } else if (startVersionName != null) {
      return ((HasTableOperations) newStaticTable(startVersionName, table.io()))
          .operations()
          .current();
    } else {
      return null;
    }
  }

  private String saveFileList(Set<Pair<String, String>> filesToMove) {
    String fileListPath = stagingDir + RESULT_LOCATION;
    OutputFile fileList = table.io().newOutputFile(fileListPath);
    writeAsCsv(filesToMove, fileList);
    return fileListPath;
  }

  private void writeAsCsv(Set<Pair<String, String>> rows, OutputFile outputFile) {
    try (BufferedWriter writer =
        new BufferedWriter(
            new OutputStreamWriter(outputFile.createOrOverwrite(), StandardCharsets.UTF_8))) {
      for (Pair<String, String> pair : rows) {
        writer.write(String.join(",", pair.first(), pair.second()));
        writer.newLine();
      }
    } catch (IOException e) {
      throw new RuntimeIOException(e);
    }
  }

  private Set<Long> snapshotIdsCommittedBeforeStart(Set<Long> startSnapshotIds) {
    Set<Long> readableStartSnapshotIds = Sets.newHashSet();
    for (long snapshotId : startSnapshotIds) {
      if (table.snapshot(snapshotId) != null) {
        readableStartSnapshotIds.add(snapshotId);
      }
    }

    if (readableStartSnapshotIds.isEmpty()) {
      return Sets.newHashSet();
    }

    Dataset<Row> startManifestDF =
        manifestBeanDS(table, readableStartSnapshotIds)
            .selectExpr("path AS manifest", "addedSnapshotId AS snapshot_id");
    Dataset<Row> entryDF =
        loadMetadataTable(table, MetadataTableType.ALL_ENTRIES)
            .filter("status < 2") // select only live entries
            .selectExpr("input_file_name() AS manifest", "snapshot_id");
    Column joinCond = startManifestDF.col("manifest").equalTo(entryDF.col("manifest"));
    // rewriting a manifest changes its added snapshot ID, not the snapshot IDs of its entries
    Dataset<Row> entrySnapshotIds =
        entryDF.join(startManifestDF, joinCond, "left_semi").select("snapshot_id");

    return Sets.newHashSet(
        startManifestDF
            .select("snapshot_id")
            .union(entrySnapshotIds)
            .where("snapshot_id IS NOT NULL")
            .distinct()
            .as(Encoders.LONG())
            .collectAsList());
  }

  @VisibleForTesting
  static boolean committedAfter(
      ManifestFile manifest, long startSequenceNumber, Set<Long> startSnapshotIds) {
    // an equal sequence number can come from a retried replace, so the snapshot decides
    if (startSequenceNumber > 0 && manifest.sequenceNumber() != startSequenceNumber) {
      return manifest.sequenceNumber() > startSequenceNumber;
    }

    return !startSnapshotIds.contains(manifest.snapshotId());
  }

  private RewriteResult<Snapshot> rewriteVersionFiles(TableMetadata endMetadata) {
    RewriteResult<Snapshot> result = new RewriteResult<>();
    if (endVersionName.equals(startVersionName)) {
      return result;
    }

    result.copyPlan().addAll(rewriteVersionFile(endMetadata, endVersionName));

    List<MetadataLogEntry> versions = endMetadata.previousFiles();
    List<String> versionFilePaths = Lists.newArrayList();
    for (int i = versions.size() - 1; i >= 0; i--) {
      String versionFilePath = versions.get(i).file();
      if (versionFilePath.equals(startVersionName)) {
        break;
      }

      Preconditions.checkArgument(
          fileExist(versionFilePath),
          String.format("Version file %s doesn't exist", versionFilePath));
      versionFilePaths.add(versionFilePath);
    }

    Set<Pair<String, String>> allCopyPlan = Sets.newConcurrentHashSet();
    Tasks.foreach(versionFilePaths)
        .noRetry()
        .throwFailureWhenFinished()
        .executeWith(executorService)
        .run(
            versionFilePath -> {
              TableMetadata tableMetadata =
                  new StaticTableOperations(versionFilePath, table.io()).current();
              allCopyPlan.addAll(rewriteVersionFile(tableMetadata, versionFilePath));
            });

    result.copyPlan().addAll(allCopyPlan);

    return result;
  }

  private Set<Pair<String, String>> rewriteVersionFile(
      TableMetadata metadata, String versionFilePath) {
    Set<Pair<String, String>> result = Sets.newHashSet();
    String stagingPath = prefixes.stagingPath(versionFilePath, stagingDir);
    TableMetadata newTableMetadata = RewriteTablePathUtil.replacePaths(metadata, prefixes);
    TableMetadataParser.overwrite(newTableMetadata, table.io().newOutputFile(stagingPath));
    result.add(Pair.of(stagingPath, prefixes.newPath(versionFilePath)));
    return result;
  }

  private Set<Pair<String, String>> endVersionStatisticsCopyPlan(
      TableMetadata startMetadata, TableMetadata endMetadata) {
    TableMetadata newEndMetadata = RewriteTablePathUtil.replacePaths(endMetadata, prefixes);
    Set<Pair<String, String>> result = Sets.newHashSet();
    result.addAll(
        statsFileCopyPlan(endMetadata.statisticsFiles(), newEndMetadata.statisticsFiles()));
    result.addAll(
        partitionStatsFileCopyPlan(
            endMetadata.partitionStatisticsFiles(), newEndMetadata.partitionStatisticsFiles()));

    if (startMetadata != null) {
      Set<String> startStatisticsFiles =
          Sets.newHashSet(
              ReachableFileUtil.statisticsFilesLocations(
                  newStaticTable(startMetadata, table.io())));
      // a target table lists its statistics files by their target paths
      result.removeIf(
          pair ->
              startStatisticsFiles.contains(targetTable != null ? pair.second() : pair.first()));
    }

    return result;
  }

  private Set<Pair<String, String>> statsFileCopyPlan(
      List<StatisticsFile> beforeStats, List<StatisticsFile> afterStats) {
    Set<Pair<String, String>> result = Sets.newHashSet();
    if (beforeStats.isEmpty()) {
      return result;
    }

    Preconditions.checkArgument(
        beforeStats.size() == afterStats.size(),
        "Before and after path rewrite, statistic files count should be same");
    for (int i = 0; i < beforeStats.size(); i++) {
      StatisticsFile before = beforeStats.get(i);
      StatisticsFile after = afterStats.get(i);
      Preconditions.checkArgument(
          before.fileSizeInBytes() == after.fileSizeInBytes(),
          "Before and after path rewrite, statistic file size should be same");
      result.add(Pair.of(before.path(), after.path()));
    }
    return result;
  }

  private Set<Pair<String, String>> partitionStatsFileCopyPlan(
      List<PartitionStatisticsFile> beforeStats, List<PartitionStatisticsFile> afterStats) {
    Set<Pair<String, String>> result = Sets.newHashSet();
    if (beforeStats.isEmpty()) {
      return result;
    }

    Preconditions.checkArgument(
        beforeStats.size() == afterStats.size(),
        "Before and after path rewrite, partition statistic files count should be same");
    for (int i = 0; i < beforeStats.size(); i++) {
      PartitionStatisticsFile before = beforeStats.get(i);
      PartitionStatisticsFile after = afterStats.get(i);
      Preconditions.checkArgument(
          before.fileSizeInBytes() == after.fileSizeInBytes(),
          "Before and after path rewrite, partition statistic file size should be same");
      result.add(Pair.of(before.path(), after.path()));
    }
    return result;
  }

  /**
   * Rewrite a manifest list representing a snapshot.
   *
   * @param snapshot snapshot represented by the manifest list
   * @param formatVersion format version of the table
   * @param rewrittenManifestLengths byte length of each rewritten manifest, keyed by source path
   * @param targetManifestLengths byte length at the target of each manifest that is not rewritten,
   *     keyed by source path
   * @return a result including a copy plan for the manifests contained in the manifest list, as
   *     well as for the manifest list itself
   */
  private RewriteResult<ManifestFile> rewriteManifestList(
      Snapshot snapshot,
      int formatVersion,
      Map<String, Long> rewrittenManifestLengths,
      Map<String, Long> targetManifestLengths) {
    RewriteResult<ManifestFile> result = new RewriteResult<>();

    String path = snapshot.manifestListLocation();
    String outputPath = prefixes.stagingPath(path, stagingDir);
    RewriteResult<ManifestFile> rewriteResult =
        RewriteTablePathUtil.rewriteManifestList(
            snapshot,
            table.io(),
            formatVersion,
            rewrittenManifestLengths,
            targetManifestLengths,
            prefixes,
            stagingDir,
            outputPath);

    result.append(rewriteResult);
    // add the manifest list copy plan itself to the result
    result.copyPlan().add(Pair.of(outputPath, prefixes.newPath(path)));
    return result;
  }

  private Map<String, Long> targetManifestLengths(Set<String> manifestPaths) {
    Map<String, Long> lengths = Maps.newConcurrentMap();
    Tasks.foreach(manifestPaths)
        .noRetry()
        .stopOnFailure()
        .throwFailureWhenFinished()
        .executeWith(executorService)
        .run(
            path -> {
              String targetPath = prefixes.newPath(path);
              InputFile manifest = targetTable.io().newInputFile(targetPath);
              Preconditions.checkArgument(
                  manifest.exists(),
                  "Cannot resume from target table %s: missing manifest %s",
                  targetTable.name(),
                  targetPath);
              lengths.put(path, manifest.getLength());
            });

    return lengths;
  }

  public static class RewriteContentFileResult extends RewriteResult<ContentFile<?>> {
    @Override
    public RewriteContentFileResult append(RewriteResult<ContentFile<?>> r1) {
      this.copyPlan().addAll(r1.copyPlan());
      this.toRewrite().addAll(r1.toRewrite());
      r1.rewrittenManifestLengths().forEach(this::addRewrittenManifestLength);
      return this;
    }

    public RewriteContentFileResult appendDataFile(RewriteResult<DataFile> r1) {
      this.copyPlan().addAll(r1.copyPlan());
      this.toRewrite().addAll(r1.toRewrite());
      r1.rewrittenManifestLengths().forEach(this::addRewrittenManifestLength);
      return this;
    }

    public RewriteContentFileResult appendDeleteFile(RewriteResult<DeleteFile> r1) {
      this.copyPlan().addAll(r1.copyPlan());
      this.toRewrite().addAll(r1.toRewrite());
      r1.rewrittenManifestLengths().forEach(this::addRewrittenManifestLength);
      return this;
    }
  }

  /** Rewrite manifest files in a distributed manner and return rewritten data files path pairs. */
  private RewriteContentFileResult rewriteManifests(
      long startSequenceNumber,
      Set<Long> startSnapshotIds,
      TableMetadata tableMetadata,
      Set<ManifestFile> toRewrite,
      Broadcast<Map<String, Long>> rewrittenDeleteFileSizes) {
    if (toRewrite.isEmpty()) {
      return new RewriteContentFileResult();
    }

    Encoder<ManifestFile> manifestFileEncoder = Encoders.javaSerialization(ManifestFile.class);
    Dataset<ManifestFile> manifestDS =
        spark().createDataset(Lists.newArrayList(toRewrite), manifestFileEncoder);
    return manifestDS
        .repartition(toRewrite.size())
        .map(
            toManifests(
                tableBroadcast(),
                startSequenceNumber,
                sparkContext().broadcast(startSnapshotIds),
                stagingDir,
                tableMetadata.formatVersion(),
                prefixes,
                rewrittenDeleteFileSizes),
            Encoders.bean(RewriteContentFileResult.class))
        // duplicates are expected here as the same data file can have different statuses
        // (e.g. added and deleted)
        .reduce((ReduceFunction<RewriteContentFileResult>) RewriteContentFileResult::append);
  }

  private static MapFunction<ManifestFile, RewriteContentFileResult> toManifests(
      Broadcast<Table> table,
      long startSequenceNumber,
      Broadcast<Set<Long>> startSnapshotIds,
      String stagingLocation,
      int format,
      PrefixMapping prefixes,
      Broadcast<Map<String, Long>> rewrittenDeleteFileSizes) {

    return manifestFile -> {
      RewriteContentFileResult result = new RewriteContentFileResult();
      switch (manifestFile.content()) {
        case DATA:
          result.appendDataFile(
              writeDataManifest(
                  manifestFile,
                  table,
                  startSequenceNumber,
                  startSnapshotIds,
                  stagingLocation,
                  format,
                  prefixes));
          break;
        case DELETES:
          result.appendDeleteFile(
              writeDeleteManifest(
                  manifestFile,
                  table,
                  startSequenceNumber,
                  startSnapshotIds,
                  stagingLocation,
                  format,
                  prefixes,
                  rewrittenDeleteFileSizes));
          break;
        default:
          throw new UnsupportedOperationException(
              "Unsupported manifest type: " + manifestFile.content());
      }
      return result;
    };
  }

  private static RewriteResult<DataFile> writeDataManifest(
      ManifestFile manifestFile,
      Broadcast<Table> table,
      long startSequenceNumber,
      Broadcast<Set<Long>> startSnapshotIds,
      String stagingLocation,
      int format,
      PrefixMapping prefixes) {
    try {
      String stagingPath = prefixes.stagingPath(manifestFile.path(), stagingLocation);
      FileIO io = table.getValue().io();
      OutputFile outputFile = io.newOutputFile(stagingPath);
      Map<Integer, PartitionSpec> specsById = table.getValue().specs();
      return RewriteTablePathUtil.rewriteDataManifest(
          manifestFile,
          startSequenceNumber,
          startSnapshotIds.value(),
          outputFile,
          io,
          format,
          specsById,
          prefixes);
    } catch (IOException e) {
      throw new RuntimeIOException(e);
    }
  }

  private static RewriteResult<DeleteFile> writeDeleteManifest(
      ManifestFile manifestFile,
      Broadcast<Table> table,
      long startSequenceNumber,
      Broadcast<Set<Long>> startSnapshotIds,
      String stagingLocation,
      int format,
      PrefixMapping prefixes,
      Broadcast<Map<String, Long>> rewrittenDeleteFileSizes) {
    try {
      String stagingPath = prefixes.stagingPath(manifestFile.path(), stagingLocation);
      FileIO io = table.getValue().io();
      OutputFile outputFile = io.newOutputFile(stagingPath);
      Map<Integer, PartitionSpec> specsById = table.getValue().specs();
      return RewriteTablePathUtil.rewriteDeleteManifest(
          manifestFile,
          startSequenceNumber,
          startSnapshotIds.value(),
          outputFile,
          io,
          format,
          specsById,
          prefixes,
          stagingLocation,
          rewrittenDeleteFileSizes.value());
    } catch (IOException e) {
      throw new RuntimeIOException(e);
    }
  }

  /**
   * Enumerate the distinct position delete files referenced by the given delete manifests. Deduped
   * by identity (location, offset, size) so a file shared across manifests is counted once; the
   * physical rewrite is further deduped by location in {@link #rewritePositionDeletes}.
   */
  private Set<DeleteFile> positionDeletesToRewrite(Set<ManifestFile> deleteManifests) {
    if (deleteManifests.isEmpty()) {
      return Collections.emptySet();
    }

    Encoder<ManifestFile> manifestFileEncoder = Encoders.javaSerialization(ManifestFile.class);
    Dataset<ManifestFile> manifestDS =
        spark().createDataset(Lists.newArrayList(deleteManifests), manifestFileEncoder);
    Encoder<DeleteFile> deleteFileEncoder = Encoders.javaSerialization(DeleteFile.class);

    List<DeleteFile> referencedDeleteFiles =
        manifestDS
            .repartition(deleteManifests.size())
            .flatMap(positionDeletesInManifest(tableBroadcast()), deleteFileEncoder)
            .collectAsList();

    return DeleteFileSet.of(referencedDeleteFiles);
  }

  private static FlatMapFunction<ManifestFile, DeleteFile> positionDeletesInManifest(
      Broadcast<Table> tableArg) {
    return manifestFile -> {
      Table table = tableArg.getValue();
      List<DeleteFile> deleteFiles = Lists.newArrayList();
      try (ManifestReader<DeleteFile> reader =
          ManifestFiles.readDeleteManifest(manifestFile, table.io(), table.specs())) {
        for (DeleteFile deleteFile : reader) {
          if (deleteFile.content() == FileContent.POSITION_DELETES) {
            deleteFiles.add(deleteFile.copy());
          }
        }
      }
      return deleteFiles.iterator();
    };
  }

  /**
   * Rewrite the given position delete files in parallel, returning a map from each source delete
   * file path to the size of its rewritten file. Physical files are deduped by location, so a
   * Puffin file holding multiple DVs is rewritten once and its size keyed once.
   */
  private Map<String, Long> rewritePositionDeletes(Set<DeleteFile> toRewrite) {
    if (toRewrite.isEmpty()) {
      return Collections.emptyMap();
    }

    // Multiple DVs can share one Puffin file at different blob offsets; rewrite each physical file
    // once. The measured size is keyed by location and applied to every referencing manifest entry.
    Map<String, DeleteFile> byLocation = Maps.newHashMapWithExpectedSize(toRewrite.size());
    for (DeleteFile deleteFile : toRewrite) {
      byLocation.putIfAbsent(deleteFile.location(), deleteFile);
    }
    List<DeleteFile> physicalFiles = Lists.newArrayList(byLocation.values());

    Encoder<DeleteFile> deleteFileEncoder = Encoders.javaSerialization(DeleteFile.class);
    Dataset<DeleteFile> deleteFileDS = spark().createDataset(physicalFiles, deleteFileEncoder);

    PositionDeleteReaderWriter posDeleteReaderWriter = new SparkPositionDeleteReaderWriter();
    List<Tuple2<String, Long>> rewrittenSizes =
        deleteFileDS
            .repartition(physicalFiles.size())
            .map(
                rewritePositionDelete(
                    tableBroadcast(), prefixes, stagingDir, posDeleteReaderWriter),
                Encoders.tuple(Encoders.STRING(), Encoders.LONG()))
            .collectAsList();

    Map<String, Long> sizesBySourcePath = Maps.newHashMapWithExpectedSize(rewrittenSizes.size());
    for (Tuple2<String, Long> entry : rewrittenSizes) {
      sizesBySourcePath.put(entry._1(), entry._2());
    }
    return sizesBySourcePath;
  }

  private static MapFunction<DeleteFile, Tuple2<String, Long>> rewritePositionDelete(
      Broadcast<Table> tableArg,
      PrefixMapping prefixesArg,
      String stagingLocationArg,
      PositionDeleteReaderWriter posDeleteReaderWriter) {
    return deleteFile -> {
      FileIO io = tableArg.getValue().io();
      String newPath = prefixesArg.stagingPath(deleteFile.location(), stagingLocationArg);
      OutputFile outputFile = io.newOutputFile(newPath);
      PartitionSpec spec = tableArg.getValue().specs().get(deleteFile.specId());
      long rewrittenLength =
          RewriteTablePathUtil.rewritePositionDelete(
              deleteFile, outputFile, io, spec, prefixesArg, posDeleteReaderWriter);
      return new Tuple2<>(deleteFile.location(), rewrittenLength);
    };
  }

  private static class SparkPositionDeleteReaderWriter implements PositionDeleteReaderWriter {
    @Override
    public CloseableIterable<Record> reader(
        InputFile inputFile, FileFormat format, PartitionSpec spec) {
      return positionDeletesReader(inputFile, format, spec);
    }

    @Override
    public PositionDeleteWriter<Record> writer(
        OutputFile outputFile, FileFormat format, PartitionSpec spec, StructLike partition)
        throws IOException {
      return positionDeletesWriter(outputFile, format, spec, partition);
    }
  }

  private static CloseableIterable<Record> positionDeletesReader(
      InputFile inputFile, FileFormat format, PartitionSpec spec) {
    return FormatModelRegistry.readBuilder(format, Record.class, inputFile)
        .project(DeleteSchemaUtil.posDeleteReadSchema(spec.schema()))
        .reuseContainers()
        .build();
  }

  private static PositionDeleteWriter<Record> positionDeletesWriter(
      OutputFile outputFile, FileFormat format, PartitionSpec spec, StructLike partition)
      throws IOException {
    return FormatModelRegistry.<Record>positionDeleteWriteBuilder(
            format, EncryptedFiles.plainAsEncryptedOutput(outputFile))
        .partition(partition)
        .spec(spec)
        .build();
  }

  private Set<Snapshot> snapshotSet(TableMetadata metadata) {
    if (metadata == null) {
      return Sets.newHashSet();
    } else {
      return Sets.newHashSet(metadata.snapshots());
    }
  }

  private boolean fileExist(String path) {
    if (path == null || path.trim().isEmpty()) {
      return false;
    }
    return table.io().newInputFile(path).exists();
  }

  private String getMetadataLocation(Table tbl) {
    String currentMetadataPath =
        ((HasTableOperations) tbl).operations().current().metadataFileLocation();
    int lastIndex = currentMetadataPath.lastIndexOf(RewriteTablePathUtil.FILE_SEPARATOR);
    String metadataDir = "";
    if (lastIndex != -1) {
      metadataDir = currentMetadataPath.substring(0, lastIndex + 1);
    }

    Preconditions.checkArgument(
        !metadataDir.isEmpty(), "Failed to get the metadata file root directory");
    return metadataDir;
  }

  @VisibleForTesting
  Broadcast<Table> tableBroadcast() {
    if (tableBroadcast == null) {
      this.tableBroadcast = sparkContext().broadcast(SerializableTableWithSize.copyOf(table));
    }

    return tableBroadcast;
  }
}
