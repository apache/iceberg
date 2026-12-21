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

import java.io.IOException;
import java.io.Serializable;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import java.util.stream.StreamSupport;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.deletes.PositionDelete;
import org.apache.iceberg.deletes.PositionDeleteWriter;
import org.apache.iceberg.encryption.EncryptingFileIO;
import org.apache.iceberg.encryption.EncryptionManager;
import org.apache.iceberg.encryption.PlaintextEncryptionManager;
import org.apache.iceberg.exceptions.RuntimeIOException;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.CloseableIterator;
import org.apache.iceberg.io.FileAppender;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.puffin.Blob;
import org.apache.iceberg.puffin.Puffin;
import org.apache.iceberg.puffin.PuffinCompressionCodec;
import org.apache.iceberg.puffin.PuffinReader;
import org.apache.iceberg.puffin.PuffinWriter;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableList;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.relocated.com.google.common.collect.Sets;
import org.apache.iceberg.types.Comparators;
import org.apache.iceberg.util.ContentFileUtil;
import org.apache.iceberg.util.Pair;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Utilities for Rewrite table path action. */
public class RewriteTablePathUtil {

  private static final Logger LOG = LoggerFactory.getLogger(RewriteTablePathUtil.class);
  // Use the POSIX separator instead of File.separator because File.separator is dependent on
  // the client environment and not the target filesystem. POSIX is compatible with S3, GCS, etc
  public static final String FILE_SEPARATOR = "/";
  private static final Comparator<CharSequence> PATH_ORDER = Comparators.charSequences();

  private RewriteTablePathUtil() {}

  /**
   * Rewrite result.
   *
   * @param <T> type of file to rewrite
   */
  public static class RewriteResult<T> implements Serializable {
    private final Set<T> toRewrite = Sets.newHashSet();
    private final Set<Pair<String, String>> copyPlan = Sets.newHashSet();
    private final Map<String, Long> rewrittenManifestLengths = Maps.newHashMap();

    public RewriteResult() {}

    public RewriteResult<T> append(RewriteResult<T> r1) {
      toRewrite.addAll(r1.toRewrite);
      copyPlan.addAll(r1.copyPlan);
      rewrittenManifestLengths.putAll(r1.rewrittenManifestLengths);
      return this;
    }

    /** Returns next list of files to rewrite (discovered by rewriting this file) */
    public Set<T> toRewrite() {
      return toRewrite;
    }

    /**
     * Returns a copy plan of files whose metadata were rewritten, for each file a source and target
     * location
     */
    public Set<Pair<String, String>> copyPlan() {
      return copyPlan;
    }

    /** Records the byte length of the manifest rewritten from the given source manifest path */
    public void addRewrittenManifestLength(String sourceManifestPath, long length) {
      rewrittenManifestLengths.put(sourceManifestPath, length);
    }

    /** Returns the byte length of each rewritten manifest, keyed by source manifest path */
    public Map<String, Long> rewrittenManifestLengths() {
      return Collections.unmodifiableMap(rewrittenManifestLengths);
    }
  }

  /** Source prefixes and the target prefixes that replace them in rewritten paths. */
  public static class PrefixMapping implements Serializable {
    private final String[] sourcePrefixes;
    private final String[] targetPrefixes;
    private final String describedSourcePrefixes;

    private PrefixMapping(String[] sourcePrefixes, String[] targetPrefixes) {
      this.sourcePrefixes = sourcePrefixes;
      this.targetPrefixes = targetPrefixes;
      this.describedSourcePrefixes =
          sourcePrefixes.length == 1 ? sourcePrefixes[0] : Arrays.toString(sourcePrefixes);
    }

    /**
     * Creates a mapping that replaces a source prefix with a target prefix.
     *
     * <p>Unlike {@link #of(Map)}, this does not validate the prefixes.
     *
     * @param sourcePrefix source prefix that will be replaced
     * @param targetPrefix target prefix that will replace it
     * @return a mapping of the source prefix to the target prefix
     */
    public static PrefixMapping of(String sourcePrefix, String targetPrefix) {
      return new PrefixMapping(new String[] {sourcePrefix}, new String[] {targetPrefix});
    }

    /**
     * Creates a mapping that replaces each source prefix with its target prefix.
     *
     * @param prefixes map from each source prefix to the target prefix that replaces it
     * @return a mapping of the source prefixes to their target prefixes
     * @throws IllegalArgumentException if a prefix is empty, or if a source or target prefix equals
     *     or contains another prefix
     */
    public static PrefixMapping of(Map<String, String> prefixes) {
      Preconditions.checkArgument(
          prefixes != null && !prefixes.isEmpty(), "Invalid location prefixes: %s", prefixes);
      List<Pair<String, String>> mappings = Lists.newArrayListWithCapacity(prefixes.size());
      prefixes.forEach(
          (sourcePrefix, targetPrefix) -> {
            Preconditions.checkArgument(
                sourcePrefix != null && !sourcePrefix.isEmpty(),
                "Invalid source prefix: '%s'",
                sourcePrefix);
            Preconditions.checkArgument(
                targetPrefix != null && !targetPrefix.isEmpty(),
                "Invalid target prefix for source prefix %s: '%s'",
                sourcePrefix,
                targetPrefix);
            mappings.add(Pair.of(sourcePrefix, targetPrefix));
          });

      // the staging directory of each prefix must not depend on the map's iteration order
      mappings.sort(Comparator.comparing(Pair::first));

      int count = mappings.size();
      for (int i = 0; i < count; i += 1) {
        for (int j = i + 1; j < count; j += 1) {
          checkNoOverlap("source", mappings.get(i).first(), "source", mappings.get(j).first());
          checkNoOverlap("target", mappings.get(i).second(), "target", mappings.get(j).second());
        }
      }

      for (Pair<String, String> source : mappings) {
        for (Pair<String, String> target : mappings) {
          checkNoOverlap("source", source.first(), "target", target.second());
        }
      }

      String[] sourcePrefixes = new String[count];
      String[] targetPrefixes = new String[count];
      for (int i = 0; i < count; i += 1) {
        sourcePrefixes[i] = maybeAppendFileSeparator(mappings.get(i).first());
        targetPrefixes[i] = mappings.get(i).second();
      }

      return new PrefixMapping(sourcePrefixes, targetPrefixes);
    }

    /**
     * Rewrite a path by replacing its source prefix with the target prefix of that source prefix.
     *
     * @param path absolute path to rewrite
     * @return new path with the source prefix replaced by its target prefix
     * @throws IllegalArgumentException if the path is not under any of the source prefixes
     */
    public String newPath(String path) {
      int index = indexOf(path);
      return RewriteTablePathUtil.newPath(path, sourcePrefixes[index], targetPrefixes[index]);
    }

    /**
     * Construct a staging path under a given staging directory, preserving the relative directory
     * structure.
     *
     * @param path source path
     * @param stagingDir staging directory
     * @return a staging path under the staging directory that preserves the relative path structure
     * @throws IllegalArgumentException if the path is not under any of the source prefixes
     */
    public String stagingPath(String path, String stagingDir) {
      int index = indexOf(path);
      String prefixStagingDir =
          sourcePrefixes.length == 1
              ? stagingDir
              : combinePaths(stagingDir, index + FILE_SEPARATOR);
      return RewriteTablePathUtil.stagingPath(path, sourcePrefixes[index], prefixStagingDir);
    }

    private boolean hasSourcePrefix(String path) {
      for (String sourcePrefix : sourcePrefixes) {
        if (path.startsWith(sourcePrefix)) {
          return true;
        }
      }

      return false;
    }

    private List<Integer> targetOrder() {
      List<Integer> order = Lists.newArrayListWithCapacity(targetPrefixes.length);
      for (int index = 0; index < targetPrefixes.length; index += 1) {
        order.add(index);
      }

      order.sort(
          Comparator.comparing(
              (Integer index) -> maybeAppendFileSeparator(targetPrefixes[index]), PATH_ORDER));
      return order;
    }

    private int indexOf(String path) {
      if (sourcePrefixes.length == 1) {
        // relativize rejects a path outside the only source prefix
        return 0;
      }

      String normalizedPath = maybeAppendFileSeparator(path);
      for (int index = 0; index < sourcePrefixes.length; index += 1) {
        if (normalizedPath.startsWith(sourcePrefixes[index])) {
          return index;
        }
      }

      throw new IllegalArgumentException(
          String.format("Path %s does not start with any of %s", path, describedSourcePrefixes));
    }

    private static void checkNoOverlap(String kind, String prefix, String otherKind, String other) {
      // compare whole path segments: s3://b/t contains s3://b/t/x but not s3://b/t-data
      String normalized = maybeAppendFileSeparator(prefix);
      String normalizedOther = maybeAppendFileSeparator(other);
      Preconditions.checkArgument(
          !normalized.startsWith(normalizedOther) && !normalizedOther.startsWith(normalized),
          "Invalid location prefixes: %s prefix %s overlaps %s prefix %s",
          kind,
          prefix,
          otherKind,
          other);
    }
  }

  /**
   * Create a new table metadata object, replacing path references
   *
   * @param metadata source table metadata
   * @param sourcePrefix source prefix that will be replaced
   * @param targetPrefix target prefix that will replace it
   * @return copy of table metadata with paths replaced
   * @deprecated since 1.13.0, will be removed in 1.14.0; use {@link #replacePaths(TableMetadata,
   *     PrefixMapping)} instead.
   */
  @Deprecated
  public static TableMetadata replacePaths(
      TableMetadata metadata, String sourcePrefix, String targetPrefix) {
    return replacePaths(metadata, PrefixMapping.of(sourcePrefix, targetPrefix));
  }

  /**
   * Create a new table metadata object, replacing path references
   *
   * @param metadata source table metadata
   * @param prefixes source prefixes and the target prefixes that replace them
   * @return copy of table metadata with paths replaced
   */
  public static TableMetadata replacePaths(TableMetadata metadata, PrefixMapping prefixes) {
    String newLocation = prefixes.newPath(metadata.location());
    List<Snapshot> newSnapshots = updatePathInSnapshots(metadata, prefixes);
    List<TableMetadata.MetadataLogEntry> metadataLogEntries =
        updatePathInMetadataLogs(metadata, prefixes);
    long snapshotId =
        metadata.currentSnapshot() == null ? -1 : metadata.currentSnapshot().snapshotId();
    Map<String, String> properties = updateProperties(metadata.properties(), prefixes);

    return new TableMetadata(
        null,
        metadata.formatVersion(),
        metadata.uuid(),
        newLocation,
        metadata.lastSequenceNumber(),
        metadata.lastUpdatedMillis(),
        metadata.lastColumnId(),
        metadata.currentSchemaId(),
        metadata.schemas(),
        metadata.defaultSpecId(),
        metadata.specs(),
        metadata.lastAssignedPartitionId(),
        metadata.defaultSortOrderId(),
        metadata.sortOrders(),
        properties,
        snapshotId,
        newSnapshots,
        null,
        metadata.snapshotLog(),
        metadataLogEntries,
        metadata.refs(),
        updatePathInStatisticsFiles(metadata.statisticsFiles(), prefixes),
        updatePathInPartitionStatisticsFiles(metadata.partitionStatisticsFiles(), prefixes),
        metadata.nextRowId(),
        metadata.encryptionKeys(),
        metadata.changes());
  }

  private static Map<String, String> updateProperties(
      Map<String, String> tableProperties, PrefixMapping prefixes) {
    Map<String, String> properties = Maps.newHashMap(tableProperties);
    updatePathInProperty(properties, prefixes, TableProperties.OBJECT_STORE_PATH);
    updatePathInProperty(properties, prefixes, TableProperties.WRITE_FOLDER_STORAGE_LOCATION);
    updatePathInProperty(properties, prefixes, TableProperties.WRITE_DATA_LOCATION);
    updatePathInProperty(properties, prefixes, TableProperties.WRITE_METADATA_LOCATION);

    return properties;
  }

  private static void updatePathInProperty(
      Map<String, String> properties, PrefixMapping prefixes, String propertyName) {
    if (properties.containsKey(propertyName)) {
      properties.put(propertyName, prefixes.newPath(properties.get(propertyName)));
    }
  }

  private static List<StatisticsFile> updatePathInStatisticsFiles(
      List<StatisticsFile> statisticsFiles, PrefixMapping prefixes) {
    return statisticsFiles.stream()
        .map(
            existing ->
                new GenericStatisticsFile(
                    existing.snapshotId(),
                    prefixes.newPath(existing.path()),
                    existing.fileSizeInBytes(),
                    existing.fileFooterSizeInBytes(),
                    existing.blobMetadata()))
        .collect(Collectors.toList());
  }

  /**
   * This method updates the file paths in a list of PartitionStatisticsFile. It replaces the source
   * prefixes in the file paths with their target prefixes.
   *
   * @param partitionStatisticsFiles The list of PartitionStatisticsFile to update.
   * @param prefixes The source prefixes and the target prefixes that replace them.
   * @return A new list of PartitionStatisticsFile with updated file paths.
   */
  private static List<PartitionStatisticsFile> updatePathInPartitionStatisticsFiles(
      List<PartitionStatisticsFile> partitionStatisticsFiles, PrefixMapping prefixes) {

    return partitionStatisticsFiles.stream()
        .map(
            existing ->
                ImmutableGenericPartitionStatisticsFile.builder()
                    .snapshotId(existing.snapshotId())
                    .path(prefixes.newPath(existing.path()))
                    .fileSizeInBytes(existing.fileSizeInBytes())
                    .build())
        .collect(Collectors.toList());
  }

  private static List<TableMetadata.MetadataLogEntry> updatePathInMetadataLogs(
      TableMetadata metadata, PrefixMapping prefixes) {
    List<TableMetadata.MetadataLogEntry> metadataLogEntries =
        Lists.newArrayListWithCapacity(metadata.previousFiles().size());
    for (TableMetadata.MetadataLogEntry metadataLog : metadata.previousFiles()) {
      TableMetadata.MetadataLogEntry newMetadataLog =
          new TableMetadata.MetadataLogEntry(
              metadataLog.timestampMillis(), prefixes.newPath(metadataLog.file()));
      metadataLogEntries.add(newMetadataLog);
    }
    return metadataLogEntries;
  }

  private static List<Snapshot> updatePathInSnapshots(
      TableMetadata metadata, PrefixMapping prefixes) {
    List<Snapshot> newSnapshots = Lists.newArrayListWithCapacity(metadata.snapshots().size());
    for (Snapshot snapshot : metadata.snapshots()) {
      String manifestList = snapshot.manifestListLocation();
      String rootManifest = snapshot.rootManifestLocation();
      Snapshot newSnapshot =
          new BaseSnapshot(
              snapshot.sequenceNumber(),
              snapshot.snapshotId(),
              snapshot.parentId(),
              snapshot.timestampMillis(),
              snapshot.operation(),
              snapshot.summary(),
              snapshot.schemaId(),
              manifestList == null ? null : prefixes.newPath(manifestList),
              rootManifest == null ? null : prefixes.newPath(rootManifest),
              snapshot.firstRowId(),
              snapshot.addedRows(),
              snapshot.keyId());
      newSnapshots.add(newSnapshot);
    }
    return newSnapshots;
  }

  /**
   * Rewrite a manifest list representing a snapshot, replacing path references.
   *
   * @param snapshot snapshot represented by the manifest list
   * @param io file io
   * @param tableMetadata metadata of table
   * @param rewrittenManifestLengths byte length of each manifest rewritten by this run, keyed by
   *     source manifest path. Only these manifests are rewritten; any other manifest in the
   *     snapshot keeps the length recorded in the source table.
   * @param sourcePrefix source prefix that will be replaced
   * @param targetPrefix target prefix that will replace it
   * @param stagingDir staging directory
   * @param outputPath location to write the manifest list
   * @return a copy plan for manifest files whose metadata were contained in the rewritten manifest
   *     list
   * @deprecated since 1.13.0, will be removed in 1.14.0; use {@link #rewriteManifestList(Snapshot,
   *     FileIO, int, Map, Map, PrefixMapping, String, String)} instead.
   */
  @Deprecated
  public static RewriteResult<ManifestFile> rewriteManifestList(
      Snapshot snapshot,
      FileIO io,
      TableMetadata tableMetadata,
      Map<String, Long> rewrittenManifestLengths,
      String sourcePrefix,
      String targetPrefix,
      String stagingDir,
      String outputPath) {
    return rewriteManifestList(
        snapshot,
        io,
        tableMetadata.formatVersion(),
        rewrittenManifestLengths,
        Collections.emptyMap(),
        PrefixMapping.of(sourcePrefix, targetPrefix),
        stagingDir,
        outputPath);
  }

  /**
   * Rewrite a manifest list representing a snapshot, replacing path references.
   *
   * @param snapshot snapshot represented by the manifest list
   * @param io file io
   * @param formatVersion format version of the table
   * @param rewrittenManifestLengths byte length of each manifest rewritten by this run, keyed by
   *     source manifest path
   * @param targetManifestLengths byte length at the target of manifests that are not rewritten,
   *     keyed by source manifest path; any other manifest keeps its source length
   * @param sourcePrefix source prefix that will be replaced
   * @param targetPrefix target prefix that will replace it
   * @param stagingDir staging directory
   * @param outputPath location to write the manifest list
   * @return a copy plan for the rewritten manifests
   * @deprecated since 1.13.0, will be removed in 1.14.0; use {@link #rewriteManifestList(Snapshot,
   *     FileIO, int, Map, Map, PrefixMapping, String, String)} instead.
   */
  @Deprecated
  public static RewriteResult<ManifestFile> rewriteManifestList(
      Snapshot snapshot,
      FileIO io,
      int formatVersion,
      Map<String, Long> rewrittenManifestLengths,
      Map<String, Long> targetManifestLengths,
      String sourcePrefix,
      String targetPrefix,
      String stagingDir,
      String outputPath) {
    return rewriteManifestList(
        snapshot,
        io,
        formatVersion,
        rewrittenManifestLengths,
        targetManifestLengths,
        PrefixMapping.of(sourcePrefix, targetPrefix),
        stagingDir,
        outputPath);
  }

  /**
   * Rewrite a manifest list representing a snapshot, replacing path references.
   *
   * @param snapshot snapshot represented by the manifest list
   * @param io file io
   * @param formatVersion format version of the table
   * @param rewrittenManifestLengths byte length of each manifest rewritten by this run, keyed by
   *     source manifest path
   * @param targetManifestLengths byte length at the target of manifests that are not rewritten,
   *     keyed by source manifest path; any other manifest keeps its source length
   * @param prefixes source prefixes and the target prefixes that replace them
   * @param stagingDir staging directory
   * @param outputPath location to write the manifest list
   * @return a copy plan for the rewritten manifests
   */
  public static RewriteResult<ManifestFile> rewriteManifestList(
      Snapshot snapshot,
      FileIO io,
      int formatVersion,
      Map<String, Long> rewrittenManifestLengths,
      Map<String, Long> targetManifestLengths,
      PrefixMapping prefixes,
      String stagingDir,
      String outputPath) {
    RewriteResult<ManifestFile> result = new RewriteResult<>();
    OutputFile outputFile = io.newOutputFile(outputPath);

    List<ManifestFile> manifestFiles = manifestFilesInSnapshot(io, snapshot);
    manifestFiles.forEach(
        mf ->
            Preconditions.checkArgument(
                prefixes.hasSourcePrefix(mf.path()),
                "Encountered manifest file %s not under the source prefix %s",
                mf.path(),
                prefixes.describedSourcePrefixes));

    long carriedOver =
        manifestFiles.stream()
            .filter(
                mf ->
                    !rewrittenManifestLengths.containsKey(mf.path())
                        && !targetManifestLengths.containsKey(mf.path()))
            .count();
    if (carriedOver > 0) {
      LOG.info(
          "{} of {} manifests in {} were not rewritten in this run and keep their source length",
          carriedOver,
          manifestFiles.size(),
          snapshot.manifestListLocation());
    }

    EncryptionManager encryptionManager =
        (io instanceof EncryptingFileIO)
            ? ((EncryptingFileIO) io).encryptionManager()
            : PlaintextEncryptionManager.instance();

    try (FileAppender<ManifestFile> writer =
        ManifestLists.write(
            formatVersion,
            outputFile,
            encryptionManager,
            snapshot.snapshotId(),
            snapshot.parentId(),
            snapshot.sequenceNumber(),
            snapshot.firstRowId())) {

      for (ManifestFile file : manifestFiles) {
        ManifestFile newFile = file.copy();
        ((StructLike) newFile).set(0, prefixes.newPath(newFile.path()));
        ((StructLike) newFile)
            .set(
                1,
                rewrittenManifestLengths.getOrDefault(
                    file.path(), targetManifestLengths.getOrDefault(file.path(), file.length())));
        writer.add(newFile);

        if (rewrittenManifestLengths.containsKey(file.path())) {
          result.toRewrite().add(file);
          result
              .copyPlan()
              .add(Pair.of(prefixes.stagingPath(file.path(), stagingDir), newFile.path()));
        }
      }
      return result;
    } catch (IOException e) {
      throw new UncheckedIOException(
          "Failed to rewrite the manifest list file " + snapshot.manifestListLocation(), e);
    }
  }

  private static List<ManifestFile> manifestFilesInSnapshot(FileIO io, Snapshot snapshot) {
    try {
      return snapshot.allManifests(io);
    } catch (RuntimeIOException e) {
      LOG.warn("Failed to read manifest list {}", snapshot.manifestListLocation(), e);
      return ImmutableList.of();
    }
  }

  /**
   * Rewrite a data manifest, replacing path references.
   *
   * @param manifestFile source manifest file to rewrite
   * @param snapshotIds snapshot ids for filtering returned data manifest entries
   * @param outputFile output file to rewrite manifest file to
   * @param io file io
   * @param format format of the manifest file
   * @param specsById map of partition specs by id
   * @param sourcePrefix source prefix that will be replaced
   * @param targetPrefix target prefix that will replace it
   * @return a copy plan of content files in the manifest that was rewritten, recording the
   *     rewritten manifest's byte length
   * @deprecated since 1.13.0, will be removed in 1.14.0; use {@link
   *     #rewriteDataManifest(ManifestFile, long, Set, OutputFile, FileIO, int, Map, PrefixMapping)}
   *     instead.
   */
  @Deprecated
  public static RewriteResult<DataFile> rewriteDataManifest(
      ManifestFile manifestFile,
      Set<Long> snapshotIds,
      OutputFile outputFile,
      FileIO io,
      int format,
      Map<Integer, PartitionSpec> specsById,
      String sourcePrefix,
      String targetPrefix)
      throws IOException {
    return writeDataManifest(
        manifestFile,
        entry -> snapshotIds.contains(entry.snapshotId()),
        outputFile,
        io,
        format,
        specsById,
        PrefixMapping.of(sourcePrefix, targetPrefix));
  }

  /**
   * Rewrite a data manifest, replacing path references.
   *
   * <p>The copy plan holds the live entries committed after the start version and can also hold
   * entries already in the target. Pass 0 and an empty set to include every live entry.
   *
   * @param manifestFile source manifest file to rewrite
   * @param startSequenceNumber last sequence number of the start version, or 0 if it has none
   * @param startSnapshotIds ids of the snapshots in the start version, not the snapshots to copy
   * @param outputFile output file to rewrite manifest file to
   * @param io file io
   * @param format format of the manifest file
   * @param specsById map of partition specs by id
   * @param sourcePrefix source prefix that will be replaced
   * @param targetPrefix target prefix that will replace it
   * @return a copy plan of content files in the manifest that was rewritten, recording the
   *     rewritten manifest's byte length
   * @deprecated since 1.13.0, will be removed in 1.14.0; use {@link
   *     #rewriteDataManifest(ManifestFile, long, Set, OutputFile, FileIO, int, Map, PrefixMapping)}
   *     instead.
   */
  @Deprecated
  public static RewriteResult<DataFile> rewriteDataManifest(
      ManifestFile manifestFile,
      long startSequenceNumber,
      Set<Long> startSnapshotIds,
      OutputFile outputFile,
      FileIO io,
      int format,
      Map<Integer, PartitionSpec> specsById,
      String sourcePrefix,
      String targetPrefix)
      throws IOException {
    return rewriteDataManifest(
        manifestFile,
        startSequenceNumber,
        startSnapshotIds,
        outputFile,
        io,
        format,
        specsById,
        PrefixMapping.of(sourcePrefix, targetPrefix));
  }

  /**
   * Rewrite a data manifest, replacing path references.
   *
   * <p>The copy plan holds the live entries committed after the start version and can also hold
   * entries already in the target. Pass 0 and an empty set to include every live entry.
   *
   * @param manifestFile source manifest file to rewrite
   * @param startSequenceNumber last sequence number of the start version, or 0 if it has none
   * @param startSnapshotIds ids of the snapshots in the start version, not the snapshots to copy
   * @param outputFile output file to rewrite manifest file to
   * @param io file io
   * @param format format of the manifest file
   * @param specsById map of partition specs by id
   * @param prefixes source prefixes and the target prefixes that replace them
   * @return a copy plan of content files in the manifest that was rewritten, recording the
   *     rewritten manifest's byte length
   */
  public static RewriteResult<DataFile> rewriteDataManifest(
      ManifestFile manifestFile,
      long startSequenceNumber,
      Set<Long> startSnapshotIds,
      OutputFile outputFile,
      FileIO io,
      int format,
      Map<Integer, PartitionSpec> specsById,
      PrefixMapping prefixes)
      throws IOException {
    return writeDataManifest(
        manifestFile,
        committedAfter(startSequenceNumber, startSnapshotIds),
        outputFile,
        io,
        format,
        specsById,
        prefixes);
  }

  private static RewriteResult<DataFile> writeDataManifest(
      ManifestFile manifestFile,
      Predicate<ManifestEntry<?>> inCopyPlan,
      OutputFile outputFile,
      FileIO io,
      int format,
      Map<Integer, PartitionSpec> specsById,
      PrefixMapping prefixes)
      throws IOException {
    PartitionSpec spec = specsById.get(manifestFile.partitionSpecId());
    ManifestWriter<DataFile> writer =
        ManifestFiles.write(format, spec, outputFile, manifestFile.snapshotId());
    RewriteResult<DataFile> result;
    try (writer;
        ManifestReader<DataFile> reader =
            ManifestFiles.read(manifestFile, io, specsById).select(Arrays.asList("*"))) {
      result =
          StreamSupport.stream(reader.entries().spliterator(), false)
              .map(entry -> writeDataFileEntry(entry, inCopyPlan, spec, prefixes, writer))
              .reduce(new RewriteResult<>(), RewriteResult::append);
    }

    result.addRewrittenManifestLength(manifestFile.path(), writer.length());
    return result;
  }

  /**
   * Rewrite a delete manifest, replacing path references.
   *
   * <p>This is a metadata-only operation: position delete file content is rewritten separately (see
   * {@link #rewritePositionDelete}). The actual sizes of those rewritten files are supplied via
   * {@code rewrittenDeleteFileSizes} and recorded in the manifest so that {@code
   * file_size_in_bytes} stays consistent with the rewritten file on disk.
   *
   * @param manifestFile source delete manifest to rewrite
   * @param snapshotIds snapshot ids for filtering returned delete manifest entries
   * @param outputFile output file to rewrite manifest file to
   * @param io file io
   * @param format format of the manifest file
   * @param specsById map of partition specs by id
   * @param sourcePrefix source prefix that will be replaced
   * @param targetPrefix target prefix that will replace it
   * @param stagingLocation staging location for rewritten position delete files
   * @param rewrittenDeleteFileSizes map from source position delete file path to the actual size of
   *     the rewritten file; entries absent from the map keep their original size
   * @return a copy plan of content files in the manifest that was rewritten, recording the
   *     rewritten manifest's byte length
   * @deprecated since 1.13.0, will be removed in 1.14.0; use {@link
   *     #rewriteDeleteManifest(ManifestFile, long, Set, OutputFile, FileIO, int, Map,
   *     PrefixMapping, String, Map)} instead.
   */
  @Deprecated
  public static RewriteResult<DeleteFile> rewriteDeleteManifest(
      ManifestFile manifestFile,
      Set<Long> snapshotIds,
      OutputFile outputFile,
      FileIO io,
      int format,
      Map<Integer, PartitionSpec> specsById,
      String sourcePrefix,
      String targetPrefix,
      String stagingLocation,
      Map<String, Long> rewrittenDeleteFileSizes)
      throws IOException {
    return writeDeleteManifest(
        manifestFile,
        entry -> snapshotIds.contains(entry.snapshotId()),
        outputFile,
        io,
        format,
        specsById,
        PrefixMapping.of(sourcePrefix, targetPrefix),
        stagingLocation,
        rewrittenDeleteFileSizes);
  }

  /**
   * Rewrite a delete manifest, replacing path references.
   *
   * <p>Position delete file contents are rewritten separately, and {@code rewrittenDeleteFileSizes}
   * supplies their new sizes.
   *
   * <p>The copy plan holds the live entries committed after the start version and can also hold
   * entries already in the target. Pass 0 and an empty set to include every live entry.
   *
   * @param manifestFile source delete manifest to rewrite
   * @param startSequenceNumber last sequence number of the start version, or 0 if it has none
   * @param startSnapshotIds ids of the snapshots in the start version, not the snapshots to copy
   * @param outputFile output file to rewrite manifest file to
   * @param io file io
   * @param format format of the manifest file
   * @param specsById map of partition specs by id
   * @param sourcePrefix source prefix that will be replaced
   * @param targetPrefix target prefix that will replace it
   * @param stagingLocation staging location for rewritten position delete files
   * @param rewrittenDeleteFileSizes map from source position delete file path to the actual size of
   *     the rewritten file; entries absent from the map keep their original size
   * @return a copy plan of content files in the manifest that was rewritten, recording the
   *     rewritten manifest's byte length
   * @deprecated since 1.13.0, will be removed in 1.14.0; use {@link
   *     #rewriteDeleteManifest(ManifestFile, long, Set, OutputFile, FileIO, int, Map,
   *     PrefixMapping, String, Map)} instead.
   */
  @Deprecated
  public static RewriteResult<DeleteFile> rewriteDeleteManifest(
      ManifestFile manifestFile,
      long startSequenceNumber,
      Set<Long> startSnapshotIds,
      OutputFile outputFile,
      FileIO io,
      int format,
      Map<Integer, PartitionSpec> specsById,
      String sourcePrefix,
      String targetPrefix,
      String stagingLocation,
      Map<String, Long> rewrittenDeleteFileSizes)
      throws IOException {
    return rewriteDeleteManifest(
        manifestFile,
        startSequenceNumber,
        startSnapshotIds,
        outputFile,
        io,
        format,
        specsById,
        PrefixMapping.of(sourcePrefix, targetPrefix),
        stagingLocation,
        rewrittenDeleteFileSizes);
  }

  /**
   * Rewrite a delete manifest, replacing path references.
   *
   * <p>Position delete file contents are rewritten separately, and {@code rewrittenDeleteFileSizes}
   * supplies their new sizes.
   *
   * <p>The copy plan holds the live entries committed after the start version and can also hold
   * entries already in the target. Pass 0 and an empty set to include every live entry.
   *
   * @param manifestFile source delete manifest to rewrite
   * @param startSequenceNumber last sequence number of the start version, or 0 if it has none
   * @param startSnapshotIds ids of the snapshots in the start version, not the snapshots to copy
   * @param outputFile output file to rewrite manifest file to
   * @param io file io
   * @param format format of the manifest file
   * @param specsById map of partition specs by id
   * @param prefixes source prefixes and the target prefixes that replace them
   * @param stagingLocation staging location for rewritten position delete files
   * @param rewrittenDeleteFileSizes map from source position delete file path to the actual size of
   *     the rewritten file; entries absent from the map keep their original size
   * @return a copy plan of content files in the manifest that was rewritten, recording the
   *     rewritten manifest's byte length
   */
  public static RewriteResult<DeleteFile> rewriteDeleteManifest(
      ManifestFile manifestFile,
      long startSequenceNumber,
      Set<Long> startSnapshotIds,
      OutputFile outputFile,
      FileIO io,
      int format,
      Map<Integer, PartitionSpec> specsById,
      PrefixMapping prefixes,
      String stagingLocation,
      Map<String, Long> rewrittenDeleteFileSizes)
      throws IOException {
    return writeDeleteManifest(
        manifestFile,
        committedAfter(startSequenceNumber, startSnapshotIds),
        outputFile,
        io,
        format,
        specsById,
        prefixes,
        stagingLocation,
        rewrittenDeleteFileSizes);
  }

  private static RewriteResult<DeleteFile> writeDeleteManifest(
      ManifestFile manifestFile,
      Predicate<ManifestEntry<?>> inCopyPlan,
      OutputFile outputFile,
      FileIO io,
      int format,
      Map<Integer, PartitionSpec> specsById,
      PrefixMapping prefixes,
      String stagingLocation,
      Map<String, Long> rewrittenDeleteFileSizes)
      throws IOException {
    PartitionSpec spec = specsById.get(manifestFile.partitionSpecId());
    ManifestWriter<DeleteFile> writer =
        ManifestFiles.writeDeleteManifest(format, spec, outputFile, manifestFile.snapshotId());
    RewriteResult<DeleteFile> result;
    try (writer;
        ManifestReader<DeleteFile> reader =
            ManifestFiles.readDeleteManifest(manifestFile, io, specsById)
                .select(Arrays.asList("*"))) {
      result =
          StreamSupport.stream(reader.entries().spliterator(), false)
              .map(
                  entry ->
                      writeDeleteFileEntry(
                          entry,
                          inCopyPlan,
                          spec,
                          prefixes,
                          stagingLocation,
                          writer,
                          rewrittenDeleteFileSizes))
              .reduce(new RewriteResult<>(), RewriteResult::append);
    }

    result.addRewrittenManifestLength(manifestFile.path(), writer.length());
    return result;
  }

  private static Predicate<ManifestEntry<?>> committedAfter(
      long startSequenceNumber, Set<Long> startSnapshotIds) {
    return entry -> {
      Long fileSequenceNumber = entry.fileSequenceNumber();
      // an equal sequence number can come from a retried replace, so the snapshot decides
      if (startSequenceNumber > 0
          && fileSequenceNumber != null
          && fileSequenceNumber != startSequenceNumber) {
        return fileSequenceNumber > startSequenceNumber;
      }

      return !startSnapshotIds.contains(entry.snapshotId());
    };
  }

  private static RewriteResult<DataFile> writeDataFileEntry(
      ManifestEntry<DataFile> entry,
      Predicate<ManifestEntry<?>> inCopyPlan,
      PartitionSpec spec,
      PrefixMapping prefixes,
      ManifestWriter<DataFile> writer) {
    RewriteResult<DataFile> result = new RewriteResult<>();
    DataFile dataFile = entry.file();
    String sourceDataFilePath = dataFile.location();
    Preconditions.checkArgument(
        prefixes.hasSourcePrefix(sourceDataFilePath),
        "Encountered data file %s not under the source prefix %s",
        sourceDataFilePath,
        prefixes.describedSourcePrefixes);
    String targetDataFilePath = prefixes.newPath(sourceDataFilePath);
    DataFile newDataFile =
        DataFiles.builder(spec).copy(entry.file()).withPath(targetDataFilePath).build();
    appendEntryWithFile(entry, writer, newDataFile);
    // deleted entries and entries already in the target stay in metadata only
    if (entry.isLive() && inCopyPlan.test(entry)) {
      result.copyPlan().add(Pair.of(sourceDataFilePath, newDataFile.location()));
    }
    return result;
  }

  private static RewriteResult<DeleteFile> writeDeleteFileEntry(
      ManifestEntry<DeleteFile> entry,
      Predicate<ManifestEntry<?>> inCopyPlan,
      PartitionSpec spec,
      PrefixMapping prefixes,
      String stagingLocation,
      ManifestWriter<DeleteFile> writer,
      Map<String, Long> rewrittenDeleteFileSizes) {

    DeleteFile file = entry.file();
    RewriteResult<DeleteFile> result = new RewriteResult<>();

    switch (file.content()) {
      case POSITION_DELETES:
        // Path rewrites change the file size; use the measured size, falling back to the original
        // for entries that were not rewritten (e.g. deleted entries not copied to the target).
        long fileSizeInBytes =
            rewrittenDeleteFileSizes.getOrDefault(file.location(), file.fileSizeInBytes());
        DeleteFile posDeleteFile = newPositionDeleteEntry(file, spec, prefixes, fileSizeInBytes);
        appendEntryWithFile(entry, writer, posDeleteFile);
        // deleted entries and entries already in the target stay in metadata only
        if (entry.isLive() && inCopyPlan.test(entry)) {
          result
              .copyPlan()
              .add(
                  Pair.of(
                      prefixes.stagingPath(file.location(), stagingLocation),
                      posDeleteFile.location()));
        }
        result.toRewrite().add(file.copy());
        return result;
      case EQUALITY_DELETES:
        DeleteFile eqDeleteFile = newEqualityDeleteEntry(file, spec, prefixes);
        appendEntryWithFile(entry, writer, eqDeleteFile);
        if (entry.isLive() && inCopyPlan.test(entry)) {
          // No need to rewrite equality delete files as they do not contain absolute file paths.
          result.copyPlan().add(Pair.of(file.location(), eqDeleteFile.location()));
        }
        return result;

      default:
        throw new UnsupportedOperationException("Unsupported delete file type: " + file.content());
    }
  }

  private static <F extends ContentFile<F>> void appendEntryWithFile(
      ManifestEntry<F> entry, ManifestWriter<F> writer, F file) {

    switch (entry.status()) {
      case ADDED:
        // keep the data sequence number of the entry: a rewrite commits its files with the
        // sequence number at which it started, not with the sequence number of its manifest
        writer.add(file, entry.dataSequenceNumber());
        break;
      case EXISTING:
        writer.existing(
            file, entry.snapshotId(), entry.dataSequenceNumber(), entry.fileSequenceNumber());
        break;
      case DELETED:
        writer.delete(file, entry.dataSequenceNumber(), entry.fileSequenceNumber());
        break;
    }
  }

  private static DeleteFile newEqualityDeleteEntry(
      DeleteFile file, PartitionSpec spec, PrefixMapping prefixes) {
    String path = file.location();

    if (!prefixes.hasSourcePrefix(path)) {
      throw new UnsupportedOperationException(
          "Expected delete file to be under the source prefix: "
              + prefixes.describedSourcePrefixes
              + " but was "
              + path);
    }
    String newPath = prefixes.newPath(path);
    return FileMetadata.deleteFileBuilder(spec).copy(file).withPath(newPath).build();
  }

  private static DeleteFile newPositionDeleteEntry(
      DeleteFile file, PartitionSpec spec, PrefixMapping prefixes, long fileSizeInBytes) {
    String path = file.location();
    Preconditions.checkArgument(
        prefixes.hasSourcePrefix(path),
        "Expected delete file %s to start with prefix: %s",
        path,
        prefixes.describedSourcePrefixes);

    FileMetadata.Builder builder =
        FileMetadata.deleteFileBuilder(spec)
            .copy(file)
            .withPath(prefixes.newPath(path))
            .withFileSizeInBytes(fileSizeInBytes)
            .withMetrics(ContentFileUtil.replacePathBounds(file, prefixes));

    // Update referencedDataFile for DV files
    String newReferencedDataFile = rewriteReferencedDataFilePathForDV(file, prefixes);
    if (newReferencedDataFile != null) {
      builder.withReferencedDataFile(newReferencedDataFile);
    }

    return builder.build();
  }

  /**
   * Replace the referenced data file path for a DV (Deletion Vector) file.
   *
   * <p>For DV files, returns the updated path with the target prefix. For non-DV files or files
   * without a referenced data file, returns null.
   *
   * @param deleteFile delete file to check
   * @param prefixes source prefixes and the target prefixes that replace them
   * @return updated referenced data file path, or null if not applicable
   */
  private static String rewriteReferencedDataFilePathForDV(
      DeleteFile deleteFile, PrefixMapping prefixes) {
    if (!ContentFileUtil.isDV(deleteFile) || deleteFile.referencedDataFile() == null) {
      return null;
    }

    String oldReferencedDataFile = deleteFile.referencedDataFile();
    if (prefixes.hasSourcePrefix(oldReferencedDataFile)) {
      return prefixes.newPath(oldReferencedDataFile);
    }

    return oldReferencedDataFile;
  }

  /** Class providing engine-specific methods to read and write position delete files. */
  public interface PositionDeleteReaderWriter extends Serializable {
    CloseableIterable<Record> reader(InputFile inputFile, FileFormat format, PartitionSpec spec);

    PositionDeleteWriter<Record> writer(
        OutputFile outputFile, FileFormat format, PartitionSpec spec, StructLike partition)
        throws IOException;
  }

  /**
   * Rewrite a position delete file, replacing path references, and return the size of the rewritten
   * file.
   *
   * <p>The size is measured from the writer after it is closed (rather than via a separate {@code
   * getLength()}/HEAD call), so it is accurate even on file systems where the length of an
   * in-progress write underreports. Callers record this size as {@code file_size_in_bytes} in the
   * rewritten manifest.
   *
   * @param deleteFile source position delete file to rewrite
   * @param outputFile output file to write the rewritten delete file to
   * @param io file io
   * @param spec spec of delete file
   * @param sourcePrefix source prefix that will be replaced
   * @param targetPrefix target prefix to replace it
   * @param posDeleteReaderWriter class to read and write position delete files
   * @return the size in bytes of the rewritten file
   * @deprecated since 1.13.0, will be removed in 1.14.0; use {@link
   *     #rewritePositionDelete(DeleteFile, OutputFile, FileIO, PartitionSpec, PrefixMapping,
   *     PositionDeleteReaderWriter)} instead.
   */
  @Deprecated
  public static long rewritePositionDelete(
      DeleteFile deleteFile,
      OutputFile outputFile,
      FileIO io,
      PartitionSpec spec,
      String sourcePrefix,
      String targetPrefix,
      PositionDeleteReaderWriter posDeleteReaderWriter)
      throws IOException {
    return rewritePositionDelete(
        deleteFile,
        outputFile,
        io,
        spec,
        PrefixMapping.of(sourcePrefix, targetPrefix),
        posDeleteReaderWriter);
  }

  /**
   * Rewrite a position delete file, replacing path references, and return the size of the rewritten
   * file.
   *
   * @param deleteFile source position delete file to rewrite
   * @param outputFile output file to write the rewritten delete file to
   * @param io file io
   * @param spec spec of delete file
   * @param prefixes source prefixes and the target prefixes that replace them
   * @param posDeleteReaderWriter class to read and write position delete files
   * @return the size in bytes of the rewritten file
   */
  public static long rewritePositionDelete(
      DeleteFile deleteFile,
      OutputFile outputFile,
      FileIO io,
      PartitionSpec spec,
      PrefixMapping prefixes,
      PositionDeleteReaderWriter posDeleteReaderWriter)
      throws IOException {
    String path = deleteFile.location();
    if (!prefixes.hasSourcePrefix(path)) {
      throw new UnsupportedOperationException(
          String.format(
              "Expected delete file %s to start with prefix: %s",
              path, prefixes.describedSourcePrefixes));
    }

    // DV files (Puffin format for v3+) need special handling to rewrite internal blob metadata
    if (ContentFileUtil.isDV(deleteFile)) {
      return rewriteDVFile(deleteFile, outputFile, io, prefixes);
    }

    // the rows of a file-scoped delete file all reference one data file, so one pass keeps them
    // sorted
    if (prefixes.sourcePrefixes.length > 1 && !ContentFileUtil.isFileScoped(deleteFile)) {
      return rewritePositionDeleteByTargetPrefix(
          deleteFile, outputFile, io, spec, prefixes, posDeleteReaderWriter);
    }

    // For non-DV position delete files (v2), rewrite using the reader/writer
    InputFile sourceFile = io.newInputFile(path);
    try (CloseableIterable<Record> reader =
        posDeleteReaderWriter.reader(sourceFile, deleteFile.format(), spec)) {
      Record record = null;
      CloseableIterator<Record> recordIt = reader.iterator();

      if (recordIt.hasNext()) {
        record = recordIt.next();
      }

      if (record != null) {
        checkNoRowData(record, path);

        try (PositionDeleteWriter<Record> writer =
            posDeleteReaderWriter.writer(
                outputFile, deleteFile.format(), spec, deleteFile.partition())) {

          writer.write(newPositionDeleteRecord(record, prefixes));

          while (recordIt.hasNext()) {
            record = recordIt.next();
            if (record != null) {
              checkNoRowData(record, path);
              writer.write(newPositionDeleteRecord(record, prefixes));
            }
          }

          writer.close();
          return writer.length();
        }
      }
    }

    return 0;
  }

  // Replacing one source prefix keeps the order of the rows under it, so writing the rows of each
  // source prefix in the order of the target prefixes keeps sorted rows sorted
  private static long rewritePositionDeleteByTargetPrefix(
      DeleteFile deleteFile,
      OutputFile outputFile,
      FileIO io,
      PartitionSpec spec,
      PrefixMapping prefixes,
      PositionDeleteReaderWriter posDeleteReaderWriter)
      throws IOException {
    if (deleteFile.recordCount() == 0) {
      return 0;
    }

    String path = deleteFile.location();
    InputFile sourceFile = io.newInputFile(path);
    try (PositionDeleteWriter<Record> writer =
        posDeleteReaderWriter.writer(
            outputFile, deleteFile.format(), spec, deleteFile.partition())) {
      boolean[] present = null;
      for (int index : prefixes.targetOrder()) {
        if (present == null || present[index]) {
          try (CloseableIterable<Record> rows =
              posDeleteReaderWriter.reader(sourceFile, deleteFile.format(), spec)) {
            present = writeRows(rows.iterator(), index, path, prefixes, writer);
          }
        }
      }

      writer.close();
      return writer.length();
    }
  }

  // writes the rows under the source prefix at the index and returns the source prefixes with rows
  private static boolean[] writeRows(
      CloseableIterator<Record> records,
      int index,
      String deleteFilePath,
      PrefixMapping prefixes,
      PositionDeleteWriter<Record> writer) {
    boolean[] present = new boolean[prefixes.sourcePrefixes.length];
    while (records.hasNext()) {
      Record record = records.next();
      if (record != null) {
        checkNoRowData(record, deleteFilePath);
        int recordIndex = prefixes.indexOf((String) record.get(0));
        present[recordIndex] = true;
        if (recordIndex == index) {
          writer.write(newPositionDeleteRecord(record, prefixes));
        }
      }
    }

    return present;
  }

  /**
   * Rewrite a DV (Deletion Vector) file, updating the referenced data file paths in blob metadata.
   *
   * @param deleteFile source DV file to be rewritten
   * @param outputFile output file to write the rewritten DV to
   * @param io file io
   * @param prefixes source prefixes and the target prefixes that replace them
   * @return the size in bytes of the rewritten DV file
   */
  private static long rewriteDVFile(
      DeleteFile deleteFile, OutputFile outputFile, FileIO io, PrefixMapping prefixes)
      throws IOException {
    List<Blob> rewrittenBlobs = Lists.newArrayList();
    try (PuffinReader reader = Puffin.read(io.newInputFile(deleteFile.location())).build()) {
      // Read all blobs and rewrite them with updated referenced data file paths
      for (Pair<org.apache.iceberg.puffin.BlobMetadata, ByteBuffer> blobPair :
          reader.readAll(reader.fileMetadata().blobs())) {
        org.apache.iceberg.puffin.BlobMetadata blobMetadata = blobPair.first();
        ByteBuffer blobData = blobPair.second();

        // Get the original properties and update the referenced data file path
        Map<String, String> properties = Maps.newHashMap(blobMetadata.properties());
        String referencedDataFile = properties.get("referenced-data-file");
        if (referencedDataFile != null && prefixes.hasSourcePrefix(referencedDataFile)) {
          String newReferencedDataFile = prefixes.newPath(referencedDataFile);
          properties.put("referenced-data-file", newReferencedDataFile);
        }

        // Create a new blob with updated properties
        rewrittenBlobs.add(
            new Blob(
                blobMetadata.type(),
                blobMetadata.inputFields(),
                blobMetadata.snapshotId(),
                blobMetadata.sequenceNumber(),
                blobData,
                PuffinCompressionCodec.forName(blobMetadata.compressionCodec()),
                properties));
      }
    }

    try (PuffinWriter writer =
        Puffin.write(outputFile).createdBy(IcebergBuild.fullVersion()).build()) {
      rewrittenBlobs.forEach(writer::write);
      writer.close();
      return writer.length();
    }
  }

  private static void checkNoRowData(Record record, String deleteFilePath) {
    Preconditions.checkArgument(
        record.size() == 2 || record.get(2) == null,
        "Cannot rewrite position delete file with row data for %s",
        deleteFilePath);
  }

  private static PositionDelete newPositionDeleteRecord(Record record, PrefixMapping prefixes) {
    PositionDelete delete = PositionDelete.create();
    String oldPath = (String) record.get(0);
    if (!prefixes.hasSourcePrefix(oldPath)) {
      throw new UnsupportedOperationException(
          "Expected delete file to be under the source prefix: "
              + prefixes.describedSourcePrefixes
              + " but was "
              + oldPath);
    }
    String newPath = prefixes.newPath(oldPath);
    delete.set(newPath, (Long) record.get(1));
    return delete;
  }

  /**
   * Rewrite a path by replacing its source prefix with a target prefix.
   *
   * <p>If the path equals the source prefix (representing a directory location), the result will be
   * the target prefix with a trailing separator.
   *
   * <p>Trailing separators are normalized: "/a" and "/a/" are treated as equivalent for both path
   * and sourcePrefix.
   *
   * @param path absolute path to rewrite
   * @param sourcePrefix source prefix that will be replaced
   * @param targetPrefix target prefix that will replace it
   * @return new path with source prefix replaced by target prefix
   * @throws IllegalArgumentException if path is not under or equal to sourcePrefix
   */
  public static String newPath(String path, String sourcePrefix, String targetPrefix) {
    return combinePaths(targetPrefix, relativize(path, sourcePrefix));
  }

  /**
   * Combine a base path and a relative path.
   *
   * <p>If the relative path is empty, returns the absolute path unchanged. Otherwise, ensures a
   * separator between the base and relative path.
   *
   * @param absolutePath the base path
   * @param relativePath the relative path to append (may be empty)
   * @return the combined path, or absolutePath unchanged if relativePath is empty
   */
  public static String combinePaths(String absolutePath, String relativePath) {
    return relativePath.isEmpty()
        ? absolutePath
        : maybeAppendFileSeparator(absolutePath) + relativePath;
  }

  /** Returns the file name of a path. */
  public static String fileName(String path) {
    String filename = path;
    int lastIndex = path.lastIndexOf(FILE_SEPARATOR);
    if (lastIndex != -1) {
      filename = path.substring(lastIndex + 1);
    }
    return filename;
  }

  /**
   * Compute the relative path from a prefix to a given path.
   *
   * <p>If the path is under the prefix, returns the portion after the prefix. If the path equals
   * the prefix (representing the root directory itself), returns an empty string.
   *
   * <p>Trailing separators are normalized: "/a" and "/a/" are treated as equivalent for both path
   * and prefix. This allows flexibility when paths come from different sources that may or may not
   * include trailing separators.
   *
   * @param path absolute path to relativize
   * @param prefix prefix path to remove
   * @return relative path from prefix to path, or empty string if path equals prefix
   * @throws IllegalArgumentException if path is not under or equal to prefix
   */
  public static String relativize(String path, String prefix) {
    String toRemove = maybeAppendFileSeparator(prefix);
    String normalizedPath = maybeAppendFileSeparator(path);
    if (!normalizedPath.startsWith(toRemove)) {
      throw new IllegalArgumentException(
          String.format("Path %s does not start with %s", normalizedPath, toRemove));
    }
    return normalizedPath.equals(toRemove) ? "" : path.substring(toRemove.length());
  }

  public static String maybeAppendFileSeparator(String path) {
    return path.endsWith(FILE_SEPARATOR) ? path : path + FILE_SEPARATOR;
  }

  /**
   * Construct a staging path under a given staging directory, preserving relative directory
   * structure to avoid conflicts when multiple files have the same name but different paths.
   *
   * @param originalPath source path
   * @param sourcePrefix source prefix to be replaced
   * @param stagingDir staging directory
   * @return a staging path under the staging directory that preserves the relative path structure
   */
  public static String stagingPath(String originalPath, String sourcePrefix, String stagingDir) {
    String relativePath = relativize(originalPath, sourcePrefix);
    return combinePaths(stagingDir, relativePath);
  }
}
