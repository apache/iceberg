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
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.function.Consumer;
import java.util.stream.Collectors;
import org.apache.iceberg.events.CreateSnapshotEvent;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.relocated.com.google.common.collect.Iterables;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.collect.Sets;
import org.apache.iceberg.util.CharSequenceSet;
import org.apache.iceberg.util.ContentFileUtil;
import org.apache.iceberg.util.PartitionSet;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

abstract class MergingSnapshotProducer<ThisT> extends SnapshotProducer<ThisT> {
  private static final Logger LOG = LoggerFactory.getLogger(MergingSnapshotProducer.class);

  private final String tableName;
  private final SnapshotSummary.Builder summaryBuilder = SnapshotSummary.builder();
  private final ProducerActions producer;
  private final RootManifestProducer rootManifestProducer;
  private final ManifestListProducer manifestListProducer;
  private boolean failAnyDelete = false;
  private boolean failMissingDeletePaths = false;

  // update data
  private final List<DataFile> appendedDataFiles = Lists.newArrayList();
  private Expression deleteExpression = Expressions.alwaysFalse();
  private final List<DeleteFile> addedDeleteFiles = Lists.newArrayList();
  private boolean deletesDataFiles = false;
  private boolean deletesDeleteFiles = false;

  private final SnapshotSummary.Builder appendedManifestsSummary = SnapshotSummary.builder();

  private boolean caseSensitive = true;

  MergingSnapshotProducer(String tableName, TableOperations ops) {
    super(ops);
    this.tableName = tableName;
    if (ops.current().formatVersion() < 4) {
      this.manifestListProducer =
          new ManifestListProducer(tableName, ops, snapshotId(), formatVersion());
      this.rootManifestProducer = null;
      this.producer = manifestListProducer;
    } else {
      this.manifestListProducer = null;
      this.rootManifestProducer = new RootManifestProducer(ops, snapshotId());
      this.producer = rootManifestProducer;
    }
  }

  @Override
  public ThisT scanManifestsWith(ExecutorService pool) {
    if (manifestListProducer != null) {
      manifestListProducer.scanWith(pool);
    }

    super.scanManifestsWith(pool);
    return self();
  }

  @Override
  public ThisT writeManifestsWith(ExecutorService pool, int parallelism) {
    if (manifestListProducer != null) {
      manifestListProducer.writeWith(pool, parallelism);
    }

    return self();
  }

  @Override
  public ThisT deleteWith(Consumer<String> deleteCallback) {
    super.deleteWith(deleteCallback);

    if (manifestListProducer != null) {
      manifestListProducer.deleteWith(deleteCallback);
    }

    return self();
  }

  @Override
  public ThisT set(String property, String value) {
    summaryBuilder.set(property, value);
    return self();
  }

  public ThisT caseSensitive(boolean isCaseSensitive) {
    producer.caseSensitive(isCaseSensitive);
    this.caseSensitive = isCaseSensitive;
    return self();
  }

  protected boolean isCaseSensitive() {
    return caseSensitive;
  }

  protected PartitionSpec dataSpec() {
    Set<Integer> specIds =
        addedDataFiles().stream().map(DataFile::specId).collect(Collectors.toSet());
    Preconditions.checkState(
        !specIds.isEmpty(), "Cannot determine partition specs: no data files have been added");
    Preconditions.checkState(
        specIds.size() == 1,
        "Cannot return a single partition spec: data files with different partition specs have been added");
    return spec(Iterables.getOnlyElement(specIds));
  }

  protected Expression rowFilter() {
    return deleteExpression;
  }

  protected List<DataFile> addedDataFiles() {
    return appendedDataFiles;
  }

  protected void failAnyDelete() {
    this.failAnyDelete = true;
  }

  protected void failMissingDeletePaths() {
    this.failMissingDeletePaths = true;
  }

  /**
   * Add a filter to match files to delete. A file will be deleted if all of the rows it contains
   * match this or any other filter passed to this method.
   *
   * @param expr an expression to match rows.
   */
  protected void deleteByRowFilter(Expression expr) {
    producer.deleteByRowFilter(expr);
    this.deleteExpression = expr;
    this.deletesDataFiles = true;
  }

  /** Add a partition tuple to drop from the table during the delete phase. */
  protected void dropPartition(int specId, StructLike partition) {
    producer.deletePartition(specId, partition);
    this.deletesDataFiles = true;
  }

  /** Add a specific data file to be deleted in the new snapshot. */
  protected void delete(DataFile file) {
    producer.deleteDataFile(file);
    this.deletesDataFiles = true;
  }

  /** Add a specific delete file to be deleted in the new snapshot. */
  protected void delete(DeleteFile file) {
    producer.deleteDeleteFile(file);
    this.deletesDeleteFiles = true;
  }

  /** Add a specific data path to be deleted in the new snapshot. */
  protected void delete(CharSequence path) {
    // this is an old call that never worked for delete files and can only be used to remove data
    // files.
    producer.deleteDataFile(path);
  }

  protected boolean deletesDataFiles() {
    return deletesDataFiles;
  }

  protected boolean deletesDeleteFiles() {
    return deletesDeleteFiles;
  }

  protected boolean addsDataFiles() {
    return !appendedDataFiles.isEmpty();
  }

  protected boolean addsDeleteFiles() {
    return !addedDeleteFiles.isEmpty();
  }

  /** Add a data file to the new snapshot. */
  protected void add(DataFile file) {
    Preconditions.checkNotNull(file, "Invalid data file: null");
    producer.appendDataFile(file);
    appendedDataFiles.add(file);
  }

  protected void add(DataFile file, long dataSequenceNumber) {
    Preconditions.checkNotNull(file, "Invalid data file: null");
    producer.appendDataFileAtSeq(file, dataSequenceNumber);
    appendedDataFiles.add(file);
  }

  private PartitionSpec spec(int specId) {
    return ops().current().spec(specId);
  }

  /** Add a delete file to the new snapshot. */
  protected void add(DeleteFile file) {
    Preconditions.checkNotNull(file, "Invalid delete file: null");
    producer.addDeleteFile(file);
    addedDeleteFiles.add(file);
  }

  /** Add a delete file to the new snapshot. */
  protected void add(DeleteFile file, long dataSequenceNumber) {
    Preconditions.checkNotNull(file, "Invalid delete file: null");
    producer.addDeleteFileAtSeq(file, dataSequenceNumber);
    addedDeleteFiles.add(file);
  }

  private int formatVersion() {
    return ops().current().formatVersion();
  }

  /** Add all files in a manifest to the new snapshot. */
  protected void add(ManifestFile manifest) {
    Preconditions.checkArgument(
        manifest.content() == ManifestContent.DATA, "Cannot append delete manifest: %s", manifest);
    producer.appendManifest(manifest);
    appendedManifestsSummary.addedManifest(manifest);
  }

  CommitValidator newValidator(TableMetadata base, Snapshot parent) {
    return CommitValidator.newValidator()
        .io(ops().io())
        .caseSensitive(caseSensitive)
        .setParent(base, parent);
  }

  // data files that this operation's DVs reference, or none if this operation also adds all of
  // them, because DVs for data files added in this operation can't conflict with concurrent commits
  Set<String> dvReferencedDataFilesToValidate() {
    Set<String> referencedDataFiles =
        addedDeleteFiles.stream()
            .filter(ContentFileUtil::isDV)
            .map(DeleteFile::referencedDataFile)
            .collect(Collectors.toSet());

    Set<String> unmatchedReferencedDataFiles = Sets.newHashSet(referencedDataFiles);
    for (DataFile dataFile : appendedDataFiles) {
      if (unmatchedReferencedDataFiles.remove(dataFile.location())
          && unmatchedReferencedDataFiles.isEmpty()) {
        return Set.of();
      }
    }

    return referencedDataFiles;
  }

  /**
   * Validates that no files matching given partitions have been added to the table since a starting
   * snapshot.
   *
   * @param base table metadata to validate
   * @param startingSnapshotId id of the snapshot current at the start of the operation
   * @param partitionSet a set of partitions to filter new conflicting data files
   * @param parent ending snapshot on the lineage being validated
   * @deprecated will be removed in 1.14.0; to add a check, override {@link #validate(TableMetadata,
   *     Snapshot)} and call {@code super.validate} instead.
   */
  @Deprecated
  protected void validateAddedDataFiles(
      TableMetadata base, Long startingSnapshotId, PartitionSet partitionSet, Snapshot parent) {
    CommitValidator.newValidator()
        .io(ops().io())
        .startingSnapshotId(startingSnapshotId)
        .caseSensitive(caseSensitive)
        .conflictDetectionPartitions(partitionSet)
        .setParent(base, parent)
        .assertNoAddedDataFiles();
  }

  /**
   * Validates that no files matching a filter have been added to the table since a starting
   * snapshot.
   *
   * @param base table metadata to validate
   * @param startingSnapshotId id of the snapshot current at the start of the operation
   * @param conflictDetectionFilter an expression used to find new conflicting data files
   * @deprecated will be removed in 1.14.0; to add a check, override {@link #validate(TableMetadata,
   *     Snapshot)} and call {@code super.validate} instead.
   */
  @Deprecated
  protected void validateAddedDataFiles(
      TableMetadata base,
      Long startingSnapshotId,
      Expression conflictDetectionFilter,
      Snapshot parent) {
    CommitValidator.newValidator()
        .io(ops().io())
        .startingSnapshotId(startingSnapshotId)
        .caseSensitive(caseSensitive)
        .conflictDetectionFilter(conflictDetectionFilter)
        .setParent(base, parent)
        .assertNoAddedDataFiles();
  }

  /**
   * Validates that no new delete files that must be applied to the given data files have been added
   * to the table since a starting snapshot.
   *
   * @param base table metadata to validate
   * @param startingSnapshotId id of the snapshot current at the start of the operation
   * @param dataFiles data files to validate have no new row deletes
   * @param newDataFilesDataSequenceNumber sequence number used for new data files or null
   * @param parent ending snapshot on the branch being validated
   * @deprecated will be removed in 1.14.0; to add a check, override {@link #validate(TableMetadata,
   *     Snapshot)} and call {@code super.validate} instead.
   */
  @Deprecated
  protected void validateNoNewDeletesForDataFiles(
      TableMetadata base,
      Long startingSnapshotId,
      Iterable<DataFile> dataFiles,
      Long newDataFilesDataSequenceNumber,
      Snapshot parent) {
    CommitValidator validator =
        CommitValidator.newValidator()
            .io(ops().io())
            .startingSnapshotId(startingSnapshotId)
            .caseSensitive(caseSensitive)
            .setParent(base, parent);
    if (newDataFilesDataSequenceNumber != null) {
      validator.assertNoNewPositionDeletesFor(dataFiles);
    } else {
      validator.assertNoNewDeletesFor(dataFiles);
    }
  }

  /**
   * Validates that no new delete files that must be applied to the given data files have been added
   * to the table since a starting snapshot.
   *
   * @param base table metadata to validate
   * @param startingSnapshotId id of the snapshot current at the start of the operation
   * @param dataFilter a data filter
   * @param dataFiles data files to validate have no new row deletes
   * @param parent ending snapshot on the branch being validated
   * @deprecated will be removed in 1.14.0; to add a check, override {@link #validate(TableMetadata,
   *     Snapshot)} and call {@code super.validate} instead.
   */
  @Deprecated
  protected void validateNoNewDeletesForDataFiles(
      TableMetadata base,
      Long startingSnapshotId,
      Expression dataFilter,
      Iterable<DataFile> dataFiles,
      Snapshot parent) {
    CommitValidator.newValidator()
        .io(ops().io())
        .startingSnapshotId(startingSnapshotId)
        .caseSensitive(caseSensitive)
        .conflictDetectionFilter(dataFilter)
        .setParent(base, parent)
        .assertNoNewDeletesFor(dataFiles);
  }

  /**
   * Validates that no delete files matching a filter have been added to the table since a starting
   * snapshot.
   *
   * @param base table metadata to validate
   * @param startingSnapshotId id of the snapshot current at the start of the operation
   * @param dataFilter an expression used to find new conflicting delete files
   * @param parent ending snapshot on the branch being validated
   * @deprecated will be removed in 1.14.0; to add a check, override {@link #validate(TableMetadata,
   *     Snapshot)} and call {@code super.validate} instead.
   */
  @Deprecated
  protected void validateNoNewDeleteFiles(
      TableMetadata base, Long startingSnapshotId, Expression dataFilter, Snapshot parent) {
    CommitValidator.newValidator()
        .io(ops().io())
        .startingSnapshotId(startingSnapshotId)
        .caseSensitive(caseSensitive)
        .conflictDetectionFilter(dataFilter)
        .setParent(base, parent)
        .assertNoNewRowDeletes();
  }

  /**
   * Validates that no delete files matching a partition set have been added to the table since a
   * starting snapshot.
   *
   * @param base table metadata to validate
   * @param startingSnapshotId id of the snapshot current at the start of the operation
   * @param partitionSet a partition set used to find new conflicting delete files
   * @param parent ending snapshot on the branch being validated
   * @deprecated will be removed in 1.14.0; to add a check, override {@link #validate(TableMetadata,
   *     Snapshot)} and call {@code super.validate} instead.
   */
  @Deprecated
  protected void validateNoNewDeleteFiles(
      TableMetadata base, Long startingSnapshotId, PartitionSet partitionSet, Snapshot parent) {
    CommitValidator.newValidator()
        .io(ops().io())
        .startingSnapshotId(startingSnapshotId)
        .caseSensitive(caseSensitive)
        .conflictDetectionPartitions(partitionSet)
        .setParent(base, parent)
        .assertNoNewRowDeletes();
  }

  /**
   * Validates that no files matching a filter have been deleted from the table since a starting
   * snapshot.
   *
   * @param base table metadata to validate
   * @param startingSnapshotId id of the snapshot current at the start of the operation
   * @param dataFilter an expression used to find deleted data files
   * @param parent ending snapshot on the branch being validated
   * @deprecated will be removed in 1.14.0; to add a check, override {@link #validate(TableMetadata,
   *     Snapshot)} and call {@code super.validate} instead.
   */
  @Deprecated
  protected void validateDeletedDataFiles(
      TableMetadata base, Long startingSnapshotId, Expression dataFilter, Snapshot parent) {
    CommitValidator.newValidator()
        .io(ops().io())
        .startingSnapshotId(startingSnapshotId)
        .caseSensitive(caseSensitive)
        .conflictDetectionFilter(dataFilter)
        .setParent(base, parent)
        .assertNoDeletedDataFiles();
  }

  /**
   * Validates that no files matching a filter have been deleted from the table since a starting
   * snapshot.
   *
   * @param base table metadata to validate
   * @param startingSnapshotId id of the snapshot current at the start of the operation
   * @param partitionSet a partition set used to find deleted data files
   * @param parent ending snapshot on the branch being validated
   * @deprecated will be removed in 1.14.0; to add a check, override {@link #validate(TableMetadata,
   *     Snapshot)} and call {@code super.validate} instead.
   */
  @Deprecated
  protected void validateDeletedDataFiles(
      TableMetadata base, Long startingSnapshotId, PartitionSet partitionSet, Snapshot parent) {
    CommitValidator.newValidator()
        .io(ops().io())
        .startingSnapshotId(startingSnapshotId)
        .caseSensitive(caseSensitive)
        .conflictDetectionPartitions(partitionSet)
        .setParent(base, parent)
        .assertNoDeletedDataFiles();
  }

  /**
   * @deprecated will be removed in 1.14.0; to add a check, override {@link #validate(TableMetadata,
   *     Snapshot)} and call {@code super.validate} instead.
   */
  @Deprecated
  protected void validateDataFilesExist(
      TableMetadata base,
      Long startingSnapshotId,
      CharSequenceSet requiredDataFiles,
      boolean skipDeletes,
      Expression conflictDetectionFilter,
      Snapshot parent) {
    CommitValidator.newValidator()
        .io(ops().io())
        .startingSnapshotId(startingSnapshotId)
        .caseSensitive(caseSensitive)
        .conflictDetectionFilter(conflictDetectionFilter)
        .setParent(base, parent)
        .assertDataFilesExist(requiredDataFiles, skipDeletes);
  }

  /**
   * @deprecated will be removed in 1.14.0; to add a check, override {@link #validate(TableMetadata,
   *     Snapshot)} and call {@code super.validate} instead.
   */
  @Deprecated
  protected void validateAddedDVs(
      TableMetadata base,
      Long startingSnapshotId,
      Expression conflictDetectionFilter,
      Snapshot parent) {
    newValidator(base, parent)
        .startingSnapshotId(startingSnapshotId)
        .conflictDetectionFilter(conflictDetectionFilter)
        .scanWith(workerPool())
        .assertNoNewDVsFor(dvReferencedDataFilesToValidate());
  }

  @Override
  protected Map<String, String> summary() {
    summaryBuilder.setPartitionSummaryLimit(
        ops()
            .current()
            .propertyAsInt(
                TableProperties.WRITE_PARTITION_SUMMARY_LIMIT,
                TableProperties.WRITE_PARTITION_SUMMARY_LIMIT_DEFAULT));
    return summaryBuilder.build();
  }

  @Override
  protected NewSnapshotMetadata writeRootManifest(
      TableMetadata base, Snapshot parent, long sequenceNumber) {
    ValidationException.check(
        rootManifestProducer != null,
        "Cannot commit to table concurrently upgraded to v%s",
        base.formatVersion());

    for (DeleteFile file : addedDeleteFiles) {
      Preconditions.checkArgument(
          ContentFileUtil.isDV(file),
          "Must use DVs for deletes in v%s: %s",
          formatVersion(),
          file.location());
    }

    TrackedFile result = rootManifestProducer.apply(base, parent, sequenceNumber);

    summaryBuilder.clear();
    appendedDataFiles.forEach(file -> summaryBuilder.addedFile(spec(file.specId()), file));

    return new NewSnapshotMetadata(
        null,
        result.location(),
        result.fileSizeInBytes(),
        rootManifestProducer.assignedRowIds(),
        rootManifestProducer.manifestLocations());
  }

  @Override
  public List<ManifestFile> apply(TableMetadata base, Snapshot parent) {
    List<ManifestFile> manifests = manifestListProducer.apply(base, parent, targetBranch());

    List<DataFile> deletedDataFiles = manifestListProducer.deletedDataFiles();
    List<DeleteFile> deletedDeleteFiles = manifestListProducer.deletedDeleteFiles();
    if (failAnyDelete) {
      ValidationException.check(
          deletedDataFiles.isEmpty(),
          "Operation would delete existing data: %s",
          Lists.transform(deletedDataFiles, DataFile::location));
      ValidationException.check(
          deletedDeleteFiles.isEmpty(),
          "Operation would delete existing delete files: %s",
          Lists.transform(deletedDeleteFiles, DeleteFile::location));
    }

    if (failMissingDeletePaths) {
      ValidationException.check(
          manifestListProducer.missingDeletedDataFiles().isEmpty(),
          "Missing required files to delete: %s",
          Lists.transform(manifestListProducer.missingDeletedDataFiles(), DataFile::location));
      ValidationException.check(
          manifestListProducer.missingDeletedDataLocations().isEmpty(),
          "Missing required files to delete: %s",
          manifestListProducer.missingDeletedDataLocations());
      ValidationException.check(
          manifestListProducer.missingDeletedDeleteFiles().isEmpty(),
          "Missing required files to delete: %s",
          Lists.transform(manifestListProducer.missingDeletedDeleteFiles(), DeleteFile::location));
    }

    // the producer ignores duplicates, so use its data files to build the summary
    List<DataFile> addedDataFiles = manifestListProducer.addedDataFiles();
    if (addedDataFiles.size() < appendedDataFiles.size()) {
      LOG.warn(
          "Ignored {} duplicate data files added to table {}",
          appendedDataFiles.size() - addedDataFiles.size(),
          tableName);
    }

    // build the snapshot summary
    summaryBuilder.clear();
    addedDataFiles.forEach(file -> summaryBuilder.addedFile(spec(file.specId()), file));
    summaryBuilder.merge(appendedManifestsSummary);
    manifestListProducer
        .addedDeleteFiles()
        .forEach(file -> summaryBuilder.addedFile(spec(file.specId()), file));
    deletedDataFiles.forEach(file -> summaryBuilder.deletedFile(spec(file.specId()), file));
    deletedDeleteFiles.forEach(file -> summaryBuilder.deletedFile(spec(file.specId()), file));
    summaryBuilder.incrementDuplicateDeletes(manifestListProducer.duplicateDeleteCount());
    updateManifestSummary(summaryBuilder, manifests, manifestListProducer.replacedManifestsCount());

    return manifests;
  }

  @Override
  protected void cleanUncommitted(Set<String> committed) {
    producer.cleanUncommitted(committed);
  }

  @Override
  public Object updateEvent() {
    long snapshotId = snapshotId();

    Snapshot justSaved = ops().current().snapshot(snapshotId);
    if (justSaved == null) {
      justSaved = ops().refresh().snapshot(snapshotId);
    }

    long sequenceNumber = TableMetadata.INVALID_SEQUENCE_NUMBER;
    Map<String, String> summary;
    if (justSaved == null) {
      // The snapshot just saved may not be present if the latest metadata couldn't be loaded due to
      // eventual
      // consistency problems in refresh.
      LOG.warn("Failed to load committed snapshot: omitting sequence number from notifications");
      summary = summary();
    } else {
      sequenceNumber = justSaved.sequenceNumber();
      summary = justSaved.summary();
    }

    return new CreateSnapshotEvent(tableName, operation(), snapshotId, sequenceNumber, summary);
  }

  private void updateManifestSummary(
      SnapshotSummary.Builder builder, List<ManifestFile> manifests, int replacedManifestsCount) {
    int manifestsCreated = 0;
    int manifestsKept = 0;
    for (ManifestFile manifest : manifests) {
      if (snapshotId() == manifest.snapshotId()) {
        manifestsCreated += 1;
      } else if (null != manifest.snapshotId()) {
        manifestsKept += 1;
      }
    }

    builder.set(SnapshotSummary.CREATED_MANIFESTS_COUNT, String.valueOf(manifestsCreated));
    builder.set(SnapshotSummary.KEPT_MANIFESTS_COUNT, String.valueOf(manifestsKept));
    builder.set(SnapshotSummary.REPLACED_MANIFESTS_COUNT, String.valueOf(replacedManifestsCount));
  }
}
