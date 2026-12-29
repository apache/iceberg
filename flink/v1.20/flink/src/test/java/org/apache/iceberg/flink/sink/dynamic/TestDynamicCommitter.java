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
import static org.assertj.core.api.Assertions.fail;

import java.io.IOException;
import java.io.Serializable;
import java.nio.ByteBuffer;
import java.util.Collection;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import org.apache.flink.api.common.JobID;
import org.apache.flink.api.connector.sink2.Committer.CommitRequest;
import org.apache.flink.api.connector.sink2.mocks.MockCommitRequest;
import org.apache.flink.metrics.groups.UnregisteredMetricsGroup;
import org.apache.flink.runtime.jobgraph.OperatorID;
import org.apache.flink.streaming.util.OneInputStreamOperatorTestHarness;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileMetadata;
import org.apache.iceberg.Metrics;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SnapshotRef;
import org.apache.iceberg.SnapshotUpdate;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.TableUtil;
import org.apache.iceberg.UpdateProperties;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.common.DynFields;
import org.apache.iceberg.flink.HadoopCatalogExtension;
import org.apache.iceberg.flink.sink.CommitSummary;
import org.apache.iceberg.io.WriteResult;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.relocated.com.google.common.collect.Iterables;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.relocated.com.google.common.collect.Sets;
import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class TestDynamicCommitter {

  static final String DB = "db";
  static final String SINK_ID = "sinkId";
  static final String TABLE1 = "table";
  static final String TABLE2 = "table2";

  @RegisterExtension
  static final HadoopCatalogExtension CATALOG_EXTENSION = new HadoopCatalogExtension(DB, TABLE1);

  Catalog catalog;

  final int cacheMaximumSize = 10;

  private static final DataFile DATA_FILE =
      DataFiles.builder(PartitionSpec.unpartitioned())
          .withPath("/path/to/data-1.parquet")
          .withFileSizeInBytes(0)
          .withMetrics(
              new Metrics(
                  42L,
                  null, // no column sizes
                  ImmutableMap.of(1, 5L), // value count
                  ImmutableMap.of(1, 0L), // null count
                  null,
                  ImmutableMap.of(1, ByteBuffer.allocate(1)), // lower bounds
                  ImmutableMap.of(1, ByteBuffer.allocate(1)) // upper bounds
                  ))
          .build();

  private static final DataFile DATA_FILE_2 =
      DataFiles.builder(PartitionSpec.unpartitioned())
          .withPath("/path/to/data-2.parquet")
          .withFileSizeInBytes(0)
          .withMetrics(
              new Metrics(
                  24L,
                  null, // no column sizes
                  ImmutableMap.of(1, 3L), // value count
                  ImmutableMap.of(1, 0L), // null count
                  null,
                  ImmutableMap.of(1, ByteBuffer.allocate(1)), // lower bounds
                  ImmutableMap.of(1, ByteBuffer.allocate(1)) // upper bounds
                  ))
          .build();

  private static final DeleteFile DELETE_FILE =
      FileMetadata.deleteFileBuilder(PartitionSpec.unpartitioned())
          .withPath("/path/to/data-3.parquet")
          .withFileSizeInBytes(0)
          .withMetrics(
              new Metrics(
                  24L,
                  null, // no column sizes
                  ImmutableMap.of(1, 3L), // value count
                  ImmutableMap.of(1, 0L), // null count
                  null,
                  ImmutableMap.of(1, ByteBuffer.allocate(1)), // lower bounds
                  ImmutableMap.of(1, ByteBuffer.allocate(1)) // upper bounds
                  ))
          .ofPositionDeletes()
          .build();

  private static final Map<Integer, Collection<WriteResult>> WRITE_RESULT_BY_SPEC =
      Map.of(
          DATA_FILE.specId(),
          Lists.newArrayList(WriteResult.builder().addDataFiles(DATA_FILE).build()));
  private static final Map<Integer, Collection<WriteResult>> WRITE_RESULT_BY_SPEC_2 =
      Map.of(
          DATA_FILE_2.specId(),
          Lists.newArrayList(WriteResult.builder().addDataFiles(DATA_FILE_2).build()));

  @BeforeEach
  void before() {
    catalog = CATALOG_EXTENSION.catalog();
    Schema schema1 = new Schema(42);
    Schema schema2 = new Schema(43);
    catalog.createTable(TableIdentifier.of(TABLE1), schema1);
    catalog.createTable(TableIdentifier.of(TABLE2), schema2);
  }

  @Test
  void testCommit() throws Exception {
    Table table1 = catalog.loadTable(TableIdentifier.of(TABLE1));
    assertThat(table1.snapshots()).isEmpty();
    Table table2 = catalog.loadTable(TableIdentifier.of(TABLE2));
    assertThat(table2.snapshots()).isEmpty();

    boolean overwriteMode = false;
    int workerPoolSize = 1;
    String sinkId = "sinkId";
    UnregisteredMetricsGroup metricGroup = new UnregisteredMetricsGroup();
    DynamicCommitterMetrics committerMetrics = new DynamicCommitterMetrics(metricGroup);
    DynamicCommitter dynamicCommitter =
        new DynamicCommitter(
            CATALOG_EXTENSION.catalog(),
            Maps.newHashMap(),
            overwriteMode,
            workerPoolSize,
            sinkId,
            committerMetrics);

    TableKey tableKey1 = new TableKey(TABLE1, "branch");
    TableKey tableKey2 = new TableKey(TABLE1, "branch2");
    TableKey tableKey3 = new TableKey(TABLE2, "branch2");

    DynamicWriteResultAggregator aggregator =
        new DynamicWriteResultAggregator(
            CATALOG_EXTENSION.catalogLoader(), cacheMaximumSize, "sinkId");
    OneInputStreamOperatorTestHarness aggregatorHarness =
        new OneInputStreamOperatorTestHarness(aggregator);
    aggregatorHarness.open();

    byte[][] deltaManifests1 =
        aggregator.writeToManifests(tableKey1.tableName(), WRITE_RESULT_BY_SPEC, 0);
    byte[][] deltaManifests2 =
        aggregator.writeToManifests(tableKey2.tableName(), WRITE_RESULT_BY_SPEC, 0);
    byte[][] deltaManifests3 =
        aggregator.writeToManifests(tableKey3.tableName(), WRITE_RESULT_BY_SPEC, 0);

    final String jobId = JobID.generate().toHexString();
    final String operatorId = new OperatorID().toHexString();
    final int checkpointId = 10;

    CommitRequest<DynamicCommittable> commitRequest1 =
        new MockCommitRequest<>(
            new DynamicCommittable(
                tableKey1, deltaManifests1, jobId, SINK_ID, operatorId, checkpointId));

    CommitRequest<DynamicCommittable> commitRequest2 =
        new MockCommitRequest<>(
            new DynamicCommittable(
                tableKey2, deltaManifests2, jobId, SINK_ID, operatorId, checkpointId));

    CommitRequest<DynamicCommittable> commitRequest3 =
        new MockCommitRequest<>(
            new DynamicCommittable(
                tableKey3, deltaManifests3, jobId, SINK_ID, operatorId, checkpointId));

    dynamicCommitter.commit(Sets.newHashSet(commitRequest1, commitRequest2, commitRequest3));

    table1.refresh();
    assertThat(table1.snapshots()).hasSize(2);
    Snapshot first = Iterables.getFirst(table1.snapshots(), null);
    assertThat(first.summary())
        .containsAllEntriesOf(
            ImmutableMap.<String, String>builder()
                .put("added-data-files", "1")
                .put("added-records", "42")
                .put("changed-partition-count", "1")
                .put("flink.job-id", jobId)
                .put("flink.sink-id", SINK_ID)
                .put("flink.max-committed-checkpoint-id", "" + checkpointId)
                .put("flink.operator-id", operatorId)
                .put("total-data-files", "1")
                .put("total-delete-files", "0")
                .put("total-equality-deletes", "0")
                .put("total-files-size", "0")
                .put("total-position-deletes", "0")
                .put("total-records", "42")
                .build());
    Snapshot second = Iterables.get(table1.snapshots(), 1, null);
    assertThat(second.summary())
        .containsAllEntriesOf(
            ImmutableMap.<String, String>builder()
                .put("added-data-files", "1")
                .put("added-records", "42")
                .put("changed-partition-count", "1")
                .put("flink.job-id", jobId)
                .put("flink.sink-id", SINK_ID)
                .put("flink.max-committed-checkpoint-id", "" + checkpointId)
                .put("flink.operator-id", operatorId)
                .put("total-data-files", "1")
                .put("total-delete-files", "0")
                .put("total-equality-deletes", "0")
                .put("total-files-size", "0")
                .put("total-position-deletes", "0")
                .put("total-records", "42")
                .build());

    table2.refresh();
    assertThat(table2.snapshots()).hasSize(1);
    Snapshot third = Iterables.getFirst(table2.snapshots(), null);
    assertThat(third.summary())
        .containsAllEntriesOf(
            ImmutableMap.<String, String>builder()
                .put("added-data-files", "1")
                .put("added-records", "42")
                .put("changed-partition-count", "1")
                .put("flink.job-id", jobId)
                .put("flink.sink-id", SINK_ID)
                .put("flink.max-committed-checkpoint-id", "" + checkpointId)
                .put("flink.operator-id", operatorId)
                .put("total-data-files", "1")
                .put("total-delete-files", "0")
                .put("total-equality-deletes", "0")
                .put("total-files-size", "0")
                .put("total-position-deletes", "0")
                .put("total-records", "42")
                .build());
  }

  @Test
  void testSkipsCommitRequestsForPreviousCheckpoints() throws Exception {
    Table table1 = catalog.loadTable(TableIdentifier.of(TABLE1));
    assertThat(table1.snapshots()).isEmpty();

    boolean overwriteMode = false;
    int workerPoolSize = 1;
    String sinkId = "sinkId";
    UnregisteredMetricsGroup metricGroup = new UnregisteredMetricsGroup();
    DynamicCommitterMetrics committerMetrics = new DynamicCommitterMetrics(metricGroup);
    DynamicCommitter dynamicCommitter =
        new DynamicCommitter(
            CATALOG_EXTENSION.catalog(),
            Maps.newHashMap(),
            overwriteMode,
            workerPoolSize,
            sinkId,
            committerMetrics);

    TableKey tableKey = new TableKey(TABLE1, "branch");

    DynamicWriteResultAggregator aggregator =
        new DynamicWriteResultAggregator(
            CATALOG_EXTENSION.catalogLoader(), cacheMaximumSize, "sinkId");
    OneInputStreamOperatorTestHarness aggregatorHarness =
        new OneInputStreamOperatorTestHarness(aggregator);
    aggregatorHarness.open();

    final String jobId = JobID.generate().toHexString();
    final String operatorId = new OperatorID().toHexString();
    final int checkpointId = 10;

    byte[][] deltaManifests =
        aggregator.writeToManifests(tableKey.tableName(), WRITE_RESULT_BY_SPEC, 0);

    CommitRequest<DynamicCommittable> commitRequest =
        new MockCommitRequest<>(
            new DynamicCommittable(
                tableKey, deltaManifests, jobId, jobId, operatorId, checkpointId));

    dynamicCommitter.commit(Sets.newHashSet(commitRequest));

    CommitRequest<DynamicCommittable> oldCommitRequest =
        new MockCommitRequest<>(
            new DynamicCommittable(
                tableKey, deltaManifests, jobId, jobId, operatorId, checkpointId - 1));

    // Old commits requests shouldn't affect the result
    dynamicCommitter.commit(Sets.newHashSet(oldCommitRequest));

    table1.refresh();
    assertThat(table1.snapshots()).hasSize(1);
    Snapshot first = Iterables.getFirst(table1.snapshots(), null);
    assertThat(first.summary())
        .containsAllEntriesOf(
            ImmutableMap.<String, String>builder()
                .put("added-data-files", "1")
                .put("added-records", "42")
                .put("changed-partition-count", "1")
                .put("flink.job-id", jobId)
                .put("flink.max-committed-checkpoint-id", "" + checkpointId)
                .put("flink.operator-id", operatorId)
                .put("total-data-files", "1")
                .put("total-delete-files", "0")
                .put("total-equality-deletes", "0")
                .put("total-files-size", "0")
                .put("total-position-deletes", "0")
                .put("total-records", "42")
                .build());
  }

  @Test
  void testSkipsAlreadyCommittedDataAfterJobIdChanges() throws Exception {
    Table table = catalog.loadTable(TableIdentifier.of(TABLE1));
    assertThat(table.snapshots()).isEmpty();

    boolean overwriteMode = false;
    int workerPoolSize = 1;
    String uidPrefix = "uidPrefix";
    UnregisteredMetricsGroup metricGroup = new UnregisteredMetricsGroup();
    JobID previousJobId = JobID.generate();
    DynamicCommitterMetrics previousCommitterMetrics = new DynamicCommitterMetrics(metricGroup);
    DynamicCommitter previousCommitter =
        new DynamicCommitter(
            CATALOG_EXTENSION.catalog(),
            Maps.newHashMap(),
            overwriteMode,
            workerPoolSize,
            uidPrefix,
            previousCommitterMetrics);

    DynamicWriteResultAggregator aggregator =
        new DynamicWriteResultAggregator(
            CATALOG_EXTENSION.catalogLoader(), cacheMaximumSize, "sinkId");
    OneInputStreamOperatorTestHarness aggregatorHarness =
        new OneInputStreamOperatorTestHarness(aggregator);
    aggregatorHarness.open();

    TableKey tableKey = new TableKey(TABLE1, "branch");
    // Operator id is stable across Flink job restarts, jobId is not.
    final String operatorId = new OperatorID().toHexString();
    final String previousJobIdStr = previousJobId.toHexString();
    final String previousSinkId = UUID.randomUUID().toString();
    final int previousCheckpointId = 10;

    byte[][] previousManifests =
        aggregator.writeToManifests(
            tableKey.tableName(), WRITE_RESULT_BY_SPEC, previousCheckpointId);

    DynamicCommittable previousCommittable =
        new DynamicCommittable(
            tableKey,
            previousManifests,
            previousJobIdStr,
            previousSinkId,
            operatorId,
            previousCheckpointId);
    previousCommitter.commit(Sets.newHashSet(new MockCommitRequest<>(previousCommittable)));

    table.refresh();
    assertThat(table.snapshots()).hasSize(1);

    JobID newJobId = JobID.generate();
    DynamicCommitterMetrics newCommitterMetrics = new DynamicCommitterMetrics(metricGroup);
    DynamicCommitter newCommitter =
        new DynamicCommitter(
            CATALOG_EXTENSION.catalog(),
            Maps.newHashMap(),
            overwriteMode,
            workerPoolSize,
            uidPrefix,
            newCommitterMetrics);

    final String newJobIdStr = newJobId.toHexString();
    final String newSinkId = UUID.randomUUID().toString();
    final int newCheckpointId = previousCheckpointId + 1;

    byte[][] previousManifestsNew =
        aggregator.writeToManifests(
            tableKey.tableName(), WRITE_RESULT_BY_SPEC, previousCheckpointId);
    byte[][] newManifests =
        aggregator.writeToManifests(tableKey.tableName(), WRITE_RESULT_BY_SPEC_2, newCheckpointId);

    CommitRequest<DynamicCommittable> replayedPreviousCommitRequest =
        new MockCommitRequest<>(
            new DynamicCommittable(
                tableKey,
                previousManifestsNew,
                previousJobIdStr,
                previousSinkId,
                operatorId,
                previousCheckpointId));
    CommitRequest<DynamicCommittable> newCommitRequest =
        new MockCommitRequest<>(
            new DynamicCommittable(
                tableKey, newManifests, newJobIdStr, newSinkId, operatorId, newCheckpointId));

    newCommitter.commit(Sets.newHashSet(replayedPreviousCommitRequest, newCommitRequest));

    table.refresh();
    assertThat(table.snapshots()).hasSize(2);

    Snapshot first = Iterables.get(table.snapshots(), 0);
    assertThat(first.summary())
        .containsEntry("flink.job-id", previousJobIdStr)
        .containsEntry("flink.sink-id", previousSinkId)
        .containsEntry("flink.max-committed-checkpoint-id", String.valueOf(previousCheckpointId))
        .containsEntry("flink.operator-id", operatorId);

    Snapshot second = Iterables.get(table.snapshots(), 1);
    assertThat(second.summary())
        .containsEntry("flink.job-id", newJobIdStr)
        .containsEntry("flink.sink-id", newSinkId)
        .containsEntry("flink.max-committed-checkpoint-id", String.valueOf(newCheckpointId))
        .containsEntry("flink.operator-id", operatorId);
  }

  @Test
  void testCommitsLandInCheckpointOrderAcrossJobIds() throws Exception {
    Table table = catalog.loadTable(TableIdentifier.of(TABLE1));
    assertThat(table.snapshots()).isEmpty();

    boolean overwriteMode = false;
    int workerPoolSize = 1;
    String sinkId = "sinkId";
    UnregisteredMetricsGroup metricGroup = new UnregisteredMetricsGroup();
    DynamicCommitterMetrics committerMetrics = new DynamicCommitterMetrics(metricGroup);
    DynamicCommitter committer =
        new DynamicCommitter(
            CATALOG_EXTENSION.catalog(),
            Maps.newHashMap(),
            overwriteMode,
            workerPoolSize,
            sinkId,
            committerMetrics);

    DynamicWriteResultAggregator aggregator =
        new DynamicWriteResultAggregator(
            CATALOG_EXTENSION.catalogLoader(), cacheMaximumSize, "sinkId");
    OneInputStreamOperatorTestHarness aggregatorHarness =
        new OneInputStreamOperatorTestHarness(aggregator);
    aggregatorHarness.open();

    TableKey tableKey = new TableKey(TABLE1, "branch");
    final String oldJobId = JobID.generate().toHexString();
    final String newJobId = JobID.generate().toHexString();
    final String operatorId = new OperatorID().toHexString();
    final int oldCheckpointId = 1;
    final int newCheckpointId = 2;

    byte[][] oldManifests =
        aggregator.writeToManifests(tableKey.tableName(), WRITE_RESULT_BY_SPEC, oldCheckpointId);
    byte[][] newManifests =
        aggregator.writeToManifests(tableKey.tableName(), WRITE_RESULT_BY_SPEC_2, newCheckpointId);

    CommitRequest<DynamicCommittable> oldRequest =
        new MockCommitRequest<>(
            new DynamicCommittable(
                tableKey, oldManifests, oldJobId, oldJobId, operatorId, oldCheckpointId));
    CommitRequest<DynamicCommittable> newRequest =
        new MockCommitRequest<>(
            new DynamicCommittable(
                tableKey, newManifests, newJobId, newJobId, operatorId, newCheckpointId));

    // Hand the requests in reversed order; the committer must still land them in checkpointId
    // order on the snapshot chain.
    committer.commit(Lists.newArrayList(newRequest, oldRequest));

    table.refresh();
    assertThat(table.snapshots()).hasSize(2);

    Snapshot first = Iterables.get(table.snapshots(), 0);
    assertThat(first.summary())
        .containsEntry("flink.job-id", oldJobId)
        .containsEntry("flink.max-committed-checkpoint-id", String.valueOf(oldCheckpointId))
        .containsEntry("flink.operator-id", operatorId);

    Snapshot second = Iterables.get(table.snapshots(), 1);
    assertThat(second.summary())
        .containsEntry("flink.job-id", newJobId)
        .containsEntry("flink.max-committed-checkpoint-id", String.valueOf(newCheckpointId))
        .containsEntry("flink.operator-id", operatorId);
    assertThat(second.parentId()).isEqualTo(first.snapshotId());
  }

  @Test
  void testCommitDeleteInDifferentFormatVersion() throws Exception {
    Table table1 = catalog.loadTable(TableIdentifier.of(TABLE1));
    assertThat(table1.snapshots()).isEmpty();

    boolean overwriteMode = false;
    int workerPoolSize = 1;
    String sinkId = "sinkId";
    UnregisteredMetricsGroup metricGroup = new UnregisteredMetricsGroup();
    DynamicCommitterMetrics committerMetrics = new DynamicCommitterMetrics(metricGroup);
    DynamicCommitter dynamicCommitter =
        new DynamicCommitter(
            CATALOG_EXTENSION.catalog(),
            Maps.newHashMap(),
            overwriteMode,
            workerPoolSize,
            sinkId,
            committerMetrics);

    DynamicWriteResultAggregator aggregator =
        new DynamicWriteResultAggregator(
            CATALOG_EXTENSION.catalogLoader(), cacheMaximumSize, "sinkId");
    OneInputStreamOperatorTestHarness aggregatorHarness =
        new OneInputStreamOperatorTestHarness(aggregator);
    aggregatorHarness.open();

    TableKey tableKey = new TableKey(TABLE1, "branch");
    final String jobId = JobID.generate().toHexString();
    final String operatorId = new OperatorID().toHexString();
    final int checkpointId = 10;

    byte[][] deltaManifests =
        aggregator.writeToManifests(
            tableKey.tableName(),
            Map.of(
                DATA_FILE.specId(),
                Sets.newHashSet(
                    WriteResult.builder()
                        .addDataFiles(DATA_FILE)
                        .addDeleteFiles(DELETE_FILE)
                        .build())),
            checkpointId);

    CommitRequest<DynamicCommittable> commitRequest =
        new MockCommitRequest<>(
            new DynamicCommittable(
                tableKey, deltaManifests, jobId, jobId, operatorId, checkpointId));

    // Upgrade the table version
    UpdateProperties updateApi = table1.updateProperties();
    updateApi.set(
        TableProperties.FORMAT_VERSION, String.valueOf(TableUtil.formatVersion(table1) + 1));
    updateApi.commit();

    assertThatThrownBy(() -> dynamicCommitter.commit(Sets.newHashSet(commitRequest)))
        .hasMessage(
            "Can't add position delete file to the %s table. Concurrent table upgrade to V3 is not supported.",
            table1.name())
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void testCommitOnlyDataInDifferentFormatVersion() throws Exception {
    Table table1 = catalog.loadTable(TableIdentifier.of(TABLE1));
    assertThat(table1.snapshots()).isEmpty();

    boolean overwriteMode = false;
    int workerPoolSize = 1;
    String sinkId = "sinkId";
    UnregisteredMetricsGroup metricGroup = new UnregisteredMetricsGroup();
    DynamicCommitterMetrics committerMetrics = new DynamicCommitterMetrics(metricGroup);
    DynamicCommitter dynamicCommitter =
        new DynamicCommitter(
            CATALOG_EXTENSION.catalog(),
            Maps.newHashMap(),
            overwriteMode,
            workerPoolSize,
            sinkId,
            committerMetrics);

    TableKey tableKey = new TableKey(TABLE1, "branch");

    DynamicWriteResultAggregator aggregator =
        new DynamicWriteResultAggregator(
            CATALOG_EXTENSION.catalogLoader(), cacheMaximumSize, "sinkId");
    OneInputStreamOperatorTestHarness aggregatorHarness =
        new OneInputStreamOperatorTestHarness(aggregator);
    aggregatorHarness.open();

    final String jobId = JobID.generate().toHexString();
    final String operatorId = new OperatorID().toHexString();
    final int checkpointId = 10;

    byte[][] deltaManifests =
        aggregator.writeToManifests(tableKey.tableName(), WRITE_RESULT_BY_SPEC, checkpointId);

    CommitRequest<DynamicCommittable> commitRequest =
        new MockCommitRequest<>(
            new DynamicCommittable(
                tableKey, deltaManifests, jobId, jobId, operatorId, checkpointId));

    dynamicCommitter.commit(Sets.newHashSet(commitRequest));

    // Upgrade the table version
    UpdateProperties updateApi = table1.updateProperties();
    updateApi.set(
        TableProperties.FORMAT_VERSION, String.valueOf(TableUtil.formatVersion(table1) + 1));
    updateApi.commit();

    table1.refresh();
    assertThat(table1.snapshots()).hasSize(1);
    Snapshot first = Iterables.getFirst(table1.snapshots(), null);
    assertThat(first.summary())
        .containsAllEntriesOf(
            ImmutableMap.<String, String>builder()
                .put("added-data-files", "1")
                .put("added-records", "42")
                .put("changed-partition-count", "1")
                .put("flink.job-id", jobId)
                .put("flink.max-committed-checkpoint-id", "" + checkpointId)
                .put("flink.operator-id", operatorId)
                .put("total-data-files", "1")
                .put("total-delete-files", "0")
                .put("total-equality-deletes", "0")
                .put("total-files-size", "0")
                .put("total-position-deletes", "0")
                .put("total-records", "42")
                .build());
  }

  @Test
  void testTableBranchAtomicCommitForAppendOnlyData() throws Exception {
    Table table = catalog.loadTable(TableIdentifier.of(TABLE1));
    assertThat(table.snapshots()).isEmpty();

    DynamicWriteResultAggregator aggregator =
        new DynamicWriteResultAggregator(
            CATALOG_EXTENSION.catalogLoader(), cacheMaximumSize, "sinkId");
    OneInputStreamOperatorTestHarness aggregatorHarness =
        new OneInputStreamOperatorTestHarness(aggregator);
    aggregatorHarness.open();

    TableKey tableKey1 = new TableKey(TABLE1, "branch1");
    TableKey tableKey2 = new TableKey(TABLE1, "branch2");

    final String jobId = JobID.generate().toHexString();
    final String operatorId = new OperatorID().toHexString();
    final int checkpointId1 = 1;
    final int checkpointId2 = 2;

    byte[][] deltaManifests1 =
        aggregator.writeToManifests(tableKey1.tableName(), WRITE_RESULT_BY_SPEC, checkpointId1);

    CommitRequest<DynamicCommittable> commitRequest1 =
        new MockCommitRequest<>(
            new DynamicCommittable(
                tableKey1, deltaManifests1, jobId, jobId, operatorId, checkpointId1));

    byte[][] deltaManifests2 =
        aggregator.writeToManifests(tableKey1.tableName(), WRITE_RESULT_BY_SPEC_2, checkpointId1);

    CommitRequest<DynamicCommittable> commitRequest2 =
        new MockCommitRequest<>(
            new DynamicCommittable(
                tableKey1, deltaManifests2, jobId, jobId, operatorId, checkpointId1));

    byte[][] deltaManifests3 =
        aggregator.writeToManifests(tableKey2.tableName(), WRITE_RESULT_BY_SPEC_2, checkpointId2);

    CommitRequest<DynamicCommittable> commitRequest3 =
        new MockCommitRequest<>(
            new DynamicCommittable(
                tableKey2, deltaManifests3, jobId, jobId, operatorId, checkpointId2));

    boolean overwriteMode = false;
    int workerPoolSize = 1;
    String sinkId = "sinkId";
    UnregisteredMetricsGroup metricGroup = new UnregisteredMetricsGroup();
    DynamicCommitterMetrics committerMetrics = new DynamicCommitterMetrics(metricGroup);
    DynamicCommitter dynamicCommitter =
        new DynamicCommitter(
            CATALOG_EXTENSION.catalog(),
            Maps.newHashMap(),
            overwriteMode,
            workerPoolSize,
            sinkId,
            committerMetrics);

    dynamicCommitter.commit(Sets.newHashSet(commitRequest1, commitRequest2, commitRequest3));

    table.refresh();
    // Two committables, one for each snapshot / table / branch.
    assertThat(table.snapshots()).hasSize(2);

    Snapshot snapshot1 = table.snapshot(table.refs().get("branch1").snapshotId());
    assertThat(snapshot1.summary())
        .containsAllEntriesOf(
            ImmutableMap.<String, String>builder()
                .put("added-data-files", "2")
                .put("added-records", "66")
                .put("changed-partition-count", "1")
                .put("flink.job-id", jobId)
                .put("flink.max-committed-checkpoint-id", "" + checkpointId1)
                .put("flink.operator-id", operatorId)
                .put("total-data-files", "2")
                .put("total-delete-files", "0")
                .put("total-equality-deletes", "0")
                .put("total-files-size", "0")
                .put("total-position-deletes", "0")
                .put("total-records", "66")
                .build());

    Snapshot snapshot2 = table.snapshot(table.refs().get("branch2").snapshotId());
    assertThat(snapshot2.summary())
        .containsAllEntriesOf(
            ImmutableMap.<String, String>builder()
                .put("added-data-files", "1")
                .put("added-records", "24")
                .put("changed-partition-count", "1")
                .put("flink.job-id", jobId)
                .put("flink.max-committed-checkpoint-id", "" + checkpointId2)
                .put("flink.operator-id", operatorId)
                .put("total-data-files", "1")
                .put("total-delete-files", "0")
                .put("total-equality-deletes", "0")
                .put("total-files-size", "0")
                .put("total-position-deletes", "0")
                .put("total-records", "24")
                .build());
  }

  @Test
  void testTableBranchAtomicCommitWithFailures() throws Exception {
    Table table = catalog.loadTable(TableIdentifier.of(TABLE1));
    assertThat(table.snapshots()).isEmpty();

    DynamicWriteResultAggregator aggregator =
        new DynamicWriteResultAggregator(
            CATALOG_EXTENSION.catalogLoader(), cacheMaximumSize, "sinkId");
    OneInputStreamOperatorTestHarness aggregatorHarness =
        new OneInputStreamOperatorTestHarness(aggregator);
    aggregatorHarness.open();

    TableKey tableKey = new TableKey(TABLE1, "branch");

    Map<Integer, Collection<WriteResult>> writeResults =
        Map.of(
            DELETE_FILE.specId(),
            Lists.newArrayList(WriteResult.builder().addDeleteFiles(DELETE_FILE).build()));

    byte[][] deltaManifests1 =
        aggregator.writeToManifests(tableKey.tableName(), WRITE_RESULT_BY_SPEC, 0);
    byte[][] deltaManifests2 = aggregator.writeToManifests(tableKey.tableName(), writeResults, 0);
    byte[][] deltaManifests3 =
        aggregator.writeToManifests(tableKey.tableName(), WRITE_RESULT_BY_SPEC_2, 0);

    final String jobId = JobID.generate().toHexString();
    final String operatorId = new OperatorID().toHexString();
    final int checkpointId1 = 1;
    final int checkpointId2 = 2;
    final int checkpointId3 = 3;

    CommitRequest<DynamicCommittable> commitRequest1 =
        new MockCommitRequest<>(
            new DynamicCommittable(
                tableKey, deltaManifests1, jobId, jobId, operatorId, checkpointId1));

    CommitRequest<DynamicCommittable> commitRequest2 =
        new MockCommitRequest<>(
            new DynamicCommittable(
                tableKey, deltaManifests2, jobId, jobId, operatorId, checkpointId2));

    CommitRequest<DynamicCommittable> commitRequest3 =
        new MockCommitRequest<>(
            new DynamicCommittable(
                tableKey, deltaManifests3, jobId, jobId, operatorId, checkpointId3));

    boolean overwriteMode = false;
    int workerPoolSize = 1;
    String sinkId = "sinkId";
    UnregisteredMetricsGroup metricGroup = new UnregisteredMetricsGroup();
    DynamicCommitterMetrics committerMetrics = new DynamicCommitterMetrics(metricGroup);

    // Use special hook to fail during various states of the commit operation
    CommitHook commitHook = new FailBeforeAndAfterCommit();
    DynamicCommitter dynamicCommitter =
        new CommitHookEnabledDynamicCommitter(
            commitHook,
            CATALOG_EXTENSION.catalog(),
            Maps.newHashMap(),
            overwriteMode,
            workerPoolSize,
            sinkId,
            committerMetrics);

    ThrowingCallable commitExecutable =
        () ->
            dynamicCommitter.commit(
                Sets.newHashSet(commitRequest1, commitRequest2, commitRequest3));

    // First fail pre-commit
    assertThatThrownBy(commitExecutable);
    assertThat(FailBeforeAndAfterCommit.failedBeforeCommit).isTrue();

    // Second fail before table update
    assertThatThrownBy(commitExecutable);
    assertThat(FailBeforeAndAfterCommit.failedBeforeCommitOperation).isTrue();

    // Third fail after table update
    assertThatThrownBy(commitExecutable);
    assertThat(FailBeforeAndAfterCommit.failedAfterCommitOperation).isTrue();

    // Fourth fail after commit
    assertThatThrownBy(commitExecutable);
    assertThat(FailBeforeAndAfterCommit.failedAfterCommit).isTrue();

    // Finally commit must go through, although it is a NOOP because the third failure is directly
    // after the commit finished.
    try {
      commitExecutable.call();
    } catch (Throwable e) {
      fail("Should not have thrown an exception");
    }

    table.refresh();
    assertThat(table.snapshots()).hasSize(3);

    Snapshot snapshot1 = Iterables.getFirst(table.snapshots(), null);
    assertThat(snapshot1.summary())
        .containsAllEntriesOf(
            ImmutableMap.<String, String>builder()
                .put("added-data-files", "1")
                .put("added-records", "42")
                .put("changed-partition-count", "1")
                .put("flink.job-id", jobId)
                .put("flink.max-committed-checkpoint-id", "" + checkpointId1)
                .put("flink.operator-id", operatorId)
                .put("total-data-files", "1")
                .put("total-delete-files", "0")
                .put("total-equality-deletes", "0")
                .put("total-files-size", "0")
                .put("total-position-deletes", "0")
                .put("total-records", "42")
                .build());

    Snapshot snapshot2 = Iterables.get(table.snapshots(), 1);
    assertThat(snapshot2.summary())
        .containsAllEntriesOf(
            ImmutableMap.<String, String>builder()
                .put("changed-partition-count", "1")
                .put("flink.job-id", jobId)
                .put("flink.max-committed-checkpoint-id", "" + checkpointId2)
                .put("flink.operator-id", operatorId)
                .put("total-data-files", "1")
                .put("total-delete-files", "1")
                .put("total-equality-deletes", "0")
                .put("total-files-size", "0")
                .put("total-position-deletes", "24")
                .put("total-records", "42")
                .build());

    Snapshot snapshot3 = Iterables.get(table.snapshots(), 2);
    assertThat(snapshot3.summary())
        .containsAllEntriesOf(
            ImmutableMap.<String, String>builder()
                .put("added-data-files", "1")
                .put("added-records", "24")
                .put("changed-partition-count", "1")
                .put("flink.job-id", jobId)
                .put("flink.max-committed-checkpoint-id", "" + checkpointId3)
                .put("flink.operator-id", operatorId)
                .put("total-data-files", "2")
                .put("total-delete-files", "1")
                .put("total-equality-deletes", "0")
                .put("total-files-size", "0")
                .put("total-position-deletes", "24")
                .put("total-records", "66")
                .build());
  }

  @Test
  void testCommitDeltaTxnWithAppendFiles() throws Exception {
    Table table = catalog.loadTable(TableIdentifier.of(TABLE1));
    assertThat(table.snapshots()).isEmpty();

    DynamicWriteResultAggregator aggregator =
        new DynamicWriteResultAggregator(
            CATALOG_EXTENSION.catalogLoader(), cacheMaximumSize, "sinkId");
    OneInputStreamOperatorTestHarness aggregatorHarness =
        new OneInputStreamOperatorTestHarness(aggregator);
    aggregatorHarness.open();

    TableKey tableKey = new TableKey(TABLE1, "branch1");
    final String jobId = JobID.generate().toHexString();
    final String operatorId = new OperatorID().toHexString();
    final int checkpointId = 1;

    byte[][] deltaManifest1 =
        aggregator.writeToManifests(tableKey.tableName(), WRITE_RESULT_BY_SPEC, checkpointId);

    CommitRequest<DynamicCommittable> commitRequest1 =
        new MockCommitRequest<>(
            new DynamicCommittable(
                tableKey, deltaManifest1, jobId, jobId, operatorId, checkpointId));

    byte[][] deltaManifest2 =
        aggregator.writeToManifests(tableKey.tableName(), WRITE_RESULT_BY_SPEC_2, checkpointId);

    CommitRequest<DynamicCommittable> commitRequest2 =
        new MockCommitRequest<>(
            new DynamicCommittable(
                tableKey, deltaManifest2, jobId, jobId, operatorId, checkpointId));

    boolean overwriteMode = false;
    int workerPoolSize = 1;
    String sinkId = "sinkId";
    UnregisteredMetricsGroup metricGroup = new UnregisteredMetricsGroup();
    DynamicCommitterMetrics committerMetrics = new DynamicCommitterMetrics(metricGroup);
    DynamicCommitter dynamicCommitter =
        new DynamicCommitter(
            CATALOG_EXTENSION.catalog(),
            Maps.newHashMap(),
            overwriteMode,
            workerPoolSize,
            sinkId,
            committerMetrics);

    dynamicCommitter.commit(Sets.newHashSet(commitRequest1, commitRequest2));

    table.refresh();
    assertThat(table.snapshots()).hasSize(1);

    Snapshot snapshot = Iterables.getFirst(table.snapshots(), null);
    assertThat(snapshot.operation()).isEqualTo("append");
  }

  @Test
  void testReplacePartitions() throws Exception {
    Table table1 = catalog.loadTable(TableIdentifier.of(TABLE1));
    assertThat(table1.snapshots()).isEmpty();

    // Overwrite mode is active
    boolean overwriteMode = true;
    int workerPoolSize = 1;
    String sinkId = "sinkId";
    UnregisteredMetricsGroup metricGroup = new UnregisteredMetricsGroup();
    DynamicCommitterMetrics committerMetrics = new DynamicCommitterMetrics(metricGroup);
    DynamicCommitter dynamicCommitter =
        new DynamicCommitter(
            CATALOG_EXTENSION.catalog(),
            Maps.newHashMap(),
            overwriteMode,
            workerPoolSize,
            sinkId,
            committerMetrics);

    TableKey tableKey = new TableKey(TABLE1, "branch");

    DynamicWriteResultAggregator aggregator =
        new DynamicWriteResultAggregator(
            CATALOG_EXTENSION.catalogLoader(), cacheMaximumSize, "sinkId");
    OneInputStreamOperatorTestHarness aggregatorHarness =
        new OneInputStreamOperatorTestHarness(aggregator);
    aggregatorHarness.open();

    final String jobId = JobID.generate().toHexString();
    final String operatorId = new OperatorID().toHexString();
    final int checkpointId = 10;

    byte[][] deltaManifests =
        aggregator.writeToManifests(tableKey.tableName(), WRITE_RESULT_BY_SPEC, 0);

    CommitRequest<DynamicCommittable> commitRequest =
        new MockCommitRequest<>(
            new DynamicCommittable(
                tableKey, deltaManifests, jobId, jobId, operatorId, checkpointId));

    dynamicCommitter.commit(Sets.newHashSet(commitRequest));

    byte[][] overwriteManifests =
        aggregator.writeToManifests(tableKey.tableName(), WRITE_RESULT_BY_SPEC, 0);

    CommitRequest<DynamicCommittable> overwriteRequest =
        new MockCommitRequest<>(
            new DynamicCommittable(
                tableKey, overwriteManifests, jobId, jobId, operatorId, checkpointId + 1));

    dynamicCommitter.commit(Sets.newHashSet(overwriteRequest));

    table1.refresh();
    assertThat(table1.snapshots()).hasSize(2);
    Snapshot latestSnapshot = Iterables.getLast(table1.snapshots());
    assertThat(latestSnapshot.summary())
        .containsAllEntriesOf(
            ImmutableMap.<String, String>builder()
                .put("replace-partitions", "true")
                .put("added-data-files", "1")
                .put("added-records", "42")
                .put("changed-partition-count", "1")
                .put("flink.job-id", jobId)
                .put("flink.max-committed-checkpoint-id", String.valueOf(checkpointId + 1))
                .put("flink.operator-id", operatorId)
                .put("total-data-files", "1")
                .put("total-delete-files", "0")
                .put("total-equality-deletes", "0")
                .put("total-files-size", "0")
                .put("total-position-deletes", "0")
                .put("total-records", "42")
                .build());
  }

  @Test
  void testReplacePartitionsWithDeleteFilesFails() throws Exception {
    Table table = catalog.loadTable(TableIdentifier.of(TABLE1));
    DynamicCommitter dynamicCommitter =
        new DynamicCommitter(
            CATALOG_EXTENSION.catalog(),
            Maps.newHashMap(),
            true,
            1,
            "sinkId",
            new DynamicCommitterMetrics(new UnregisteredMetricsGroup()));
    DynamicWriteResultAggregator aggregator =
        new DynamicWriteResultAggregator(
            CATALOG_EXTENSION.catalogLoader(), cacheMaximumSize, "sinkId");
    OneInputStreamOperatorTestHarness aggregatorHarness =
        new OneInputStreamOperatorTestHarness(aggregator);
    aggregatorHarness.open();
    Map<Integer, Collection<WriteResult>> writeResultBySpec =
        Map.of(
            DATA_FILE.specId(),
            Lists.newArrayList(
                WriteResult.builder().addDataFiles(DATA_FILE).addDeleteFiles(DELETE_FILE).build()));
    byte[][] manifests = aggregator.writeToManifests(TABLE1, writeResultBySpec, 0);
    CommitRequest<DynamicCommittable> request =
        new MockCommitRequest<>(
            new DynamicCommittable(
                new TableKey(TABLE1, "branch"),
                manifests,
                JobID.generate().toHexString(),
                "sinkId",
                new OperatorID().toHexString(),
                1));

    assertThatThrownBy(() -> dynamicCommitter.commit(Sets.newHashSet(request)))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Cannot overwrite partitions with delete files.");
    table.refresh();
    assertThat(table.snapshots()).isEmpty();
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void testThrowsValidationExceptionOnDuplicateCommit(boolean overwriteMode) throws Exception {
    Table table = catalog.loadTable(TableIdentifier.of(TABLE1));
    assertThat(table.snapshots()).isEmpty();

    DynamicWriteResultAggregator aggregator =
        new DynamicWriteResultAggregator(
            CATALOG_EXTENSION.catalogLoader(), cacheMaximumSize, "sinkId");
    OneInputStreamOperatorTestHarness aggregatorHarness =
        new OneInputStreamOperatorTestHarness(aggregator);
    aggregatorHarness.open();

    final String jobId = JobID.generate().toHexString();
    final String operatorId = new OperatorID().toHexString();
    final int checkpointId = 1;
    final String branch = SnapshotRef.MAIN_BRANCH;

    TableKey tableKey = new TableKey(TABLE1, branch);
    byte[][] manifests =
        aggregator.writeToManifests(tableKey.tableName(), WRITE_RESULT_BY_SPEC, checkpointId);

    CommitRequest<DynamicCommittable> commitRequest1 =
        new MockCommitRequest<>(
            new DynamicCommittable(tableKey, manifests, jobId, jobId, operatorId, checkpointId));
    Collection<CommitRequest<DynamicCommittable>> commitRequests = Sets.newHashSet(commitRequest1);

    int workerPoolSize = 1;
    String sinkId = "sinkId";
    UnregisteredMetricsGroup metricGroup = new UnregisteredMetricsGroup();
    DynamicCommitterMetrics committerMetrics = new DynamicCommitterMetrics(metricGroup);

    CommitHook commitHook =
        new TestDynamicIcebergSink.DuplicateCommitHook(
            () ->
                new DynamicCommitter(
                    CATALOG_EXTENSION.catalog(),
                    Map.of(),
                    overwriteMode,
                    workerPoolSize,
                    sinkId,
                    committerMetrics));

    DynamicCommitter mainCommitter =
        new CommitHookEnabledDynamicCommitter(
            commitHook,
            CATALOG_EXTENSION.catalog(),
            Maps.newHashMap(),
            overwriteMode,
            workerPoolSize,
            sinkId,
            committerMetrics);

    mainCommitter.commit(commitRequests);

    // Only one commit should succeed
    table.refresh();
    assertThat(table.snapshots()).hasSize(1);
    assertThat(table.currentSnapshot().summary())
        .containsAllEntriesOf(
            ImmutableMap.<String, String>builder()
                .put("added-data-files", "1")
                .put("added-records", "42")
                .put("changed-partition-count", "1")
                .put("flink.job-id", jobId)
                .put("flink.max-committed-checkpoint-id", String.valueOf(checkpointId))
                .put("flink.operator-id", operatorId)
                .put("total-data-files", "1")
                .put("total-delete-files", "0")
                .put("total-equality-deletes", "0")
                .put("total-files-size", "0")
                .put("total-position-deletes", "0")
                .put("total-records", "42")
                .build());
  }

  @Test
  void testCommitAfterStatelessRestartWithSameJobId() throws Exception {
    Table table = catalog.loadTable(TableIdentifier.of(TABLE1));
    DynamicWriteResultAggregator aggregator = openAggregator();
    TableKey tableKey = new TableKey(TABLE1, "branch");
    String jobId = JobID.generate().toHexString();
    String operatorId = new OperatorID().toHexString();
    String newSinkId = UUID.randomUUID().toString();

    createCommitter()
        .commit(
            Sets.newHashSet(
                commitRequest(
                    aggregator,
                    tableKey,
                    WRITE_RESULT_BY_SPEC,
                    jobId,
                    UUID.randomUUID().toString(),
                    operatorId,
                    10)));

    createCommitter()
        .commit(
            Sets.newHashSet(
                commitRequest(
                    aggregator,
                    tableKey,
                    WRITE_RESULT_BY_SPEC_2,
                    jobId,
                    newSinkId,
                    operatorId,
                    1)));

    table.refresh();
    assertThat(table.snapshots()).hasSize(2);
    assertThat(table.snapshot(table.refs().get("branch").snapshotId()).summary())
        .containsEntry("flink.job-id", jobId)
        .containsEntry("flink.sink-id", newSinkId)
        .containsEntry("flink.max-committed-checkpoint-id", "1")
        .containsEntry("total-records", "66");
  }

  @Test
  void testSkipsAlreadyCommittedOlderCommittable() throws Exception {
    Table table = catalog.loadTable(TableIdentifier.of(TABLE1));
    DynamicWriteResultAggregator aggregator = openAggregator();
    TableKey tableKey = new TableKey(TABLE1, "branch");
    String jobId = JobID.generate().toHexString();
    String operatorId = new OperatorID().toHexString();

    // Snapshot written before the sinkId was introduced
    table
        .newAppend()
        .appendFile(DATA_FILE)
        .set("flink.job-id", jobId)
        .set("flink.operator-id", operatorId)
        .set("flink.max-committed-checkpoint-id", "5")
        .toBranch("branch")
        .commit();

    // Committables from older state use the jobId as sinkId
    createCommitter()
        .commit(
            Sets.newHashSet(
                commitRequest(
                    aggregator, tableKey, WRITE_RESULT_BY_SPEC, jobId, jobId, operatorId, 5),
                commitRequest(
                    aggregator, tableKey, WRITE_RESULT_BY_SPEC_2, jobId, jobId, operatorId, 6)));

    table.refresh();
    assertThat(table.snapshots()).hasSize(2);
    assertThat(table.snapshot(table.refs().get("branch").snapshotId()).summary())
        .containsEntry("flink.sink-id", jobId)
        .containsEntry("flink.max-committed-checkpoint-id", "6")
        .containsEntry("total-records", "66");
  }

  @Test
  void closesCatalogOnClose() throws Exception {
    CloseCountingCatalog closeCountingCatalog = new CloseCountingCatalog();

    createCommitter(closeCountingCatalog).close();

    assertThat(closeCountingCatalog.closeCount()).isEqualTo(1);
  }

  @Test
  void shutsDownWorkerPoolWhenClosingCatalogFails() {
    DynamicCommitter committer = createCommitter(new CloseCountingCatalog().failOnClose());

    assertThatThrownBy(committer::close)
        .isInstanceOf(IOException.class)
        .hasMessage("Failed to close catalog");
    DynFields.BoundField<ExecutorService> workerPool =
        DynFields.builder().hiddenImpl(DynamicCommitter.class, "workerPool").build(committer);
    assertThat(workerPool.get().isShutdown()).isTrue();
  }

  private DynamicWriteResultAggregator openAggregator() throws Exception {
    DynamicWriteResultAggregator aggregator =
        new DynamicWriteResultAggregator(
            CATALOG_EXTENSION.catalogLoader(), cacheMaximumSize, SINK_ID);
    OneInputStreamOperatorTestHarness aggregatorHarness =
        new OneInputStreamOperatorTestHarness(aggregator);
    aggregatorHarness.open();
    return aggregator;
  }

  private static DynamicCommitter createCommitter() {
    return createCommitter(CATALOG_EXTENSION.catalog());
  }

  private static DynamicCommitter createCommitter(Catalog catalog) {
    return new DynamicCommitter(
        catalog,
        Maps.newHashMap(),
        false,
        1,
        "sinkId",
        new DynamicCommitterMetrics(new UnregisteredMetricsGroup()));
  }

  private static CommitRequest<DynamicCommittable> commitRequest(
      DynamicWriteResultAggregator aggregator,
      TableKey tableKey,
      Map<Integer, Collection<WriteResult>> writeResults,
      String jobId,
      String sinkId,
      String operatorId,
      long checkpointId)
      throws IOException {
    byte[][] manifests =
        aggregator.writeToManifests(tableKey.tableName(), writeResults, checkpointId);
    return new MockCommitRequest<>(
        new DynamicCommittable(tableKey, manifests, jobId, sinkId, operatorId, checkpointId));
  }

  interface CommitHook extends Serializable {
    default Collection<CommitRequest<DynamicCommittable>> beforeCommit(
        Collection<CommitRequest<DynamicCommittable>> commitRequests) {
      return commitRequests;
    }

    default void beforeCommitOperation() {}

    default void afterCommitOperation() {}

    default void afterCommit() {}
  }

  static class FailBeforeAndAfterCommit implements CommitHook {

    static boolean failedBeforeCommit;
    static boolean failedBeforeCommitOperation;
    static boolean failedAfterCommitOperation;
    static boolean failedAfterCommit;

    FailBeforeAndAfterCommit() {
      reset();
    }

    @Override
    public Collection<CommitRequest<DynamicCommittable>> beforeCommit(
        Collection<CommitRequest<DynamicCommittable>> requests) {
      if (!failedBeforeCommit) {
        failedBeforeCommit = true;
        throw new RuntimeException("Failing before commit");
      }

      return requests;
    }

    @Override
    public void beforeCommitOperation() {
      if (!failedBeforeCommitOperation) {
        failedBeforeCommitOperation = true;
        throw new RuntimeException("Failing before commit operation");
      }
    }

    @Override
    public void afterCommitOperation() {
      if (!failedAfterCommitOperation) {
        failedAfterCommitOperation = true;
        throw new RuntimeException("Failing after commit operation");
      }
    }

    @Override
    public void afterCommit() {
      if (!failedAfterCommit) {
        failedAfterCommit = true;
        throw new RuntimeException("Failing before commit");
      }
    }

    static void reset() {
      failedBeforeCommit = false;
      failedBeforeCommitOperation = false;
      failedAfterCommitOperation = false;
      failedAfterCommit = false;
    }
  }

  static class CommitHookEnabledDynamicCommitter extends DynamicCommitter {
    private final CommitHook commitHook;

    CommitHookEnabledDynamicCommitter(
        CommitHook commitHook,
        Catalog catalog,
        Map<String, String> snapshotProperties,
        boolean replacePartitions,
        int workerPoolSize,
        String sinkId,
        DynamicCommitterMetrics committerMetrics) {
      super(
          catalog, snapshotProperties, replacePartitions, workerPoolSize, sinkId, committerMetrics);
      this.commitHook = commitHook;
    }

    @Override
    public void commit(Collection<CommitRequest<DynamicCommittable>> commitRequests)
        throws IOException, InterruptedException {
      super.commit(commitHook.beforeCommit(commitRequests));
      commitHook.afterCommit();
    }

    @Override
    void commitOperation(
        Table table,
        String branch,
        SnapshotUpdate<?> operation,
        CommitSummary summary,
        String description,
        String newFlinkJobId,
        String sinkId,
        String operatorId,
        long checkpointId) {
      commitHook.beforeCommitOperation();
      super.commitOperation(
          table,
          branch,
          operation,
          summary,
          description,
          newFlinkJobId,
          sinkId,
          operatorId,
          checkpointId);
      commitHook.afterCommitOperation();
    }
  }
}
