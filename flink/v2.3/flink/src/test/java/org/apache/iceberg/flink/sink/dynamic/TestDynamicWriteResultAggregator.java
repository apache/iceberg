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

import java.io.IOException;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Supplier;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.core.io.SimpleVersionedSerialization;
import org.apache.flink.streaming.api.connector.sink2.CommittableMessage;
import org.apache.flink.streaming.api.connector.sink2.CommittableSummary;
import org.apache.flink.streaming.api.connector.sink2.CommittableWithLineage;
import org.apache.flink.streaming.api.connector.sink2.SinkV2Assertions;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.util.OneInputStreamOperatorTestHarness;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.common.DynFields;
import org.apache.iceberg.flink.HadoopCatalogExtension;
import org.apache.iceberg.flink.sink.DeltaManifests;
import org.apache.iceberg.flink.sink.DeltaManifestsSerializer;
import org.apache.iceberg.flink.sink.ManifestOutputFileFactory;
import org.apache.iceberg.io.WriteResult;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.collect.Sets;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;

class TestDynamicWriteResultAggregator {

  @RegisterExtension
  static final HadoopCatalogExtension CATALOG_EXTENSION = new HadoopCatalogExtension("db", "table");

  final int cacheMaximumSize = 1;

  private static final DataFile DATA_FILE =
      DataFiles.builder(PartitionSpec.unpartitioned())
          .withPath("/path/to/data-1.parquet")
          .withFileSizeInBytes(100)
          .withRecordCount(1)
          .build();

  @Test
  void testAggregatesWriteResultsForTwoTables() throws Exception {
    CATALOG_EXTENSION.catalog().createTable(TableIdentifier.of("table"), new Schema());
    CATALOG_EXTENSION.catalog().createTable(TableIdentifier.of("table2"), new Schema());

    DynamicWriteResultAggregator aggregator =
        new DynamicWriteResultAggregator(
            CATALOG_EXTENSION.catalogLoader(), cacheMaximumSize, "sinkId");
    try (OneInputStreamOperatorTestHarness<
            CommittableMessage<DynamicWriteResult>, CommittableMessage<DynamicCommittable>>
        testHarness = new OneInputStreamOperatorTestHarness<>(aggregator)) {
      testHarness.open();

      TableKey tableKey1 = new TableKey("table", "branch");
      DynamicWriteResult dynamicWriteResult1 =
          new DynamicWriteResult(tableKey1, -1, WriteResult.builder().build());
      TableKey tableKey2 = new TableKey("table2", "branch");
      DynamicWriteResult dynamicWriteResult2 =
          new DynamicWriteResult(tableKey2, -1, WriteResult.builder().build());

      CommittableWithLineage<DynamicWriteResult> committable1 =
          new CommittableWithLineage<>(dynamicWriteResult1, 0, 0);
      StreamRecord<CommittableMessage<DynamicWriteResult>> record1 =
          new StreamRecord<>(committable1);
      testHarness.processElement(record1);
      CommittableWithLineage<DynamicWriteResult> committable2 =
          new CommittableWithLineage<>(dynamicWriteResult2, 0, 0);
      StreamRecord<CommittableMessage<DynamicWriteResult>> record2 =
          new StreamRecord<>(committable2);
      testHarness.processElement(record2);

      assertThat(testHarness.getOutput()).isEmpty();

      testHarness.prepareSnapshotPreBarrier(1L);
      // Contains a CommittableSummary + DynamicCommittable
      assertThat(testHarness.getRecordOutput()).hasSize(3);

      testHarness.prepareSnapshotPreBarrier(2L);
      // Only contains a CommittableSummary
      assertThat(testHarness.getRecordOutput()).hasSize(4);
    }
  }

  @Test
  void testPreventOutputFileFactoryCacheEvictionDuringFlush() throws Exception {
    CATALOG_EXTENSION.catalog().createTable(TableIdentifier.of("table"), new Schema());

    // Disable caching of ManifestOutputFileFactory.
    final int zeroCacheSize = 0;
    DynamicWriteResultAggregator aggregator =
        new DynamicWriteResultAggregator(
            CATALOG_EXTENSION.catalogLoader(), zeroCacheSize, "sinkId");
    try (OneInputStreamOperatorTestHarness<
            CommittableMessage<DynamicWriteResult>, CommittableMessage<DynamicCommittable>>
        testHarness = new OneInputStreamOperatorTestHarness<>(aggregator)) {
      testHarness.open();

      TableKey tableKey1 = new TableKey("table", "branch");
      DynamicWriteResult dynamicWriteResult1 =
          new DynamicWriteResult(
              tableKey1, DATA_FILE.specId(), WriteResult.builder().addDataFiles(DATA_FILE).build());

      // Different TableKey
      TableKey tableKey2 = new TableKey("table", "branch2");
      DynamicWriteResult dynamicWriteResult2 =
          new DynamicWriteResult(
              tableKey2, DATA_FILE.specId(), WriteResult.builder().addDataFiles(DATA_FILE).build());

      CommittableWithLineage<DynamicWriteResult> committable1 =
          new CommittableWithLineage<>(dynamicWriteResult1, 0, 0);
      testHarness.processElement(new StreamRecord<>(committable1));

      CommittableWithLineage<DynamicWriteResult> committable2 =
          new CommittableWithLineage<>(dynamicWriteResult2, 0, 0);
      testHarness.processElement(new StreamRecord<>(committable2));

      assertThat(testHarness.getOutput()).isEmpty();

      testHarness.prepareSnapshotPreBarrier(1L);
      List<StreamRecord<CommittableMessage<DynamicCommittable>>> output =
          Lists.newArrayList(testHarness.getRecordOutput().iterator());

      assertThat(testHarness.getOutput()).hasSize(3);
      assertThat(output.get(0).getValue()).isInstanceOf(CommittableSummary.class);
      assertThat(output.get(1).getValue()).isInstanceOf(CommittableWithLineage.class);
      assertThat(output.get(2).getValue()).isInstanceOf(CommittableWithLineage.class);

      // There should be two unique file paths, despite the cache being disabled.
      Set<String> manifestPaths = getManifestPaths(output);
      assertThat(manifestPaths).hasSize(2);
    }
  }

  @Test
  void testAggregatesWriteResultsForOneTable() throws Exception {
    CATALOG_EXTENSION.catalog().createTable(TableIdentifier.of("table"), new Schema());
    CATALOG_EXTENSION.catalog().createTable(TableIdentifier.of("table2"), new Schema());

    long checkpointId = 1L;

    try (OneInputStreamOperatorTestHarness<
            CommittableMessage<DynamicWriteResult>, CommittableMessage<DynamicCommittable>>
        testHarness =
            new OneInputStreamOperatorTestHarness<>(
                new DynamicWriteResultAggregator(
                    CATALOG_EXTENSION.catalogLoader(), cacheMaximumSize, "sinkId"))) {
      testHarness.open();

      TableKey tableKey = new TableKey("table", "branch");
      DataFile dataFile1 =
          DataFiles.builder(PartitionSpec.unpartitioned())
              .withPath("/data-1.parquet")
              .withFileSizeInBytes(10)
              .withRecordCount(1)
              .build();
      DataFile dataFile2 =
          DataFiles.builder(PartitionSpec.unpartitioned())
              .withPath("/data-2.parquet")
              .withFileSizeInBytes(20)
              .withRecordCount(2)
              .build();

      testHarness.processElement(
          createRecord(tableKey, checkpointId, dataFile1.specId(), dataFile1));
      testHarness.processElement(
          createRecord(tableKey, checkpointId, dataFile2.specId(), dataFile2));

      assertThat(testHarness.getOutput()).isEmpty();

      testHarness.prepareSnapshotPreBarrier(checkpointId);

      List<CommittableMessage<DynamicCommittable>> outputValues = testHarness.extractOutputValues();
      // Contains a CommittableSummary + DynamicCommittable
      assertThat(outputValues).hasSize(2);

      SinkV2Assertions.assertThat(extractAndAssertCommittableSummary(outputValues.get(0)))
          .hasOverallCommittables(1)
          .hasFailedCommittables(0)
          .hasCheckpointId(checkpointId);

      CommittableWithLineage<DynamicCommittable> committable =
          extractAndAssertCommittableWithLineage(outputValues.get(1));

      SinkV2Assertions.assertThat(committable).hasCheckpointId(checkpointId);

      DynamicCommittable dynamicCommittable = committable.getCommittable();

      assertThat(dynamicCommittable.manifests()).hasNumberOfRows(1);
      assertThat(dynamicCommittable.key()).isEqualTo(tableKey);
      assertThat(dynamicCommittable.checkpointId()).isEqualTo(checkpointId);
      assertThat(dynamicCommittable.jobId())
          .isEqualTo(testHarness.getEnvironment().getJobID().toString());
      assertThat(dynamicCommittable.operatorId())
          .isEqualTo(testHarness.getOperator().getOperatorID().toString());
    }
  }

  @Test
  void cachedOutputFileFactoryDoesNotRetainTableMetadata() throws Exception {
    Table table =
        CATALOG_EXTENSION.catalog().createTable(TableIdentifier.of("table"), new Schema());

    DynamicWriteResultAggregator aggregator =
        new DynamicWriteResultAggregator(
            CATALOG_EXTENSION.catalogLoader(), cacheMaximumSize, "sinkId");
    try (OneInputStreamOperatorTestHarness<
            CommittableMessage<DynamicWriteResult>, CommittableMessage<DynamicCommittable>>
        testHarness = new OneInputStreamOperatorTestHarness<>(aggregator)) {
      testHarness.open();

      TableKey tableKey = new TableKey("table", "branch");
      testHarness.processElement(createRecord(tableKey, 1L, DATA_FILE.specId(), DATA_FILE));
      testHarness.prepareSnapshotPreBarrier(1L);

      Map<String, Tuple2<ManifestOutputFileFactory, Integer>> factories =
          DynFields.builder()
              .hiddenImpl(
                  DynamicWriteResultAggregator.class, "outputFileFactoriesAndFormatVersions")
              .<Map<String, Tuple2<ManifestOutputFileFactory, Integer>>>build(aggregator)
              .get();
      Supplier<Table> tableSupplier =
          DynFields.builder()
              .hiddenImpl(ManifestOutputFileFactory.class, "tableSupplier")
              .<Supplier<Table>>build(factories.get("table").f0)
              .get();

      // A cached factory holding a Table or TableOperations would keep all snapshots in memory.
      assertThat(tableSupplier).isNull();

      // Manifests still land where the table's own metadata location would put them.
      Set<String> manifestPaths =
          getManifestPaths(Lists.newArrayList(testHarness.getRecordOutput().iterator()));
      assertThat(manifestPaths).hasSize(1);
      String manifestPath = manifestPaths.iterator().next();
      String manifestName = manifestPath.substring(manifestPath.lastIndexOf('/') + 1);
      assertThat(manifestPath)
          .isEqualTo(((HasTableOperations) table).operations().metadataFileLocation(manifestName));
    }
  }

  @Test
  void respectsConfiguredFlinkManifestLocation(@TempDir Path customManifestDir) throws Exception {
    CATALOG_EXTENSION
        .catalog()
        .createTable(
            TableIdentifier.of("table"),
            new Schema(),
            PartitionSpec.unpartitioned(),
            ImmutableMap.of("flink.manifests.location", customManifestDir.toString()));

    DynamicWriteResultAggregator aggregator =
        new DynamicWriteResultAggregator(
            CATALOG_EXTENSION.catalogLoader(), cacheMaximumSize, "sinkId");
    try (OneInputStreamOperatorTestHarness<
            CommittableMessage<DynamicWriteResult>, CommittableMessage<DynamicCommittable>>
        testHarness = new OneInputStreamOperatorTestHarness<>(aggregator)) {
      testHarness.open();

      TableKey tableKey = new TableKey("table", "branch");
      testHarness.processElement(createRecord(tableKey, 1L, DATA_FILE.specId(), DATA_FILE));
      testHarness.prepareSnapshotPreBarrier(1L);

      Set<String> manifestPaths =
          getManifestPaths(Lists.newArrayList(testHarness.getRecordOutput().iterator()));
      assertThat(manifestPaths).hasSize(1);
      assertThat(Paths.get(manifestPaths.iterator().next())).hasParent(customManifestDir);
    }
  }

  @Test
  void closesCatalogOnClose() throws Exception {
    CloseCountingCatalog catalog = new CloseCountingCatalog();
    OneInputStreamOperatorTestHarness<
            CommittableMessage<DynamicWriteResult>, CommittableMessage<DynamicCommittable>>
        testHarness =
            new OneInputStreamOperatorTestHarness<>(
                new DynamicWriteResultAggregator(catalog.loader(), cacheMaximumSize, "sinkId"));
    testHarness.open();

    testHarness.close();

    assertThat(catalog.closeCount()).isEqualTo(1);
  }

  private static Set<String> getManifestPaths(
      List<StreamRecord<CommittableMessage<DynamicCommittable>>> messages) throws IOException {
    Set<String> manifestPaths = Sets.newHashSet();

    for (StreamRecord<CommittableMessage<DynamicCommittable>> record : messages) {
      CommittableMessage<DynamicCommittable> message = record.getValue();
      if (message instanceof CommittableWithLineage) {
        for (byte[] manifest :
            (((CommittableWithLineage<DynamicCommittable>) message).getCommittable()).manifests()) {
          DeltaManifests deltaManifests =
              SimpleVersionedSerialization.readVersionAndDeSerialize(
                  DeltaManifestsSerializer.INSTANCE, manifest);
          deltaManifests
              .manifests()
              .forEach(manifestFile -> manifestPaths.add(manifestFile.path()));
        }
      }
    }

    return manifestPaths;
  }

  private static StreamRecord<CommittableMessage<DynamicWriteResult>> createRecord(
      TableKey tableKey, long checkpointId, int specId, DataFile... dataFiles) {
    return new StreamRecord<>(
        new CommittableWithLineage<>(
            new DynamicWriteResult(
                tableKey, specId, WriteResult.builder().addDataFiles(dataFiles).build()),
            checkpointId,
            0));
  }

  static CommittableSummary<DynamicCommittable> extractAndAssertCommittableSummary(
      CommittableMessage<DynamicCommittable> message) {
    assertThat(message).isInstanceOf(CommittableSummary.class);
    return (CommittableSummary<DynamicCommittable>) message;
  }

  static CommittableWithLineage<DynamicCommittable> extractAndAssertCommittableWithLineage(
      CommittableMessage<DynamicCommittable> message) {
    assertThat(message).isInstanceOf(CommittableWithLineage.class);
    return (CommittableWithLineage<DynamicCommittable>) message;
  }
}
