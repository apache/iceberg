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

import static org.apache.iceberg.flink.TestFixtures.DATABASE;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.fail;
import static org.assertj.core.api.Assertions.tuple;

import java.io.IOException;
import java.io.Serializable;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.time.LocalDate;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.StreamSupport;
import javax.annotation.Nullable;
import org.apache.flink.api.common.JobID;
import org.apache.flink.api.common.operators.SlotSharingGroup;
import org.apache.flink.api.common.typeinfo.TypeHint;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.connector.sink2.Committer;
import org.apache.flink.api.connector.sink2.CommitterInitContext;
import org.apache.flink.api.connector.sink2.mocks.MockCommitRequest;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.MemorySize;
import org.apache.flink.configuration.RestartStrategyOptions;
import org.apache.flink.metrics.groups.UnregisteredMetricsGroup;
import org.apache.flink.runtime.OperatorIDPair;
import org.apache.flink.runtime.client.JobExecutionException;
import org.apache.flink.runtime.jobgraph.JobVertex;
import org.apache.flink.streaming.api.connector.sink2.CommittableMessage;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.graph.StreamNode;
import org.apache.flink.table.catalog.ResolvedSchema;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.util.DataFormatConverters;
import org.apache.flink.table.types.DataType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.types.Row;
import org.apache.flink.util.Collector;
import org.apache.flink.util.ExceptionUtils;
import org.apache.flink.util.function.SerializableSupplier;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.DistributionMode;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SnapshotRef;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.TableUtil;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.RandomGenericData;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.flink.CatalogLoader;
import org.apache.iceberg.flink.FlinkSchemaUtil;
import org.apache.iceberg.flink.FlinkWriteConf;
import org.apache.iceberg.flink.FlinkWriteOptions;
import org.apache.iceberg.flink.MiniFlinkClusterExtension;
import org.apache.iceberg.flink.SimpleDataUtil;
import org.apache.iceberg.flink.TestHelpers;
import org.apache.iceberg.flink.sink.TestFlinkIcebergSinkBase;
import org.apache.iceberg.flink.sink.dynamic.TestDynamicCommitter.CommitHook;
import org.apache.iceberg.flink.sink.dynamic.TestDynamicCommitter.FailBeforeAndAfterCommit;
import org.apache.iceberg.inmemory.InMemoryInputFile;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.relocated.com.google.common.base.MoreObjects;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableList;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.relocated.com.google.common.collect.Iterables;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.relocated.com.google.common.collect.Sets;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.variants.Variant;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class TestDynamicIcebergSink extends TestFlinkIcebergSinkBase {

  private static long seed;

  @BeforeEach
  void before() {
    env =
        StreamExecutionEnvironment.getExecutionEnvironment(
                MiniFlinkClusterExtension.DISABLE_CLASSLOADER_CHECK_CONFIG)
            .enableCheckpointing(100)
            .setParallelism(2);
    seed = 0;
  }

  private static class DynamicIcebergDataImpl implements Serializable {
    Row rowProvided;
    Row rowExpected;
    Schema schemaProvided;
    Schema schemaExpected;
    String tableName;
    String branch;
    PartitionSpec partitionSpec;
    boolean upsertMode;
    Set<String> equalityFields;
    Set<String> distributionFields;
    int writeParallelism;

    private DynamicIcebergDataImpl(
        Schema schemaProvided, String tableName, String branch, PartitionSpec partitionSpec) {
      this(
          schemaProvided,
          schemaProvided,
          tableName,
          branch,
          partitionSpec,
          false,
          Collections.emptySet(),
          false,
          Collections.emptySet(),
          10);
    }

    private DynamicIcebergDataImpl(
        Schema schemaProvided,
        Schema schemaExpected,
        String tableName,
        String branch,
        PartitionSpec partitionSpec) {
      this(
          schemaProvided,
          schemaExpected,
          tableName,
          branch,
          partitionSpec,
          false,
          Collections.emptySet(),
          false,
          Collections.emptySet(),
          10);
    }

    private DynamicIcebergDataImpl(
        Schema schemaProvided,
        String tableName,
        String branch,
        PartitionSpec partitionSpec,
        boolean upsertMode,
        Set<String> equalityFields,
        boolean isDuplicate) {
      this(
          schemaProvided,
          schemaProvided,
          tableName,
          branch,
          partitionSpec,
          upsertMode,
          equalityFields,
          isDuplicate,
          Collections.emptySet(),
          10);
    }

    private DynamicIcebergDataImpl(
        Schema schemaProvided,
        String tableName,
        String branch,
        PartitionSpec partitionSpec,
        Set<String> distributionFields) {
      this(
          schemaProvided,
          schemaProvided,
          tableName,
          branch,
          partitionSpec,
          false,
          Collections.emptySet(),
          false,
          distributionFields,
          10);
    }

    private DynamicIcebergDataImpl(
        Schema schemaProvided,
        Schema schemaExpected,
        String tableName,
        String branch,
        PartitionSpec partitionSpec,
        boolean upsertMode,
        Set<String> equalityFields,
        boolean isDuplicate,
        Set<String> distributionFields,
        int writeParallelism) {
      this.rowProvided = randomRow(schemaProvided, isDuplicate ? seed : ++seed);
      this.rowExpected = isDuplicate ? null : rowProvided;
      this.schemaProvided = schemaProvided;
      this.schemaExpected = schemaExpected;
      this.tableName = tableName;
      this.branch = branch;
      this.partitionSpec = partitionSpec;
      this.upsertMode = upsertMode;
      this.equalityFields = equalityFields;
      this.distributionFields = distributionFields;
      this.writeParallelism = writeParallelism;
    }
  }

  private static class Generator implements DynamicRecordGenerator<DynamicIcebergDataImpl> {

    @Override
    public void generate(DynamicIcebergDataImpl row, Collector<DynamicRecord> out) {
      TableIdentifier tableIdentifier = TableIdentifier.of(DATABASE, row.tableName);
      String branch = row.branch;
      Schema schema = row.schemaProvided;
      PartitionSpec spec = row.partitionSpec;
      // Distribution fields are only read in HASH mode
      DistributionMode distributionMode =
          spec.isPartitioned() || !row.distributionFields.isEmpty()
              ? DistributionMode.HASH
              : DistributionMode.NONE;
      DynamicRecord dynamicRecord =
          new DynamicRecord(
              tableIdentifier,
              branch,
              schema,
              converter(schema).toInternal(row.rowProvided),
              spec,
              distributionMode,
              row.writeParallelism);
      dynamicRecord.setUpsertMode(row.upsertMode);
      dynamicRecord.setEqualityFields(row.equalityFields);
      dynamicRecord.setDistributionFields(row.distributionFields);
      out.collect(dynamicRecord);
    }
  }

  /** Generator that always emits forward (null distributionMode) records. */
  private static class ForwardGenerator implements DynamicRecordGenerator<DynamicIcebergDataImpl> {
    @Override
    public void generate(DynamicIcebergDataImpl row, Collector<DynamicRecord> out) {
      TableIdentifier tableIdentifier = TableIdentifier.of(DATABASE, row.tableName);
      Schema schema = row.schemaProvided;
      PartitionSpec spec = row.partitionSpec;
      DynamicRecord dynamicRecord =
          new DynamicRecord(
              tableIdentifier,
              row.branch,
              schema,
              converter(schema).toInternal(row.rowProvided),
              spec);
      dynamicRecord.setUpsertMode(row.upsertMode);
      dynamicRecord.setEqualityFields(row.equalityFields);
      out.collect(dynamicRecord);
    }
  }

  /**
   * Generator that alternates between forward (null distributionMode) and shuffle records. Even
   * indices go forward, odd indices go through shuffle.
   */
  private static class MixedGenerator implements DynamicRecordGenerator<DynamicIcebergDataImpl> {
    private int count = 0;

    @Override
    public void generate(DynamicIcebergDataImpl row, Collector<DynamicRecord> out) {
      TableIdentifier tableIdentifier = TableIdentifier.of(DATABASE, row.tableName);
      Schema schema = row.schemaProvided;
      PartitionSpec spec = row.partitionSpec;
      boolean forward = (count++ % 2 == 0);
      DistributionMode mode =
          forward ? null : (spec.isPartitioned() ? DistributionMode.HASH : DistributionMode.NONE);
      DynamicRecord dynamicRecord =
          new DynamicRecord(
              tableIdentifier,
              row.branch,
              schema,
              converter(schema).toInternal(row.rowProvided),
              spec,
              mode,
              10);
      dynamicRecord.setUpsertMode(row.upsertMode);
      dynamicRecord.setEqualityFields(row.equalityFields);
      out.collect(dynamicRecord);
    }
  }

  private static DataFormatConverters.RowConverter converter(Schema schema) {
    RowType rowType = FlinkSchemaUtil.convert(schema);
    ResolvedSchema resolvedSchema = FlinkSchemaUtil.toResolvedSchema(rowType);
    return new DataFormatConverters.RowConverter(
        resolvedSchema.getColumnDataTypes().toArray(DataType[]::new));
  }

  /**
   * Two writer-schema variants of one table with independently assigned field IDs: event_date has
   * id 2 / position 1 in variant A and id 3 / position 2 in variant B. Each variant brings its own
   * identity(event_date) spec. Records alternate between the variants with HASH distribution.
   */
  @Test
  void testHashDistributionWithAlternatingSchemaVariants() throws Exception {
    String tableName = "alternating_variants";
    Schema variantA =
        new Schema(
            Types.NestedField.optional(1, "id", Types.StringType.get()),
            Types.NestedField.optional(2, "event_date", Types.DateType.get()));
    Schema variantB =
        new Schema(
            Types.NestedField.optional(1, "id", Types.StringType.get()),
            Types.NestedField.optional(2, "extra", Types.StringType.get()),
            Types.NestedField.optional(3, "event_date", Types.DateType.get()));
    PartitionSpec specA = PartitionSpec.builderFor(variantA).identity("event_date").build();
    PartitionSpec specB = PartitionSpec.builderFor(variantB).identity("event_date").build();

    DynamicIcebergDataImpl a1 =
        new DynamicIcebergDataImpl(variantA, tableName, SnapshotRef.MAIN_BRANCH, specA);
    a1.rowProvided = Row.of("a1", LocalDate.of(2026, 10, 1));
    DynamicIcebergDataImpl b1 =
        new DynamicIcebergDataImpl(variantB, tableName, SnapshotRef.MAIN_BRANCH, specB);
    b1.rowProvided = Row.of("b1", "x1", LocalDate.of(2026, 10, 2));
    DynamicIcebergDataImpl a2 =
        new DynamicIcebergDataImpl(variantA, tableName, SnapshotRef.MAIN_BRANCH, specA);
    a2.rowProvided = Row.of("a2", LocalDate.of(2026, 10, 3));
    DynamicIcebergDataImpl b2 =
        new DynamicIcebergDataImpl(variantB, tableName, SnapshotRef.MAIN_BRANCH, specB);
    b2.rowProvided = Row.of("b2", "x2", LocalDate.of(2026, 10, 4));

    env =
        StreamExecutionEnvironment.getExecutionEnvironment(
            MiniFlinkClusterExtension.DISABLE_CLASSLOADER_CHECK_CONFIG);
    executeDynamicSink(Lists.newArrayList(a1, b1, a2, b2), env, false, 1, null);

    Table table = CATALOG_EXTENSION.catalog().loadTable(TableIdentifier.of(DATABASE, tableName));
    List<Record> actual;
    try (CloseableIterable<Record> records = IcebergGenerics.read(table).build()) {
      actual = Lists.newArrayList(records);
    }
    assertThat(actual)
        .extracting(r -> r.getField("id"), r -> r.getField("extra"), r -> r.getField("event_date"))
        .containsExactlyInAnyOrder(
            tuple("a1", null, LocalDate.of(2026, 10, 1)),
            tuple("b1", "x1", LocalDate.of(2026, 10, 2)),
            tuple("a2", null, LocalDate.of(2026, 10, 3)),
            tuple("b2", "x2", LocalDate.of(2026, 10, 4)));
  }

  /**
   * The table exists with (id, event_date); records list the columns in the other order, so they
   * need a data conversion, and go to a branch that does not exist yet, so they take the update
   * path although the table schema and spec are known.
   */
  @Test
  void testHashDistributionToNewBranchWithDataConversion() throws Exception {
    String tableName = "hash_new_branch_conversion";
    Schema tableSchema =
        new Schema(
            Types.NestedField.optional(1, "id", Types.StringType.get()),
            Types.NestedField.optional(2, "event_date", Types.DateType.get()));
    PartitionSpec tableSpec = PartitionSpec.builderFor(tableSchema).identity("event_date").build();
    CATALOG_EXTENSION
        .catalog()
        .createTable(TableIdentifier.of(DATABASE, tableName), tableSchema, tableSpec);

    Schema reordered =
        new Schema(
            Types.NestedField.optional(1, "event_date", Types.DateType.get()),
            Types.NestedField.optional(2, "id", Types.StringType.get()));
    PartitionSpec reorderedSpec =
        PartitionSpec.builderFor(reordered).identity("event_date").build();

    DynamicIcebergDataImpl r1 =
        new DynamicIcebergDataImpl(reordered, tableName, "b1", reorderedSpec);
    r1.rowProvided = Row.of(LocalDate.of(2026, 10, 1), "r1");
    DynamicIcebergDataImpl r2 =
        new DynamicIcebergDataImpl(reordered, tableName, "b1", reorderedSpec);
    r2.rowProvided = Row.of(LocalDate.of(2026, 10, 2), "r2");

    env =
        StreamExecutionEnvironment.getExecutionEnvironment(
            MiniFlinkClusterExtension.DISABLE_CLASSLOADER_CHECK_CONFIG);
    executeDynamicSink(Lists.newArrayList(r1, r2), env, false, 1, null);

    Table table = CATALOG_EXTENSION.catalog().loadTable(TableIdentifier.of(DATABASE, tableName));
    List<Record> actual;
    try (CloseableIterable<Record> records =
        IcebergGenerics.read(table).useSnapshot(table.refs().get("b1").snapshotId()).build()) {
      actual = Lists.newArrayList(records);
    }
    assertThat(actual)
        .extracting(r -> r.getField("id"), r -> r.getField("event_date"))
        .containsExactlyInAnyOrder(
            tuple("r1", LocalDate.of(2026, 10, 1)), tuple("r2", LocalDate.of(2026, 10, 2)));
  }

  /**
   * The table exists with (id, event_date) and a main branch, and records list the columns in the
   * other order. No table update is needed, so the row is converted to the table layout before it
   * is keyed.
   */
  @Test
  void testHashDistributionWithReorderedColumns() throws Exception {
    String tableName = "hash_reordered_columns";
    Schema tableSchema =
        new Schema(
            Types.NestedField.optional(1, "id", Types.StringType.get()),
            Types.NestedField.optional(2, "event_date", Types.DateType.get()));
    PartitionSpec tableSpec = PartitionSpec.builderFor(tableSchema).identity("event_date").build();
    CATALOG_EXTENSION
        .catalog()
        .createTable(TableIdentifier.of(DATABASE, tableName), tableSchema, tableSpec)
        .newFastAppend()
        .commit();

    Schema reordered =
        new Schema(
            Types.NestedField.optional(1, "event_date", Types.DateType.get()),
            Types.NestedField.optional(2, "id", Types.StringType.get()));
    PartitionSpec reorderedSpec =
        PartitionSpec.builderFor(reordered).identity("event_date").build();

    DynamicIcebergDataImpl r1 =
        new DynamicIcebergDataImpl(reordered, tableName, SnapshotRef.MAIN_BRANCH, reorderedSpec);
    r1.rowProvided = Row.of(LocalDate.of(2026, 10, 1), "r1");
    DynamicIcebergDataImpl r2 =
        new DynamicIcebergDataImpl(reordered, tableName, SnapshotRef.MAIN_BRANCH, reorderedSpec);
    r2.rowProvided = Row.of(LocalDate.of(2026, 10, 2), "r2");

    env =
        StreamExecutionEnvironment.getExecutionEnvironment(
            MiniFlinkClusterExtension.DISABLE_CLASSLOADER_CHECK_CONFIG);
    executeDynamicSink(Lists.newArrayList(r1, r2), env, false, 1, null);

    Table table = CATALOG_EXTENSION.catalog().loadTable(TableIdentifier.of(DATABASE, tableName));
    List<Record> actual;
    try (CloseableIterable<Record> records = IcebergGenerics.read(table).build()) {
      actual = Lists.newArrayList(records);
    }
    assertThat(actual)
        .extracting(r -> r.getField("id"), r -> r.getField("event_date"))
        .containsExactlyInAnyOrder(
            tuple("r1", LocalDate.of(2026, 10, 1)), tuple("r2", LocalDate.of(2026, 10, 2)));
  }

  @Test
  void testWrite() throws Exception {
    List<DynamicIcebergDataImpl> rows =
        Lists.newArrayList(
            new DynamicIcebergDataImpl(
                SimpleDataUtil.SCHEMA,
                "t1",
                SnapshotRef.MAIN_BRANCH,
                PartitionSpec.unpartitioned()),
            new DynamicIcebergDataImpl(
                SimpleDataUtil.SCHEMA,
                "t1",
                SnapshotRef.MAIN_BRANCH,
                PartitionSpec.unpartitioned()));

    runTest(rows);
  }

  @Test
  void testAllTablesShareTheSinkId() throws Exception {
    List<String> tableNames = List.of("t1", "t2", "t3", "t4");
    List<DynamicIcebergDataImpl> rows = Lists.newArrayList();
    for (String tableName : tableNames) {
      rows.add(
          new DynamicIcebergDataImpl(
              SimpleDataUtil.SCHEMA,
              tableName,
              SnapshotRef.MAIN_BRANCH,
              PartitionSpec.unpartitioned()));
    }

    executeDynamicSink(rows, env, true, 2, null);

    Set<String> sinkIds = Sets.newHashSet();
    for (String tableName : tableNames) {
      Map<String, String> summary =
          CATALOG_EXTENSION
              .catalog()
              .loadTable(TableIdentifier.of(DATABASE, tableName))
              .currentSnapshot()
              .summary();
      assertThat(summary).containsKey("flink.sink-id");
      assertThat(summary.get("flink.sink-id")).isNotEqualTo(summary.get("flink.job-id"));
      sinkIds.add(summary.get("flink.sink-id"));
    }

    assertThat(sinkIds).hasSize(1);
  }

  @Test
  void testRejectsUnalignedCheckpoints() {
    DataStream<DynamicIcebergDataImpl> input =
        env.fromData(
            Collections.emptyList(), TypeInformation.of(new TypeHint<DynamicIcebergDataImpl>() {}));
    DynamicIcebergSink.Builder<DynamicIcebergDataImpl> builder =
        DynamicIcebergSink.forInput(input)
            .generator(new ForwardGenerator())
            .catalogLoader(CATALOG_EXTENSION.catalogLoader());

    assertUnalignedCheckpointsRejected(builder::append);
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void testAcceptsSupportedCheckpointing(boolean checkpointingEnabled) {
    DataStream<DynamicIcebergDataImpl> input =
        env.fromData(
            Collections.emptyList(), TypeInformation.of(new TypeHint<DynamicIcebergDataImpl>() {}));
    DynamicIcebergSink.Builder<DynamicIcebergDataImpl> builder =
        DynamicIcebergSink.forInput(input)
            .generator(new ForwardGenerator())
            .catalogLoader(CATALOG_EXTENSION.catalogLoader());

    assertSupportedCheckpointing(checkpointingEnabled, builder::append);
  }

  @Test
  void testNoShuffleTopology() throws Exception {
    DataStream<DynamicIcebergDataImpl> dataStream =
        env.fromData(
            Collections.emptyList(), TypeInformation.of(new TypeHint<DynamicIcebergDataImpl>() {}));
    DynamicIcebergSink.forInput(dataStream)
        .generator(new ForwardGenerator())
        .catalogLoader(CATALOG_EXTENSION.catalogLoader())
        .writeParallelism(2)
        .immediateTableUpdate(false)
        .overwrite(false)
        .append();

    boolean generatorAndSinkChained = false;
    for (JobVertex vertex : env.getStreamGraph().getJobGraph().getVertices()) {
      boolean generatorInThisVertex = false;
      boolean sinkInThisVertex = false;
      for (OperatorIDPair operatorID : vertex.getOperatorIDs()) {
        String uid = operatorID.getUserDefinedOperatorUid();
        if (uid == null) {
          continue;
        }

        if (uid.endsWith("-forward-writer")) {
          sinkInThisVertex = true;
        } else if (uid.endsWith("-generator")) {
          generatorInThisVertex = true;
        }
      }

      generatorAndSinkChained = generatorInThisVertex && sinkInThisVertex;
      if (generatorAndSinkChained) {
        break;
      }
    }

    assertThat(generatorAndSinkChained).isTrue();
  }

  @Test
  void testSlotSharingGroup() {
    DataStream<DynamicIcebergDataImpl> dataStream =
        env.fromData(Collections.emptyList(), TypeInformation.of(new TypeHint<>() {}));

    // Slot sharing group resource specs are registered on the env by name and referenced from
    // operators via the String overload of .slotSharingGroup(...). We verify the effect by reading
    // back the resource profile from the resulting job graph vertices.
    String shuffleSinkSsgName = "shuffle-sink-ssg";
    MemorySize shuffleSinkMemorySize = new MemorySize(123);
    env.registerSlotSharingGroup(
        SlotSharingGroup.newBuilder(shuffleSinkSsgName)
            .setCpuCores(123)
            .setTaskHeapMemory(shuffleSinkMemorySize)
            .build());

    String generatorSsgName = "generator-ssg";
    MemorySize generatorMemorySize = new MemorySize(456);
    env.registerSlotSharingGroup(
        SlotSharingGroup.newBuilder(generatorSsgName)
            .setCpuCores(456)
            .setTaskHeapMemory(generatorMemorySize)
            .build());

    DynamicIcebergSink.forInput(dataStream)
        .generator(new ForwardGenerator())
        .catalogLoader(CATALOG_EXTENSION.catalogLoader())
        .immediateTableUpdate(false)
        .shuffleSinkSlotSharingGroup(shuffleSinkSsgName)
        .generatorSlotSharingGroup(generatorSsgName)
        .append();

    List<JobVertex> vertices =
        StreamSupport.stream(env.getStreamGraph().getJobGraph().getVertices().spliterator(), false)
            .toList();

    boolean shufflingWriterSSGApplied =
        vertices.stream()
            .filter(vertex -> vertex.getName() != null && vertex.getName().contains("Sink: Writer"))
            .anyMatch(
                vertex ->
                    vertex
                        .getSlotSharingGroup()
                        .getResourceProfile()
                        .getTaskHeapMemory()
                        .equals(shuffleSinkMemorySize));
    boolean generatorSSGApplied =
        vertices.stream()
            .filter(vertex -> vertex.getName() != null && vertex.getName().contains("generator"))
            .anyMatch(
                vertex ->
                    vertex
                        .getSlotSharingGroup()
                        .getResourceProfile()
                        .getTaskHeapMemory()
                        .equals(generatorMemorySize));

    assertThat(shufflingWriterSSGApplied).isTrue();
    assertThat(generatorSSGApplied).isTrue();
  }

  @Test
  void forwardOrcWritePreservesReusedBinaryBuffer() throws Exception {
    Schema schema = new Schema(Types.NestedField.required(1, "data", Types.BinaryType.get()));
    TableIdentifier identifier = TableIdentifier.of(DATABASE, "t1");
    Table table = CATALOG_EXTENSION.catalog().createTable(identifier, schema);
    table
        .updateProperties()
        .set(TableProperties.DEFAULT_FILE_FORMAT, FileFormat.ORC.name())
        .commit();
    env.setParallelism(1);
    env.getConfig().disableObjectReuse();
    List<Byte> values = List.of((byte) 1, (byte) 2);

    DynamicIcebergSink.forInput(env.fromData(0))
        .generator(
            (ignored, out) -> {
              byte[] buffer = new byte[1];
              GenericRowData row = GenericRowData.of(buffer);
              for (byte value : values) {
                buffer[0] = value;
                out.collect(
                    new DynamicRecord(
                        TableIdentifier.of(DATABASE, "t1"),
                        SnapshotRef.MAIN_BRANCH,
                        schema,
                        row,
                        PartitionSpec.unpartitioned()));
              }
            })
        .catalogLoader(CATALOG_EXTENSION.catalogLoader())
        .writeParallelism(1)
        .immediateTableUpdate(true)
        .append();

    env.execute();

    table.refresh();
    try (CloseableIterable<Record> records = IcebergGenerics.read(table).build()) {
      assertThat(records)
          .extracting(record -> record.get(0, ByteBuffer.class).get())
          .containsExactlyInAnyOrderElementsOf(values);
    }
  }

  @Test
  void testForwardWrite() throws Exception {
    runForwardWriteTest(new ForwardGenerator());
  }

  @Test
  void testMixedForwardAndShuffleWrite() throws Exception {
    runForwardWriteTest(new MixedGenerator());
  }

  private void runForwardWriteTest(DynamicRecordGenerator<DynamicIcebergDataImpl> generator)
      throws Exception {
    List<DynamicIcebergDataImpl> rows =
        Lists.newArrayList(
            new DynamicIcebergDataImpl(
                SimpleDataUtil.SCHEMA,
                "t1",
                SnapshotRef.MAIN_BRANCH,
                PartitionSpec.unpartitioned()),
            new DynamicIcebergDataImpl(
                SimpleDataUtil.SCHEMA,
                "t1",
                SnapshotRef.MAIN_BRANCH,
                PartitionSpec.unpartitioned()),
            new DynamicIcebergDataImpl(
                SimpleDataUtil.SCHEMA,
                "t1",
                SnapshotRef.MAIN_BRANCH,
                PartitionSpec.unpartitioned()),
            new DynamicIcebergDataImpl(
                SimpleDataUtil.SCHEMA,
                "t1",
                SnapshotRef.MAIN_BRANCH,
                PartitionSpec.unpartitioned()));

    DataStream<DynamicIcebergDataImpl> dataStream =
        env.fromData(rows, TypeInformation.of(new TypeHint<>() {}));
    env.setParallelism(1);

    DynamicIcebergSink.forInput(dataStream)
        .generator(generator)
        .catalogLoader(CATALOG_EXTENSION.catalogLoader())
        .writeParallelism(1)
        .immediateTableUpdate(true)
        .append();

    env.execute();

    verifyResults(rows);
  }

  @Test
  void testWriteWithNullBranch() throws Exception {
    List<DynamicIcebergDataImpl> rows =
        Lists.newArrayList(
            new DynamicIcebergDataImpl(
                SimpleDataUtil.SCHEMA, "t1", null, PartitionSpec.unpartitioned()),
            new DynamicIcebergDataImpl(
                SimpleDataUtil.SCHEMA, "t1", null, PartitionSpec.unpartitioned()));

    runTest(
        rows, this.env, false, 1, ImmutableMap.of(FlinkWriteOptions.BRANCH.key(), "test-branch"));
  }

  @Test
  void testWritePartitioned() throws Exception {
    PartitionSpec spec = PartitionSpec.builderFor(SimpleDataUtil.SCHEMA).bucket("id", 10).build();

    List<DynamicIcebergDataImpl> rows =
        Lists.newArrayList(
            new DynamicIcebergDataImpl(SimpleDataUtil.SCHEMA, "t1", SnapshotRef.MAIN_BRANCH, spec),
            new DynamicIcebergDataImpl(SimpleDataUtil.SCHEMA, "t1", SnapshotRef.MAIN_BRANCH, spec),
            new DynamicIcebergDataImpl(SimpleDataUtil.SCHEMA, "t1", SnapshotRef.MAIN_BRANCH, spec),
            new DynamicIcebergDataImpl(SimpleDataUtil.SCHEMA, "t1", SnapshotRef.MAIN_BRANCH, spec),
            new DynamicIcebergDataImpl(SimpleDataUtil.SCHEMA, "t1", SnapshotRef.MAIN_BRANCH, spec));

    runTest(rows);
  }

  @Test
  void testWritePartitionedAdjustSchemaIdsInSpec() throws Exception {
    Schema schema =
        new Schema(
            // Use zero-based schema field ids
            Types.NestedField.required(0, "id", Types.IntegerType.get()),
            Types.NestedField.required(1, "data", Types.StringType.get()));
    PartitionSpec spec = PartitionSpec.builderFor(schema).bucket("id", 10).build();
    Schema schema2 =
        new Schema(
            // Use zero-based schema field ids
            Types.NestedField.required(0, "id", Types.IntegerType.get()),
            Types.NestedField.required(1, "data", Types.StringType.get()),
            Types.NestedField.optional(2, "extra", Types.StringType.get()));
    PartitionSpec spec2 = PartitionSpec.builderFor(schema2).bucket("extra", 23).build();

    List<DynamicIcebergDataImpl> rows =
        Lists.newArrayList(
            new DynamicIcebergDataImpl(schema, "t1", SnapshotRef.MAIN_BRANCH, spec),
            new DynamicIcebergDataImpl(schema, "t1", SnapshotRef.MAIN_BRANCH, spec),
            new DynamicIcebergDataImpl(schema, "t1", SnapshotRef.MAIN_BRANCH, spec),
            new DynamicIcebergDataImpl(schema2, "t1", SnapshotRef.MAIN_BRANCH, spec2),
            new DynamicIcebergDataImpl(schema2, "t1", SnapshotRef.MAIN_BRANCH, spec2));

    runTest(rows);
  }

  @Test
  void testSchemaEvolutionFieldOrderChanges() throws Exception {
    Schema schema =
        new Schema(
            Types.NestedField.required(0, "id", Types.IntegerType.get()),
            Types.NestedField.required(1, "data", Types.StringType.get()));
    Schema expectedSchema =
        new Schema(
            Types.NestedField.required(1, "id", Types.IntegerType.get()),
            Types.NestedField.required(2, "data", Types.StringType.get()));

    Schema schema2 =
        new Schema(
            Types.NestedField.required(0, "id", Types.IntegerType.get()),
            Types.NestedField.required(1, "extra", Types.StringType.get()),
            Types.NestedField.required(2, "data", Types.StringType.get()));
    Schema expectedSchema2 =
        new Schema(
            Types.NestedField.required(1, "id", Types.IntegerType.get()),
            Types.NestedField.optional(3, "extra", Types.StringType.get()),
            Types.NestedField.required(2, "data", Types.StringType.get()));

    List<DynamicIcebergDataImpl> rows =
        Lists.newArrayList(
            new DynamicIcebergDataImpl(
                schema,
                expectedSchema,
                "t1",
                SnapshotRef.MAIN_BRANCH,
                PartitionSpec.unpartitioned()),
            new DynamicIcebergDataImpl(
                schema,
                expectedSchema,
                "t1",
                SnapshotRef.MAIN_BRANCH,
                PartitionSpec.unpartitioned()),
            new DynamicIcebergDataImpl(
                schema,
                expectedSchema,
                "t1",
                SnapshotRef.MAIN_BRANCH,
                PartitionSpec.unpartitioned()),
            new DynamicIcebergDataImpl(
                schema2,
                expectedSchema2,
                "t1",
                SnapshotRef.MAIN_BRANCH,
                PartitionSpec.unpartitioned()),
            new DynamicIcebergDataImpl(
                schema2,
                expectedSchema2,
                "t1",
                SnapshotRef.MAIN_BRANCH,
                PartitionSpec.unpartitioned()));

    for (DynamicIcebergDataImpl row : rows) {
      if (row.schemaExpected == expectedSchema) {
        // We manually adjust the expected Row to match the second expected schema
        row.rowExpected = Row.of(row.rowProvided.getField(0), null, row.rowProvided.getField(1));
      }
    }

    runTest(rows);
  }

  @Test
  void testMultipleTables() throws Exception {
    List<DynamicIcebergDataImpl> rows =
        Lists.newArrayList(
            new DynamicIcebergDataImpl(
                SimpleDataUtil.SCHEMA,
                "t1",
                SnapshotRef.MAIN_BRANCH,
                PartitionSpec.unpartitioned()),
            new DynamicIcebergDataImpl(
                SimpleDataUtil.SCHEMA,
                "t2",
                SnapshotRef.MAIN_BRANCH,
                PartitionSpec.unpartitioned()));

    runTest(rows);
  }

  @Test
  void testMultipleTablesPartitioned() throws Exception {
    PartitionSpec spec = PartitionSpec.builderFor(SimpleDataUtil.SCHEMA).bucket("id", 10).build();

    List<DynamicIcebergDataImpl> rows =
        Lists.newArrayList(
            new DynamicIcebergDataImpl(SimpleDataUtil.SCHEMA, "t1", SnapshotRef.MAIN_BRANCH, spec),
            new DynamicIcebergDataImpl(SimpleDataUtil.SCHEMA, "t2", SnapshotRef.MAIN_BRANCH, spec));

    runTest(rows);
  }

  @Test
  void testSchemaEvolutionAddField() throws Exception {
    List<DynamicIcebergDataImpl> rows =
        Lists.newArrayList(
            new DynamicIcebergDataImpl(
                SimpleDataUtil.SCHEMA,
                "t1",
                SnapshotRef.MAIN_BRANCH,
                PartitionSpec.unpartitioned()),
            new DynamicIcebergDataImpl(
                SimpleDataUtil.SCHEMA2,
                "t1",
                SnapshotRef.MAIN_BRANCH,
                PartitionSpec.unpartitioned()));

    runTest(rows, this.env, 1);
  }

  @Test
  void testRowEvolutionNullMissingOptionalField() throws Exception {
    List<DynamicIcebergDataImpl> rows =
        Lists.newArrayList(
            new DynamicIcebergDataImpl(
                SimpleDataUtil.SCHEMA2,
                "t1",
                SnapshotRef.MAIN_BRANCH,
                PartitionSpec.unpartitioned()),
            new DynamicIcebergDataImpl(
                SimpleDataUtil.SCHEMA,
                "t1",
                SnapshotRef.MAIN_BRANCH,
                PartitionSpec.unpartitioned()));

    runTest(rows, this.env, 1);
  }

  @Test
  void testRowEvolutionMakeMissingRequiredFieldOptional() throws Exception {
    Schema existingSchemaWithRequiredField =
        new Schema(
            Types.NestedField.optional(1, "id", Types.IntegerType.get()),
            Types.NestedField.required(2, "data", Types.StringType.get()));

    CATALOG_EXTENSION
        .catalog()
        .createTable(TableIdentifier.of(DATABASE, "t1"), existingSchemaWithRequiredField);

    Schema writeSchemaWithoutRequiredField =
        new Schema(Types.NestedField.optional(1, "id", Types.IntegerType.get()));

    List<DynamicIcebergDataImpl> rows =
        Lists.newArrayList(
            new DynamicIcebergDataImpl(
                writeSchemaWithoutRequiredField,
                existingSchemaWithRequiredField,
                "t1",
                SnapshotRef.MAIN_BRANCH,
                PartitionSpec.unpartitioned()));

    runTest(rows, this.env, 1);
  }

  @Test
  void testSchemaEvolutionNonBackwardsCompatible() throws Exception {
    Schema initialSchema = new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get()));
    // Type change is not allowed
    Schema erroringSchema = new Schema(Types.NestedField.required(1, "id", Types.StringType.get()));

    List<DynamicIcebergDataImpl> rows =
        Lists.newArrayList(
            new DynamicIcebergDataImpl(
                initialSchema, "t1", SnapshotRef.MAIN_BRANCH, PartitionSpec.unpartitioned()),
            new DynamicIcebergDataImpl(
                erroringSchema, "t1", SnapshotRef.MAIN_BRANCH, PartitionSpec.unpartitioned()));

    try {
      runTest(rows, StreamExecutionEnvironment.getExecutionEnvironment(), 1);
      fail();
    } catch (JobExecutionException e) {
      assertThat(
              ExceptionUtils.findThrowable(
                  e, t -> t.getMessage().contains("Cannot change column type: id: int -> string")))
          .isNotEmpty();
    }
  }

  @Test
  void testWriteVariant() throws Exception {
    Schema schema =
        new Schema(
            Types.NestedField.optional(1, "id", Types.IntegerType.get()),
            Types.NestedField.optional(2, "payload", Types.VariantType.get()));
    createV3Table("t1", schema);

    executeVariantSink(
        Lists.newArrayList(new VariantInput(schema, 1), new VariantInput(schema, 2)), this.env);

    assertVariantPayloads(ImmutableMap.of(1, 1L, 2, 2L));
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void testSchemaEvolutionAddVariantField(boolean immediateUpdate) throws Exception {
    Schema variantSchema =
        new Schema(
            Types.NestedField.optional(1, "id", Types.IntegerType.get()),
            Types.NestedField.optional(2, "data", Types.StringType.get()),
            Types.NestedField.optional(3, "payload", Types.VariantType.get()));
    createV3Table("t1", SimpleDataUtil.SCHEMA);

    executeVariantSink(
        Lists.newArrayList(
            new VariantInput(SimpleDataUtil.SCHEMA, 1), new VariantInput(variantSchema, 2)),
        this.env,
        immediateUpdate);

    Table table = CATALOG_EXTENSION.catalog().loadTable(TableIdentifier.of(DATABASE, "t1"));
    assertThat(table.schema().findField("payload").type()).isEqualTo(Types.VariantType.get());
    Map<Integer, Long> expected = Maps.newHashMap();
    expected.put(1, null);
    expected.put(2, 2L);
    assertVariantPayloads(expected);
  }

  @Test
  void testSchemaEvolutionStringToVariantFails() throws Exception {
    assertIncompatibleVariantEvolution(
        Types.StringType.get(),
        Types.VariantType.get(),
        "Cannot change column type: payload: string -> variant");
  }

  @Test
  void testSchemaEvolutionVariantToStringFails() throws Exception {
    assertIncompatibleVariantEvolution(
        Types.VariantType.get(),
        Types.StringType.get(),
        "Cannot change column type: payload: variant -> string");
  }

  private void assertIncompatibleVariantEvolution(
      Type tableType, Type writeType, String expectedMessage) throws Exception {
    Schema tableSchema =
        new Schema(
            Types.NestedField.optional(1, "id", Types.IntegerType.get()),
            Types.NestedField.optional(2, "payload", tableType));
    Schema writeSchema =
        new Schema(
            Types.NestedField.optional(1, "id", Types.IntegerType.get()),
            Types.NestedField.optional(2, "payload", writeType));
    createV3Table("t1", tableSchema);

    try {
      executeVariantSink(
          Lists.newArrayList(new VariantInput(writeSchema, 1)),
          StreamExecutionEnvironment.getExecutionEnvironment());
      fail();
    } catch (JobExecutionException e) {
      assertThat(
              ExceptionUtils.findThrowable(
                  e, t -> t.getMessage() != null && t.getMessage().contains(expectedMessage)))
          .isNotEmpty();
    }
  }

  private static void createV3Table(String name, Schema schema) {
    CATALOG_EXTENSION
        .catalog()
        .createTable(
            TableIdentifier.of(DATABASE, name),
            schema,
            PartitionSpec.unpartitioned(),
            null,
            ImmutableMap.of(TableProperties.FORMAT_VERSION, "3"));
  }

  private static void executeVariantSink(List<VariantInput> inputs, StreamExecutionEnvironment env)
      throws Exception {
    executeVariantSink(inputs, env, true);
  }

  private static void executeVariantSink(
      List<VariantInput> inputs, StreamExecutionEnvironment env, boolean immediateUpdate)
      throws Exception {
    DataStream<VariantInput> dataStream =
        env.fromData(inputs, TypeInformation.of(new TypeHint<>() {}));
    env.setParallelism(1);
    DynamicIcebergSink.forInput(dataStream)
        .generator(new VariantGenerator())
        .catalogLoader(CATALOG_EXTENSION.catalogLoader())
        .writeParallelism(1)
        .immediateTableUpdate(immediateUpdate)
        .append();
    env.execute("Test Iceberg Variant DataStream");
  }

  /** Reads table t1 and checks the "k" field of each row's variant payload, keyed by row id. */
  private static void assertVariantPayloads(Map<Integer, Long> expectedById) throws IOException {
    Map<Integer, Long> actualById = Maps.newHashMap();
    try (CloseableIterable<Record> records =
        IcebergGenerics.read(
                CATALOG_EXTENSION.catalog().loadTable(TableIdentifier.of(DATABASE, "t1")))
            .build()) {
      for (Record record : records) {
        Variant payload = (Variant) record.getField("payload");
        actualById.put(
            (Integer) record.getField("id"),
            payload == null
                ? null
                : (Long) payload.value().asObject().get("k").asPrimitive().get());
      }
    }

    assertThat(actualById).isEqualTo(expectedById);
  }

  /** Input for the variant tests; the row is built in {@link VariantGenerator}. */
  private static class VariantInput implements Serializable {
    private final Schema schema;
    private final int id;

    VariantInput(Schema schema, int id) {
      this.schema = schema;
      this.id = id;
    }
  }

  /**
   * Builds RowData directly, because the legacy DataFormatConverters used by {@link Generator} do
   * not support VARIANT. Variant payloads are {"k": id}.
   */
  private static class VariantGenerator implements DynamicRecordGenerator<VariantInput> {
    @Override
    public void generate(VariantInput input, Collector<DynamicRecord> out) {
      List<Types.NestedField> columns = input.schema.columns();
      GenericRowData row = new GenericRowData(columns.size());
      for (int i = 0; i < columns.size(); i++) {
        Types.NestedField column = columns.get(i);
        if (column.type().isVariantType()) {
          row.setField(
              i,
              org.apache.flink.types.variant.Variant.newBuilder()
                  .object()
                  .add("k", org.apache.flink.types.variant.Variant.newBuilder().of((long) input.id))
                  .build());
        } else if (column.type().typeId() == Type.TypeID.INTEGER) {
          row.setField(i, input.id);
        } else {
          row.setField(i, StringData.fromString(column.name() + "-" + input.id));
        }
      }

      out.collect(
          new DynamicRecord(
              TableIdentifier.of(DATABASE, "t1"),
              SnapshotRef.MAIN_BRANCH,
              input.schema,
              row,
              PartitionSpec.unpartitioned(),
              DistributionMode.NONE,
              1));
    }
  }

  @Test
  void testPartitionSpecEvolution() throws Exception {
    PartitionSpec spec1 = PartitionSpec.builderFor(SimpleDataUtil.SCHEMA).bucket("id", 10).build();
    PartitionSpec spec2 =
        PartitionSpec.builderFor(SimpleDataUtil.SCHEMA).bucket("id", 5).identity("data").build();

    List<DynamicIcebergDataImpl> rows =
        Lists.newArrayList(
            new DynamicIcebergDataImpl(SimpleDataUtil.SCHEMA, "t1", SnapshotRef.MAIN_BRANCH, spec1),
            new DynamicIcebergDataImpl(SimpleDataUtil.SCHEMA, "t1", SnapshotRef.MAIN_BRANCH, spec2),
            new DynamicIcebergDataImpl(
                SimpleDataUtil.SCHEMA,
                "t1",
                SnapshotRef.MAIN_BRANCH,
                PartitionSpec.unpartitioned()),
            new DynamicIcebergDataImpl(SimpleDataUtil.SCHEMA, "t1", SnapshotRef.MAIN_BRANCH, spec1),
            new DynamicIcebergDataImpl(
                SimpleDataUtil.SCHEMA,
                "t1",
                SnapshotRef.MAIN_BRANCH,
                PartitionSpec.unpartitioned()),
            new DynamicIcebergDataImpl(SimpleDataUtil.SCHEMA, "t1", SnapshotRef.MAIN_BRANCH, spec2),
            new DynamicIcebergDataImpl(
                SimpleDataUtil.SCHEMA,
                "t1",
                SnapshotRef.MAIN_BRANCH,
                PartitionSpec.unpartitioned()),
            new DynamicIcebergDataImpl(SimpleDataUtil.SCHEMA, "t1", SnapshotRef.MAIN_BRANCH, spec1),
            new DynamicIcebergDataImpl(
                SimpleDataUtil.SCHEMA, "t1", SnapshotRef.MAIN_BRANCH, spec2));

    runTest(rows);

    // Validate the table has expected partition specs
    Table table = CATALOG_EXTENSION.catalog().loadTable(TableIdentifier.of(DATABASE, "t1"));
    Map<Integer, PartitionSpec> tableSpecs = table.specs();
    List<PartitionSpec> expectedSpecs = List.of(spec1, spec2, PartitionSpec.unpartitioned());

    assertThat(tableSpecs).hasSize(expectedSpecs.size());
    expectedSpecs.forEach(
        expectedSpec ->
            assertThat(
                    tableSpecs.values().stream()
                        .anyMatch(
                            spec -> PartitionSpecEvolution.checkCompatibility(spec, expectedSpec)))
                .withFailMessage("Table spec not found: %s.", expectedSpec)
                .isTrue());
  }

  @Test
  void testMultipleBranches() throws Exception {
    List<DynamicIcebergDataImpl> rows =
        Lists.newArrayList(
            new DynamicIcebergDataImpl(
                SimpleDataUtil.SCHEMA, "t1", "branch1", PartitionSpec.unpartitioned()),
            new DynamicIcebergDataImpl(
                SimpleDataUtil.SCHEMA,
                "t1",
                SnapshotRef.MAIN_BRANCH,
                PartitionSpec.unpartitioned()));

    runTest(rows);
  }

  @Test
  void testWriteMultipleTablesWithSchemaChanges() throws Exception {
    List<DynamicIcebergDataImpl> rows =
        Lists.newArrayList(
            new DynamicIcebergDataImpl(
                SimpleDataUtil.SCHEMA,
                "t1",
                SnapshotRef.MAIN_BRANCH,
                PartitionSpec.unpartitioned()),
            new DynamicIcebergDataImpl(
                SimpleDataUtil.SCHEMA,
                "t2",
                SnapshotRef.MAIN_BRANCH,
                PartitionSpec.unpartitioned()),
            new DynamicIcebergDataImpl(
                SimpleDataUtil.SCHEMA,
                "t1",
                SnapshotRef.MAIN_BRANCH,
                PartitionSpec.unpartitioned()),
            new DynamicIcebergDataImpl(
                SimpleDataUtil.SCHEMA2,
                "t2",
                SnapshotRef.MAIN_BRANCH,
                PartitionSpec.unpartitioned()),
            new DynamicIcebergDataImpl(
                SimpleDataUtil.SCHEMA,
                "t1",
                SnapshotRef.MAIN_BRANCH,
                PartitionSpec.unpartitioned()),
            new DynamicIcebergDataImpl(
                SimpleDataUtil.SCHEMA,
                "t2",
                SnapshotRef.MAIN_BRANCH,
                PartitionSpec.unpartitioned()),
            new DynamicIcebergDataImpl(
                SimpleDataUtil.SCHEMA,
                "t1",
                SnapshotRef.MAIN_BRANCH,
                PartitionSpec.unpartitioned()),
            new DynamicIcebergDataImpl(
                SimpleDataUtil.SCHEMA2,
                "t2",
                SnapshotRef.MAIN_BRANCH,
                PartitionSpec.unpartitioned()),
            new DynamicIcebergDataImpl(
                SimpleDataUtil.SCHEMA,
                "t1",
                SnapshotRef.MAIN_BRANCH,
                PartitionSpec.unpartitioned()));

    runTest(rows);
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void testUpsert(boolean immediateUpdate) throws Exception {
    // A restart replays the records against the already created table, which hides failures
    Configuration configuration = new Configuration();
    configuration.set(RestartStrategyOptions.RESTART_STRATEGY, "none");
    env.configure(configuration);

    // Field IDs differ from the ones the catalog assigns on table creation
    Schema schema =
        new Schema(
            Types.NestedField.optional(0, "id", Types.IntegerType.get()),
            Types.NestedField.optional(1, "data", Types.StringType.get()));
    Types.NestedField equalityField = schema.findField("id");
    List<DynamicIcebergDataImpl> rows =
        Lists.newArrayList(
            // Insert one rows
            new DynamicIcebergDataImpl(
                schema,
                "t1",
                SnapshotRef.MAIN_BRANCH,
                PartitionSpec.unpartitioned(),
                true,
                Sets.newHashSet(equalityField.name()),
                false),
            // Remaining rows are duplicates
            new DynamicIcebergDataImpl(
                schema,
                "t1",
                SnapshotRef.MAIN_BRANCH,
                PartitionSpec.unpartitioned(),
                true,
                Sets.newHashSet(equalityField.name()),
                true),
            new DynamicIcebergDataImpl(
                schema,
                "t1",
                SnapshotRef.MAIN_BRANCH,
                PartitionSpec.unpartitioned(),
                true,
                Sets.newHashSet(equalityField.name()),
                true),
            new DynamicIcebergDataImpl(
                schema,
                "t1",
                SnapshotRef.MAIN_BRANCH,
                PartitionSpec.unpartitioned(),
                true,
                Sets.newHashSet(equalityField.name()),
                true));

    executeDynamicSink(rows, env, immediateUpdate, 1, null);

    Table table = CATALOG_EXTENSION.catalog().loadTable(TableIdentifier.of("default", "t1"));
    // The record's equality field ID doesn't exist in the created table, so with immediateUpdate
    // disabled the write fails unless equality field IDs are remapped to the table schema.
    assertThat(table.schema().findColumnName(equalityField.fieldId())).isNull();
    try (CloseableIterable<Record> iterable = IcebergGenerics.read(table).build()) {
      List<Record> records = Lists.newArrayList();
      for (Record record : iterable) {
        records.add(record);
      }

      assertThat(records).hasSize(1);
      Record actual = records.get(0);
      DynamicIcebergDataImpl input = rows.get(0);
      assertThat(actual.get(0)).isEqualTo(input.rowProvided.getField(0));
      assertThat(actual.get(1)).isEqualTo(input.rowProvided.getField(1));
      // There is an additional _pos field which gets added
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void testUpsertV3(boolean immediateUpdate) throws Exception {
    // A restart replays the records against the already created table, which hides failures
    Configuration configuration = new Configuration();
    configuration.set(RestartStrategyOptions.RESTART_STRATEGY, "none");
    env.configure(configuration);

    Map<String, String> tableProps = ImmutableMap.of(TableProperties.FORMAT_VERSION, "3");
    TableCreator tableCreator =
        (catalog, identifier, tableSchema, spec) ->
            catalog.createTable(identifier, tableSchema, spec, null, tableProps);

    // Field IDs differ from the ones the catalog assigns on table creation
    Schema schema =
        new Schema(
            Types.NestedField.optional(0, "id", Types.IntegerType.get()),
            Types.NestedField.optional(1, "data", Types.StringType.get()));
    Types.NestedField equalityField = schema.findField("id");
    List<DynamicIcebergDataImpl> rows =
        Lists.newArrayList(
            // Insert one rows
            new DynamicIcebergDataImpl(
                schema,
                "t1",
                SnapshotRef.MAIN_BRANCH,
                PartitionSpec.unpartitioned(),
                true,
                Sets.newHashSet(equalityField.name()),
                false),
            // Remaining rows are duplicates
            new DynamicIcebergDataImpl(
                schema,
                "t1",
                SnapshotRef.MAIN_BRANCH,
                PartitionSpec.unpartitioned(),
                true,
                Sets.newHashSet(equalityField.name()),
                true),
            new DynamicIcebergDataImpl(
                schema,
                "t1",
                SnapshotRef.MAIN_BRANCH,
                PartitionSpec.unpartitioned(),
                true,
                Sets.newHashSet(equalityField.name()),
                true),
            new DynamicIcebergDataImpl(
                schema,
                "t1",
                SnapshotRef.MAIN_BRANCH,
                PartitionSpec.unpartitioned(),
                true,
                Sets.newHashSet(equalityField.name()),
                true));

    executeDynamicSink(rows, env, immediateUpdate, 1, null, false, Maps.newHashMap(), tableCreator);

    Table table = CATALOG_EXTENSION.catalog().loadTable(TableIdentifier.of("default", "t1"));
    assertThat(TableUtil.formatVersion(table)).isEqualTo(3);
    // The record's equality field ID doesn't exist in the created table, so with immediateUpdate
    // disabled the write fails unless equality field IDs are remapped to the table schema.
    assertThat(table.schema().findColumnName(equalityField.fieldId())).isNull();
    try (CloseableIterable<Record> iterable = IcebergGenerics.read(table).build()) {
      List<Record> records = Lists.newArrayList();
      for (Record record : iterable) {
        records.add(record);
      }

      assertThat(records).hasSize(1);
      Record actual = records.get(0);
      DynamicIcebergDataImpl input = rows.get(0);
      assertThat(actual.get(0)).isEqualTo(input.rowProvided.getField(0));
      assertThat(actual.get(1)).isEqualTo(input.rowProvided.getField(1));
    }
  }

  @Test
  void testDistributionFieldsWriteSameKeyToSingleDataFile() throws Exception {
    int parallelism = 2;
    List<DynamicIcebergDataImpl> rows = Lists.newArrayList();
    for (int i = 0; i < 50; i++) {
      DynamicIcebergDataImpl row =
          new DynamicIcebergDataImpl(
              SimpleDataUtil.SCHEMA,
              "t1",
              SnapshotRef.MAIN_BRANCH,
              PartitionSpec.unpartitioned(),
              Collections.singleton("id"));

      row.rowProvided = Row.of(1, "data-" + i);
      row.rowExpected = row.rowProvided;
      rows.add(row);
    }

    executeDynamicSink(rows, this.env, true, parallelism, null);
    verifyResults(rows);

    Table table =
        CATALOG_EXTENSION
            .catalogLoader()
            .loadCatalog()
            .loadTable(TableIdentifier.of(DATABASE, "t1"));

    List<Snapshot> dataSnapshots =
        Lists.newArrayList(table.snapshots()).stream()
            .filter(snapshot -> snapshot.addedDataFiles(table.io()).iterator().hasNext())
            .collect(Collectors.toList());

    assertThat(dataSnapshots)
        .isNotEmpty()
        .allSatisfy(snapshot -> assertThat(snapshot.addedDataFiles(table.io())).hasSize(1));
  }

  @Test
  void testMultiFormatVersion() throws Exception {
    ImmutableMap<String, String> properties = ImmutableMap.of(TableProperties.FORMAT_VERSION, "3");
    CATALOG_EXTENSION
        .catalog()
        .createTable(
            TableIdentifier.of(DATABASE, "t1"),
            SimpleDataUtil.SCHEMA,
            PartitionSpec.unpartitioned(),
            null,
            properties);

    ImmutableMap<String, String> properties1 = ImmutableMap.of(TableProperties.FORMAT_VERSION, "2");
    CATALOG_EXTENSION
        .catalog()
        .createTable(
            TableIdentifier.of(DATABASE, "t2"),
            SimpleDataUtil.SCHEMA,
            PartitionSpec.unpartitioned(),
            null,
            properties1);

    List<DynamicIcebergDataImpl> rowsForTable1 =
        Lists.newArrayList(
            // Insert one rows
            new DynamicIcebergDataImpl(
                SimpleDataUtil.SCHEMA,
                "t1",
                SnapshotRef.MAIN_BRANCH,
                PartitionSpec.unpartitioned(),
                true,
                Sets.newHashSet("id"),
                false),
            // Remaining rows are duplicates
            new DynamicIcebergDataImpl(
                SimpleDataUtil.SCHEMA,
                "t1",
                SnapshotRef.MAIN_BRANCH,
                PartitionSpec.unpartitioned(),
                true,
                Sets.newHashSet("id"),
                true),
            new DynamicIcebergDataImpl(
                SimpleDataUtil.SCHEMA,
                "t1",
                SnapshotRef.MAIN_BRANCH,
                PartitionSpec.unpartitioned(),
                true,
                Sets.newHashSet("id"),
                true),
            new DynamicIcebergDataImpl(
                SimpleDataUtil.SCHEMA,
                "t1",
                SnapshotRef.MAIN_BRANCH,
                PartitionSpec.unpartitioned(),
                true,
                Sets.newHashSet("id"),
                true));

    List<DynamicIcebergDataImpl> rowsForTable2 =
        Lists.newArrayList(
            // Insert one rows
            new DynamicIcebergDataImpl(
                SimpleDataUtil.SCHEMA,
                "t2",
                SnapshotRef.MAIN_BRANCH,
                PartitionSpec.unpartitioned(),
                true,
                Sets.newHashSet("id"),
                false),
            // Remaining rows are duplicates
            new DynamicIcebergDataImpl(
                SimpleDataUtil.SCHEMA,
                "t2",
                SnapshotRef.MAIN_BRANCH,
                PartitionSpec.unpartitioned(),
                true,
                Sets.newHashSet("id"),
                true),
            new DynamicIcebergDataImpl(
                SimpleDataUtil.SCHEMA,
                "t2",
                SnapshotRef.MAIN_BRANCH,
                PartitionSpec.unpartitioned(),
                true,
                Sets.newHashSet("id"),
                true),
            new DynamicIcebergDataImpl(
                SimpleDataUtil.SCHEMA,
                "t2",
                SnapshotRef.MAIN_BRANCH,
                PartitionSpec.unpartitioned(),
                true,
                Sets.newHashSet("id"),
                true));

    List<DynamicIcebergDataImpl> rows = Lists.newArrayList();
    rows.addAll(rowsForTable1);
    rows.addAll(rowsForTable2);

    executeDynamicSink(rows, env, true, 1, null);

    try (CloseableIterable<Record> iterable =
        IcebergGenerics.read(
                CATALOG_EXTENSION.catalog().loadTable(TableIdentifier.of("default", "t1")))
            .build()) {
      List<Record> records = Lists.newArrayList();
      for (Record record : iterable) {
        records.add(record);
      }

      assertThat(records).hasSize(1);
      Record actual = records.get(0);
      DynamicIcebergDataImpl input = rowsForTable1.get(0);
      assertThat(actual.get(0)).isEqualTo(input.rowProvided.getField(0));
      assertThat(actual.get(1)).isEqualTo(input.rowProvided.getField(1));
    }

    try (CloseableIterable<Record> iterable =
        IcebergGenerics.read(
                CATALOG_EXTENSION.catalog().loadTable(TableIdentifier.of("default", "t2")))
            .build()) {
      List<Record> records = Lists.newArrayList();
      for (Record record : iterable) {
        records.add(record);
      }

      assertThat(records).hasSize(1);
      Record actual = records.get(0);
      DynamicIcebergDataImpl input = rowsForTable2.get(0);
      assertThat(actual.get(0)).isEqualTo(input.rowProvided.getField(0));
      assertThat(actual.get(1)).isEqualTo(input.rowProvided.getField(1));
    }
  }

  @Test
  void testCommitFailedBeforeOrAfterCommit() throws Exception {
    // Configure a Restart strategy to allow recovery
    Configuration configuration = new Configuration();
    configuration.set(RestartStrategyOptions.RESTART_STRATEGY, "fixed-delay");
    // Allow max 4 retries to make up for the four failures we are simulating here
    configuration.set(RestartStrategyOptions.RESTART_STRATEGY_FIXED_DELAY_ATTEMPTS, 4);
    configuration.set(RestartStrategyOptions.RESTART_STRATEGY_FIXED_DELAY_DELAY, Duration.ZERO);
    env.configure(configuration);

    List<DynamicIcebergDataImpl> rows =
        Lists.newArrayList(
            new DynamicIcebergDataImpl(
                SimpleDataUtil.SCHEMA,
                "t1",
                SnapshotRef.MAIN_BRANCH,
                PartitionSpec.unpartitioned()),
            new DynamicIcebergDataImpl(
                SimpleDataUtil.SCHEMA,
                "t2",
                SnapshotRef.MAIN_BRANCH,
                PartitionSpec.unpartitioned()));

    final CommitHook commitHook = new FailBeforeAndAfterCommit();
    assertThat(FailBeforeAndAfterCommit.failedBeforeCommit).isFalse();
    assertThat(FailBeforeAndAfterCommit.failedBeforeCommitOperation).isFalse();
    assertThat(FailBeforeAndAfterCommit.failedAfterCommitOperation).isFalse();
    assertThat(FailBeforeAndAfterCommit.failedAfterCommit).isFalse();

    executeDynamicSink(rows, env, true, 1, commitHook);

    assertThat(FailBeforeAndAfterCommit.failedBeforeCommit).isTrue();
    assertThat(FailBeforeAndAfterCommit.failedBeforeCommitOperation).isTrue();
    assertThat(FailBeforeAndAfterCommit.failedAfterCommitOperation).isTrue();
    assertThat(FailBeforeAndAfterCommit.failedAfterCommit).isTrue();
  }

  @Test
  void testCommitConcurrency() throws Exception {

    List<DynamicIcebergDataImpl> rows =
        Lists.newArrayList(
            new DynamicIcebergDataImpl(
                SimpleDataUtil.SCHEMA,
                "t1",
                SnapshotRef.MAIN_BRANCH,
                PartitionSpec.unpartitioned()),
            new DynamicIcebergDataImpl(
                SimpleDataUtil.SCHEMA,
                "t2",
                SnapshotRef.MAIN_BRANCH,
                PartitionSpec.unpartitioned()));

    TableIdentifier tableIdentifier = TableIdentifier.of("default", "t1");
    Catalog catalog = CATALOG_EXTENSION.catalog();
    catalog.createTable(tableIdentifier, new Schema());

    final CommitHook commitHook = new AppendRightBeforeCommit(tableIdentifier.toString());

    executeDynamicSink(rows, env, true, 1, commitHook);
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void testCommitsOnceWhenConcurrentDuplicateCommit(boolean overwriteMode) throws Exception {
    TableIdentifier tableId = TableIdentifier.of(DATABASE, "t1");
    List<DynamicIcebergDataImpl> records =
        Lists.newArrayList(
            new DynamicIcebergDataImpl(
                SimpleDataUtil.SCHEMA,
                tableId.name(),
                SnapshotRef.MAIN_BRANCH,
                PartitionSpec.unpartitioned()),
            new DynamicIcebergDataImpl(
                SimpleDataUtil.SCHEMA,
                tableId.name(),
                SnapshotRef.MAIN_BRANCH,
                PartitionSpec.unpartitioned()));

    CommitHook duplicateCommit =
        new DuplicateCommitHook(
            () ->
                new DynamicCommitter(
                    CATALOG_EXTENSION.catalogLoader().loadCatalog(),
                    Collections.emptyMap(),
                    overwriteMode,
                    10,
                    "sinkId",
                    new DynamicCommitterMetrics(new UnregisteredMetricsGroup())));

    executeDynamicSink(records, env, true, 2, duplicateCommit, overwriteMode);

    Table table = CATALOG_EXTENSION.catalog().loadTable(tableId);

    if (!overwriteMode) {
      verifyResults(records);
      assertThat(table.currentSnapshot().summary())
          .containsAllEntriesOf(Map.of("total-records", String.valueOf(records.size())));
    }

    long totalAddedRecords =
        Lists.newArrayList(table.snapshots()).stream()
            .map(snapshot -> snapshot.summary().getOrDefault("added-records", "0"))
            .mapToLong(Long::valueOf)
            .sum();
    assertThat(totalAddedRecords).isEqualTo(records.size());
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void testSkipsAlreadyCommittedDataAfterJobIdChanges(boolean overwriteMode) throws Exception {
    TableIdentifier tableId = TableIdentifier.of(DATABASE, "t1");
    List<DynamicIcebergDataImpl> records =
        Lists.newArrayList(
            new DynamicIcebergDataImpl(
                SimpleDataUtil.SCHEMA,
                tableId.name(),
                SnapshotRef.MAIN_BRANCH,
                PartitionSpec.unpartitioned()));

    DataFile seedDataFile =
        DataFiles.builder(PartitionSpec.unpartitioned())
            .withPath("/path/to/seed-data-1.parquet")
            .withFileSizeInBytes(0)
            .withRecordCount(1)
            .build();

    executeDynamicSink(
        records, env, true, 1, new ReplayPreviousJobIdCommittableHook(seedDataFile), overwriteMode);

    Table table = CATALOG_EXTENSION.catalog().loadTable(tableId);

    Snapshot mainSnapshot =
        StreamSupport.stream(table.snapshots().spliterator(), false)
            .filter(
                s ->
                    !ReplayPreviousJobIdCommittableHook.PREVIOUS_JOB_ID.equals(
                        s.summary().get("flink.job-id")))
            .filter(s -> s.summary().get("flink.job-id") != null)
            .reduce((first, second) -> second)
            .orElseThrow();
    assertThat(mainSnapshot.summary())
        .containsEntry("added-data-files", "1")
        .containsEntry("added-records", String.valueOf(records.size()));

    long expectedTotalRecords = overwriteMode ? records.size() : records.size() + 1L;
    assertThat(Long.parseLong(mainSnapshot.summary().get("total-records")))
        .isEqualTo(expectedTotalRecords);
  }

  @Test
  void testCommitsOncePerTableBranchAndCheckpoint() throws Exception {
    String tableName = "t1";
    String branch = SnapshotRef.MAIN_BRANCH;
    PartitionSpec spec1 = PartitionSpec.unpartitioned();
    PartitionSpec spec2 = PartitionSpec.builderFor(SimpleDataUtil.SCHEMA).bucket("id", 10).build();
    Set<String> equalityFields = Sets.newHashSet("id");

    List<DynamicIcebergDataImpl> inputRecords =
        Lists.newArrayList(
            // Two schemas
            new DynamicIcebergDataImpl(SimpleDataUtil.SCHEMA, tableName, branch, spec1),
            new DynamicIcebergDataImpl(SimpleDataUtil.SCHEMA2, tableName, branch, spec1),
            // Two specs
            new DynamicIcebergDataImpl(SimpleDataUtil.SCHEMA, tableName, branch, spec1),
            new DynamicIcebergDataImpl(SimpleDataUtil.SCHEMA, tableName, branch, spec2),
            // Some upserts
            new DynamicIcebergDataImpl(
                SimpleDataUtil.SCHEMA, tableName, branch, spec1, true, equalityFields, false),
            new DynamicIcebergDataImpl(
                SimpleDataUtil.SCHEMA, tableName, branch, spec1, true, equalityFields, true));

    executeDynamicSink(inputRecords, env, true, 1, null);

    List<Record> actualRecords;
    try (CloseableIterable<Record> iterable =
        IcebergGenerics.read(
                CATALOG_EXTENSION.catalog().loadTable(TableIdentifier.of("default", "t1")))
            .build()) {
      actualRecords = Lists.newArrayList(iterable);
    }

    // Validate records
    int expectedRecords = inputRecords.size() - 1; // 1 duplicate
    assertThat(actualRecords).hasSize(expectedRecords);

    for (int i = 0; i < expectedRecords; i++) {
      Record actual = actualRecords.get(0);
      assertThat(inputRecords)
          .anySatisfy(
              inputRecord -> {
                assertThat(actual.get(0)).isEqualTo(inputRecord.rowProvided.getField(0));
                assertThat(actual.get(1)).isEqualTo(inputRecord.rowProvided.getField(1));
                if (inputRecord.schemaProvided.equals(SimpleDataUtil.SCHEMA2)) {
                  assertThat(actual.get(2)).isEqualTo(inputRecord.rowProvided.getField(2));
                }
                // There is an additional _pos field which gets added
              });
    }

    TableIdentifier tableIdentifier = TableIdentifier.of("default", tableName);
    Table table = CATALOG_EXTENSION.catalog().loadTable(tableIdentifier);

    Snapshot lastSnapshot = Iterables.getLast(table.snapshots());
    assertThat(lastSnapshot).isNotNull();
    assertThat(lastSnapshot.summary())
        .containsAllEntriesOf(
            ImmutableMap.<String, String>builder()
                .put("total-delete-files", "2")
                .put("total-records", "6")
                .build());

    // Count commits per checkpoint
    Map<Long, Long> commitsPerCheckpoint =
        StreamSupport.stream(table.snapshots().spliterator(), false)
            .map(snapshot -> snapshot.summary().get("flink.max-committed-checkpoint-id"))
            .filter(Objects::nonNull)
            .map(Long::parseLong)
            .collect(Collectors.groupingBy(Function.identity(), Collectors.counting()));
    assertThat(commitsPerCheckpoint.values()).allMatch(count -> count == 1);
  }

  @Test
  void testOptInDropUnusedColumns() throws Exception {
    Schema schema1 =
        new Schema(
            Types.NestedField.required(1, "id", Types.IntegerType.get()),
            Types.NestedField.required(2, "data", Types.StringType.get()),
            Types.NestedField.optional(3, "extra", Types.StringType.get()));

    Schema schema2 =
        new Schema(
            Types.NestedField.required(1, "id", Types.IntegerType.get()),
            Types.NestedField.required(2, "data", Types.StringType.get()));

    Catalog catalog = CATALOG_EXTENSION.catalog();
    TableIdentifier tableIdentifier = TableIdentifier.of(DATABASE, "t1");
    catalog.createTable(tableIdentifier, schema1);

    List<DynamicIcebergDataImpl> rows =
        Lists.newArrayList(
            // Drop columns
            new DynamicIcebergDataImpl(
                schema2, "t1", SnapshotRef.MAIN_BRANCH, PartitionSpec.unpartitioned()),
            // Re-add columns
            new DynamicIcebergDataImpl(
                schema1, "t1", SnapshotRef.MAIN_BRANCH, PartitionSpec.unpartitioned()));

    DataStream<DynamicIcebergDataImpl> dataStream =
        env.fromData(rows, TypeInformation.of(new TypeHint<>() {}));
    env.setParallelism(1);

    DynamicIcebergSink.forInput(dataStream)
        .generator(new Generator())
        .catalogLoader(CATALOG_EXTENSION.catalogLoader())
        .immediateTableUpdate(true)
        .dropUnusedColumns(true)
        .append();

    env.execute("Test Drop Unused Columns");

    Table table = catalog.loadTable(tableIdentifier);
    table.refresh();

    assertThat(table.schema().columns()).hasSize(2);
    assertThat(table.schema().findField("id")).isNotNull();
    assertThat(table.schema().findField("data")).isNotNull();
    assertThat(table.schema().findField("extra")).isNull();

    List<Record> records = Lists.newArrayList(IcebergGenerics.read(table).build());
    assertThat(records).hasSize(2);
  }

  @Test
  void testCaseInsensitiveSchemaMatching() throws Exception {
    Schema lowerCaseSchema =
        new Schema(
            Types.NestedField.optional(1, "id", Types.IntegerType.get()),
            Types.NestedField.optional(2, "data", Types.StringType.get()));

    Schema upperCaseSchema =
        new Schema(
            Types.NestedField.optional(1, "ID", Types.IntegerType.get()),
            Types.NestedField.optional(2, "DATA", Types.StringType.get()));

    Schema mixedCaseSchema =
        new Schema(
            Types.NestedField.optional(1, "Id", Types.IntegerType.get()),
            Types.NestedField.optional(2, "Data", Types.StringType.get()));

    List<DynamicIcebergDataImpl> rows =
        Lists.newArrayList(
            new DynamicIcebergDataImpl(
                lowerCaseSchema, "t1", "main", PartitionSpec.unpartitioned()),
            new DynamicIcebergDataImpl(
                upperCaseSchema, "t1", "main", PartitionSpec.unpartitioned()),
            new DynamicIcebergDataImpl(
                mixedCaseSchema, "t1", "main", PartitionSpec.unpartitioned()));

    DataStream<DynamicIcebergDataImpl> dataStream =
        env.fromData(rows, TypeInformation.of(new TypeHint<>() {}));
    env.setParallelism(2);

    DynamicIcebergSink.forInput(dataStream)
        .generator(new Generator())
        .catalogLoader(CATALOG_EXTENSION.catalogLoader())
        .writeParallelism(2)
        .immediateTableUpdate(true)
        .caseSensitive(false)
        .append();

    env.execute("Test Case Insensitive Iceberg DataStream");

    verifyResults(rows);
  }

  @Test
  void testCaseSensitiveSchemaMatchingCreatesNewFields() throws Exception {
    Schema lowerCaseSchema =
        new Schema(
            Types.NestedField.optional(1, "id", Types.IntegerType.get()),
            Types.NestedField.optional(2, "data", Types.StringType.get()));

    Schema upperCaseSchema =
        new Schema(
            Types.NestedField.optional(1, "ID", Types.IntegerType.get()),
            Types.NestedField.optional(2, "DATA", Types.StringType.get()));

    List<DynamicIcebergDataImpl> rows =
        Lists.newArrayList(
            new DynamicIcebergDataImpl(
                lowerCaseSchema, "t1", "main", PartitionSpec.unpartitioned()),
            new DynamicIcebergDataImpl(
                upperCaseSchema, "t1", "main", PartitionSpec.unpartitioned()));

    DataStream<DynamicIcebergDataImpl> dataStream =
        env.fromData(rows, TypeInformation.of(new TypeHint<>() {}));
    env.setParallelism(2);

    DynamicIcebergSink.forInput(dataStream)
        .generator(new Generator())
        .catalogLoader(CATALOG_EXTENSION.catalogLoader())
        .writeParallelism(2)
        .immediateTableUpdate(true)
        .caseSensitive(true)
        .append();

    env.execute("Test Case Sensitive Iceberg DataStream");

    Table table = CATALOG_EXTENSION.catalog().loadTable(TableIdentifier.of(DATABASE, "t1"));
    Schema resultSchema = table.schema();
    assertThat(resultSchema.columns()).hasSize(4);
    assertThat(resultSchema.findField("id")).isNotNull();
    assertThat(resultSchema.findField("ID")).isNotNull();
    assertThat(resultSchema.findField("data")).isNotNull();
    assertThat(resultSchema.findField("DATA")).isNotNull();
  }

  @Test
  void testOperatorUidsAreDeterministic() {
    assertThat(createSinkAndReturnUIds("test")).isEqualTo(createSinkAndReturnUIds("test"));
    assertThat(createSinkAndReturnUIds("test"))
        .doesNotContainAnyElementsOf(createSinkAndReturnUIds("test2"));
  }

  @Test
  void testOperatorUidsFormat() {
    Set<String> sinkUids = createSinkAndReturnUIds("test");
    // These look odd, but we need to keep the UIDs consistent. We had a bug where the UID of the
    // pre commit topology was off, but since it is stateless, users will still be able to restore
    // state, but we must keep the stateful operators UUIds like the committer consistent.
    assertThat(sinkUids)
        .containsOnly(
            "test--sink",
            "test--forward-writer",
            "test--generator",
            "test--updater",
            "test--sink: test--pre-commit-topology",
            "Sink Committer: test--sink");

    sinkUids = createSinkAndReturnUIds("");
    assertThat(sinkUids)
        .containsOnly(
            "--sink",
            "--forward-writer",
            "--generator",
            "--updater",
            "--sink: --pre-commit-topology",
            "Sink Committer: --sink");

    sinkUids = createSinkAndReturnUIds(null);
    assertThat(sinkUids)
        .containsOnly(
            "--sink",
            "--forward-writer",
            "--generator",
            "--updater",
            "--sink: --pre-commit-topology",
            "Sink Committer: --sink");
  }

  @Test
  void testGeneratorDefaultParallelism() {
    StreamExecutionEnvironment streamEnv = StreamExecutionEnvironment.getExecutionEnvironment();
    streamEnv.setParallelism(4);

    DataStreamSource<DynamicIcebergDataImpl> source =
        streamEnv.fromData(Collections.emptySet(), TypeInformation.of(new TypeHint<>() {}));
    source.setParallelism(8);

    DynamicIcebergSink.forInput(source)
        .generator(new Generator())
        .catalogLoader(CATALOG_EXTENSION.catalogLoader())
        .uidPrefix("test")
        .append();

    // Since the generator parallelism is not directly accessible via the returned DataStreamSink,
    // inspect the stream graph to verify the generator inherits the input source parallelism.
    int generatorParallelism =
        streamEnv.getStreamGraph().getStreamNodes().stream()
            .filter(node -> "test--generator".equals(node.getTransformationUID()))
            .findFirst()
            .map(StreamNode::getParallelism)
            .orElseThrow(() -> new AssertionError("Generator node not found"));

    assertThat(generatorParallelism).isEqualTo(source.getParallelism());
  }

  @Test
  void testFallBackParallelismFromConfig() throws Exception {
    List<DynamicIcebergDataImpl> rows =
        Lists.newArrayList(
            new DynamicIcebergDataImpl(
                SimpleDataUtil.SCHEMA,
                SimpleDataUtil.SCHEMA,
                "t1",
                SnapshotRef.MAIN_BRANCH,
                PartitionSpec.unpartitioned(),
                false,
                Collections.emptySet(),
                false,
                Collections.emptySet(),
                -1),
            new DynamicIcebergDataImpl(
                SimpleDataUtil.SCHEMA,
                SimpleDataUtil.SCHEMA,
                "t1",
                SnapshotRef.MAIN_BRANCH,
                PartitionSpec.unpartitioned(),
                false,
                Collections.emptySet(),
                false,
                Collections.emptySet(),
                0));

    runTest(
        rows, this.env, true, 2, ImmutableMap.of(FlinkWriteOptions.WRITE_PARALLELISM.key(), "1"));
  }

  private Set<String> createSinkAndReturnUIds(String uidPrefix) {
    StreamExecutionEnvironment streamEnv = StreamExecutionEnvironment.getExecutionEnvironment();

    DataStreamSource<DynamicIcebergDataImpl> source =
        streamEnv.fromData(Collections.emptySet(), TypeInformation.of(new TypeHint<>() {}));
    source.uid("source");

    DynamicIcebergSink.forInput(source)
        .generator(new Generator())
        .catalogLoader(CATALOG_EXTENSION.catalogLoader())
        .uidPrefix(uidPrefix)
        .append();

    // Make sure to get the expanded graph with all sink nodes
    return streamEnv.getStreamGraph().getStreamNodes().stream()
        .map(StreamNode::getTransformationUID)
        // We are not interested in the source
        .filter(uid -> !uid.equals("source"))
        .collect(Collectors.toSet());
  }

  /**
   * Represents a concurrent duplicate commit during an ongoing commit operation, which can happen
   * in production scenarios when using REST catalog.
   */
  static class DuplicateCommitHook implements CommitHook {
    // Static to maintain state after Flink restarts
    private static boolean hasTriggered = false;

    private final SerializableSupplier<DynamicCommitter> duplicateCommitterSupplier;
    private final List<Committer.CommitRequest<DynamicCommittable>> commitRequests;

    DuplicateCommitHook(SerializableSupplier<DynamicCommitter> duplicateCommitterSupplier) {
      this.duplicateCommitterSupplier = duplicateCommitterSupplier;
      this.commitRequests = Lists.newArrayList();

      resetState();
    }

    private static void resetState() {
      hasTriggered = false;
    }

    @Override
    public Collection<Committer.CommitRequest<DynamicCommittable>> beforeCommit(
        Collection<Committer.CommitRequest<DynamicCommittable>> requests) {
      if (!hasTriggered) {
        this.commitRequests.addAll(requests);
      }

      return requests;
    }

    @Override
    public void beforeCommitOperation() {
      if (!hasTriggered) {
        try {
          duplicateCommitterSupplier.get().commit(commitRequests);
        } catch (final IOException | InterruptedException e) {
          throw new RuntimeException("Duplicate committer failed", e);
        }

        commitRequests.clear();
        hasTriggered = true;
      }
    }
  }

  /**
   * Seeds an ancestor snapshot under a synthetic previous jobId and prepends a replay committable
   * tagged with that jobId (at an earlier checkpoint, as would happen on restart-replay) to the
   * batch. The seed uses {@code table.newAppend()} directly rather than a side committer so the
   * real committable's manifest stays intact.
   */
  static class ReplayPreviousJobIdCommittableHook implements CommitHook {
    static final String PREVIOUS_JOB_ID = JobID.generate().toHexString();

    private static final String MAX_COMMITTED_CHECKPOINT_ID = "flink.max-committed-checkpoint-id";
    private static final String FLINK_JOB_ID = "flink.job-id";
    private static final String OPERATOR_ID = "flink.operator-id";

    // Static to survive Flink operator serialization.
    private static boolean hasTriggered = false;

    private final DataFile seedDataFile;

    ReplayPreviousJobIdCommittableHook(DataFile seedDataFile) {
      this.seedDataFile = seedDataFile;
      hasTriggered = false;
    }

    @Override
    public Collection<Committer.CommitRequest<DynamicCommittable>> beforeCommit(
        Collection<Committer.CommitRequest<DynamicCommittable>> requests) {
      if (hasTriggered || requests.isEmpty()) {
        return requests;
      }

      hasTriggered = true;
      DynamicCommittable original = requests.iterator().next().getCommittable();
      long replayedCheckpointId = original.checkpointId() - 1;

      Table table =
          CATALOG_EXTENSION.catalog().loadTable(TableIdentifier.parse(original.key().tableName()));
      table
          .newAppend()
          .appendFile(seedDataFile)
          .set(FLINK_JOB_ID, PREVIOUS_JOB_ID)
          .set(OPERATOR_ID, original.operatorId())
          .set(MAX_COMMITTED_CHECKPOINT_ID, Long.toString(replayedCheckpointId))
          .toBranch(original.key().branch())
          .commit();

      // Committables restored from older state use the jobId as sinkId
      DynamicCommittable replayed =
          new DynamicCommittable(
              original.key(),
              original.manifests(),
              PREVIOUS_JOB_ID,
              PREVIOUS_JOB_ID,
              original.operatorId(),
              replayedCheckpointId);
      List<Committer.CommitRequest<DynamicCommittable>> enriched =
          Lists.newArrayListWithCapacity(requests.size() + 1);
      enriched.add(new MockCommitRequest<>(replayed));
      enriched.addAll(requests);
      return enriched;
    }
  }

  private static class AppendRightBeforeCommit implements CommitHook {

    final String tableIdentifier;

    private AppendRightBeforeCommit(String tableIdentifier) {
      this.tableIdentifier = tableIdentifier;
    }

    @Override
    public void beforeCommitOperation() {
      // Create a conflict
      Table table = CATALOG_EXTENSION.catalog().loadTable(TableIdentifier.parse(tableIdentifier));
      DataFile dataFile =
          DataFiles.builder(PartitionSpec.unpartitioned())
              .withInputFile(new InMemoryInputFile(new byte[] {1, 2, 3}))
              .withFormat(FileFormat.AVRO)
              .withRecordCount(3)
              .build();
      table.newAppend().appendFile(dataFile).commit();
    }
  }

  @Test
  void testWriteOldShapeRecordAfterColumnReAddedWithWiderType() throws Exception {
    Schema base =
        new Schema(
            Types.NestedField.optional(1, "id", Types.IntegerType.get()),
            Types.NestedField.optional(2, "data", Types.StringType.get()));
    Schema oldShape =
        new Schema(
            Types.NestedField.optional(1, "id", Types.IntegerType.get()),
            Types.NestedField.optional(2, "data", Types.StringType.get()),
            Types.NestedField.optional(3, "c", Types.IntegerType.get()));

    Catalog catalog = CATALOG_EXTENSION.catalog();
    TableIdentifier tableIdentifier = TableIdentifier.of(DATABASE, "t1");
    Table table = catalog.createTable(tableIdentifier, base);
    table.updateSchema().addColumn("c", Types.IntegerType.get()).commit();
    table.updateSchema().deleteColumn("c").commit();
    table.updateSchema().addColumn("c", Types.LongType.get()).commit();

    DynamicIcebergDataImpl record =
        new DynamicIcebergDataImpl(
            oldShape, "t1", SnapshotRef.MAIN_BRANCH, PartitionSpec.unpartitioned());
    record.rowProvided = Row.of(1, "a", 5);

    executeDynamicSink(Lists.newArrayList(record), env, true, 1, null);

    table.refresh();
    List<Record> records = Lists.newArrayList(IcebergGenerics.read(table).build());
    assertThat(records).hasSize(1);
    assertThat(records.get(0).getField("data")).isEqualTo("a");
    assertThat(records.get(0).getField("c")).isEqualTo(5L);
  }

  @Test
  void testSideOutputForErroneousRecordsImmediateUpdatePath() throws Exception {
    runTestSideOutputForErroneousRecords(true);
  }

  @Test
  void testSideOutputForErroneousRecordsNonImmediateUpdatePath() throws Exception {
    runTestSideOutputForErroneousRecords(false);
  }

  private void runTestSideOutputForErroneousRecords(boolean immediateUpdate) throws Exception {
    // Converting int -> boolean will fail
    Schema incompatibleSchemaChange =
        new Schema(
            Types.NestedField.optional(1, "id", Types.BooleanType.get()),
            Types.NestedField.optional(2, "data", Types.StringType.get()));

    List<DynamicIcebergDataImpl> rows =
        Lists.newArrayList(
            new DynamicIcebergDataImpl(
                SimpleDataUtil.SCHEMA,
                "t1",
                SnapshotRef.MAIN_BRANCH,
                PartitionSpec.unpartitioned()),
            new DynamicIcebergDataImpl(
                // Converting int -> boolean will fail
                incompatibleSchemaChange,
                "t1",
                SnapshotRef.MAIN_BRANCH,
                PartitionSpec.unpartitioned(),
                true,
                Collections.singleton("id"),
                false));

    DataStream<DynamicIcebergDataImpl> dataStream =
        env.fromData(rows, TypeInformation.of(new TypeHint<>() {}));
    env.setParallelism(1);

    AtomicInteger errorCount = new AtomicInteger();
    AtomicReference<Tuple2<DynamicRecord, Exception>> rejectedRecord = new AtomicReference<>();

    DynamicIcebergSink.forInput(dataStream)
        .generator(new Generator())
        .catalogLoader(CATALOG_EXTENSION.catalogLoader())
        .errorStreamConsumer(
            errorStream -> {
              // This code runs at the end of the append() call to execute the Flink job and
              // retrieve the error stream.
              // The try/catch is only required due to the checked exception of executeAndCollect().
              try {
                errorStream
                    .executeAndCollect()
                    .forEachRemaining(
                        record -> {
                          errorCount.incrementAndGet();
                          rejectedRecord.set(record);
                        });
              } catch (Exception e) {
                throw new RuntimeException(e);
              }
            })
        .errorStreamFilter(error -> true)
        .immediateTableUpdate(immediateUpdate)
        .append();

    assertThat(errorCount.get()).isEqualTo(1);
    Tuple2<DynamicRecord, Exception> actual = rejectedRecord.get();
    assertThat(actual.f0.schema().asStruct()).isEqualTo(incompatibleSchemaChange.asStruct());
    // upsertMode and equalityFields of the submitted record survive to the error stream.
    assertThat(actual.f0.upsertMode()).isTrue();
    assertThat(actual.f0.equalityFields()).containsExactly("id");
    assertThat(actual.f1)
        .isInstanceOf(DynamicRecordException.class)
        .hasMessage("Cannot change column type: id: int -> boolean");
    // the valid record before the diverted one is written
    verifyResults(Lists.newArrayList(rows.get(0)));
  }

  private void runTest(List<DynamicIcebergDataImpl> dynamicData) throws Exception {
    runTest(dynamicData, this.env, 2);
  }

  private void runTest(
      List<DynamicIcebergDataImpl> dynamicData, StreamExecutionEnvironment env, int parallelism)
      throws Exception {
    runTest(dynamicData, env, true, parallelism);
    runTest(dynamicData, env, false, parallelism);
  }

  private void runTest(
      List<DynamicIcebergDataImpl> dynamicData,
      StreamExecutionEnvironment env,
      boolean immediateUpdate,
      int parallelism)
      throws Exception {
    executeDynamicSink(dynamicData, env, immediateUpdate, parallelism, null);
    verifyResults(dynamicData);
  }

  private void runTest(
      List<DynamicIcebergDataImpl> dynamicData,
      StreamExecutionEnvironment env,
      boolean immediateUpdate,
      int parallelism,
      Map<String, String> writeProperties)
      throws Exception {
    executeDynamicSink(
        dynamicData,
        env,
        immediateUpdate,
        parallelism,
        null,
        false,
        writeProperties,
        TableCreator.DEFAULT);
    verifyResults(dynamicData, writeProperties);
  }

  private void executeDynamicSink(
      List<DynamicIcebergDataImpl> dynamicData,
      StreamExecutionEnvironment env,
      boolean immediateUpdate,
      int parallelism,
      @Nullable CommitHook commitHook)
      throws Exception {
    executeDynamicSink(
        dynamicData, env, immediateUpdate, parallelism, commitHook, false, Maps.newHashMap());
  }

  private void executeDynamicSink(
      List<DynamicIcebergDataImpl> dynamicData,
      StreamExecutionEnvironment env,
      boolean immediateUpdate,
      int parallelism,
      @Nullable CommitHook commitHook,
      boolean overwrite)
      throws Exception {
    executeDynamicSink(
        dynamicData, env, immediateUpdate, parallelism, commitHook, overwrite, Maps.newHashMap());
  }

  private void executeDynamicSink(
      List<DynamicIcebergDataImpl> dynamicData,
      StreamExecutionEnvironment env,
      boolean immediateUpdate,
      int parallelism,
      @Nullable CommitHook commitHook,
      boolean overwrite,
      Map<String, String> writeProperties)
      throws Exception {
    executeDynamicSink(
        dynamicData,
        env,
        immediateUpdate,
        parallelism,
        commitHook,
        overwrite,
        writeProperties,
        TableCreator.DEFAULT);
  }

  private void executeDynamicSink(
      List<DynamicIcebergDataImpl> dynamicData,
      StreamExecutionEnvironment env,
      boolean immediateUpdate,
      int parallelism,
      @Nullable CommitHook commitHook,
      boolean overwrite,
      Map<String, String> writeProperties,
      TableCreator tableCreator)
      throws Exception {
    DataStream<DynamicIcebergDataImpl> dataStream =
        env.fromData(dynamicData, TypeInformation.of(new TypeHint<>() {}));
    env.setParallelism(parallelism);

    if (commitHook != null) {
      new CommitHookEnabledDynamicIcebergSink(commitHook)
          .forInput(dataStream)
          .generator(new Generator())
          .catalogLoader(CATALOG_EXTENSION.catalogLoader())
          .writeParallelism(parallelism)
          .immediateTableUpdate(immediateUpdate)
          .tableCreator(tableCreator)
          .setSnapshotProperty("commit.retry.num-retries", "0")
          .overwrite(overwrite)
          .setAll(writeProperties)
          .append();
    } else {
      DynamicIcebergSink.forInput(dataStream)
          .generator(new Generator())
          .catalogLoader(CATALOG_EXTENSION.catalogLoader())
          .writeParallelism(parallelism)
          .immediateTableUpdate(immediateUpdate)
          .tableCreator(tableCreator)
          .overwrite(overwrite)
          .setAll(writeProperties)
          .append();
    }

    // Write the data
    env.execute("Test Iceberg DataStream");
  }

  static class CommitHookEnabledDynamicIcebergSink<T> extends DynamicIcebergSink.Builder<T> {
    private final CommitHook commitHook;

    CommitHookEnabledDynamicIcebergSink(CommitHook commitHook) {
      this.commitHook = commitHook;
    }

    @Override
    DynamicIcebergSink instantiateSink(
        Map<String, String> writeProperties,
        Configuration flinkConfig,
        DataStream<CommittableMessage<DynamicWriteResult>> forwardWriteResults) {
      return new CommitHookDynamicIcebergSink(
          commitHook,
          CATALOG_EXTENSION.catalogLoader(),
          Collections.emptyMap(),
          "uidPrefix",
          writeProperties,
          flinkConfig,
          forwardWriteResults);
    }
  }

  static class CommitHookDynamicIcebergSink extends DynamicIcebergSink {

    private final CommitHook commitHook;
    private final boolean overwriteMode;

    CommitHookDynamicIcebergSink(
        CommitHook commitHook,
        CatalogLoader catalogLoader,
        Map<String, String> snapshotProperties,
        String uidPrefix,
        Map<String, String> writeProperties,
        Configuration flinkConfig,
        DataStream<CommittableMessage<DynamicWriteResult>> forwardWritten) {
      super(
          catalogLoader,
          snapshotProperties,
          uidPrefix,
          writeProperties,
          flinkConfig,
          100,
          forwardWritten);
      this.commitHook = commitHook;
      this.overwriteMode = new FlinkWriteConf(writeProperties, flinkConfig).overwriteMode();
    }

    @Override
    public Committer<DynamicCommittable> createCommitter(CommitterInitContext context) {
      return new TestDynamicCommitter.CommitHookEnabledDynamicCommitter(
          commitHook,
          CATALOG_EXTENSION.catalogLoader().loadCatalog(),
          Collections.emptyMap(),
          overwriteMode,
          10,
          "sinkId",
          new DynamicCommitterMetrics(context.metricGroup()));
    }
  }

  private void verifyResults(List<DynamicIcebergDataImpl> dynamicData) throws IOException {
    verifyResults(dynamicData, Maps.newHashMap());
  }

  private void verifyResults(
      List<DynamicIcebergDataImpl> dynamicData, Map<String, String> writeProperties)
      throws IOException {
    // Calculate the expected result
    Map<Tuple2<String, String>, List<RowData>> expectedData = Maps.newHashMap();
    Map<String, Schema> expectedSchema = Maps.newHashMap();
    dynamicData.forEach(
        r -> {
          Schema oldSchema = expectedSchema.get(r.tableName);
          if (oldSchema == null || oldSchema.columns().size() < r.schemaProvided.columns().size()) {
            expectedSchema.put(r.tableName, r.schemaExpected);
          }
        });

    dynamicData.forEach(
        r -> {
          String branch =
              MoreObjects.firstNonNull(
                  r.branch, writeProperties.get(FlinkWriteOptions.BRANCH.key()));
          List<RowData> data =
              expectedData.computeIfAbsent(
                  Tuple2.of(r.tableName, branch), unused -> Lists.newArrayList());
          data.addAll(
              convertToRowData(expectedSchema.get(r.tableName), ImmutableList.of(r.rowExpected)));
        });

    // Check the expected result
    int count = dynamicData.size();
    for (Map.Entry<Tuple2<String, String>, List<RowData>> e : expectedData.entrySet()) {
      SimpleDataUtil.assertTableRows(
          CATALOG_EXTENSION
              .catalogLoader()
              .loadCatalog()
              .loadTable(TableIdentifier.of(DATABASE, e.getKey().f0)),
          e.getValue(),
          e.getKey().f1);
      count -= e.getValue().size();
    }

    // Found every record
    assertThat(count).isZero();
  }

  private List<RowData> convertToRowData(Schema schema, List<Row> rows) {
    DataFormatConverters.RowConverter converter = converter(schema);
    return rows.stream()
        .map(
            r -> {
              Row updateRow = r;
              // We need conversion to generate the missing columns
              if (r.getArity() != schema.columns().size()) {
                updateRow = new Row(schema.columns().size());
                for (int i = 0; i < r.getArity(); ++i) {
                  updateRow.setField(i, r.getField(i));
                }
              }
              return converter.toInternal(updateRow);
            })
        .collect(Collectors.toList());
  }

  private static Row randomRow(Schema schema, long seedOverride) {
    return TestHelpers.convertRecordToRow(
            RandomGenericData.generate(schema, 1, seedOverride), schema)
        .get(0);
  }

  @Test
  void testCaseInsensitiveDataConversionDoesNotDropValues() throws Exception {
    Schema tableSchema =
        new Schema(
            Types.NestedField.optional(1, "id", Types.IntegerType.get()),
            Types.NestedField.optional(2, "data", Types.StringType.get()),
            Types.NestedField.optional(3, "extra", Types.StringType.get()));

    TableIdentifier identifier = TableIdentifier.of(DATABASE, "t1");
    CATALOG_EXTENSION.catalog().createTable(identifier, tableSchema, PartitionSpec.unpartitioned());

    DynamicIcebergSink.forInput(env.fromData(1, 2, 3))
        .generator(new CaseMismatchGenerator())
        .catalogLoader(CATALOG_EXTENSION.catalogLoader())
        .writeParallelism(1)
        .immediateTableUpdate(true)
        .caseSensitive(false)
        .append();

    env.execute("case-insensitive data conversion");

    Table table = CATALOG_EXTENSION.catalog().loadTable(identifier);
    List<Record> records = Lists.newArrayList(IcebergGenerics.read(table).build());

    assertThat(records).hasSize(3);
    assertThat(records)
        .allSatisfy(
            record -> {
              Integer id = (Integer) record.getField("id");
              assertThat(id).isIn(1, 2, 3);
              assertThat(record.getField("data")).isEqualTo("value-" + id);
              assertThat(record.getField("extra")).isNull();
            });
    assertThat(records).extracting(r -> r.getField("id")).containsExactlyInAnyOrder(1, 2, 3);
  }

  private static class CaseMismatchGenerator implements DynamicRecordGenerator<Integer> {
    @Override
    public void generate(Integer value, Collector<DynamicRecord> out) {
      Schema inputSchema =
          new Schema(
              Types.NestedField.optional(1, "Id", Types.IntegerType.get()),
              Types.NestedField.optional(2, "Data", Types.StringType.get()));
      GenericRowData row = new GenericRowData(2);
      row.setField(0, value);
      row.setField(1, StringData.fromString("value-" + value));
      out.collect(
          new DynamicRecord(
              TableIdentifier.of(DATABASE, "t1"),
              "main",
              inputSchema,
              row,
              PartitionSpec.unpartitioned(),
              DistributionMode.NONE,
              1));
    }
  }
}
