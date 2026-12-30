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
package org.apache.iceberg.flink.source.enumerator;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.nio.file.Path;
import java.util.Collection;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import org.apache.flink.core.memory.DataOutputSerializer;
import org.apache.iceberg.BaseCombinedScanTask;
import org.apache.iceberg.BaseFileScanTask;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileMetadata;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.MetadataTableType;
import org.apache.iceberg.MetadataTableUtils;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.PartitionSpecParser;
import org.apache.iceberg.ScanTaskParser;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SchemaParser;
import org.apache.iceberg.Table;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.expressions.ResidualEvaluator;
import org.apache.iceberg.flink.SimpleDataUtil;
import org.apache.iceberg.flink.source.SplitHelpers;
import org.apache.iceberg.flink.source.split.IcebergSourceSplit;
import org.apache.iceberg.flink.source.split.IcebergSourceSplitState;
import org.apache.iceberg.flink.source.split.IcebergSourceSplitStatus;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.relocated.com.google.common.collect.Iterables;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

public class TestIcebergEnumeratorStateSerializer {
  private static final Schema SCHEMA =
      new Schema(
          Types.NestedField.required(1, "id", Types.IntegerType.get()),
          Types.NestedField.optional(2, "value_2", Types.LongType.get()));
  private static final PartitionSpec SPEC = PartitionSpec.builderFor(SCHEMA).identity("id").build();

  @TempDir protected Path temporaryFolder;

  private final IcebergEnumeratorStateSerializer v2Serializer =
      new IcebergEnumeratorStateSerializer(true);
  private final IcebergEnumeratorStateSerializer v3Serializer =
      new IcebergEnumeratorStateSerializer(true, true);

  @ParameterizedTest
  @ValueSource(ints = {1, 2, 3})
  public void testEmptySnapshotIdAndPendingSplits(int version) throws Exception {
    IcebergEnumeratorState enumeratorState = new IcebergEnumeratorState(Collections.emptyList());
    testSerializer(enumeratorState, version);
  }

  @ParameterizedTest
  @ValueSource(ints = {1, 2, 3})
  public void testSomeSnapshotIdAndEmptyPendingSplits(int version) throws Exception {
    IcebergEnumeratorPosition position =
        IcebergEnumeratorPosition.of(1L, System.currentTimeMillis());

    IcebergEnumeratorState enumeratorState =
        new IcebergEnumeratorState(position, Collections.emptyList());
    testSerializer(enumeratorState, version);
  }

  @ParameterizedTest
  @ValueSource(ints = {1, 2, 3})
  public void testSomeSnapshotIdAndPendingSplits(int version) throws Exception {
    IcebergEnumeratorPosition position =
        IcebergEnumeratorPosition.of(2L, System.currentTimeMillis());
    List<IcebergSourceSplit> splits =
        SplitHelpers.createSplitsFromTransientHadoopTable(temporaryFolder, 3, 1);
    Collection<IcebergSourceSplitState> pendingSplits = Lists.newArrayList();
    pendingSplits.add(
        new IcebergSourceSplitState(splits.get(0), IcebergSourceSplitStatus.UNASSIGNED));
    pendingSplits.add(
        new IcebergSourceSplitState(splits.get(1), IcebergSourceSplitStatus.ASSIGNED));
    pendingSplits.add(
        new IcebergSourceSplitState(splits.get(2), IcebergSourceSplitStatus.COMPLETED));

    IcebergEnumeratorState enumeratorState = new IcebergEnumeratorState(position, pendingSplits);
    testSerializer(enumeratorState, version);
  }

  @ParameterizedTest
  @ValueSource(ints = {2, 3})
  public void migratesPendingTasksAndSplitCountHistory(int version) throws IOException {
    IcebergSourceSplitState split = splitWithOffsets(fileTask(SPEC, "data", "id=1"));
    IcebergEnumeratorState state =
        new IcebergEnumeratorState(
            IcebergEnumeratorPosition.of(2L, 10L), List.of(split), new int[] {1, 2, 3});

    testSerializer(state, version);
  }

  @Test
  public void v3RestoresCaseInsensitiveResiduals() throws IOException {
    ResidualEvaluator residual =
        ResidualEvaluator.of(SPEC, Expressions.greaterThan("VALUE_2", 7L), false);
    FileScanTask task = fileTask(SPEC, "data", "id=1", residual);
    IcebergEnumeratorState state = new IcebergEnumeratorState(List.of(splitWithOffsets(task)));
    IcebergEnumeratorStateSerializer writer = new IcebergEnumeratorStateSerializer(false, true);
    IcebergEnumeratorStateSerializer reader = new IcebergEnumeratorStateSerializer(false);

    assertEnumeratorStateEquals(state, reader.deserialize(3, writer.serialize(state)));
  }

  @ParameterizedTest
  @EnumSource(
      value = MetadataTableType.class,
      names = {"FILES", "ENTRIES"})
  public void v3PreservesManifestTasks(MetadataTableType type) throws IOException {
    Table table =
        SimpleDataUtil.createTable(temporaryFolder.resolve("table").toString(), Map.of(), false);
    table
        .newAppend()
        .appendFile(
            DataFiles.builder(table.spec())
                .withPath("data.parquet")
                .withFileSizeInBytes(512)
                .withRecordCount(32)
                .build())
        .commit();

    Table metadata = MetadataTableUtils.createMetadataTableInstance(table, type);
    try (CloseableIterable<FileScanTask> tasks = metadata.newScan().planFiles()) {
      FileScanTask task = Iterables.getOnlyElement(tasks);
      IcebergSourceSplit split =
          IcebergSourceSplit.fromCombinedScanTask(new BaseCombinedScanTask(task));
      IcebergEnumeratorState state =
          new IcebergEnumeratorState(
              List.of(new IcebergSourceSplitState(split, IcebergSourceSplitStatus.UNASSIGNED)));

      IcebergEnumeratorState restored = v3Serializer.deserialize(3, v3Serializer.serialize(state));
      assertEnumeratorStateEquals(state, restored);
      FileScanTask restoredTask =
          Iterables.getOnlyElement(
              Iterables.getOnlyElement(restored.pendingSplits()).split().task().files());
      try (CloseableIterable<?> rows = restoredTask.asDataTask().rows()) {
        assertThat(rows).hasSize(1);
      }
    }
  }

  @Test
  public void v3SharesSchemaAndSpecAcrossSplits() throws IOException {
    List<Types.NestedField> columns = Lists.newArrayList();
    columns.add(Types.NestedField.required(1, "id", Types.IntegerType.get()));
    for (int id = 2; id <= 256; id++) {
      columns.add(Types.NestedField.optional(id, "value_" + id, Types.LongType.get()));
    }

    Schema schema = new Schema(5, columns);
    PartitionSpec byId = PartitionSpec.builderFor(schema).withSpecId(1).identity("id").build();
    PartitionSpec byBucket =
        PartitionSpec.builderFor(schema).withSpecId(2).bucket("id", 16).build();

    columns.add(Types.NestedField.optional(257, "added_column", Types.StringType.get()));
    Schema evolvedSchema = new Schema(6, columns);
    PartitionSpec evolvedById =
        PartitionSpec.builderFor(evolvedSchema).withSpecId(1).identity("id").build();

    Collection<IcebergSourceSplitState> splits = Lists.newArrayList();
    for (int i = 0; i < 8; i++) {
      splits.add(splitWithOffsets(fileTask(byId, "file-" + i, "id=" + i)));
    }

    IcebergSourceSplit mixedSpecSplit =
        IcebergSourceSplit.fromCombinedScanTask(
            new BaseCombinedScanTask(
                fileTask(byBucket, "bucket", "id_bucket=3"),
                metadataTask(),
                fileTask(evolvedById, "evolved", "id=17")));
    splits.add(new IcebergSourceSplitState(mixedSpecSplit, IcebergSourceSplitStatus.UNASSIGNED));

    IcebergEnumeratorState state =
        new IcebergEnumeratorState(IcebergEnumeratorPosition.of(17L, 20L), splits, new int[] {9});
    byte[] v3 = v3Serializer.serialize(state);
    assertThat(v3Serializer.getVersion()).isEqualTo(3);
    assertThat(v3.length).isLessThan(v2Serializer.serialize(state).length / 2);

    IcebergEnumeratorState restored = v3Serializer.deserialize(3, v3);
    assertEnumeratorStateEquals(state, restored);
  }

  @Test
  public void v3AcrossBufferPages() throws IOException {
    List<IcebergSourceSplitState> splits = Lists.newArrayList();
    for (int id = 0; id < 256; id++) {
      FileScanTask task = fileTask(SPEC, "样本-😀-" + id, "id=" + id);
      IcebergSourceSplit split =
          IcebergSourceSplit.fromCombinedScanTask(new BaseCombinedScanTask(task));
      splits.add(new IcebergSourceSplitState(split, IcebergSourceSplitStatus.UNASSIGNED));
    }

    IcebergEnumeratorState state = new IcebergEnumeratorState(null, splits, new int[] {256});
    byte[] serialized = v3Serializer.serialize(state);
    assertThat(serialized.length).isGreaterThan(64 * 1024);

    DataOutputSerializer contiguous = new DataOutputSerializer(1024);
    contiguous.writeBoolean(false); // No enumerator position.
    IcebergEnumeratorSplitSerializer.serialize(contiguous, splits);
    contiguous.writeInt(1); // One enumeration history entry.
    contiguous.writeInt(256);
    assertThat(serialized).isEqualTo(contiguous.getCopyOfBuffer());

    assertEnumeratorStateEquals(state, v3Serializer.deserialize(3, serialized));
  }

  private static IcebergSourceSplitState splitWithOffsets(FileScanTask task) {
    List<FileScanTask> ranges = Lists.newArrayList(task.split(256));
    assertThat(ranges).hasSize(2);
    IcebergSourceSplit split =
        IcebergSourceSplit.fromCombinedScanTask(
            new BaseCombinedScanTask(ranges.toArray(new FileScanTask[0])), 1, 9L);
    return new IcebergSourceSplitState(split, IcebergSourceSplitStatus.ASSIGNED);
  }

  private static FileScanTask fileTask(PartitionSpec spec, String name, String partitionPath) {
    return fileTask(
        spec,
        name,
        partitionPath,
        ResidualEvaluator.of(spec, Expressions.greaterThan("value_2", 7L), true));
  }

  private static FileScanTask fileTask(
      PartitionSpec spec, String name, String partitionPath, ResidualEvaluator residual) {
    DataFile dataFile =
        DataFiles.builder(spec)
            .withPath(name + ".parquet")
            .withPartitionPath(partitionPath)
            .withFileSizeInBytes(512)
            .withRecordCount(32)
            .build();
    DeleteFile deleteFile =
        FileMetadata.deleteFileBuilder(spec)
            .ofEqualityDeletes(1)
            .withPath(name + "-deletes.parquet")
            .withPartitionPath(partitionPath)
            .withFileSizeInBytes(128)
            .withRecordCount(2)
            .build();
    return new BaseFileScanTask(
        dataFile,
        new DeleteFile[] {deleteFile},
        SchemaParser.toJson(spec.schema()),
        PartitionSpecParser.toJson(spec),
        residual);
  }

  private static FileScanTask metadataTask() {
    String schema =
        SchemaParser.toJson(
            new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get())));
    return ScanTaskParser.fromJson(
        "{\"task-type\":\"data-task\",\"schema\":"
            + schema
            + ",\"projection\":"
            + schema
            + ",\"metadata-file\":{\"spec-id\":0,\"content\":\"DATA\","
            + "\"file-path\":\"metadata.json\",\"file-format\":\"METADATA\",\"partition\":{},"
            + "\"file-size-in-bytes\":20,\"record-count\":1,\"sort-order-id\":0},"
            + "\"rows\":[{\"1\":4}]}",
        true);
  }

  private void testSerializer(IcebergEnumeratorState enumeratorState, int version)
      throws IOException {
    IcebergEnumeratorStateSerializer writer = version == 3 ? v3Serializer : v2Serializer;
    byte[] result =
        version == 1 ? writer.serializeV1(enumeratorState) : writer.serialize(enumeratorState);

    IcebergEnumeratorStateSerializer newWriter = version == 3 ? v2Serializer : v3Serializer;
    IcebergEnumeratorState restored = newWriter.deserialize(version, result);
    assertEnumeratorStateEquals(enumeratorState, restored);

    byte[] migrated = newWriter.serialize(restored);
    assertEnumeratorStateEquals(
        enumeratorState, writer.deserialize(newWriter.getVersion(), migrated));
  }

  private void assertEnumeratorStateEquals(
      IcebergEnumeratorState expected, IcebergEnumeratorState actual) {
    assertThat(actual.lastEnumeratedPosition()).isEqualTo(expected.lastEnumeratedPosition());

    assertThat(actual.pendingSplits()).hasSameSizeAs(expected.pendingSplits());
    Iterator<IcebergSourceSplitState> expectedIterator = expected.pendingSplits().iterator();
    Iterator<IcebergSourceSplitState> actualIterator = actual.pendingSplits().iterator();
    for (int i = 0; i < expected.pendingSplits().size(); ++i) {
      IcebergSourceSplitState expectedSplitState = expectedIterator.next();
      IcebergSourceSplitState actualSplitState = actualIterator.next();
      assertThat(actualSplitState.split().splitId())
          .isEqualTo(expectedSplitState.split().splitId());
      assertThat(actualSplitState.split().fileOffset())
          .isEqualTo(expectedSplitState.split().fileOffset());
      assertThat(actualSplitState.split().recordOffset())
          .isEqualTo(expectedSplitState.split().recordOffset());
      assertThat(actualSplitState.split().task().files())
          .extracting(ScanTaskParser::toJson)
          .containsExactlyElementsOf(
              expectedSplitState.split().task().files().stream()
                  .map(ScanTaskParser::toJson)
                  .toList());
      assertThat(actualSplitState.status()).isEqualTo(expectedSplitState.status());
    }

    assertThat(actual.enumerationSplitCountHistory())
        .containsExactly(expected.enumerationSplitCountHistory());
  }
}
