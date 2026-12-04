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
package org.apache.iceberg.actions;

import static org.apache.iceberg.types.Types.NestedField.optional;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assumptions.assumeThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

import java.io.File;
import java.io.IOException;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.StreamSupport;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileGenerationUtil;
import org.apache.iceberg.FileMetadata;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.Metrics;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableOperations;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.TestHelpers;
import org.apache.iceberg.exceptions.CommitFailedException;
import org.apache.iceberg.exceptions.RuntimeIOException;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.hadoop.HadoopTables;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.collect.Sets;
import org.apache.iceberg.types.Conversions;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.Pair;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.Parameter;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;

@ParameterizedClass(name = "formatVersion = {0}")
@MethodSource("parameters")
public class TestRemoveDanglingDeleteFilesAction {

  private static final HadoopTables TABLES = new HadoopTables(new Configuration());
  private static final Schema SCHEMA =
      new Schema(
          optional(1, "c1", Types.StringType.get()),
          optional(2, "c2", Types.StringType.get()),
          optional(3, "c3", Types.StringType.get()));

  private static final PartitionSpec SPEC = PartitionSpec.builderFor(SCHEMA).identity("c1").build();

  static final DataFile FILE_A =
      DataFiles.builder(SPEC)
          .withPath("/path/to/data-a.parquet")
          .withFileSizeInBytes(10)
          .withPartitionPath("c1=a") // easy way to set partition data for now
          .withRecordCount(1)
          .build();
  static final DataFile FILE_A2 =
      DataFiles.builder(SPEC)
          .withPath("/path/to/data-a2.parquet")
          .withFileSizeInBytes(10)
          .withPartitionPath("c1=a") // easy way to set partition data for now
          .withRecordCount(1)
          .build();
  static final Metrics FILE_B_METRICS =
      new Metrics(
          1L,
          null,
          ImmutableMap.of(2, 1L),
          ImmutableMap.of(2, 0L),
          null,
          ImmutableMap.of(2, Conversions.toByteBuffer(Types.StringType.get(), "a")),
          ImmutableMap.of(2, Conversions.toByteBuffer(Types.StringType.get(), "a")));
  static final DataFile FILE_B =
      DataFiles.builder(SPEC)
          .withPath("/path/to/data-b.parquet")
          .withFileSizeInBytes(10)
          .withPartitionPath("c1=b") // easy way to set partition data for now
          .withRecordCount(1)
          .withMetrics(FILE_B_METRICS)
          .build();
  static final Metrics FILE_B2_METRICS =
      new Metrics(
          1L,
          null,
          ImmutableMap.of(2, 1L),
          ImmutableMap.of(2, 0L),
          null,
          ImmutableMap.of(2, Conversions.toByteBuffer(Types.StringType.get(), "b")),
          ImmutableMap.of(2, Conversions.toByteBuffer(Types.StringType.get(), "b")));
  static final DataFile FILE_B2 =
      DataFiles.builder(SPEC)
          .withPath("/path/to/data-b2.parquet")
          .withFileSizeInBytes(10)
          .withPartitionPath("c1=b") // easy way to set partition data for now
          .withRecordCount(1)
          .withMetrics(FILE_B2_METRICS)
          .build();
  static final DataFile FILE_C =
      DataFiles.builder(SPEC)
          .withPath("/path/to/data-c.parquet")
          .withFileSizeInBytes(10)
          .withPartitionPath("c1=c") // easy way to set partition data for now
          .withRecordCount(1)
          .build();
  static final DataFile FILE_C2 =
      DataFiles.builder(SPEC)
          .withPath("/path/to/data-c2.parquet")
          .withFileSizeInBytes(10)
          .withPartitionPath("c1=c") // easy way to set partition data for now
          .withRecordCount(1)
          .build();
  static final DataFile FILE_D =
      DataFiles.builder(SPEC)
          .withPath("/path/to/data-d.parquet")
          .withFileSizeInBytes(10)
          .withPartitionPath("c1=d") // easy way to set partition data for now
          .withRecordCount(1)
          .build();
  static final DataFile FILE_D2 =
      DataFiles.builder(SPEC)
          .withPath("/path/to/data-d2.parquet")
          .withFileSizeInBytes(10)
          .withPartitionPath("c1=d") // easy way to set partition data for now
          .withRecordCount(1)
          .build();
  static final DeleteFile FILE_A_POS_DELETES =
      FileMetadata.deleteFileBuilder(SPEC)
          .ofPositionDeletes()
          .withPath("/path/to/data-a-pos-deletes.parquet")
          .withFileSizeInBytes(10)
          .withPartitionPath("c1=a") // easy way to set partition data for now
          .withRecordCount(1)
          .build();
  static final DeleteFile FILE_A2_POS_DELETES =
      FileMetadata.deleteFileBuilder(SPEC)
          .ofPositionDeletes()
          .withPath("/path/to/data-a2-pos-deletes.parquet")
          .withFileSizeInBytes(10)
          .withPartitionPath("c1=a") // easy way to set partition data for now
          .withRecordCount(1)
          .build();
  static final DeleteFile FILE_A_EQ_DELETES =
      FileMetadata.deleteFileBuilder(SPEC)
          .ofEqualityDeletes()
          .withPath("/path/to/data-a-eq-deletes.parquet")
          .withFileSizeInBytes(10)
          .withPartitionPath("c1=a") // easy way to set partition data for now
          .withRecordCount(1)
          .build();
  static final DeleteFile FILE_A2_EQ_DELETES =
      FileMetadata.deleteFileBuilder(SPEC)
          .ofEqualityDeletes()
          .withPath("/path/to/data-a2-eq-deletes.parquet")
          .withFileSizeInBytes(10)
          .withPartitionPath("c1=a") // easy way to set partition data for now
          .withRecordCount(1)
          .build();
  static final DeleteFile FILE_B_POS_DELETES =
      FileMetadata.deleteFileBuilder(SPEC)
          .ofPositionDeletes()
          .withPath("/path/to/data-b-pos-deletes.parquet")
          .withFileSizeInBytes(10)
          .withPartitionPath("c1=b") // easy way to set partition data for now
          .withRecordCount(1)
          .build();
  static final DeleteFile FILE_B2_POS_DELETES =
      FileMetadata.deleteFileBuilder(SPEC)
          .ofPositionDeletes()
          .withPath("/path/to/data-b2-pos-deletes.parquet")
          .withFileSizeInBytes(10)
          .withPartitionPath("c1=b") // easy way to set partition data for now
          .withRecordCount(1)
          .build();
  static final DeleteFile FILE_B_EQ_DELETES =
      FileMetadata.deleteFileBuilder(SPEC)
          .ofEqualityDeletes(2)
          .withPath("/path/to/data-b-eq-deletes.parquet")
          .withFileSizeInBytes(10)
          .withPartitionPath("c1=b") // easy way to set partition data for now
          .withRecordCount(1)
          .withMetrics(FILE_B_METRICS)
          .build();
  static final DeleteFile FILE_B2_EQ_DELETES =
      FileMetadata.deleteFileBuilder(SPEC)
          .ofEqualityDeletes(2)
          .withPath("/path/to/data-b2-eq-deletes.parquet")
          .withFileSizeInBytes(10)
          .withPartitionPath("c1=b") // easy way to set partition data for now
          .withRecordCount(1)
          .withMetrics(FILE_B2_METRICS)
          .build();

  static final DataFile FILE_UNPARTITIONED =
      DataFiles.builder(PartitionSpec.unpartitioned())
          .withPath("/path/to/data-unpartitioned.parquet")
          .withFileSizeInBytes(10)
          .withRecordCount(1)
          .build();
  static final DeleteFile FILE_UNPARTITIONED_POS_DELETE =
      FileMetadata.deleteFileBuilder(PartitionSpec.unpartitioned())
          .ofPositionDeletes()
          .withPath("/path/to/data-unpartitioned-pos-deletes.parquet")
          .withFileSizeInBytes(10)
          .withRecordCount(1)
          .build();
  static final DeleteFile FILE_UNPARTITIONED_EQ_DELETE =
      FileMetadata.deleteFileBuilder(PartitionSpec.unpartitioned())
          .ofEqualityDeletes()
          .withPath("/path/to/data-unpartitioned-eq-deletes.parquet")
          .withFileSizeInBytes(10)
          .withRecordCount(1)
          .build();

  @TempDir private File tableDir;

  @Parameter(0)
  private int formatVersion;

  protected static List<Integer> parameters() {
    return TestHelpers.V2_AND_V3;
  }

  private String tableLocation = null;
  protected Table table;

  @BeforeEach
  public void before() throws Exception {
    this.tableLocation = tableDir.toURI().toString();
  }

  @AfterEach
  public void after() {
    TABLES.dropTable(tableLocation);
  }

  private void setupPartitionedTable() {
    setupPartitionedTable(formatVersion);
  }

  private void setupPartitionedTable(int tableFormatVersion) {
    this.table =
        TABLES.create(
            SCHEMA,
            SPEC,
            ImmutableMap.of(TableProperties.FORMAT_VERSION, String.valueOf(tableFormatVersion)),
            tableLocation);
  }

  private void setupUnpartitionedTable() {
    this.table =
        TABLES.create(
            SCHEMA,
            PartitionSpec.unpartitioned(),
            ImmutableMap.of(TableProperties.FORMAT_VERSION, String.valueOf(formatVersion)),
            tableLocation);
  }

  private DeleteFile fileADeletes() {
    return formatVersion >= 3 ? FileGenerationUtil.generateDV(table, FILE_A) : FILE_A_POS_DELETES;
  }

  private DeleteFile fileA2Deletes() {
    return formatVersion >= 3 ? FileGenerationUtil.generateDV(table, FILE_A2) : FILE_A2_POS_DELETES;
  }

  private DeleteFile fileBDeletes() {
    return formatVersion >= 3 ? FileGenerationUtil.generateDV(table, FILE_B) : FILE_B_POS_DELETES;
  }

  private DeleteFile fileB2Deletes() {
    return formatVersion >= 3 ? FileGenerationUtil.generateDV(table, FILE_B2) : FILE_B2_POS_DELETES;
  }

  private DeleteFile fileUnpartitionedDeletes() {
    return formatVersion >= 3
        ? FileGenerationUtil.generateDV(table, FILE_UNPARTITIONED)
        : FILE_UNPARTITIONED_POS_DELETE;
  }

  protected RemoveDanglingDeleteFiles removeDanglingDeleteFiles() {
    return removeDanglingDeleteFiles(table);
  }

  protected RemoveDanglingDeleteFiles removeDanglingDeleteFiles(Table actionTable) {
    return new RemoveDanglingDeleteFilesAction(actionTable);
  }

  @Test
  public void testPartitionedDeletesWithLesserSeqNo() {
    // a DV with a lower sequence number than its referenced data file can only exist if
    // metadata is corrupted: the spec requires writers to remove a DV synchronously when its
    // referenced data file is removed, so this scenario only applies to v2 position deletes
    assumeThat(formatVersion).isLessThan(3);
    setupPartitionedTable();

    // Add Data Files
    table.newAppend().appendFile(FILE_B).appendFile(FILE_C).appendFile(FILE_D).commit();

    // Add Delete Files
    DeleteFile fileADeletes = fileADeletes();
    DeleteFile fileA2Deletes = fileA2Deletes();
    DeleteFile fileBDeletes = fileBDeletes();
    DeleteFile fileB2Deletes = fileB2Deletes();
    table
        .newRowDelta()
        .addDeletes(fileADeletes)
        .addDeletes(fileA2Deletes)
        .addDeletes(fileBDeletes)
        .addDeletes(fileB2Deletes)
        .addDeletes(FILE_A_EQ_DELETES)
        .addDeletes(FILE_A2_EQ_DELETES)
        .addDeletes(FILE_B_EQ_DELETES)
        .addDeletes(FILE_B2_EQ_DELETES)
        .commit();

    // Add More Data Files
    table
        .newAppend()
        .appendFile(FILE_A2)
        .appendFile(FILE_B2)
        .appendFile(FILE_C2)
        .appendFile(FILE_D2)
        .commit();

    RemoveDanglingDeleteFiles.Result result = removeDanglingDeleteFiles().execute();

    // All Delete files of the FILE A partition should be removed
    // because there are no data files in partition with a lesser sequence number.
    // The second equality delete of FILE B should be removed
    // because there are no data files in partition with a lesser sequence number
    // and overlapping lower/upper bounds.

    Set<CharSequence> removedDeleteFiles =
        StreamSupport.stream(result.removedDeleteFiles().spliterator(), false)
            .map(DeleteFile::location)
            .collect(Collectors.toSet());
    assertThat(removedDeleteFiles)
        .as("Expected 5 delete files removed")
        .hasSize(5)
        .containsExactlyInAnyOrder(
            fileADeletes.location(),
            fileA2Deletes.location(),
            FILE_A_EQ_DELETES.location(),
            FILE_A2_EQ_DELETES.location(),
            FILE_B2_EQ_DELETES.location());

    List<Pair<Long, String>> actualAfter = liveEntries();
    List<Pair<Long, String>> expectedAfter =
        Lists.newArrayList(
            Pair.of(1L, FILE_B.location()),
            Pair.of(1L, FILE_C.location()),
            Pair.of(1L, FILE_D.location()),
            Pair.of(2L, FILE_B_EQ_DELETES.location()),
            Pair.of(2L, fileBDeletes.location()),
            Pair.of(2L, fileB2Deletes.location()),
            Pair.of(3L, FILE_A2.location()),
            Pair.of(3L, FILE_B2.location()),
            Pair.of(3L, FILE_C2.location()),
            Pair.of(3L, FILE_D2.location()));
    assertThat(actualAfter).containsExactlyInAnyOrderElementsOf(expectedAfter);
  }

  @Test
  public void testPartitionedDeletesWithEqSeqNo() {
    setupPartitionedTable();

    // Add Data Files
    table.newAppend().appendFile(FILE_A).appendFile(FILE_C).appendFile(FILE_D).commit();

    // Add Data Files with EQ and POS deletes
    DeleteFile fileADeletes = fileADeletes();
    DeleteFile fileA2Deletes = fileA2Deletes();
    DeleteFile fileB2Deletes = fileB2Deletes();
    table
        .newRowDelta()
        .addRows(FILE_A2)
        .addRows(FILE_B2)
        .addRows(FILE_C2)
        .addRows(FILE_D2)
        .addDeletes(fileADeletes)
        .addDeletes(fileA2Deletes)
        .addDeletes(FILE_A_EQ_DELETES)
        .addDeletes(FILE_A2_EQ_DELETES)
        .addDeletes(fileB2Deletes)
        .addDeletes(FILE_B_EQ_DELETES)
        .addDeletes(FILE_B2_EQ_DELETES)
        .commit();

    RemoveDanglingDeleteFiles.Result result = removeDanglingDeleteFiles().execute();

    // Eq Delete files of the FILE B partition should be removed
    // because there are no data files in partition with a lesser sequence number
    Set<CharSequence> removedDeleteFiles =
        StreamSupport.stream(result.removedDeleteFiles().spliterator(), false)
            .map(DeleteFile::location)
            .collect(Collectors.toSet());
    assertThat(removedDeleteFiles)
        .as("Expected two delete files removed")
        .hasSize(2)
        .containsExactlyInAnyOrder(FILE_B_EQ_DELETES.location(), FILE_B2_EQ_DELETES.location());

    List<Pair<Long, String>> actualAfter = liveEntries();
    List<Pair<Long, String>> expectedAfter =
        Lists.newArrayList(
            Pair.of(1L, FILE_A.location()),
            Pair.of(1L, FILE_C.location()),
            Pair.of(1L, FILE_D.location()),
            Pair.of(2L, FILE_A_EQ_DELETES.location()),
            Pair.of(2L, fileADeletes.location()),
            Pair.of(2L, FILE_A2.location()),
            Pair.of(2L, FILE_A2_EQ_DELETES.location()),
            Pair.of(2L, fileA2Deletes.location()),
            Pair.of(2L, FILE_B2.location()),
            Pair.of(2L, fileB2Deletes.location()),
            Pair.of(2L, FILE_C2.location()),
            Pair.of(2L, FILE_D2.location()));
    assertThat(actualAfter).containsExactlyInAnyOrderElementsOf(expectedAfter);
  }

  @Test
  public void testUnpartitionedTable() {
    // a DV with a lower sequence number than its referenced data file can only exist if
    // metadata is corrupted: the spec requires writers to remove a DV synchronously when its
    // referenced data file is removed, so this scenario only applies to v2 position deletes
    assumeThat(formatVersion).isLessThan(3);
    setupUnpartitionedTable();

    DeleteFile posDelete = fileUnpartitionedDeletes();
    table.newRowDelta().addDeletes(posDelete).addDeletes(FILE_UNPARTITIONED_EQ_DELETE).commit();
    table.newAppend().appendFile(FILE_UNPARTITIONED).commit();

    RemoveDanglingDeleteFiles.Result result = removeDanglingDeleteFiles().execute();
    Set<CharSequence> removed =
        StreamSupport.stream(result.removedDeleteFiles().spliterator(), false)
            .map(DeleteFile::location)
            .collect(Collectors.toSet());
    assertThat(removed)
        .as("Expected 2 delete files removed")
        .hasSize(2)
        .containsExactlyInAnyOrder(posDelete.location(), FILE_UNPARTITIONED_EQ_DELETE.location());
  }

  @Test
  public void testPartitionedDeletesWithDanglingDvs() {
    assumeThat(formatVersion).isGreaterThanOrEqualTo(3);
    setupPartitionedTable();

    table.newAppend().appendFile(FILE_A).appendFile(FILE_C).appendFile(FILE_D).commit();

    DeleteFile fileADeletes = fileADeletes();
    DeleteFile fileBDeletes = fileBDeletes();
    DeleteFile fileB2Deletes = fileB2Deletes();
    table
        .newRowDelta()
        .addRows(FILE_A)
        .addRows(FILE_C)
        .addDeletes(fileADeletes)
        // since FILE B doesn't exist, these delete files will be dangling
        .addDeletes(fileBDeletes)
        .addDeletes(fileB2Deletes)
        .commit();

    RemoveDanglingDeleteFiles.Result result = removeDanglingDeleteFiles().execute();

    // DVs of FILE B should be removed because they don't point to valid data files
    Set<CharSequence> removedDeleteFiles =
        Lists.newArrayList(result.removedDeleteFiles()).stream()
            .map(DeleteFile::location)
            .collect(Collectors.toSet());
    assertThat(removedDeleteFiles)
        .as("Expected two delete files to be removed")
        .hasSize(2)
        .containsExactlyInAnyOrder(fileBDeletes.location(), fileB2Deletes.location());

    List<Pair<Long, String>> actualAfter = liveEntries();
    List<Pair<Long, String>> expectedAfter =
        Lists.newArrayList(
            Pair.of(1L, FILE_A.location()),
            Pair.of(1L, FILE_C.location()),
            Pair.of(1L, FILE_D.location()),
            Pair.of(2L, FILE_A.location()),
            Pair.of(2L, FILE_C.location()),
            Pair.of(2L, fileADeletes.location()));
    assertThat(actualAfter).containsExactlyInAnyOrderElementsOf(expectedAfter);
  }

  @Test
  public void testEmptyTable() {
    setupPartitionedTable();

    RemoveDanglingDeleteFiles.Result result = removeDanglingDeleteFiles().execute();

    assertThat(result.removedDeleteFiles()).isEmpty();
    assertThat(table.currentSnapshot()).isNull();
  }

  @Test
  public void testPlanningUsesStartingSnapshot() {
    assumeThat(formatVersion).as("Test always uses a V2 table").isEqualTo(2);

    setupPartitionedTable(2);
    DeleteFile deletes = FILE_A_POS_DELETES;
    long originalSnapshotId = prepareDanglingDeletes(deletes);
    long rewrittenSnapshotId = table.currentSnapshot().snapshotId();
    table.manageSnapshots().rollbackTo(originalSnapshotId).commit();
    Table actionTable = spy(table);
    doAnswer(
            invocation -> {
              Object snapshot = invocation.callRealMethod();
              table.manageSnapshots().setCurrentSnapshot(rewrittenSnapshotId).commit();
              return snapshot;
            })
        .when(actionTable)
        .snapshot(anyString());

    RemoveDanglingDeleteFiles.Result result = removeDanglingDeleteFiles(actionTable).execute();

    assertThat(result.removedDeleteFiles()).isEmpty();
    assertThat(table.currentSnapshot().snapshotId()).isEqualTo(rewrittenSnapshotId);
  }

  @Test
  public void testGlobalEqualityDeleteAfterPartitionEvolution() {
    setupPartitionedTable();
    table.newAppend().appendFile(FILE_A).commit();
    table.updateSpec().removeField("c1").commit();
    DeleteFile deletes =
        FileMetadata.deleteFileBuilder(table.spec())
            .ofEqualityDeletes(2)
            .withPath("/path/to/global-eq-deletes.parquet")
            .withFileSizeInBytes(10)
            .withRecordCount(1)
            .build();
    table.newRowDelta().addDeletes(deletes).commit();
    long snapshotId = table.currentSnapshot().snapshotId();

    assertThat(removeDanglingDeleteFiles().execute().removedDeleteFiles()).isEmpty();
    assertThat(table.currentSnapshot().snapshotId()).isEqualTo(snapshotId);
    assertThat(liveEntries())
        .extracting(Pair::second)
        .containsExactlyInAnyOrder(FILE_A.location(), deletes.location());
  }

  @Test
  public void testAppendBeforeCommit() {
    setupPartitionedTable();
    DeleteFile deletes = FILE_A_EQ_DELETES;
    prepareDanglingDeletes(deletes);
    Table actionTable = spy(table);
    doAnswer(
            invocation -> {
              table.newAppend().appendFile(FILE_B2).commit();
              return invocation.callRealMethod();
            })
        .when(actionTable)
        .newRewrite();

    assertThatThrownBy(() -> removeDanglingDeleteFiles(actionTable).execute())
        .isInstanceOf(ValidationException.class)
        .hasMessageContaining("Cannot remove dangling deletes: current snapshot changed");
    assertThat(removeDanglingDeleteFiles().execute().removedDeleteFiles())
        .extracting(DeleteFile::location)
        .containsExactly(deletes.location());
  }

  @Test
  public void testRollbackBeforeCommit() {
    assumeThat(formatVersion).as("Test always uses a V2 table").isEqualTo(2);

    setupPartitionedTable(2);
    DeleteFile deletes = FILE_A_POS_DELETES;
    long rollbackSnapshotId = prepareDanglingDeletes(deletes);
    long planningSnapshotId = table.currentSnapshot().snapshotId();
    Table actionTable = spy(table);
    doAnswer(
            invocation -> {
              table.manageSnapshots().rollbackTo(rollbackSnapshotId).commit();
              return invocation.callRealMethod();
            })
        .when(actionTable)
        .newRewrite();

    assertThatThrownBy(() -> removeDanglingDeleteFiles(actionTable).execute())
        .isInstanceOf(ValidationException.class)
        .hasMessage(
            "Cannot remove dangling deletes: current snapshot changed from %s to %s",
            planningSnapshotId, rollbackSnapshotId);

    assertThat(table.currentSnapshot().snapshotId()).isEqualTo(rollbackSnapshotId);
    assertThat(liveEntries())
        .extracting(Pair::second)
        .contains(FILE_A.location(), deletes.location());
  }

  @Test
  public void testRollbackDuringCommitRetry() {
    assumeThat(formatVersion).as("Test always uses a V2 table").isEqualTo(2);

    setupPartitionedTable(2);
    DeleteFile deletes = FILE_A_POS_DELETES;
    long rollbackSnapshotId = prepareDanglingDeletes(deletes);
    long planningSnapshotId = table.currentSnapshot().snapshotId();
    TableOperations ops = spy(((HasTableOperations) table).operations());
    Table actionTable = new BaseTable(ops, table.name());
    doAnswer(
            invocation -> {
              table.manageSnapshots().rollbackTo(rollbackSnapshotId).commit();
              throw new CommitFailedException("Injected concurrent rollback");
            })
        .doCallRealMethod()
        .when(ops)
        .commit(any(), any());

    assertThatThrownBy(() -> removeDanglingDeleteFiles(actionTable).execute())
        .isInstanceOf(ValidationException.class)
        .hasMessage(
            "Cannot remove dangling deletes: current snapshot changed from %s to %s",
            planningSnapshotId, rollbackSnapshotId);

    verify(ops, times(1)).commit(any(), any());
    assertThat(table.currentSnapshot().snapshotId()).isEqualTo(rollbackSnapshotId);
    assertThat(liveEntries())
        .extracting(Pair::second)
        .contains(FILE_A.location(), deletes.location());
  }

  private long prepareDanglingDeletes(DeleteFile deletes) {
    table.newAppend().appendFile(FILE_A).appendFile(FILE_B).commit();
    table.newRowDelta().addDeletes(deletes).commit();
    long snapshotId = table.currentSnapshot().snapshotId();
    table.newRewrite().validateFromSnapshot(snapshotId).deleteFile(FILE_A).commit();
    return snapshotId;
  }

  private List<Pair<Long, String>> liveEntries() {
    Set<Pair<Long, String>> results = Sets.newHashSet();
    try (CloseableIterable<FileScanTask> tasks = table.newScan().planFiles()) {
      for (FileScanTask task : tasks) {
        DataFile dataFile = task.file();
        results.add(Pair.of(dataFile.dataSequenceNumber(), dataFile.location()));
        for (DeleteFile deleteFile : task.deletes()) {
          results.add(Pair.of(deleteFile.dataSequenceNumber(), deleteFile.location()));
        }
      }
    } catch (IOException e) {
      throw new RuntimeIOException(e);
    }

    return Lists.newArrayList(results);
  }
}
