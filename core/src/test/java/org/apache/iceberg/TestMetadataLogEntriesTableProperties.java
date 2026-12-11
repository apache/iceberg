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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.RuntimeIOException;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.relocated.com.google.common.collect.Iterables;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.JsonUtil;
import org.apache.iceberg.util.LocationUtil;
import org.apache.iceberg.util.Pair;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class TestMetadataLogEntriesTableProperties {
  private static final String PROPERTY = "key";
  private static final String INITIAL_VALUE = "old";
  private static final String UPDATED_VALUE = "new";
  private static final TableIdentifier TABLE_IDENTIFIER = TableIdentifier.of("ns", "table");
  private static final Schema SCHEMA =
      new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get()));

  private InMemoryCatalog catalog;
  private BaseTable table;
  private Map<String, String> initialProperties;
  private Map<String, String> updatedProperties;

  @BeforeEach
  public void setupTableWithProperties() {
    this.catalog = new InMemoryCatalog();
    catalog.initialize("test", ImmutableMap.of());
    catalog.createNamespace(TABLE_IDENTIFIER.namespace());
    this.table =
        (BaseTable)
            catalog.createTable(
                TABLE_IDENTIFIER,
                SCHEMA,
                PartitionSpec.unpartitioned(),
                ImmutableMap.of(PROPERTY, INITIAL_VALUE));
    this.initialProperties = ImmutableMap.copyOf(table.properties());
    table.updateProperties().set(PROPERTY, UPDATED_VALUE).commit();
    this.updatedProperties = ImmutableMap.copyOf(table.properties());
  }

  @AfterEach
  public void after() throws IOException {
    catalog.dropTable(TABLE_IDENTIFIER);
    catalog.close();
  }

  @Test
  public void loadsHistoricalPropertiesAndReusesCurrentMetadata() throws IOException {
    TableMetadata current = table.operations().current();
    TableMetadata.MetadataLogEntry previous = Iterables.getOnlyElement(current.previousFiles());
    FileIO io = spy(table.io());

    DataTask task = planTask(metadataLogEntriesTable(current, io).newScan().select("properties"));

    assertThat(firstColumnValues(task)).containsExactly(initialProperties, updatedProperties);
    verify(io).newInputFile(previous.file());
    verify(
            io,
            times(1)
                .description(
                    "Current metadata should be reused rather than loading the file twice"))
        .newInputFile(current.metadataFileLocation());
  }

  @Test
  void readsHistoricalPropertiesFromRelativeMetadataFile() throws IOException {
    TableMetadata current = table.operations().current();
    String previousFile = Iterables.getOnlyElement(current.previousFiles()).file();
    ObjectNode json = (ObjectNode) JsonUtil.mapper().readTree(TableMetadataParser.toJson(current));
    json.put("format-version", 4);
    json.put("next-row-id", current.nextRowId());
    ObjectNode entry = (ObjectNode) json.get("metadata-log").get(0);
    entry.put("metadata-file", LocationUtil.relativizeLocation(current.location(), previousFile));
    TableMetadata v4 = TableMetadataParser.fromJson(current.metadataFileLocation(), json);

    TableScan scan = metadataLogEntriesTable(v4, table.io()).newScan().select("properties");
    assertThat(firstColumnValues(planTask(scan)))
        .containsExactly(initialProperties, updatedProperties);
  }

  @Test
  public void usesPlanningExecutorForHistoricalProperties() throws IOException {
    TableMetadata current = table.operations().current();
    AtomicInteger planThreadCount = new AtomicInteger();
    ExecutorService planExecutor =
        Executors.newSingleThreadExecutor(
            runnable -> {
              planThreadCount.incrementAndGet();
              return new Thread(runnable);
            });

    try {
      DataTask task =
          planTask(
              metadataLogEntriesTable(current, table.io())
                  .newScan()
                  .select("properties")
                  .planWith(planExecutor));

      assertThat(firstColumnValues(task)).containsExactly(initialProperties, updatedProperties);
      assertThat(planThreadCount.get()).isEqualTo(1);
    } finally {
      planExecutor.shutdownNow();
    }
  }

  @Test
  public void preservesFilePropertyAssociationsWhenPlanningTasksFinishOutOfOrder()
      throws IOException {
    table.updateProperties().set(PROPERTY, "new_key").commit();
    Map<String, String> newProperties = ImmutableMap.copyOf(table.properties());
    TableMetadata current = table.operations().current();
    assertThat(current.previousFiles())
        .as("Two historical metadata files are required to test out-of-order completion")
        .hasSize(2);

    ExecutorService backingExecutor = Executors.newFixedThreadPool(2);
    ExecutorService planExecutor = mock(ExecutorService.class);
    AtomicInteger submittedTasks = new AtomicInteger();
    CountDownLatch secondTaskCompleted = new CountDownLatch(1);

    try {
      when(planExecutor.submit(any(Runnable.class)))
          .thenAnswer(
              invocation -> {
                Runnable planningTask = invocation.getArgument(0);
                int taskIndex = submittedTasks.getAndIncrement();
                return backingExecutor.submit(
                    () -> {
                      if (taskIndex == 0) {
                        assertThat(secondTaskCompleted.await(10, TimeUnit.SECONDS))
                            .as("Second planning task should finish before the first starts")
                            .isTrue();
                      }

                      try {
                        planningTask.run();
                      } finally {
                        if (taskIndex == 1) {
                          secondTaskCompleted.countDown();
                        }
                      }

                      return null;
                    });
              });
      DataTask task =
          planTask(
              metadataLogEntriesTable(current, table.io())
                  .newScan()
                  .select("file", "properties")
                  .planWith(planExecutor));

      List<Pair<String, Object>> fileProperties = Lists.newArrayList();
      try (CloseableIterable<StructLike> rows = task.rows()) {
        for (StructLike row : rows) {
          fileProperties.add(Pair.of(row.get(0, String.class), row.get(1, Object.class)));
        }
      }

      assertThat(fileProperties)
          .as("Properties should remain associated with metadata files in original log order")
          .containsExactly(
              Pair.of(current.previousFiles().get(0).file(), initialProperties),
              Pair.of(current.previousFiles().get(1).file(), updatedProperties),
              Pair.of(current.metadataFileLocation(), newProperties));

      assertThat(submittedTasks.get())
          .as("Each historical metadata file should be submitted as a separate planning task")
          .isEqualTo(current.previousFiles().size());
    } finally {
      backingExecutor.shutdownNow();
    }
  }

  @Test
  public void doesNotLoadPropertiesWhenNotProjected() throws IOException {
    TableMetadata current = table.operations().current();
    TableMetadata.MetadataLogEntry previous = Iterables.getOnlyElement(current.previousFiles());
    FileIO io = spy(table.io());

    DataTask task = planTask(metadataLogEntriesTable(current, io).newScan().select("file"));

    assertThat(firstColumnValues(task))
        .containsExactly(previous.file(), current.metadataFileLocation());
    verify(io, never()).newInputFile(previous.file());
  }

  @Test
  void skipsHistoricalPropertiesWhenFilteredToCurrentFile() throws IOException {
    TableMetadata current = table.operations().current();
    TableMetadata.MetadataLogEntry previous = Iterables.getOnlyElement(current.previousFiles());
    FileIO io = spy(table.io());

    TableScan scan =
        metadataLogEntriesTable(current, io)
            .newScan()
            .select("file", "properties")
            .filter(Expressions.equal("file", current.metadataFileLocation()));

    assertThat(filePropertyPairs(scan))
        .containsExactly(Pair.of(current.metadataFileLocation(), updatedProperties));
    verify(io, never()).newInputFile(previous.file());
    verify(io, times(1)).newInputFile(current.metadataFileLocation());
  }

  @Test
  void skipsNonMatchingHistoricalPropertiesWhenFilteredByTimestamp() throws IOException {
    long beforeSecondUpdate = table.operations().current().lastUpdatedMillis();
    TestHelpers.waitUntilAfter(beforeSecondUpdate);
    table.updateProperties().set(PROPERTY, "v2").commit();
    Map<String, String> secondUpdateProperties = ImmutableMap.copyOf(table.properties());
    long secondUpdateTimestamp = table.operations().current().lastUpdatedMillis();
    TestHelpers.waitUntilAfter(secondUpdateTimestamp);
    table.updateProperties().set(PROPERTY, "v3").commit();
    Map<String, String> latestProperties = ImmutableMap.copyOf(table.properties());

    TableMetadata current = table.operations().current();
    TableMetadata.MetadataLogEntry firstPrevious = current.previousFiles().get(0);
    TableMetadata.MetadataLogEntry secondPrevious = current.previousFiles().get(1);
    TableMetadata.MetadataLogEntry matchingHistorical = current.previousFiles().get(2);
    FileIO io = spy(table.io());

    TableScan scan =
        metadataLogEntriesTable(current, io)
            .newScan()
            .select("file", "properties")
            .filter(Expressions.greaterThan("timestamp", beforeSecondUpdate * 1000));

    assertThat(filePropertyPairs(scan))
        .containsExactly(
            Pair.of(matchingHistorical.file(), secondUpdateProperties),
            Pair.of(current.metadataFileLocation(), latestProperties));
    verify(io, never()).newInputFile(firstPrevious.file());
    verify(io, never()).newInputFile(secondPrevious.file());
    verify(io).newInputFile(matchingHistorical.file());
    verify(io, times(1)).newInputFile(current.metadataFileLocation());
  }

  @Test
  void retainsHistoricalEntriesWhenOrFilterIncludesNonEntryColumn() throws IOException {
    TableMetadata current = table.operations().current();
    TableMetadata.MetadataLogEntry previous = Iterables.getOnlyElement(current.previousFiles());
    FileIO io = spy(table.io());

    TableScan scan =
        metadataLogEntriesTable(current, io)
            .newScan()
            .select("file", "properties")
            .filter(
                Expressions.or(
                    Expressions.equal("file", current.metadataFileLocation()),
                    Expressions.isNull("latest_snapshot_id")));

    assertThat(filePropertyPairs(scan))
        .containsExactly(
            Pair.of(previous.file(), initialProperties),
            Pair.of(current.metadataFileLocation(), updatedProperties));
    verify(io).newInputFile(previous.file());
  }

  @Test
  void filtersEntriesWithCaseInsensitivePredicate() throws IOException {
    TableMetadata current = table.operations().current();
    TableMetadata.MetadataLogEntry previous = Iterables.getOnlyElement(current.previousFiles());
    FileIO io = spy(table.io());

    TableScan scan =
        metadataLogEntriesTable(current, io)
            .newScan()
            .caseSensitive(false)
            .select("file", "properties")
            .filter(Expressions.equal("FILE", current.metadataFileLocation()));

    assertThat(filePropertyPairs(scan))
        .containsExactly(Pair.of(current.metadataFileLocation(), updatedProperties));
    verify(io, never()).newInputFile(previous.file());
  }

  @Test
  void returnsEmptyRowsWhenFilterMatchesNoEntries() throws IOException {
    TableMetadata current = table.operations().current();
    TableMetadata.MetadataLogEntry previous = Iterables.getOnlyElement(current.previousFiles());
    FileIO io = spy(table.io());

    TableScan scan =
        metadataLogEntriesTable(current, io)
            .newScan()
            .select("file", "properties")
            .filter(Expressions.equal("file", "nonexistent.metadata.json"));

    assertThat(filePropertyPairs(scan)).isEmpty();
    verify(io, never()).newInputFile(previous.file());
  }

  @Test
  public void returnsNullForMissingHistoricalMetadata() throws IOException {
    TableMetadata current = table.operations().current();
    TableMetadata.MetadataLogEntry previous = Iterables.getOnlyElement(current.previousFiles());
    table.io().deleteFile(previous.file());

    DataTask task =
        planTask(metadataLogEntriesTable(current, table.io()).newScan().select("properties"));

    assertThat(firstColumnValues(task)).containsExactly(null, updatedProperties);
  }

  @Test
  public void propagatesHistoricalMetadataReadFailure() {
    TableMetadata current = table.operations().current();
    TableMetadata.MetadataLogEntry previous = Iterables.getOnlyElement(current.previousFiles());
    InputFile previousInputFile = spy(table.io().newInputFile(previous.file()));
    RuntimeIOException failure = new RuntimeIOException("Failed to read metadata file");
    doThrow(failure).when(previousInputFile).newStream();
    FileIO io = spy(table.io());
    doReturn(previousInputFile).when(io).newInputFile(previous.file());

    assertThatThrownBy(
            () -> planTask(metadataLogEntriesTable(current, io).newScan().select("properties")))
        .isSameAs(failure);
  }

  private static MetadataLogEntriesTable metadataLogEntriesTable(TableMetadata current, FileIO io) {
    TableOperations operations = mock(TableOperations.class);
    when(operations.current()).thenReturn(current);
    when(operations.io()).thenReturn(io);
    return new MetadataLogEntriesTable(new BaseTable(operations, "table"));
  }

  private static DataTask planTask(TableScan scan) throws IOException {
    try (CloseableIterable<FileScanTask> tasks = scan.planFiles()) {
      return Iterables.getOnlyElement(tasks).asDataTask();
    }
  }

  private static List<Object> firstColumnValues(DataTask task) throws IOException {
    List<Object> values = Lists.newArrayList();
    try (CloseableIterable<StructLike> rows = task.rows()) {
      for (StructLike row : rows) {
        values.add(row.get(0, Object.class));
      }
    }

    return values;
  }

  private static List<Pair<String, Object>> filePropertyPairs(TableScan scan) throws IOException {
    Schema projectedSchema = scan.schema();
    Accessor<StructLike> fileAccessor =
        projectedSchema.accessorForField(projectedSchema.findField("file").fieldId());
    Accessor<StructLike> propertiesAccessor =
        projectedSchema.accessorForField(projectedSchema.findField("properties").fieldId());
    DataTask task = planTask(scan);
    List<Pair<String, Object>> values = Lists.newArrayList();
    try (CloseableIterable<StructLike> rows = task.rows()) {
      for (StructLike row : rows) {
        values.add(Pair.of((String) fileAccessor.get(row), propertiesAccessor.get(row)));
      }
    }

    return values;
  }
}
