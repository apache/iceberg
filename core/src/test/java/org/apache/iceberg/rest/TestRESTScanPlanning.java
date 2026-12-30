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
package org.apache.iceberg.rest;

import static org.apache.iceberg.TestBase.FILE_A;
import static org.apache.iceberg.TestBase.FILE_A_DELETES;
import static org.apache.iceberg.TestBase.FILE_A_EQUALITY_DELETES;
import static org.apache.iceberg.TestBase.FILE_B;
import static org.apache.iceberg.TestBase.FILE_B_DELETES;
import static org.apache.iceberg.TestBase.FILE_B_EQUALITY_DELETES;
import static org.apache.iceberg.TestBase.FILE_C;
import static org.apache.iceberg.TestBase.FILE_C_EQUALITY_DELETES;
import static org.apache.iceberg.TestBase.SCHEMA;
import static org.apache.iceberg.TestBase.SPEC;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.atLeastOnce;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectReader;
import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.function.Function;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileMetadata;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.MetadataTableType;
import org.apache.iceberg.MetadataTableUtils;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Scan;
import org.apache.iceberg.ScanTask;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableScan;
import org.apache.iceberg.TestHelpers;
import org.apache.iceberg.catalog.SessionCatalog;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.inmemory.InMemoryFileIO;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.CloseableIterator;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.StorageCredential;
import org.apache.iceberg.io.SupportsStorageCredentials;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableList;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.rest.credentials.ImmutableCredential;
import org.apache.iceberg.rest.requests.PlanTableScanRequest;
import org.apache.iceberg.rest.responses.ConfigResponse;
import org.apache.iceberg.rest.responses.ErrorResponse;
import org.apache.iceberg.rest.responses.FetchPlanningResultResponse;
import org.apache.iceberg.rest.responses.LoadTableResponse;
import org.apache.iceberg.rest.responses.PlanTableScanResponse;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;

public class TestRESTScanPlanning extends TestBaseWithRESTServer {
  @Override
  protected RESTCatalogAdapter createAdapterForServer() {
    return Mockito.spy(
        new RESTCatalogAdapter(backendCatalog) {
          @Override
          public <T extends RESTResponse> T execute(
              HTTPRequest request,
              Class<T> responseType,
              Consumer<ErrorResponse> errorHandler,
              Consumer<Map<String, String>> responseHeaders) {
            // roundTripSerialize before intercepting so we modify the deserialized response
            Object body = roundTripSerialize(request.body(), "request");
            HTTPRequest req = ImmutableHTTPRequest.builder().from(request).body(body).build();
            T response = super.execute(req, responseType, errorHandler, responseHeaders);
            response = roundTripSerialize(response, "response");

            // Add scan planning mode to table config for LoadTableResponse
            if (response instanceof LoadTableResponse) {
              return castResponse(
                  responseType,
                  withPlanningMode(
                      (LoadTableResponse) response,
                      RESTCatalogProperties.ScanPlanningMode.SERVER.modeName()));
            }

            return response;
          }
        });
  }

  @Override
  protected String catalogName() {
    return "prod-with-scan-planning";
  }

  @Override
  protected Map<String, String> additionalCatalogProperties() {
    return ImmutableMap.of(
        RESTCatalogProperties.SCAN_PLANNING_MODE,
        RESTCatalogProperties.ScanPlanningMode.SERVER.modeName());
  }

  // ==================== Helper Methods ====================

  private static LoadTableResponse withPlanningMode(LoadTableResponse response, String mode) {
    return LoadTableResponse.builder()
        .withTableMetadata(response.tableMetadata())
        .addAllConfig(response.config())
        .addConfig(RESTCatalogProperties.SCAN_PLANNING_MODE, mode)
        .addAllCredentials(response.credentials())
        .build();
  }

  @Override
  @SuppressWarnings("unchecked")
  protected <T> T roundTripSerialize(T payload, String description) {
    if (payload == null) {
      return null;
    }

    try {
      if (payload instanceof RESTMessage) {
        RESTMessage message = (RESTMessage) payload;
        ObjectReader reader = MAPPER.readerFor(message.getClass());
        if (parserContext != null && !parserContext.isEmpty()) {
          reader = reader.with(parserContext.toInjectableValues());
        }
        return reader.readValue(MAPPER.writeValueAsString(message));
      } else {
        // use Map so that Jackson doesn't try to instantiate ImmutableMap from payload.getClass()
        return (T) MAPPER.readValue(MAPPER.writeValueAsString(payload), Map.class);
      }
    } catch (JsonProcessingException e) {
      throw new RuntimeException(
          String.format("Failed to serialize and deserialize %s: %s", description, payload), e);
    }
  }

  private void setParserContext(Table table) {
    parserContext =
        ParserContext.builder().add("specsById", table.specs()).add("caseSensitive", false).build();
  }

  private void configurePlanningBehavior(
      Function<TestPlanningBehavior.Builder, TestPlanningBehavior.Builder> configurator) {
    TestPlanningBehavior.Builder builder = TestPlanningBehavior.builder();
    adapterForRESTServer.setPlanningBehavior(configurator.apply(builder).build());
  }

  private Table createTableWithScanPlanning(RESTCatalog catalog, String tableName) {
    return createTableWithScanPlanning(catalog, TableIdentifier.of(NS, tableName));
  }

  private Table createTableWithScanPlanning(RESTCatalog catalog, TableIdentifier identifier) {
    catalog.createNamespace(identifier.namespace());
    return catalog.buildTable(identifier, SCHEMA).withPartitionSpec(SPEC).create();
  }

  private RESTTable restTableFor(RESTCatalog catalog, String tableName) {
    Table table = createTableWithScanPlanning(catalog, tableName);
    table.newAppend().appendFile(FILE_A).commit();
    assertThat(table).isInstanceOf(RESTTable.class);
    return (RESTTable) table;
  }

  private RESTTableScan restTableScanFor(Table table) {
    assertThat(table).isInstanceOf(RESTTable.class);
    RESTTable restTable = (RESTTable) table;
    TableScan scan = restTable.newScan();
    assertThat(scan).isInstanceOf(RESTTableScan.class);
    return (RESTTableScan) scan;
  }

  // ==================== Test Planning Behavior ====================

  /** Enum for parameterized tests to test both synchronous and asynchronous planning modes. */
  private enum PlanningMode
      implements Function<TestPlanningBehavior.Builder, TestPlanningBehavior.Builder> {
    SYNCHRONOUS(TestPlanningBehavior.Builder::synchronous),
    ASYNCHRONOUS(TestPlanningBehavior.Builder::asynchronous);

    private final Function<TestPlanningBehavior.Builder, TestPlanningBehavior.Builder> configurer;

    PlanningMode(Function<TestPlanningBehavior.Builder, TestPlanningBehavior.Builder> configurer) {
      this.configurer = configurer;
    }

    @Override
    public TestPlanningBehavior.Builder apply(TestPlanningBehavior.Builder builder) {
      return this.configurer.apply(builder);
    }
  }

  private static class TestPlanningBehavior implements RESTCatalogAdapter.PlanningBehavior {
    private final boolean asyncPlanning;
    private final int tasksPerPage;

    private TestPlanningBehavior(boolean asyncPlanning, int tasksPerPage) {
      this.asyncPlanning = asyncPlanning;
      this.tasksPerPage = tasksPerPage;
    }

    private static Builder builder() {
      return new Builder();
    }

    @Override
    public boolean shouldPlanTableScanAsync(Scan<?, FileScanTask, ?> scan) {
      return asyncPlanning;
    }

    @Override
    public int numberFileScanTasksPerPlanTask() {
      return tasksPerPage;
    }

    protected static class Builder {
      private boolean asyncPlanning;
      private int tasksPerPage;

      Builder asyncPlanning(boolean async) {
        asyncPlanning = async;
        return this;
      }

      Builder tasksPerPage(int tasks) {
        tasksPerPage = tasks;
        return this;
      }

      // Convenience methods for common test scenarios
      Builder synchronous() {
        return asyncPlanning(false).tasksPerPage(100);
      }

      Builder synchronousWithPagination() {
        return asyncPlanning(false).tasksPerPage(1);
      }

      Builder asynchronous() {
        return asyncPlanning(true).tasksPerPage(100);
      }

      TestPlanningBehavior build() {
        return new TestPlanningBehavior(asyncPlanning, tasksPerPage);
      }
    }
  }

  @ParameterizedTest
  @EnumSource(PlanningMode.class)
  void scanPlanningWithAllTasksInSingleResponse(
      Function<TestPlanningBehavior.Builder, TestPlanningBehavior.Builder> planMode)
      throws IOException {
    configurePlanningBehavior(planMode);
    Table table = restTableFor(restCatalog, "all_tasks_table");
    setParserContext(table);

    // Verify actual data file is returned with correct count
    try (CloseableIterable<FileScanTask> iterable = table.newScan().planFiles()) {
      List<FileScanTask> tasks = Lists.newArrayList(iterable);

      assertThat(tasks).hasSize(1);
      assertThat(tasks.get(0).file().location()).isEqualTo(FILE_A.location());
      assertThat(tasks.get(0).deletes()).isEmpty();
    }
  }

  @ParameterizedTest
  @EnumSource(PlanningMode.class)
  void scanPlanningWithBatchScan(
      Function<TestPlanningBehavior.Builder, TestPlanningBehavior.Builder> planMode)
      throws IOException {
    configurePlanningBehavior(planMode);
    Table table = restTableFor(restCatalog, "batch_scan_table");
    setParserContext(table);

    // Verify actual data file is returned with correct count
    try (CloseableIterable<ScanTask> iterable = table.newBatchScan().planFiles()) {
      List<ScanTask> tasks = Lists.newArrayList(iterable);

      assertThat(tasks).hasSize(1);
      assertThat(tasks.get(0).asFileScanTask().file().location()).isEqualTo(FILE_A.location());
      assertThat(tasks.get(0).asFileScanTask().deletes()).isEmpty();
    }
  }

  @Test
  public void nestedPlanTaskPagination() throws IOException {
    // Configure: synchronous planning with very small pages (creates nested plan task structure)
    configurePlanningBehavior(TestPlanningBehavior.Builder::synchronousWithPagination);

    Table table = restTableFor(restCatalog, "nested_plan_task_table");
    // add one more files for proper pagination
    table.newFastAppend().appendFile(FILE_B).commit();
    setParserContext(table);

    // Verify actual data file is returned via nested plan task fetching with correct count
    try (CloseableIterable<FileScanTask> iterable = table.newScan().planFiles()) {
      List<FileScanTask> tasks = Lists.newArrayList(iterable);
      assertThat(tasks).hasSize(2);
      assertThat(tasks)
          .anySatisfy(task -> assertThat(task.file().location()).isEqualTo(FILE_A.location()));
      assertThat(tasks)
          .anySatisfy(task -> assertThat(task.file().location()).isEqualTo(FILE_B.location()));
      assertThat(tasks.get(0).deletes()).isEmpty();
      assertThat(tasks.get(1).deletes()).isEmpty();
    }
  }

  @Test
  public void cancelPlanMethodAvailability() {
    configurePlanningBehavior(TestPlanningBehavior.Builder::synchronousWithPagination);
    RESTTable table = restTableFor(restCatalog, "cancel_method_table");
    RESTTableScan restTableScan = restTableScanFor(table);

    // Test that cancelPlan method is available and callable
    // When no plan is active, it should return false
    assertThat(restTableScan.cancelPlan()).isFalse();

    // Verify the method doesn't throw exceptions when called multiple times
    assertThat(restTableScan.cancelPlan()).isFalse();
  }

  @Test
  public void iterableCloseTriggersCancel() throws IOException {
    configurePlanningBehavior(TestPlanningBehavior.Builder::asynchronous);
    RESTTable restTable = restTableFor(restCatalog, "iterable_close_test");
    setParserContext(restTable);

    TableScan scan = restTable.newScan();
    assertThat(scan).isInstanceOf(RESTTableScan.class);
    RESTTableScan restTableScan = (RESTTableScan) scan;

    // Get the iterable
    CloseableIterable<FileScanTask> iterable = restTableScan.planFiles();

    // call cancelPlan before closing the iterable
    boolean cancelled = restTableScan.cancelPlan();
    assertThat(cancelled).isTrue();

    // Verify we can close the iterable without exceptions
    // This tests that cancellation callbacks are properly wired through
    iterable.close();
  }

  @ParameterizedTest
  @EnumSource(MetadataTableType.class)
  public void metadataTablesWithRemotePlanning(MetadataTableType type) {
    configurePlanningBehavior(TestPlanningBehavior.Builder::synchronous);
    RESTTable table = restTableFor(restCatalog, "metadata_tables_test");
    table.newAppend().appendFile(FILE_B).commit();
    table.newRowDelta().addDeletes(FILE_A_DELETES).addDeletes(FILE_B_EQUALITY_DELETES).commit();
    setParserContext(table);
    // RESTTable should be only be returned for non-metadata tables, because client would
    // not have access to metadata files for example manifests, since all it needs is file scan
    // tasks, this test just verifies that metadata tables can be scanned with RESTTable.
    Table metadataTableInstance = MetadataTableUtils.createMetadataTableInstance(table, type);
    assertThat(metadataTableInstance).isNotNull();
    if (type.equals(MetadataTableType.POSITION_DELETES)) {
      // Position deletes table only uses batch scan
      assertThat(metadataTableInstance.newBatchScan().planFiles()).isNotEmpty();
    } else {
      assertThat(metadataTableInstance.newScan().planFiles()).isNotEmpty();
    }
  }

  @ParameterizedTest
  @EnumSource(PlanningMode.class)
  void remoteScanPlanningWithEmptyTable(
      Function<TestPlanningBehavior.Builder, TestPlanningBehavior.Builder> planMode) {
    configurePlanningBehavior(planMode);
    Table table = createTableWithScanPlanning(restCatalog, "empty_table_test");
    setParserContext(table);
    assertThat(table.newScan().planFiles()).isEmpty();
  }

  @ParameterizedTest
  @EnumSource(PlanningMode.class)
  @Disabled("Pruning files based on columns is not yet supported in REST scan planning")
  void remoteScanPlanningWithNonExistentColumn(
      Function<TestPlanningBehavior.Builder, TestPlanningBehavior.Builder> planMode) {
    configurePlanningBehavior(planMode);
    Table table = restTableFor(restCatalog, "non-existent_column");
    setParserContext(table);
    assertThat(table.newScan().select("non-existent-column").planFiles()).isEmpty();
  }

  @ParameterizedTest
  @EnumSource(PlanningMode.class)
  void incrementalScan(
      Function<TestPlanningBehavior.Builder, TestPlanningBehavior.Builder> planMode) {
    configurePlanningBehavior(planMode);
    Table table = restTableFor(restCatalog, "incremental_scan");
    setParserContext(table);

    // Add second file to the table
    table.newAppend().appendFile(FILE_B).commit();
    long startSnapshotId = table.currentSnapshot().snapshotId();
    // Add third file to the table
    table.newAppend().appendFile(FILE_C).commit();
    long endSnapshotId = table.currentSnapshot().snapshotId();
    assertThat(
            table
                .newIncrementalAppendScan()
                .fromSnapshotInclusive(startSnapshotId)
                .toSnapshot(endSnapshotId)
                .planFiles())
        .hasSize(2)
        .extracting(task -> task.file().location())
        .contains(FILE_C.location(), FILE_B.location());
  }

  @ParameterizedTest
  @EnumSource(PlanningMode.class)
  void remoteScanPlanningWithPositionDeletes(
      Function<TestPlanningBehavior.Builder, TestPlanningBehavior.Builder> planMode)
      throws IOException {
    configurePlanningBehavior(planMode);
    Table table = restTableFor(restCatalog, "position_deletes_test");
    setParserContext(table);

    // Add position deletes that correspond to FILE_A (which was added in table creation)
    table.newRowDelta().addDeletes(FILE_A_DELETES).commit();

    // Ensure we have a RESTTable with server-side planning enabled
    assertThat(table).isInstanceOf(RESTTable.class);

    // Execute scan planning - should handle position deletes correctly
    try (CloseableIterable<FileScanTask> iterable = table.newScan().planFiles()) {
      List<FileScanTask> tasks = Lists.newArrayList(iterable);

      // Verify we get tasks back (specific count depends on implementation)
      assertThat(tasks).hasSize(1); // 1 data file: FILE_A

      // Verify specific task content and delete file associations
      FileScanTask taskWithDeletes =
          assertThat(tasks)
              .filteredOn(task -> !task.deletes().isEmpty())
              .first()
              .as("Expected at least one task with delete files")
              .actual();

      assertThat(taskWithDeletes.file().location()).isEqualTo(FILE_A.location());
      assertThat(taskWithDeletes.deletes()).hasSize(1); // 1 delete file: FILE_A_DELETES
      assertThat(taskWithDeletes.deletes().get(0).location()).isEqualTo(FILE_A_DELETES.location());
    }
  }

  @ParameterizedTest
  @EnumSource(PlanningMode.class)
  void remoteScanPlanningWithEqualityDeletes(
      Function<TestPlanningBehavior.Builder, TestPlanningBehavior.Builder> planMode)
      throws IOException {
    configurePlanningBehavior(planMode);
    Table table = restTableFor(restCatalog, "equality_deletes_test");
    setParserContext(table);

    // Add equality deletes that correspond to FILE_A
    table.newRowDelta().addDeletes(FILE_A_EQUALITY_DELETES).commit();

    // Execute scan planning - should handle equality deletes correctly
    try (CloseableIterable<FileScanTask> iterable = table.newScan().planFiles()) {
      List<FileScanTask> tasks = Lists.newArrayList(iterable);

      // Verify the task count and file paths
      assertThat(tasks).hasSize(1); // 1 data file: FILE_A

      // Verify specific task content and equality delete file associations
      FileScanTask taskWithDeletes =
          assertThat(tasks)
              .filteredOn(task -> !task.deletes().isEmpty())
              .first()
              .as("Expected at least one task with delete files")
              .actual();

      assertThat(taskWithDeletes.file().location()).isEqualTo(FILE_A.location());
      assertThat(taskWithDeletes.deletes()).hasSize(1);
      assertThat(taskWithDeletes.deletes().get(0).location())
          .isEqualTo(FILE_A_EQUALITY_DELETES.location());
    }
  }

  @ParameterizedTest
  @EnumSource(PlanningMode.class)
  void remoteScanPlanningWithMixedDeletes(
      Function<TestPlanningBehavior.Builder, TestPlanningBehavior.Builder> planMode)
      throws IOException {
    configurePlanningBehavior(planMode);
    Table table = restTableFor(restCatalog, "mixed_deletes_test");
    setParserContext(table);

    // Add both position and equality deletes in separate commits
    table.newRowDelta().addDeletes(FILE_A_DELETES).commit();
    table
        .newRowDelta()
        .addDeletes(FILE_B_EQUALITY_DELETES)
        .commit(); // Equality deletes for different partition

    // Execute scan planning - should handle mixed delete types correctly
    try (CloseableIterable<FileScanTask> iterable = table.newScan().planFiles()) {
      List<FileScanTask> tasks = Lists.newArrayList(iterable);

      // Verify task count: FILE_A only (FILE_B_EQUALITY_DELETES is in different partition)
      assertThat(tasks).hasSize(1); // 1 data file: FILE_A

      // Verify FILE_A with position deletes (FILE_B_EQUALITY_DELETES not associated since no
      // FILE_B)
      FileScanTask fileATask =
          assertThat(tasks)
              .filteredOn(task -> task.file().location().equals(FILE_A.location()))
              .first()
              .as("Expected FILE_A in scan tasks")
              .actual();

      assertThat(fileATask.deletes()).hasSize(1);
      assertThat(fileATask.deletes().get(0).location()).isEqualTo(FILE_A_DELETES.location());
    }
  }

  @ParameterizedTest
  @EnumSource(PlanningMode.class)
  void remoteScanPlanningWithMultipleDeleteFiles(
      Function<TestPlanningBehavior.Builder, TestPlanningBehavior.Builder> planMode)
      throws IOException {
    configurePlanningBehavior(planMode);
    Table table = restTableFor(restCatalog, "multiple_deletes_test");
    setParserContext(table);

    // Add FILE_B and FILE_C to the table (FILE_A is already added during table creation)
    table.newAppend().appendFile(FILE_B).appendFile(FILE_C).commit();

    // Add multiple delete files corresponding to FILE_A, FILE_B, FILE_C
    table
        .newRowDelta()
        .addDeletes(FILE_A_DELETES)
        .addDeletes(FILE_B_DELETES)
        .addDeletes(FILE_C_EQUALITY_DELETES)
        .commit();

    // Execute scan planning with multiple delete files
    try (CloseableIterable<FileScanTask> iterable = table.newScan().planFiles()) {
      List<FileScanTask> tasks = Lists.newArrayList(iterable);

      // Verify we get tasks back (should have 3 data files: FILE_A, FILE_B, FILE_C)
      assertThat(tasks).hasSize(3); // 3 data files

      // Verify FILE_A with position deletes
      FileScanTask fileATask =
          assertThat(tasks)
              .filteredOn(task -> task.file().location().equals(FILE_A.location()))
              .first()
              .as("Expected FILE_A in scan tasks")
              .actual();
      assertThat(fileATask.deletes()).isNotEmpty(); // Has delete files
      assertThat(fileATask.deletes().stream().map(DeleteFile::location))
          .contains(FILE_A_DELETES.location()); // FILE_A_DELETES is present

      // Verify FILE_B with position deletes
      FileScanTask fileBTask =
          assertThat(tasks)
              .filteredOn(task -> task.file().location().equals(FILE_B.location()))
              .first()
              .as("Expected FILE_B in scan tasks")
              .actual();
      assertThat(fileBTask.deletes()).isNotEmpty(); // Has delete files
      assertThat(fileBTask.deletes().stream().map(DeleteFile::location))
          .contains(FILE_B_DELETES.location()); // FILE_B_DELETES is present

      // Verify FILE_C with equality deletes
      FileScanTask fileCTask =
          assertThat(tasks)
              .filteredOn(task -> task.file().location().equals(FILE_C.location()))
              .first()
              .as("Expected FILE_C in scan tasks")
              .actual();
      assertThat(fileCTask.deletes()).isNotEmpty(); // Has delete files
      assertThat(fileCTask.deletes().stream().map(DeleteFile::location))
          .contains(FILE_C_EQUALITY_DELETES.location()); // FILE_C_EQUALITY_DELETES is present
    }
  }

  @ParameterizedTest
  @EnumSource(PlanningMode.class)
  void remoteScanPlanningWithDeletesAndFiltering(
      Function<TestPlanningBehavior.Builder, TestPlanningBehavior.Builder> planMode)
      throws IOException {
    configurePlanningBehavior(planMode);
    Table table = restTableFor(restCatalog, "deletes_filtering_test");
    setParserContext(table);

    // Add FILE_B to have more data for filtering
    table.newAppend().appendFile(FILE_B).commit();

    // Add equality delete for FILE_B
    table.newRowDelta().addDeletes(FILE_B_EQUALITY_DELETES).commit();

    // Create a filtered scan and execute scan planning with filtering and deletes
    try (CloseableIterable<FileScanTask> iterable =
        table.newScan().filter(Expressions.lessThan("id", 4)).planFiles()) {
      List<FileScanTask> tasks = Lists.newArrayList(iterable);

      // Verify scan planning works with both filtering and deletes
      assertThat(tasks).hasSize(2); // 2 data files: FILE_A, FILE_B

      // FILE_A should have no delete files
      FileScanTask fileATask =
          assertThat(tasks)
              .filteredOn(task -> task.file().location().equals(FILE_A.location()))
              .first()
              .as("Expected FILE_A in scan tasks")
              .actual();
      assertThat(fileATask.deletes()).isEmpty(); // 0 delete files for FILE_A

      // FILE_B should have FILE_B_EQUALITY_DELETES
      FileScanTask fileBTask =
          assertThat(tasks)
              .filteredOn(task -> task.file().location().equals(FILE_B.location()))
              .first()
              .as("Expected FILE_B in scan tasks")
              .actual();
      assertThat(fileBTask.deletes()).hasSize(1); // 1 delete file: FILE_B_EQUALITY_DELETES
      assertThat(fileBTask.deletes().get(0).location())
          .isEqualTo(FILE_B_EQUALITY_DELETES.location());
    }
  }

  @Test
  void synchronousScanPlanningWithZeroRowsRequested() throws IOException {
    configurePlanningBehavior(PlanningMode.SYNCHRONOUS);
    Table table = restTableFor(restCatalog, "zero_rows_requested_table");
    setParserContext(table);

    assertThat(table.currentSnapshot()).isNotNull();

    try (CloseableIterable<FileScanTask> tasks = table.newScan().minRowsRequested(0L).planFiles()) {
      assertThat(tasks).isEmpty();
    }
  }

  @ParameterizedTest
  @EnumSource(PlanningMode.class)
  void scanPlanningWithMinRowsRequested(
      Function<TestPlanningBehavior.Builder, TestPlanningBehavior.Builder> planMode) {
    configurePlanningBehavior(planMode);
    Table table = restTableFor(restCatalog, "min_rows_requested_table");
    table.newAppend().appendFile(FILE_B).appendFile(FILE_C).commit();
    setParserContext(table);

    ArgumentCaptor<HTTPRequest> requestCaptor = ArgumentCaptor.forClass(HTTPRequest.class);

    assertThat(table.newScan().minRowsRequested(1L).planFiles()).hasSize(1);
    Mockito.verify(adapterForRESTServer, Mockito.atLeastOnce())
        .execute(requestCaptor.capture(), any(), any(), any(), any());
    assertThat(
            requestCaptor.getAllValues().stream()
                .filter(req -> req.body() instanceof PlanTableScanRequest)
                .map(req -> (PlanTableScanRequest) req.body())
                .reduce((first, second) -> second)
                .get()
                .minRowsRequested())
        .isEqualTo(1L);

    assertThat(table.newScan().minRowsRequested(100L).planFiles()).hasSize(3);
    Mockito.verify(adapterForRESTServer, Mockito.atLeastOnce())
        .execute(requestCaptor.capture(), any(), any(), any(), any());
    assertThat(
            requestCaptor.getAllValues().stream()
                .filter(req -> req.body() instanceof PlanTableScanRequest)
                .map(req -> (PlanTableScanRequest) req.body())
                .reduce((first, second) -> second)
                .get()
                .minRowsRequested())
        .isEqualTo(100L);
  }

  @ParameterizedTest
  @EnumSource(PlanningMode.class)
  void remoteScanPlanningDeletesCancellation(
      Function<TestPlanningBehavior.Builder, TestPlanningBehavior.Builder> planMode)
      throws IOException {
    configurePlanningBehavior(planMode);
    Table table = restTableFor(restCatalog, "deletes_cancellation_test");
    setParserContext(table);

    // Add deletes to make the scenario more complex
    table.newRowDelta().addDeletes(FILE_A_DELETES).addDeletes(FILE_A_EQUALITY_DELETES).commit();

    RESTTableScan restTableScan = restTableScanFor(table);

    // Get the iterable (which may involve async planning with deletes)
    try (CloseableIterable<FileScanTask> iterable = restTableScan.planFiles();
        CloseableIterator<FileScanTask> iterator = iterable.iterator()) {
      // Test cancellation works with delete files present
      // Resources will be closed automatically
    }

    // Verify cancellation method is still accessible
    assertThat(restTableScan.cancelPlan()).isFalse(); // No active plan at this point
  }

  @ParameterizedTest
  @EnumSource(PlanningMode.class)
  void remoteScanPlanningAfterPartitionSourcePromotionAndDrop(
      Function<TestPlanningBehavior.Builder, TestPlanningBehavior.Builder> planMode)
      throws IOException {
    configurePlanningBehavior(builder -> planMode.apply(builder).tasksPerPage(1));

    Schema schema =
        new Schema(
            Types.NestedField.required(1, "id", Types.LongType.get()),
            Types.NestedField.required(2, "p", Types.IntegerType.get()));

    PartitionSpec spec = PartitionSpec.builderFor(schema).identity("p").build();

    restCatalog.createNamespace(NS);
    Table table =
        restCatalog
            .buildTable(TableIdentifier.of(NS, "partition_promotion_time_travel"), schema)
            .withPartitionSpec(spec)
            .create();

    DataFile originalFile =
        DataFiles.builder(table.spec())
            .withPath("/path/to/original.parquet")
            .withFileSizeInBytes(100)
            .withRecordCount(1)
            .withPartitionPath("p=42")
            .build();

    table.newAppend().appendFile(originalFile).commit();
    long originalSnapshotId = table.currentSnapshot().snapshotId();
    Schema originalSchema = table.schema();

    TestHelpers.waitUntilAfter(table.currentSnapshot().timestampMillis());

    table.updateSchema().updateColumn("p", Types.LongType.get()).commit();

    DataFile promotedFile =
        DataFiles.builder(table.spec())
            .withPath("/path/to/promoted.parquet")
            .withFileSizeInBytes(100)
            .withRecordCount(1)
            .withPartitionPath("p=43")
            .build();

    table.newAppend().appendFile(promotedFile).commit();
    long promotedSnapshotId = table.currentSnapshot().snapshotId();
    Schema promotedSchema = table.schema();

    table.manageSnapshots().createTag("promoted", promotedSnapshotId).commit();
    table.updateSpec().removeField("p").commit();
    table.updateSchema().deleteColumn("p").commit();

    parserContext =
        ParserContext.builder()
            .add("specsById", specsForSchema(table, originalSchema))
            .add("caseSensitive", false)
            .build();

    for (TableScan scan :
        List.of(
            table.newScan().useSnapshot(originalSnapshotId),
            table.newScan().useRef("main").useSnapshot(originalSnapshotId),
            table
                .newScan()
                .useRef("main")
                .asOfTime(table.snapshot(originalSnapshotId).timestampMillis()))) {
      assertThat(scan.schema().findType("p")).isEqualTo(Types.IntegerType.get());

      try (CloseableIterable<FileScanTask> tasks = scan.planFiles()) {
        assertThat(Lists.newArrayList(tasks))
            .hasSize(1)
            .allSatisfy(
                task -> {
                  assertThat(task.spec().partitionType().fields().get(0).type())
                      .isEqualTo(Types.IntegerType.get());
                  assertThat(task.file().partition().get(0, Object.class)).isEqualTo(42);
                });
      }
    }

    parserContext =
        ParserContext.builder()
            .add("specsById", specsForSchema(table, promotedSchema))
            .add("caseSensitive", false)
            .build();

    try (CloseableIterable<FileScanTask> tasks = table.newScan().useRef("promoted").planFiles()) {
      List<FileScanTask> files = Lists.newArrayList(tasks);

      assertThat(files)
          .hasSize(2)
          .allSatisfy(
              task ->
                  assertThat(task.spec().partitionType().fields().get(0).type())
                      .isEqualTo(Types.LongType.get()));

      assertThat(files)
          .extracting(task -> task.file().partition().get(0, Object.class))
          .containsExactlyInAnyOrder(42L, 43L);
    }
  }

  @ParameterizedTest
  @EnumSource(PlanningMode.class)
  void remoteScanPlanningWithHistoricalEqualityDelete(
      Function<TestPlanningBehavior.Builder, TestPlanningBehavior.Builder> planMode)
      throws IOException {
    configurePlanningBehavior(builder -> planMode.apply(builder).tasksPerPage(1));

    Schema schema =
        new Schema(
            Types.NestedField.required(1, "id", Types.LongType.get()),
            Types.NestedField.required(2, "p", Types.IntegerType.get()));

    PartitionSpec spec = PartitionSpec.builderFor(schema).identity("p").build();

    restCatalog.createNamespace(NS);
    Table table =
        restCatalog
            .buildTable(TableIdentifier.of(NS, "historical_equality_delete"), schema)
            .withPartitionSpec(spec)
            .create();

    DataFile originalFile =
        DataFiles.builder(table.spec())
            .withPath("/path/to/original.parquet")
            .withFileSizeInBytes(100)
            .withRecordCount(1)
            .withPartitionPath("p=42")
            .build();

    table.newAppend().appendFile(originalFile).commit();

    DeleteFile historicalDelete =
        FileMetadata.deleteFileBuilder(table.spec())
            .ofEqualityDeletes(1)
            .withPath("/path/to/historical-delete.parquet")
            .withFileSizeInBytes(100)
            .withRecordCount(1)
            .withPartitionPath("p=42")
            .build();

    table.newRowDelta().addDeletes(historicalDelete).commit();

    long originalSnapshotId = table.currentSnapshot().snapshotId();
    Schema originalSchema = table.schema();

    table.updateSchema().updateColumn("p", Types.LongType.get()).commit();

    DataFile promotedFile =
        DataFiles.builder(table.spec())
            .withPath("/path/to/promoted.parquet")
            .withFileSizeInBytes(100)
            .withRecordCount(1)
            .withPartitionPath("p=43")
            .build();

    table.newAppend().appendFile(promotedFile).commit();
    long promotedSnapshotId = table.currentSnapshot().snapshotId();
    Schema promotedSchema = table.schema();

    table.manageSnapshots().createTag("promoted", promotedSnapshotId).commit();
    table.updateSpec().removeField("p").commit();
    table.updateSchema().deleteColumn("p").commit();

    parserContext =
        ParserContext.builder()
            .add("specsById", specsForSchema(table, originalSchema))
            .add("caseSensitive", false)
            .build();

    try (CloseableIterable<FileScanTask> tasks =
        table.newScan().useSnapshot(originalSnapshotId).planFiles()) {
      assertThat(Lists.newArrayList(tasks))
          .hasSize(1)
          .allSatisfy(
              task -> {
                assertThat(task.spec().partitionType().fields().get(0).type())
                    .isEqualTo(Types.IntegerType.get());
                assertThat(task.file().partition().get(0, Object.class)).isEqualTo(42);
                assertThat(task.deletes()).hasSize(1);
                DeleteFile delete = task.deletes().get(0);
                assertThat(delete.location()).isEqualTo(historicalDelete.location());
                assertThat(delete.specId()).isEqualTo(historicalDelete.specId());
                assertThat(delete.partition().get(0, Object.class)).isEqualTo(42);
              });
    }

    parserContext =
        ParserContext.builder()
            .add("specsById", specsForSchema(table, promotedSchema))
            .add("caseSensitive", false)
            .build();

    try (CloseableIterable<FileScanTask> tasks = table.newScan().useRef("promoted").planFiles()) {
      List<FileScanTask> files = Lists.newArrayList(tasks);

      assertThat(files)
          .hasSize(2)
          .allSatisfy(
              task ->
                  assertThat(task.spec().partitionType().fields().get(0).type())
                      .isEqualTo(Types.LongType.get()));

      assertThat(files)
          .extracting(task -> task.file().partition().get(0, Object.class))
          .containsExactlyInAnyOrder(42L, 43L);

      FileScanTask originalTask =
          files.stream()
              .filter(task -> task.file().location().equals(originalFile.location()))
              .findFirst()
              .orElseThrow();

      assertThat(originalTask.deletes()).hasSize(1);
      DeleteFile delete = originalTask.deletes().get(0);
      assertThat(delete.location()).isEqualTo(historicalDelete.location());
      assertThat(delete.specId()).isEqualTo(historicalDelete.specId());
      assertThat(delete.partition().get(0, Object.class)).isEqualTo(42L);

      assertThat(files)
          .filteredOn(task -> task.file().location().equals(promotedFile.location()))
          .allMatch(task -> task.deletes().isEmpty());
    }
  }

  @ParameterizedTest
  @EnumSource(PlanningMode.class)
  void remoteScanPlanningWithTimeTravel(
      Function<TestPlanningBehavior.Builder, TestPlanningBehavior.Builder> planMode) {
    // Test server-side scan planning with time travel (snapshot-based queries)
    // Verify that snapshot IDs are correctly passed through the REST API
    // and that historical scans return the correct files and deletes
    configurePlanningBehavior(planMode);

    // Create table and add FILE_A (snapshot 1)
    Table table = restTableFor(restCatalog, "snapshot_scan_test");
    setParserContext(table);
    table.refresh();
    long snapshot1Id = table.currentSnapshot().snapshotId();

    // Add FILE_B (snapshot 2)
    table.newAppend().appendFile(FILE_B).commit();
    table.refresh();
    long snapshot2Id = table.currentSnapshot().snapshotId();
    assertThat(snapshot2Id).isNotEqualTo(snapshot1Id);

    // Add FILE_C and deletes (snapshots 3 and 4)
    table.newAppend().appendFile(FILE_C).commit();
    table.newRowDelta().addDeletes(FILE_A_DELETES).commit();
    table.refresh();
    long snapshot4Id = table.currentSnapshot().snapshotId();
    assertThat(snapshot4Id).isNotEqualTo(snapshot2Id);

    // Test 1: Scan at snapshot 1 (should only see FILE_A, no deletes)
    TableScan scan1 = table.newScan().useSnapshot(snapshot1Id);
    CloseableIterable<FileScanTask> iterable1 = scan1.planFiles();
    List<FileScanTask> tasks1 = Lists.newArrayList(iterable1);

    assertThat(tasks1).hasSize(1); // Only FILE_A exists at snapshot 1
    assertThat(tasks1.get(0).file().location()).isEqualTo(FILE_A.location());
    assertThat(tasks1.get(0).deletes()).isEmpty(); // No deletes at snapshot 1

    // Test 2: Scan at snapshot 2 (should see FILE_A and FILE_B, no deletes)
    TableScan scan2 = table.newScan().useSnapshot(snapshot2Id);
    CloseableIterable<FileScanTask> iterable2 = scan2.planFiles();
    List<FileScanTask> tasks2 = Lists.newArrayList(iterable2);

    assertThat(tasks2).hasSize(2); // FILE_A and FILE_B exist at snapshot 2
    assertThat(tasks2)
        .map(task -> task.file().location())
        .containsExactlyInAnyOrder(FILE_A.location(), FILE_B.location());
    assertThat(tasks2).allMatch(task -> task.deletes().isEmpty()); // No deletes at snapshot 2

    // Test 3: Scan at current snapshot (should see FILE_A, FILE_B, FILE_C, and FILE_A has deletes)
    TableScan scan3 = table.newScan().useSnapshot(snapshot4Id);
    CloseableIterable<FileScanTask> iterable3 = scan3.planFiles();
    List<FileScanTask> tasks3 = Lists.newArrayList(iterable3);

    assertThat(tasks3).hasSize(3); // All 3 data files exist at snapshot 4
    assertThat(tasks3)
        .map(task -> task.file().location())
        .containsExactlyInAnyOrder(FILE_A.location(), FILE_B.location(), FILE_C.location());

    // Verify FILE_A has deletes at snapshot 4
    FileScanTask fileATask =
        assertThat(tasks3)
            .filteredOn(task -> task.file().location().equals(FILE_A.location()))
            .first()
            .as("Expected FILE_A in scan tasks")
            .actual();
    assertThat(fileATask.deletes()).hasSize(1); // FILE_A_DELETES present at snapshot 4
    assertThat(fileATask.deletes().get(0).location()).isEqualTo(FILE_A_DELETES.location());

    // Verify FILE_B and FILE_C have no deletes at snapshot 4
    assertThat(tasks3)
        .filteredOn(
            task ->
                task.file().location().equals(FILE_B.location())
                    || task.file().location().equals(FILE_C.location()))
        .allMatch(task -> task.deletes().isEmpty());
  }

  @ParameterizedTest
  @EnumSource(PlanningMode.class)
  public void scanPlanningWithMultiplePartitionSpecs() throws IOException {
    configurePlanningBehavior(TestPlanningBehavior.Builder::synchronous);

    RESTTable table = restTableFor(restCatalog, "multiple_partition_specs");
    table.newFastAppend().appendFile(FILE_B).commit();

    // Evolve partition spec to bucket by id with 8 buckets instead of 16
    table.updateSpec().removeField("data_bucket").addField(Expressions.bucket("data", 8)).commit();

    // Create data file with new partition spec (spec-id=1)
    PartitionSpec newSpec = table.spec();
    assertThat(newSpec.specId()).isEqualTo(1);

    DataFile fileWithNewSpec =
        DataFiles.builder(newSpec)
            .withPath("/path/to/data-new-spec.parquet")
            .withFileSizeInBytes(10)
            .withPartitionPath("data_bucket_8=3") // 8-bucket partition
            .withRecordCount(2)
            .build();

    table.newFastAppend().appendFile(fileWithNewSpec).commit();
    setParserContext(table);

    // Scan table - should return all 3 files despite different partition specs
    try (CloseableIterable<FileScanTask> iterable = table.newScan().planFiles()) {
      List<FileScanTask> tasks = Lists.newArrayList(iterable);

      // Verify all 3 files are present
      assertThat(tasks).hasSize(3);
      assertThat(tasks)
          .map(task -> task.file().location())
          .containsExactlyInAnyOrder(
              FILE_A.location(), FILE_B.location(), fileWithNewSpec.location());

      // Verify files have correct partition spec IDs
      assertThat(tasks)
          .filteredOn(
              task ->
                  task.file().location().equals(FILE_A.location())
                      || task.file().location().equals(FILE_B.location()))
          .allMatch(task -> task.spec().specId() == 0);
      assertThat(tasks)
          .filteredOn(task -> task.file().location().equals(fileWithNewSpec.location()))
          .allMatch(task -> task.spec().specId() == 1);
    }
  }

  @Test
  void remoteScanPlanningWithFreshnessAwareLoading() throws IOException {
    TableIdentifier tableIdentifier = TableIdentifier.of(NS, "freshness_aware_loading_test");
    restTableFor(restCatalog, tableIdentifier.name());

    assertThat(restCatalog.sessionCatalog().tableCache().cache().estimatedSize()).isZero();

    // Table is cached with the first loadTable
    restCatalog.loadTable(tableIdentifier);
    assertThat(restCatalog.sessionCatalog().tableCache().cache().estimatedSize()).isOne();

    // Second loadTable is answered from cache
    Table table = restCatalog.loadTable(tableIdentifier);

    // Verify table is RESTTable and newScan() returns RESTTableScan
    restTableScanFor(table);
  }

  // ==================== useSnapshotSchema and Projection Tests ====================

  private PlanTableScanRequest captureLastPlanRequest() {
    ArgumentCaptor<HTTPRequest> captor = ArgumentCaptor.forClass(HTTPRequest.class);
    Mockito.verify(adapterForRESTServer, atLeastOnce())
        .execute(captor.capture(), any(), any(), any());
    return captor.getAllValues().stream()
        .filter(req -> req.body() instanceof PlanTableScanRequest)
        .map(req -> (PlanTableScanRequest) req.body())
        .reduce((first, second) -> second)
        .orElseThrow(() -> new AssertionError("No PlanTableScanRequest captured"));
  }

  @Test
  void useSnapshotSchemaSetCorrectlyForSnapshotAndBranchAndTag() throws IOException {
    configurePlanningBehavior(TestPlanningBehavior.Builder::synchronous);
    Table table = restTableFor(restCatalog, "use_snapshot_schema_test");
    setParserContext(table);

    table.newAppend().appendFile(FILE_B).commit();
    table.refresh();
    long snapshotId = table.currentSnapshot().snapshotId();

    // Create a tag and a branch pointing to the current snapshot
    table.manageSnapshots().createTag("test-tag", snapshotId).commit();
    table.manageSnapshots().createBranch("test-branch", snapshotId).commit();

    // Test 1: Scanning current snapshot without time travel should NOT set useSnapshotSchema
    try (CloseableIterable<FileScanTask> ignored = table.newScan().planFiles()) {
      PlanTableScanRequest request = captureLastPlanRequest();
      assertThat(request.useSnapshotSchema())
          .as("Default scan should not use snapshot schema")
          .isFalse();
    }

    // Test 2: useSnapshot() should set useSnapshotSchema=true
    try (CloseableIterable<FileScanTask> ignored =
        table.newScan().useSnapshot(snapshotId).planFiles()) {
      PlanTableScanRequest request = captureLastPlanRequest();
      assertThat(request.useSnapshotSchema())
          .as("useSnapshot() should set useSnapshotSchema=true")
          .isTrue();
    }

    // Test 3: useRef() with a tag should set useSnapshotSchema=true
    try (CloseableIterable<FileScanTask> ignored = table.newScan().useRef("test-tag").planFiles()) {
      PlanTableScanRequest request = captureLastPlanRequest();
      assertThat(request.useSnapshotSchema())
          .as("useRef() with a tag should set useSnapshotSchema=true")
          .isTrue();
    }

    // Test 4: useRef() with a branch should NOT set useSnapshotSchema
    try (CloseableIterable<FileScanTask> ignored =
        table.newScan().useRef("test-branch").planFiles()) {
      PlanTableScanRequest request = captureLastPlanRequest();
      assertThat(request.useSnapshotSchema())
          .as("useRef() with a branch should not use snapshot schema")
          .isFalse();
    }
  }

  @Test
  void selectWithNestedFieldsSendsFullyQualifiedNames() throws IOException {
    configurePlanningBehavior(TestPlanningBehavior.Builder::synchronous);

    Schema nestedSchema =
        new Schema(
            Types.NestedField.required(1, "id", Types.IntegerType.get()),
            Types.NestedField.required(
                2,
                "address",
                Types.StructType.of(
                    Types.NestedField.required(3, "city", Types.StringType.get()),
                    Types.NestedField.required(4, "zip", Types.StringType.get()))));

    restCatalog.createNamespace(NS);
    Table table =
        restCatalog
            .buildTable(TableIdentifier.of(NS, "nested_projection_test"), nestedSchema)
            .create();

    setParserContext(table);

    // Select a nested field — the server needs the fully qualified name "address.city"
    try (CloseableIterable<FileScanTask> ignored =
        table.newScan().select("address.city").planFiles()) {
      PlanTableScanRequest request = captureLastPlanRequest();
      assertThat(request.select())
          .as("Nested field projection should send fully qualified column names")
          .contains("address.city")
          .doesNotContain("address.zip");
    }
  }

  // ==================== Endpoint Support Tests ====================

  /** Helper class to hold catalog and adapter for endpoint support tests. */
  private static class CatalogWithAdapter {
    final RESTCatalog catalog;
    final RESTCatalogAdapter adapter;

    CatalogWithAdapter(RESTCatalog catalog, RESTCatalogAdapter adapter) {
      this.catalog = catalog;
      this.adapter = adapter;
    }
  }

  private CatalogWithAdapter catalogWithModes(String clientMode, String serverMode) {
    RESTCatalogAdapter adapter =
        Mockito.spy(
            new RESTCatalogAdapter(backendCatalog) {
              @Override
              public <T extends RESTResponse> T execute(
                  HTTPRequest request,
                  Class<T> responseType,
                  Consumer<ErrorResponse> errorHandler,
                  Consumer<Map<String, String>> responseHeaders) {
                T response = super.execute(request, responseType, errorHandler, responseHeaders);
                if (response instanceof LoadTableResponse && serverMode != null) {
                  return castResponse(
                      responseType, withPlanningMode((LoadTableResponse) response, serverMode));
                }

                return response;
              }
            });

    RESTCatalog catalog =
        new RESTCatalog(SessionCatalog.SessionContext.createEmpty(), (config) -> adapter);

    ImmutableMap.Builder<String, String> clientConfigBuilder =
        ImmutableMap.<String, String>builder()
            .put(CatalogProperties.FILE_IO_IMPL, "org.apache.iceberg.inmemory.InMemoryFileIO");

    if (clientMode != null) {
      clientConfigBuilder.put(RESTCatalogProperties.SCAN_PLANNING_MODE, clientMode);
    }

    catalog.initialize("test-scan-planning-modes", clientConfigBuilder.build());
    return new CatalogWithAdapter(catalog, adapter);
  }

  // Helper: Create base catalog endpoints (namespace and table operations)
  private List<Endpoint> baseCatalogEndpoints() {
    return ImmutableList.of(
        Endpoint.V1_CREATE_NAMESPACE,
        Endpoint.V1_LOAD_NAMESPACE,
        Endpoint.V1_LIST_TABLES,
        Endpoint.V1_CREATE_TABLE,
        Endpoint.V1_LOAD_TABLE,
        Endpoint.V1_UPDATE_TABLE);
  }

  // Helper: Create endpoint list with base + specified planning endpoints
  private List<Endpoint> endpointsWithPlanning(Endpoint... planningEndpoints) {
    return ImmutableList.<Endpoint>builder()
        .addAll(baseCatalogEndpoints())
        .add(planningEndpoints)
        .build();
  }

  // Helper: Create catalog with custom endpoint support and optional planning behavior
  private CatalogWithAdapter catalogWithEndpoints(
      List<Endpoint> endpoints, TestPlanningBehavior planningBehavior) {
    RESTCatalogAdapter adapter =
        Mockito.spy(
            new RESTCatalogAdapter(backendCatalog) {
              @Override
              public <T extends RESTResponse> T execute(
                  HTTPRequest request,
                  Class<T> responseType,
                  Consumer<ErrorResponse> errorHandler,
                  Consumer<Map<String, String>> responseHeaders) {
                if (ResourcePaths.config().equals(request.path())) {
                  return castResponse(
                      responseType, ConfigResponse.builder().withEndpoints(endpoints).build());
                }
                T response = super.execute(request, responseType, errorHandler, responseHeaders);

                // Add scan planning mode to table config for LoadTableResponse
                if (response instanceof LoadTableResponse) {
                  return castResponse(
                      responseType,
                      withPlanningMode(
                          (LoadTableResponse) response,
                          RESTCatalogProperties.ScanPlanningMode.SERVER.modeName()));
                }

                return response;
              }
            });

    if (planningBehavior != null) {
      adapter.setPlanningBehavior(planningBehavior);
    }

    RESTCatalog catalog =
        new RESTCatalog(SessionCatalog.SessionContext.createEmpty(), (config) -> adapter);
    catalog.initialize(
        "test",
        ImmutableMap.of(
            CatalogProperties.FILE_IO_IMPL,
            "org.apache.iceberg.inmemory.InMemoryFileIO",
            RESTCatalogProperties.SCAN_PLANNING_MODE,
            RESTCatalogProperties.ScanPlanningMode.SERVER.modeName()));
    return new CatalogWithAdapter(catalog, adapter);
  }

  /**
   * Catalog whose fetch-planning responses stay {@link PlanStatus#SUBMITTED} so client polling can
   * be tested. When {@code submittedFetchLimit} is null, every fetch stays submitted. Otherwise
   * only the first {@code submittedFetchLimit} fetches are overridden and later calls return the
   * real completed plan.
   */
  private CatalogWithAdapter catalogWithSubmittedPlanningResults(
      String catalogName,
      Map<String, String> extraProperties,
      AtomicInteger fetchAttempts,
      Integer submittedFetchLimit) {
    List<Endpoint> endpoints =
        endpointsWithPlanning(
            Endpoint.V1_SUBMIT_TABLE_SCAN_PLAN,
            Endpoint.V1_FETCH_TABLE_SCAN_PLAN,
            Endpoint.V1_CANCEL_TABLE_SCAN_PLAN,
            Endpoint.V1_FETCH_TABLE_SCAN_PLAN_TASKS);

    RESTCatalogAdapter adapter =
        Mockito.spy(
            new RESTCatalogAdapter(backendCatalog) {
              @Override
              public <T extends RESTResponse> T execute(
                  HTTPRequest request,
                  Class<T> responseType,
                  Consumer<ErrorResponse> errorHandler,
                  Consumer<Map<String, String>> responseHeaders,
                  ParserContext parserContext) {
                if (ResourcePaths.config().equals(request.path())) {
                  return castResponse(
                      responseType, ConfigResponse.builder().withEndpoints(endpoints).build());
                }
                T response =
                    super.execute(
                        request, responseType, errorHandler, responseHeaders, parserContext);
                if (response instanceof LoadTableResponse) {
                  return castResponse(
                      responseType,
                      withPlanningMode(
                          (LoadTableResponse) response,
                          RESTCatalogProperties.ScanPlanningMode.SERVER.modeName()));
                }

                if (response instanceof FetchPlanningResultResponse) {
                  int attempt = fetchAttempts == null ? 0 : fetchAttempts.incrementAndGet();
                  if (submittedFetchLimit == null || attempt <= submittedFetchLimit) {
                    return castResponse(
                        responseType,
                        FetchPlanningResultResponse.builder()
                            .withPlanStatus(PlanStatus.SUBMITTED)
                            .build());
                  }
                }

                return response;
              }
            });

    adapter.setPlanningBehavior(TestPlanningBehavior.builder().asynchronous().build());

    RESTCatalog catalog =
        new RESTCatalog(SessionCatalog.SessionContext.createEmpty(), (config) -> adapter);
    catalog.initialize(
        catalogName,
        ImmutableMap.<String, String>builder()
            .put(CatalogProperties.FILE_IO_IMPL, "org.apache.iceberg.inmemory.InMemoryFileIO")
            .put(
                RESTCatalogProperties.SCAN_PLANNING_MODE,
                RESTCatalogProperties.ScanPlanningMode.SERVER.modeName())
            .putAll(extraProperties)
            .build());
    return new CatalogWithAdapter(catalog, adapter);
  }

  @Test
  public void serverDoesNotSupportPlanningEndpoint() throws IOException {
    // Server requires server-side planning but doesn't support the endpoint - should fail
    CatalogWithAdapter catalogWithAdapter = catalogWithEndpoints(baseCatalogEndpoints(), null);
    RESTCatalog catalog = catalogWithAdapter.catalog;

    catalog.createNamespace(NS);
    assertThatThrownBy(
            () ->
                catalog.buildTable(TableIdentifier.of(NS, "no_planning_support"), SCHEMA).create())
        .isInstanceOf(IllegalStateException.class)
        .hasMessage(
            "Server requires server-side scan planning for table %s but does not support endpoint %s",
            TableIdentifier.of(NS, "no_planning_support"), Endpoint.V1_SUBMIT_TABLE_SCAN_PLAN);
  }

  @Test
  public void serverSupportsPlanningSyncOnlyNotAsync() {
    // Server supports submit (sync) but not fetch (async polling)
    // Use ASYNC planning to trigger SUBMITTED status, which will hit the Endpoint.check()
    CatalogWithAdapter catalogWithAdapter =
        catalogWithEndpoints(
            endpointsWithPlanning(
                Endpoint.V1_SUBMIT_TABLE_SCAN_PLAN, Endpoint.V1_FETCH_TABLE_SCAN_PLAN_TASKS),
            TestPlanningBehavior.builder().asynchronous().build());

    RESTCatalog catalog = catalogWithAdapter.catalog;
    RESTTable table = restTableFor(catalog, "async_not_supported");
    setParserContext(table);

    // Should fail with UnsupportedOperationException when trying to fetch async plan result
    // because V1_FETCH_TABLE_SCAN_PLAN endpoint is not supported
    assertThatThrownBy(restTableScanFor(table)::planFiles)
        .isInstanceOf(UnsupportedOperationException.class)
        .hasMessage("Server does not support endpoint: %s", Endpoint.V1_FETCH_TABLE_SCAN_PLAN);
  }

  @Test
  public void serverSupportsPlanningButNotPagination() {
    // Server supports planning but not task pagination endpoint
    // Use synchronousWithPagination (tasksPerPage=1) to trigger pagination, which will hit
    // Endpoint.check()
    CatalogWithAdapter catalogWithAdapter =
        catalogWithEndpoints(
            endpointsWithPlanning(
                Endpoint.V1_SUBMIT_TABLE_SCAN_PLAN,
                Endpoint.V1_FETCH_TABLE_SCAN_PLAN,
                Endpoint.V1_CANCEL_TABLE_SCAN_PLAN),
            TestPlanningBehavior.builder().synchronousWithPagination().build());

    RESTCatalog catalog = catalogWithAdapter.catalog;
    RESTTable table = restTableFor(catalog, "pagination_not_supported");
    table.newAppend().appendFile(FILE_B).commit();
    setParserContext(table);
    RESTTableScan scan = restTableScanFor(table);

    // Should fail with UnsupportedOperationException when trying to fetch paginated tasks
    // because V1_FETCH_TABLE_SCAN_PLAN_TASKS endpoint is not supported
    assertThatThrownBy(scan::planFiles)
        .isInstanceOf(UnsupportedOperationException.class)
        .hasMessage(
            "Server does not support endpoint: %s", Endpoint.V1_FETCH_TABLE_SCAN_PLAN_TASKS);
  }

  @Test
  public void serverSupportsPlanningButNotCancellation() throws IOException {
    // Server supports planning but not the cancel endpoint
    CatalogWithAdapter catalogWithAdapter =
        catalogWithEndpoints(
            endpointsWithPlanning(
                Endpoint.V1_SUBMIT_TABLE_SCAN_PLAN,
                Endpoint.V1_FETCH_TABLE_SCAN_PLAN,
                Endpoint.V1_FETCH_TABLE_SCAN_PLAN_TASKS),
            TestPlanningBehavior.builder().asynchronous().build());

    RESTCatalog catalog = catalogWithAdapter.catalog;
    RESTTable table = restTableFor(catalog, "cancellation_not_supported");
    setParserContext(table);
    RESTTableScan scan = restTableScanFor(table);

    // Get the iterable - this starts async planning
    CloseableIterable<FileScanTask> iterable = scan.planFiles();

    // Cancellation should not fail even though server doesn't support it
    // The client should handle this gracefully by returning false
    boolean cancelled = scan.cancelPlan();
    iterable.close();

    // Verify no exception was thrown - cancelPlan returns false when endpoint not supported
    assertThat(cancelled).isFalse();
  }

  @Test
  public void asyncPlanningRespectsConfigurablePollTimeout() {
    CatalogWithAdapter catalogWithAdapter =
        catalogWithSubmittedPlanningResults(
            "test-poll-timeout",
            ImmutableMap.of(RESTCatalogProperties.REST_SCAN_PLANNING_POLL_TIMEOUT_MS, "1"),
            null,
            null);

    RESTTable table = restTableFor(catalogWithAdapter.catalog, "poll_timeout_test");
    setParserContext(table);
    RESTTableScan scan = restTableScanFor(table);

    // With a 1ms timeout and a server that never completes, planFiles should fail
    assertThatThrownBy(scan::planFiles)
        .isInstanceOf(RemotePlanTimeoutException.class)
        .hasMessageContaining("did not complete within configured limits");
  }

  @Test
  public void asyncPlanningSucceedsWithCustomTimeout() {
    List<Endpoint> endpoints =
        endpointsWithPlanning(
            Endpoint.V1_SUBMIT_TABLE_SCAN_PLAN,
            Endpoint.V1_FETCH_TABLE_SCAN_PLAN,
            Endpoint.V1_CANCEL_TABLE_SCAN_PLAN,
            Endpoint.V1_FETCH_TABLE_SCAN_PLAN_TASKS);

    CatalogWithAdapter catalogWithAdapter =
        catalogWithEndpoints(endpoints, TestPlanningBehavior.builder().asynchronous().build());

    catalogWithAdapter.catalog.initialize(
        "test-custom-timeout",
        ImmutableMap.of(
            CatalogProperties.FILE_IO_IMPL,
            "org.apache.iceberg.inmemory.InMemoryFileIO",
            RESTCatalogProperties.SCAN_PLANNING_MODE,
            RESTCatalogProperties.ScanPlanningMode.SERVER.modeName(),
            RESTCatalogProperties.REST_SCAN_PLANNING_POLL_TIMEOUT_MS,
            "30000"));

    RESTTable table = restTableFor(catalogWithAdapter.catalog, "custom_timeout_success");
    setParserContext(table);
    assertThat(table.newScan().planFiles()).hasSize(1);
  }

  @Test
  public void asyncPlanningRejectsInvalidTimeout() {
    List<Endpoint> endpoints =
        endpointsWithPlanning(
            Endpoint.V1_SUBMIT_TABLE_SCAN_PLAN,
            Endpoint.V1_FETCH_TABLE_SCAN_PLAN,
            Endpoint.V1_CANCEL_TABLE_SCAN_PLAN,
            Endpoint.V1_FETCH_TABLE_SCAN_PLAN_TASKS);

    CatalogWithAdapter catalogWithAdapter =
        catalogWithEndpoints(endpoints, TestPlanningBehavior.builder().asynchronous().build());

    // re-initialize with an invalid timeout
    catalogWithAdapter.catalog.initialize(
        "test-invalid-timeout",
        ImmutableMap.of(
            CatalogProperties.FILE_IO_IMPL,
            "org.apache.iceberg.inmemory.InMemoryFileIO",
            RESTCatalogProperties.SCAN_PLANNING_MODE,
            RESTCatalogProperties.ScanPlanningMode.SERVER.modeName(),
            RESTCatalogProperties.REST_SCAN_PLANNING_POLL_TIMEOUT_MS,
            "-1"));

    RESTTable table = restTableFor(catalogWithAdapter.catalog, "invalid_timeout_test");
    setParserContext(table);
    RESTTableScan scan = restTableScanFor(table);

    assertThatThrownBy(scan::planFiles)
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("must be positive");
  }

  @Test
  public void asyncPlanningRespectsConfigurablePollRetries() {
    AtomicInteger fetchAttempts = new AtomicInteger();
    CatalogWithAdapter catalogWithAdapter =
        catalogWithSubmittedPlanningResults(
            "test-poll-retries",
            ImmutableMap.of(RESTCatalogProperties.REST_SCAN_PLANNING_POLL_NUM_RETRIES, "0"),
            fetchAttempts,
            null);

    RESTTable table = restTableFor(catalogWithAdapter.catalog, "poll_retries_test");
    setParserContext(table);
    RESTTableScan scan = restTableScanFor(table);

    // With 0 retries and a server that never completes, planFiles should fail after one attempt
    assertThatThrownBy(scan::planFiles)
        .isInstanceOf(RemotePlanTimeoutException.class)
        .hasMessageContaining("did not complete within configured limits")
        .hasMessageContaining("maxRetries=0");
    assertThat(fetchAttempts).hasValue(1);
  }

  @Test
  public void asyncPlanningSucceedsWithCustomRetries() {
    // Keep the plan SUBMITTED for the first two fetches so planning only completes because more
    // than one retry is allowed. A retry count of 1 would exhaust the budget before the third
    // fetch.
    int submittedResponses = 2;
    AtomicInteger fetchAttempts = new AtomicInteger();
    CatalogWithAdapter catalogWithAdapter =
        catalogWithSubmittedPlanningResults(
            "test-custom-retries",
            ImmutableMap.of(RESTCatalogProperties.REST_SCAN_PLANNING_POLL_NUM_RETRIES, "2"),
            fetchAttempts,
            submittedResponses);

    RESTTable table = restTableFor(catalogWithAdapter.catalog, "custom_retries_success");
    setParserContext(table);

    assertThat(table.newScan().planFiles()).hasSize(1);
    // initial fetch plus retries: two SUBMITTED responses followed by a completed one
    assertThat(fetchAttempts).hasValue(submittedResponses + 1);
  }

  @Test
  public void asyncPlanningRejectsInvalidRetries() {
    List<Endpoint> endpoints =
        endpointsWithPlanning(
            Endpoint.V1_SUBMIT_TABLE_SCAN_PLAN,
            Endpoint.V1_FETCH_TABLE_SCAN_PLAN,
            Endpoint.V1_CANCEL_TABLE_SCAN_PLAN,
            Endpoint.V1_FETCH_TABLE_SCAN_PLAN_TASKS);

    CatalogWithAdapter catalogWithAdapter =
        catalogWithEndpoints(endpoints, TestPlanningBehavior.builder().asynchronous().build());

    // re-initialize with an invalid retry count
    catalogWithAdapter.catalog.initialize(
        "test-invalid-retries",
        ImmutableMap.of(
            CatalogProperties.FILE_IO_IMPL,
            "org.apache.iceberg.inmemory.InMemoryFileIO",
            RESTCatalogProperties.SCAN_PLANNING_MODE,
            RESTCatalogProperties.ScanPlanningMode.SERVER.modeName(),
            RESTCatalogProperties.REST_SCAN_PLANNING_POLL_NUM_RETRIES,
            "-1"));

    RESTTable table = restTableFor(catalogWithAdapter.catalog, "invalid_retries_test");
    setParserContext(table);
    RESTTableScan scan = restTableScanFor(table);

    assertThatThrownBy(scan::planFiles)
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage(
            "Invalid value for rest-scan-planning.poll-num-retries: -1 (must be non-negative)");
  }

  @ParameterizedTest
  @EnumSource(PlanningMode.class)
  public void planningFailsWithServerError(
      Function<TestPlanningBehavior.Builder, TestPlanningBehavior.Builder> planMode) {
    ErrorResponse serverError =
        ErrorResponse.builder()
            .withMessage("table too large to plan")
            .withType("IllegalStateException")
            .responseCode(500)
            .build();

    TestPlanningBehavior behavior = planMode.apply(TestPlanningBehavior.builder()).build();
    CatalogWithAdapter catalogWithAdapter =
        catalogThatFailsPlanning(serverError, behavior, "test-planning-failed");

    RESTTable table = restTableFor(catalogWithAdapter.catalog, "planning_failed_test");
    setParserContext(table);
    RESTTableScan scan = restTableScanFor(table);

    assertThatThrownBy(scan::planFiles)
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("Remote scan planning failed")
        .hasMessageContaining(serverError.type())
        .hasMessageContaining("code=" + serverError.code())
        .hasMessageContaining(serverError.message());
  }

  @ParameterizedTest
  @EnumSource(PlanningMode.class)
  public void planningFailsWithoutServerErrorIsStillSurfaced(
      Function<TestPlanningBehavior.Builder, TestPlanningBehavior.Builder> planMode) {
    // Spec requires an error payload with a FAILED status; if a server violates that,
    // the client must still surface a meaningful failure rather than throw on top of it.
    TestPlanningBehavior behavior = planMode.apply(TestPlanningBehavior.builder()).build();
    CatalogWithAdapter catalogWithAdapter =
        catalogThatFailsPlanning(null, behavior, "test-planning-failed-no-error");

    RESTTable table = restTableFor(catalogWithAdapter.catalog, "planning_failed_no_error_test");
    setParserContext(table);
    RESTTableScan scan = restTableScanFor(table);

    assertThatThrownBy(scan::planFiles)
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("Remote scan planning failed")
        .hasMessageContaining("unknown")
        .hasMessageContaining("code=0");
  }

  private CatalogWithAdapter catalogThatFailsPlanning(
      ErrorResponse serverError, TestPlanningBehavior behavior, String catalogName) {
    List<Endpoint> endpoints =
        endpointsWithPlanning(
            Endpoint.V1_SUBMIT_TABLE_SCAN_PLAN,
            Endpoint.V1_FETCH_TABLE_SCAN_PLAN,
            Endpoint.V1_CANCEL_TABLE_SCAN_PLAN,
            Endpoint.V1_FETCH_TABLE_SCAN_PLAN_TASKS);

    RESTCatalogAdapter adapter =
        Mockito.spy(
            new RESTCatalogAdapter(backendCatalog) {
              @Override
              public <T extends RESTResponse> T execute(
                  HTTPRequest request,
                  Class<T> responseType,
                  Consumer<ErrorResponse> errorHandler,
                  Consumer<Map<String, String>> responseHeaders,
                  ParserContext parserContext) {
                if (ResourcePaths.config().equals(request.path())) {
                  return castResponse(
                      responseType, ConfigResponse.builder().withEndpoints(endpoints).build());
                }
                T response =
                    super.execute(
                        request, responseType, errorHandler, responseHeaders, parserContext);
                if (response instanceof LoadTableResponse) {
                  return castResponse(
                      responseType,
                      withPlanningMode(
                          (LoadTableResponse) response,
                          RESTCatalogProperties.ScanPlanningMode.SERVER.modeName()));
                }
                // Leave SUBMITTED untouched so async mode polls and hits the fetch below.
                if (response instanceof PlanTableScanResponse planResp
                    && planResp.planStatus() == PlanStatus.COMPLETED) {
                  return castResponse(
                      responseType,
                      planResp.toBuilder()
                          .withPlanStatus(PlanStatus.FAILED)
                          .withErrorResponse(serverError)
                          .withPlanId(null)
                          .withFileScanTasks(null)
                          .withPlanTasks(null)
                          .build());
                }
                if (response instanceof FetchPlanningResultResponse) {
                  return castResponse(
                      responseType,
                      FetchPlanningResultResponse.builder()
                          .withPlanStatus(PlanStatus.FAILED)
                          .withErrorResponse(serverError)
                          .build());
                }
                return response;
              }
            });

    adapter.setPlanningBehavior(behavior);

    RESTCatalog catalog =
        new RESTCatalog(SessionCatalog.SessionContext.createEmpty(), (config) -> adapter);
    catalog.initialize(
        catalogName,
        ImmutableMap.of(
            CatalogProperties.FILE_IO_IMPL,
            "org.apache.iceberg.inmemory.InMemoryFileIO",
            RESTCatalogProperties.SCAN_PLANNING_MODE,
            RESTCatalogProperties.ScanPlanningMode.SERVER.modeName()));
    return new CatalogWithAdapter(catalog, adapter);
  }

  @ParameterizedTest
  @EnumSource(PlanningMode.class)
  void fileIOForRemotePlanningIsPropagated(
      Function<TestPlanningBehavior.Builder, TestPlanningBehavior.Builder> planMode) {
    RemoteSigningConfig remoteSigningConfig =
        ImmutableRemoteSigningConfig.builder()
            .putProperties("signing-key", "signing-value")
            .build();
    RESTCatalogAdapter adapter =
        Mockito.spy(
            new RESTCatalogAdapter(backendCatalog) {
              @Override
              public <T extends RESTResponse> T execute(
                  HTTPRequest request,
                  Class<T> responseType,
                  Consumer<ErrorResponse> errorHandler,
                  Consumer<Map<String, String>> responseHeaders,
                  ParserContext parserContext) {
                T response =
                    super.execute(
                        request, responseType, errorHandler, responseHeaders, parserContext);
                if (response instanceof LoadTableResponse loadTableResponse) {
                  return castResponse(
                      responseType,
                      LoadTableResponse.builder()
                          .withTableMetadata(loadTableResponse.tableMetadata())
                          .addAllConfig(loadTableResponse.config())
                          .addAllCredentials(loadTableResponse.credentials())
                          .addConfig(
                              CatalogProperties.FILE_IO_IMPL,
                              CredentialRecordingFileIO.class.getName())
                          .withRemoteSigningConfig(remoteSigningConfig)
                          .build());
                }

                return maybeAddStorageCredential(response);
              }
            });

    adapter.setPlanningBehavior(planMode.apply(TestPlanningBehavior.builder()).build());

    RESTCatalog catalog =
        new RESTCatalog(SessionCatalog.SessionContext.createEmpty(), (config) -> adapter);
    catalog.initialize(
        "test",
        ImmutableMap.of(
            CatalogProperties.FILE_IO_IMPL,
            "org.apache.iceberg.inmemory.InMemoryFileIO",
            RESTCatalogProperties.SCAN_PLANNING_MODE,
            RESTCatalogProperties.ScanPlanningMode.SERVER.modeName()));

    Table table = restTableFor(catalog, "file_io_propagation");

    assertThat(table.io().properties()).doesNotContainKey(RESTCatalogProperties.REST_SCAN_PLAN_ID);

    TableScan tableScan = table.newScan();
    assertThatThrownBy(() -> tableScan.fileIO().get())
        .isInstanceOf(IllegalStateException.class)
        .hasMessage("FileIO is not available: planFiles() must be called first");

    // make sure remote scan planning is called and FileIO gets the planId
    assertThat(tableScan.planFiles()).hasSize(1);
    assertThat(table.io().properties()).doesNotContainKey(RESTCatalogProperties.REST_SCAN_PLAN_ID);
    assertThat(tableScan.fileIO().get().properties())
        .containsAllEntriesOf(table.io().properties())
        .containsKey(RESTCatalogProperties.REMOTE_SIGNING_ENDPOINT)
        .containsEntry(
            RESTCatalogProperties.REMOTE_SIGNING_CONFIG,
            RemoteSigningConfigParser.toJson(remoteSigningConfig))
        .containsKey(RESTCatalogProperties.REST_SCAN_PLAN_ID);
    assertPlanStorageCredential(tableScan.fileIO().get());
    String planId =
        tableScan.fileIO().get().properties().get(RESTCatalogProperties.REST_SCAN_PLAN_ID);

    TableScan newScan = table.newScan();
    assertThatThrownBy(() -> newScan.fileIO().get())
        .isInstanceOf(IllegalStateException.class)
        .hasMessage("FileIO is not available: planFiles() must be called first");

    // make sure remote scan planning is called and FileIO gets the planId
    assertThat(newScan.planFiles()).hasSize(1);
    assertThat(table.io().properties()).doesNotContainKey(RESTCatalogProperties.REST_SCAN_PLAN_ID);

    // make sure planIds are different for each scan
    assertThat(newScan.fileIO().get().properties())
        .containsKey(RESTCatalogProperties.REST_SCAN_PLAN_ID);
    assertThat(newScan.fileIO().get().properties().get(RESTCatalogProperties.REST_SCAN_PLAN_ID))
        .isNotEqualTo(planId);
  }

  @ParameterizedTest
  @EnumSource(PlanningMode.class)
  void ioBuilderBuildsFileIOForRemotePlanning(
      Function<TestPlanningBehavior.Builder, TestPlanningBehavior.Builder> planMode) {
    RESTCatalogAdapter adapter =
        Mockito.spy(
            new RESTCatalogAdapter(backendCatalog) {
              @Override
              public <T extends RESTResponse> T execute(
                  HTTPRequest request,
                  Class<T> responseType,
                  Consumer<ErrorResponse> errorHandler,
                  Consumer<Map<String, String>> responseHeaders,
                  ParserContext parserContext) {
                T response =
                    super.execute(
                        request, responseType, errorHandler, responseHeaders, parserContext);
                if (response instanceof LoadTableResponse loadTableResponse) {
                  return castResponse(
                      responseType,
                      LoadTableResponse.builder()
                          .withTableMetadata(loadTableResponse.tableMetadata())
                          .addAllConfig(loadTableResponse.config())
                          .addAllCredentials(loadTableResponse.credentials())
                          .addConfig("table-config-key", "table-config-value")
                          .build());
                }

                return maybeAddStorageCredential(response);
              }
            });

    adapter.setPlanningBehavior(planMode.apply(TestPlanningBehavior.builder()).build());

    SessionCatalog.SessionContext userContext =
        new SessionCatalog.SessionContext("scan-session", "scan-user", Map.of(), Map.of());
    List<SessionCatalog.SessionContext> ioBuilderContexts = Lists.newCopyOnWriteArrayList();
    List<Map<String, String>> ioBuilderProperties = Lists.newCopyOnWriteArrayList();
    RESTCatalog catalog =
        new RESTCatalog(userContext, (config) -> adapter) {
          @Override
          protected RESTSessionCatalog newSessionCatalog(
              Function<Map<String, String>, RESTClient> clientBuilder) {
            return new RESTSessionCatalog(
                clientBuilder,
                (context, properties) -> {
                  ioBuilderContexts.add(context);
                  ioBuilderProperties.add(properties);
                  return CatalogUtil.loadFileIO(
                      CredentialRecordingFileIO.class.getName(), properties, null);
                });
          }
        };
    catalog.initialize(
        "test",
        ImmutableMap.of(
            RESTCatalogProperties.SCAN_PLANNING_MODE,
            RESTCatalogProperties.ScanPlanningMode.SERVER.modeName()));

    Table table = restTableFor(catalog, "io_builder_remote_planning");
    Map<String, String> tableFileIOProperties = table.io().properties();
    assertThat(tableFileIOProperties).containsEntry("table-config-key", "table-config-value");

    TableScan tableScan = table.newScan();
    assertThat(tableScan.planFiles()).hasSize(1);

    Map<String, String> scanFileIOProperties =
        ioBuilderProperties.get(ioBuilderProperties.size() - 1);
    assertThat(ioBuilderContexts.get(ioBuilderContexts.size() - 1)).isSameAs(userContext);
    assertThat(tableScan.fileIO().get().properties()).isEqualTo(scanFileIOProperties);
    assertThat(scanFileIOProperties)
        .containsAllEntriesOf(tableFileIOProperties)
        .containsKey(RESTCatalogProperties.REST_SCAN_PLAN_ID);
    assertPlanStorageCredential(tableScan.fileIO().get());
  }

  @Test
  void failedPlanningDoesNotCloseFileIOSharedWithTable() {
    AtomicBoolean failPlanning = new AtomicBoolean(false);
    RESTCatalogAdapter adapter =
        new RESTCatalogAdapter(backendCatalog) {
          @Override
          public <T extends RESTResponse> T execute(
              HTTPRequest request,
              Class<T> responseType,
              Consumer<ErrorResponse> errorHandler,
              Consumer<Map<String, String>> responseHeaders,
              ParserContext parserContext) {
            T response =
                super.execute(request, responseType, errorHandler, responseHeaders, parserContext);
            if (failPlanning.get() && response instanceof FetchPlanningResultResponse) {
              return castResponse(
                  responseType,
                  FetchPlanningResultResponse.builder().withPlanStatus(PlanStatus.FAILED).build());
            }

            return maybeAddStorageCredential(response);
          }
        };
    adapter.setPlanningBehavior(TestPlanningBehavior.builder().asynchronous().build());

    FileIO sharedIO = Mockito.spy(new InMemoryFileIO());
    RESTCatalog catalog =
        new RESTCatalog(SessionCatalog.SessionContext.createEmpty(), (config) -> adapter) {
          @Override
          protected RESTSessionCatalog newSessionCatalog(
              Function<Map<String, String>, RESTClient> clientBuilder) {
            return new RESTSessionCatalog(clientBuilder, (context, properties) -> sharedIO);
          }
        };
    catalog.initialize(
        "test",
        ImmutableMap.of(
            RESTCatalogProperties.SCAN_PLANNING_MODE,
            RESTCatalogProperties.ScanPlanningMode.SERVER.modeName()));

    Table table = restTableFor(catalog, "shared_file_io");
    TableScan tableScan = table.newScan();
    assertThat(tableScan.planFiles()).hasSize(1);
    assertThat(tableScan.fileIO().get()).isSameAs(table.io());

    failPlanning.set(true);
    assertThatThrownBy(tableScan::planFiles)
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("Remote scan planning failed");

    // FileIO instances are closed asynchronously on the common pool
    assertThat(ForkJoinPool.commonPool().awaitQuiescence(5, TimeUnit.SECONDS)).isTrue();
    Mockito.verify(sharedIO, Mockito.never()).close();
  }

  private static void assertPlanStorageCredential(FileIO io) {
    assertThat(io).isInstanceOf(CredentialRecordingFileIO.class);
    assertThat(((CredentialRecordingFileIO) io).credentials())
        .singleElement()
        .satisfies(
            credential -> {
              assertThat(credential.prefix()).isEqualTo("dummy");
              assertThat(credential.config()).containsEntry("dummyKey", "dummyVal");
            });
  }

  public static class CredentialRecordingFileIO extends InMemoryFileIO
      implements SupportsStorageCredentials {
    private List<StorageCredential> storageCredentials = ImmutableList.of();

    @Override
    public void setCredentials(List<StorageCredential> credentials) {
      this.storageCredentials = credentials;
    }

    @Override
    public List<StorageCredential> credentials() {
      return storageCredentials;
    }
  }

  @SuppressWarnings("unchecked")
  private <T extends RESTResponse> T maybeAddStorageCredential(T response) {
    if (response instanceof PlanTableScanResponse resp
        && PlanStatus.COMPLETED == resp.planStatus()) {
      return (T)
          resp.toBuilder()
              .withCredentials(
                  ImmutableList.of(
                      ImmutableCredential.builder()
                          .prefix("dummy")
                          .putConfig("dummyKey", "dummyVal")
                          .build()))
              .build();
    } else if (response instanceof FetchPlanningResultResponse resp
        && PlanStatus.COMPLETED == resp.planStatus()) {
      return (T)
          resp.toBuilder()
              .withCredentials(
                  ImmutableList.of(
                      ImmutableCredential.builder()
                          .prefix("dummy")
                          .putConfig("dummyKey", "dummyVal")
                          .build()))
              .build();
    }

    return response;
  }

  @Test
  public void serverConfigTakesPrecedenceOnMismatch() {
    // Client=SERVER, Server=CLIENT
    CatalogWithAdapter catalogWithAdapter1 =
        catalogWithModes(
            RESTCatalogProperties.ScanPlanningMode.SERVER.modeName(),
            RESTCatalogProperties.ScanPlanningMode.CLIENT.modeName());
    catalogWithAdapter1.catalog.createNamespace(NS);

    Table table1 =
        catalogWithAdapter1
            .catalog
            .buildTable(TableIdentifier.of(NS, "mismatch_test"), SCHEMA)
            .create();

    assertThat(table1).isNotInstanceOf(RESTTable.class).isInstanceOf(BaseTable.class);

    // Client=CLIENT, Server=SERVER
    CatalogWithAdapter catalogWithAdapter2 =
        catalogWithModes(
            RESTCatalogProperties.ScanPlanningMode.CLIENT.modeName(),
            RESTCatalogProperties.ScanPlanningMode.SERVER.modeName());

    Table table2 =
        catalogWithAdapter2
            .catalog
            .buildTable(TableIdentifier.of(NS, "client_override_rejected_test"), SCHEMA)
            .create();

    assertThat(table2).isInstanceOf(RESTTable.class);
  }

  @Test
  public void clientExplicitlyRequestsClientSidePlanning() {
    CatalogWithAdapter catalogWithAdapter =
        catalogWithModes(
            RESTCatalogProperties.ScanPlanningMode.CLIENT.modeName(),
            RESTCatalogProperties.ScanPlanningMode.CLIENT.modeName());
    catalogWithAdapter.catalog.createNamespace(NS);

    Table table =
        catalogWithAdapter
            .catalog
            .buildTable(TableIdentifier.of(NS, "client_explicit_test"), SCHEMA)
            .create();

    assertThat(table).isNotInstanceOf(RESTTable.class).isInstanceOf(BaseTable.class);
  }

  @Test
  public void clientRequestsClientAndServerReturnsNothing() {
    CatalogWithAdapter catalogWithAdapter =
        catalogWithModes(RESTCatalogProperties.ScanPlanningMode.CLIENT.modeName(), null);
    catalogWithAdapter.catalog.createNamespace(NS);

    Table table =
        catalogWithAdapter
            .catalog
            .buildTable(TableIdentifier.of(NS, "client_server_null_test"), SCHEMA)
            .create();

    assertThat(table).isNotInstanceOf(RESTTable.class);
    assertThat(table).isInstanceOf(BaseTable.class);
  }

  @Test
  public void defaultPlanningModeWhenNoneSpecified() {
    CatalogWithAdapter catalogWithAdapter = catalogWithModes(null, null);
    catalogWithAdapter.catalog.createNamespace(NS);

    Table table =
        catalogWithAdapter
            .catalog
            .buildTable(TableIdentifier.of(NS, "default_mode_test"), SCHEMA)
            .create();

    assertThat(table).isNotInstanceOf(RESTTable.class).isInstanceOf(BaseTable.class);
  }

  @Test
  public void invalidPlanningModeConfiguredForClient() {
    assertThatThrownBy(
            () ->
                catalogWithModes(
                    "invalid_mode", RESTCatalogProperties.ScanPlanningMode.CLIENT.modeName()))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("Invalid scan planning mode: invalid_mode");
  }

  @Test
  public void invalidPlanningModeConfiguredForServer() {
    CatalogWithAdapter catalogWithAdapter =
        catalogWithModes(RESTCatalogProperties.ScanPlanningMode.CLIENT.modeName(), "invalid_mode");
    catalogWithAdapter.catalog.createNamespace(NS);

    assertThatThrownBy(
            () ->
                catalogWithAdapter
                    .catalog
                    .buildTable(TableIdentifier.of(NS, "invalid_server_mode_test"), SCHEMA)
                    .create())
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("Invalid scan planning mode: invalid_mode");
  }

  @ParameterizedTest
  @ValueSource(
      strings = {"client", "CLIENT", "Client", "cLiEnT", "server", "SERVER", "Server", "sErVeR"})
  public void planningModeWithDifferentCasesOnClient(String planningMode) {
    CatalogWithAdapter catalogWithAdapter = catalogWithModes(planningMode, null);
    catalogWithAdapter.catalog.createNamespace(NS);

    Table table =
        catalogWithAdapter
            .catalog
            .buildTable(TableIdentifier.of(NS, "client_case_test_" + planningMode), SCHEMA)
            .create();

    verifyTableTypeForPlanningMode(planningMode, table);
  }

  @ParameterizedTest
  @ValueSource(
      strings = {"client", "CLIENT", "Client", "cLiEnT", "server", "SERVER", "Server", "sErVeR"})
  public void planningModeWithDifferentCasesOnServer(String serverMode) {
    CatalogWithAdapter catalogWithAdapter = catalogWithModes(null, serverMode);
    catalogWithAdapter.catalog.createNamespace(NS);

    Table table =
        catalogWithAdapter
            .catalog
            .buildTable(TableIdentifier.of(NS, "server_case_test_" + serverMode), SCHEMA)
            .create();

    verifyTableTypeForPlanningMode(serverMode, table);
  }

  private void verifyTableTypeForPlanningMode(String planingMode, Table table) {
    if (planingMode.equalsIgnoreCase("client")) {
      assertThat(table).isNotInstanceOf(RESTTable.class).isInstanceOf(BaseTable.class);
    } else {
      assertThat(table).isInstanceOf(RESTTable.class);
    }
  }

  @ParameterizedTest
  @EnumSource(PlanningMode.class)
  void remoteScanPlanningWithFractionalFloatPromotion(
      Function<TestPlanningBehavior.Builder, TestPlanningBehavior.Builder> planMode)
      throws IOException {
    configurePlanningBehavior(builder -> planMode.apply(builder).tasksPerPage(1));

    Schema schema =
        new Schema(
            Types.NestedField.required(1, "id", Types.LongType.get()),
            Types.NestedField.required(2, "p", Types.FloatType.get()));

    PartitionSpec spec = PartitionSpec.builderFor(schema).identity("p").build();

    restCatalog.createNamespace(NS);
    Table table =
        restCatalog
            .buildTable(TableIdentifier.of(NS, "fractional_float_promotion"), schema)
            .withPartitionSpec(spec)
            .create();

    table
        .newAppend()
        .appendFile(
            DataFiles.builder(table.spec())
                .withPath("/path/to/first.parquet")
                .withFileSizeInBytes(100)
                .withRecordCount(1)
                .withPartitionPath("p=1.1")
                .build())
        .appendFile(
            DataFiles.builder(table.spec())
                .withPath("/path/to/second.parquet")
                .withFileSizeInBytes(100)
                .withRecordCount(1)
                .withPartitionPath("p=2.2")
                .build())
        .commit();

    long snapshotId = table.currentSnapshot().snapshotId();
    table.manageSnapshots().createBranch("dev", snapshotId).commit();
    table.updateSchema().updateColumn("p", Types.DoubleType.get()).commit();

    parserContext =
        ParserContext.builder()
            .add("specsById", specsForSchema(table, table.schema()))
            .add("caseSensitive", false)
            .build();

    try (CloseableIterable<FileScanTask> tasks = table.newScan().useRef("dev").planFiles()) {
      List<FileScanTask> files = Lists.newArrayList(tasks);

      assertThat(files)
          .hasSize(2)
          .allSatisfy(
              task ->
                  assertThat(task.spec().partitionType().fields().get(0).type())
                      .isEqualTo(Types.DoubleType.get()));

      assertThat(files)
          .extracting(task -> task.file().partition().get(0, Object.class))
          .containsExactlyInAnyOrder((double) 1.1f, (double) 2.2f);
    }
  }

  private static java.util.Map<Integer, PartitionSpec> specsForSchema(Table table, Schema schema) {
    java.util.Map<Integer, PartitionSpec> specs = new java.util.HashMap<>(table.specs());
    specs.replaceAll((id, spec) -> spec.toUnbound().bind(schema, true));
    return specs;
  }
}
