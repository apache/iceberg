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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import java.time.Duration;
import java.util.List;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.NoSuchPlanIdException;
import org.apache.iceberg.exceptions.NoSuchPlanTaskException;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.rest.requests.FetchScanTasksRequest;
import org.apache.iceberg.rest.requests.PlanTableScanRequest;
import org.apache.iceberg.rest.responses.FetchPlanningResultResponse;
import org.apache.iceberg.rest.responses.FetchScanTasksResponse;
import org.apache.iceberg.rest.responses.PlanTableScanResponse;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Checks that the in-memory scan planning state used by {@link CatalogHandlers} is released once
 * the client has received every plan task, without requiring a call to cancelPlanning.
 */
public class TestInMemoryPlanningStateRelease {
  private static final Schema SCHEMA =
      new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get()));
  private static final TableIdentifier IDENT = TableIdentifier.of(Namespace.of("ns"), "tbl");
  private static final int NUM_FILES = 5;

  private InMemoryCatalog catalog;

  @BeforeEach
  public void before() {
    CatalogHandlers.clearPlanningState();
    catalog = new InMemoryCatalog();
    catalog.initialize("test", ImmutableMap.of());
    catalog.createNamespace(IDENT.namespace());
    Table table = catalog.createTable(IDENT, SCHEMA, PartitionSpec.unpartitioned());
    for (int i = 0; i < NUM_FILES; i++) {
      DataFile file =
          DataFiles.builder(PartitionSpec.unpartitioned())
              .withPath("/path/to/data-" + i + ".parquet")
              .withFileSizeInBytes(10)
              .withRecordCount(1)
              .build();
      table.newAppend().appendFile(file).commit();
    }
  }

  @AfterEach
  public void after() {
    CatalogHandlers.clearPlanningState();
  }

  @Test
  public void syncPlanReleasesStateAfterAllPlanTasksAreFetched() {
    PlanTableScanResponse response =
        CatalogHandlers.planTableScan(
            catalog, IDENT, PlanTableScanRequest.builder().build(), scan -> false, scan -> 1);

    int fetched = response.fileScanTasks().size();
    List<String> planTasks = response.planTasks();
    String lastPlanTask = null;
    while (planTasks != null && !planTasks.isEmpty()) {
      lastPlanTask = planTasks.get(0);
      FetchScanTasksResponse fetch =
          CatalogHandlers.fetchScanTasks(catalog, IDENT, new FetchScanTasksRequest(lastPlanTask));
      fetched += fetch.fileScanTasks().size();
      planTasks = fetch.planTasks();
    }

    assertThat(fetched).isEqualTo(NUM_FILES);
    assertThat(InMemoryPlanningState.getInstance().planTaskCount()).isZero();

    String fetchedTask = lastPlanTask;
    assertThatThrownBy(
            () ->
                CatalogHandlers.fetchScanTasks(
                    catalog, IDENT, new FetchScanTasksRequest(fetchedTask)))
        .isInstanceOf(NoSuchPlanTaskException.class)
        .hasMessage("Could not find tasks for plan task %s", fetchedTask);
  }

  @Test
  public void syncPlanWithSinglePlanTaskKeepsNoState() {
    PlanTableScanResponse response =
        CatalogHandlers.planTableScan(
            catalog,
            IDENT,
            PlanTableScanRequest.builder().build(),
            scan -> false,
            scan -> NUM_FILES);

    assertThat(response.fileScanTasks()).hasSize(NUM_FILES);
    assertThat(response.planTasks()).isNullOrEmpty();
    assertThat(InMemoryPlanningState.getInstance().planTaskCount()).isZero();
  }

  @Test
  public void asyncPlanReleasesStateAfterAllPlanTasksAreFetched() {
    PlanTableScanResponse response =
        CatalogHandlers.planTableScan(
            catalog, IDENT, PlanTableScanRequest.builder().build(), scan -> true, scan -> 1);
    String planId = response.planId();

    FetchPlanningResultResponse result =
        await()
            .atMost(Duration.ofSeconds(10))
            .until(
                () -> CatalogHandlers.fetchPlanningResult(catalog, IDENT, planId),
                r -> r.planStatus() == PlanStatus.COMPLETED);

    // polling a completed plan again returns the same result, so the call can be retried
    FetchPlanningResultResponse retried =
        CatalogHandlers.fetchPlanningResult(catalog, IDENT, planId);
    assertThat(retried.planStatus()).isEqualTo(PlanStatus.COMPLETED);
    assertThat(retried.fileScanTasks()).hasSameSizeAs(result.fileScanTasks());
    assertThat(retried.planTasks()).isEqualTo(result.planTasks());

    int fetched = result.fileScanTasks().size();
    List<String> planTasks = result.planTasks();
    while (planTasks != null && !planTasks.isEmpty()) {
      FetchScanTasksResponse fetch =
          CatalogHandlers.fetchScanTasks(
              catalog, IDENT, new FetchScanTasksRequest(planTasks.get(0)));
      fetched += fetch.fileScanTasks().size();
      planTasks = fetch.planTasks();
    }

    assertThat(fetched).isEqualTo(NUM_FILES);
    assertThat(InMemoryPlanningState.getInstance().planTaskCount()).isZero();
    assertThat(InMemoryPlanningState.getInstance().asyncPlanCount()).isZero();
    assertThatThrownBy(() -> CatalogHandlers.fetchPlanningResult(catalog, IDENT, planId))
        .isInstanceOf(NoSuchPlanIdException.class)
        .hasMessage("Cannot find plan with id %s", planId);
  }

  @Test
  public void cancelStillReleasesUnfetchedPlanTasks() {
    PlanTableScanResponse response =
        CatalogHandlers.planTableScan(
            catalog, IDENT, PlanTableScanRequest.builder().build(), scan -> false, scan -> 1);
    assertThat(response.planTasks()).isNotEmpty();
    assertThat(InMemoryPlanningState.getInstance().planTaskCount()).isEqualTo(NUM_FILES - 1);

    CatalogHandlers.cancelPlanTableScan(response.planId());

    assertThat(InMemoryPlanningState.getInstance().planTaskCount()).isZero();
  }
}
