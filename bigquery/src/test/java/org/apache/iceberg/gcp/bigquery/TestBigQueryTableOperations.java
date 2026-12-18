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
package org.apache.iceberg.gcp.bigquery;

import static org.apache.iceberg.BaseMetastoreTableOperations.METADATA_LOCATION_PROP;
import static org.apache.iceberg.gcp.bigquery.BigQueryProperties.PROJECT_ID;
import static org.apache.iceberg.types.Types.NestedField.required;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatNoException;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.SoftAssertions.assertSoftly;
import static org.mockito.Mockito.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.reset;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.google.api.services.bigquery.model.Dataset;
import com.google.api.services.bigquery.model.DatasetReference;
import com.google.api.services.bigquery.model.ExternalCatalogDatasetOptions;
import com.google.api.services.bigquery.model.ExternalCatalogTableOptions;
import com.google.api.services.bigquery.model.StorageDescriptor;
import com.google.api.services.bigquery.model.Table;
import com.google.api.services.bigquery.model.TableReference;
import java.io.File;
import java.io.IOException;
import java.util.Collections;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.commons.io.FileUtils;
import org.apache.commons.io.filefilter.TrueFileFilter;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.CommitFailedException;
import org.apache.iceberg.exceptions.NoSuchTableException;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.ArgumentCaptor;

public class TestBigQueryTableOperations {

  @TempDir private File tempFolder;
  private static final String GCP_PROJECT = "my-project";
  private static final String GCP_REGION = "us";
  private static final String NS = "db";
  private static final String TABLE = "tbl";
  private static final TableIdentifier IDENTIFIER = TableIdentifier.of(NS, TABLE);

  private static final TableReference TABLE_REFERENCE =
      new TableReference().setProjectId(GCP_PROJECT).setDatasetId(NS).setTableId(TABLE);

  private static final Schema SCHEMA =
      new Schema(
          required(1, "id", Types.IntegerType.get(), "unique ID"),
          required(2, "data", Types.StringType.get()));

  private final BigQueryMetastoreClient client = mock(BigQueryMetastoreClient.class);

  private BigQueryMetastoreCatalog catalog;
  private BigQueryTableOperations tableOps;

  @BeforeEach
  public void before() {
    this.catalog = new BigQueryMetastoreCatalog();
    this.catalog.setConf(new Configuration());
    String warehouseLocation = tempFolder.toPath().resolve("hive-warehouse").toString();

    catalog.initialize(
        "CATALOG_ID",
        ImmutableMap.of(
            PROJECT_ID,
            GCP_PROJECT,
            CatalogProperties.WAREHOUSE_LOCATION,
            warehouseLocation,
            CatalogProperties.FILE_IO_IMPL,
            "org.apache.iceberg.hadoop.HadoopFileIO"),
        GCP_PROJECT,
        GCP_REGION,
        client);
    this.tableOps = (BigQueryTableOperations) catalog.newTableOps(IDENTIFIER);
  }

  @Test
  public void fetchLatestMetadataFromBigQuery() throws Exception {
    Table createdTable = createTestTable();
    reset(client);
    when(client.load(TABLE_REFERENCE)).thenReturn(createdTable);

    tableOps.refresh();
    assertThat(
            createdTable
                .getExternalCatalogTableOptions()
                .getParameters()
                .getOrDefault(METADATA_LOCATION_PROP, ""))
        .isEqualTo(tableOps.currentMetadataLocation());

    reset(client);
    when(client.load(TABLE_REFERENCE))
        .thenThrow(new NoSuchTableException("error message getTable"));
    // Refresh fails when table is not found but metadata already presents.
    assertThatThrownBy(() -> tableOps.refresh())
        .isInstanceOf(NoSuchTableException.class)
        .hasMessageContaining("error message getTable");
  }

  @Test
  public void loadNonIcebergTableFails() {
    when(client.load(TABLE_REFERENCE)).thenReturn(new Table().setTableReference(TABLE_REFERENCE));

    assertThatThrownBy(() -> tableOps.refresh())
        .isInstanceOf(ValidationException.class)
        .hasMessageContaining("metadata location not found");
  }

  @Test
  public void loadNoOpWhenMetadataAndTableNotFound() {
    when(client.load(TABLE_REFERENCE))
        .thenThrow(new NoSuchTableException("error message getTable"));
    // Table not found won't cause errors when the metadata is null.
    assertThat(tableOps.currentMetadataLocation()).isNull();
    assertThatNoException().isThrownBy(() -> tableOps.refresh());
  }

  @Test
  public void loadTableNameAsExpected() {
    assertThat(tableOps.tableName()).isEqualTo("db.tbl");
  }

  @Test
  public void useEtagForUpdateTable() throws Exception {
    Table tableWithEtag = createTestTable().setEtag("etag");
    reset(client);
    when(client.load(TABLE_REFERENCE)).thenReturn(tableWithEtag, tableWithEtag);

    org.apache.iceberg.Table loadedTable = catalog.loadTable(IDENTIFIER);

    when(client.update(any(), any())).thenReturn(tableWithEtag);
    loadedTable.updateSchema().addColumn("n", Types.IntegerType.get()).commit();

    ArgumentCaptor<TableReference> tableReferenceArgumentCaptor =
        ArgumentCaptor.forClass(TableReference.class);
    ArgumentCaptor<Table> tableArgumentCaptor = ArgumentCaptor.forClass(Table.class);
    verify(client, times(1))
        .update(tableReferenceArgumentCaptor.capture(), tableArgumentCaptor.capture());
    assertThat(tableReferenceArgumentCaptor.getValue()).isEqualTo(TABLE_REFERENCE);
    assertThat(tableArgumentCaptor.getValue().getEtag()).isEqualTo("etag");
  }

  @Test
  public void failWhenEtagMismatch() throws Exception {
    Table tableWithEtag = createTestTable().setEtag("etag");
    reset(client);
    when(client.load(TABLE_REFERENCE)).thenReturn(tableWithEtag);

    org.apache.iceberg.Table loadedTable = catalog.loadTable(IDENTIFIER);

    when(client.update(any(), any()))
        .thenThrow(new CommitFailedException("error message etag mismatch"));
    assertThatThrownBy(
            () -> loadedTable.updateSchema().addColumn("n", Types.IntegerType.get()).commit())
        .isInstanceOf(CommitFailedException.class)
        .hasMessage("error message etag mismatch");
  }

  @Test
  public void failWhenConcurrentModificationDetected() throws Exception {
    Table tableWithEtag = createTestTable().setEtag("etag");

    reset(client);
    when(client.load(TABLE_REFERENCE)).thenReturn(tableWithEtag);

    org.apache.iceberg.Table loadedTable = catalog.loadTable(IDENTIFIER);

    // Simulate concurrent modification detected via ETag mismatch
    when(client.update(any(), any()))
        .thenThrow(new CommitFailedException("Cannot commit: Etag mismatch"));

    assertThatThrownBy(
            () -> loadedTable.updateSchema().addColumn("n", Types.IntegerType.get()).commit())
        .isInstanceOf(CommitFailedException.class)
        .hasMessageContaining("Cannot commit");

    // Verify table is loaded only once
    verify(client, times(1)).load(TABLE_REFERENCE);
  }

  @Test
  public void createTableCommitSucceeds() throws Exception {
    var testTable = createTestTable();
    TableReference expectedTableReference =
        new TableReference().setProjectId(GCP_PROJECT).setDatasetId(NS).setTableId(TABLE);
    ArgumentCaptor<Table> createdTableCaptor = ArgumentCaptor.forClass(Table.class);

    when(client.create(createdTableCaptor.capture())).thenReturn(testTable);
    when(client.load(new DatasetReference().setProjectId(GCP_PROJECT).setDatasetId(NS)))
        .thenReturn(
            new Dataset()
                .setExternalCatalogDatasetOptions(
                    new ExternalCatalogDatasetOptions()
                        .setDefaultStorageLocationUri("build/db_folder")));

    Schema schema = SCHEMA;
    catalog.createTable(IDENTIFIER, schema, PartitionSpec.unpartitioned());

    Table capturedTable = createdTableCaptor.getValue();
    assertThat(capturedTable.getTableReference()).isEqualTo(expectedTableReference);
    assertThat(
            capturedTable
                .getExternalCatalogTableOptions()
                .getParameters()
                .get(METADATA_LOCATION_PROP))
        .isNotNull();
    assertThat(
            capturedTable.getExternalCatalogTableOptions().getStorageDescriptor().getLocationUri())
        .startsWith("build/db_folder/");

    reset(client);
    when(client.load(expectedTableReference)).thenReturn(testTable);
    org.apache.iceberg.Table loadedTable = catalog.loadTable(IDENTIFIER);
    assertThat(loadedTable).isNotNull();
    assertThat(loadedTable.name()).isEqualTo(catalog.name() + "." + IDENTIFIER);
    assertThat(loadedTable.schema().asStruct()).isEqualTo(SCHEMA.asStruct());
  }

  @Test
  void concurrentCommitsSendOwnMetadataLocation() throws Exception {
    Table tableWithEtag = createTestTable().setEtag("etag");
    reset(client);
    when(client.load(TABLE_REFERENCE)).thenReturn(tableWithEtag);
    tableOps.refresh();
    TableMetadata base = tableOps.current();

    CountDownLatch firstInUpdate = new CountDownLatch(1);
    CountDownLatch bothInUpdate = new CountDownLatch(2);
    AtomicInteger arrivals = new AtomicInteger();
    Map<Integer, String> sentLocations = Maps.newConcurrentMap();
    when(client.update(any(), any()))
        .thenAnswer(
            invocation -> {
              int arrival = arrivals.incrementAndGet();
              firstInUpdate.countDown();
              bothInUpdate.countDown();
              // The request body is serialized only once both commits have prepared their
              // update, which is the interleaving of two rewrite workers committing at once.
              bothInUpdate.await(30, TimeUnit.SECONDS);
              Table sent = invocation.getArgument(1);
              sentLocations.put(
                  arrival,
                  sent.getExternalCatalogTableOptions()
                      .getParameters()
                      .get(METADATA_LOCATION_PROP));
              if (arrival == 1) {
                return sent;
              }

              // The second PATCH carries the etag the first one invalidated: 412.
              throw new CommitFailedException("412 Precondition Failed: etag mismatch");
            });

    ExecutorService executor = Executors.newFixedThreadPool(2);
    try {
      Future<?> first =
          executor.submit(() -> tableOps.commit(base, withProperty(base, "writer", "first")));
      assertThat(firstInUpdate.await(30, TimeUnit.SECONDS)).isTrue();
      Future<?> second =
          executor.submit(() -> tableOps.commit(base, withProperty(base, "writer", "second")));

      first.get(30, TimeUnit.SECONDS);
      assertThatThrownBy(() -> second.get(30, TimeUnit.SECONDS))
          .cause()
          .isInstanceOf(CommitFailedException.class)
          .hasMessage("412 Precondition Failed: etag mismatch");
    } finally {
      executor.shutdownNow();
    }

    assertThat(sentLocations).hasSize(2);
    String committedLocation = sentLocations.get(1);
    assertSoftly(
        softly -> {
          softly
              .assertThat(sentLocations.get(2))
              .as("each PATCH must carry the location written by its own commit")
              .isNotEqualTo(committedLocation);
          softly
              .assertThat(tableOps.io().newInputFile(committedLocation).exists())
              .as("metadata file referenced by the successful PATCH must survive the other commit")
              .isTrue();
          softly
              .assertThat(tableOps.io().newInputFile(sentLocations.get(2)).exists())
              .as("metadata file of the commit that lost must still be cleaned up")
              .isFalse();
        });
  }

  @Test
  void commitFailsWhenLoadedTableIsNewerThanBase() throws Exception {
    Table tableWithEtag = createTestTable().setEtag("etag");
    reset(client);
    AtomicReference<Table> catalogState = new AtomicReference<>(tableWithEtag);
    when(client.load(TABLE_REFERENCE)).thenAnswer(invocation -> catalogState.get());
    when(client.update(any(), any()))
        .thenAnswer(invocation -> compareAndSet(catalogState, invocation.getArgument(1)));

    FileIO io = spy(tableOps.io());
    BigQueryTableOperations ops = new BigQueryTableOperations(client, io, TABLE_REFERENCE);
    ops.refresh();
    TableMetadata base = ops.current();

    // Another writer commits.
    tableOps.refresh();
    tableOps.commit(tableOps.current(), withProperty(tableOps.current(), "writer", "other"));
    String otherLocation =
        catalogState
            .get()
            .getExternalCatalogTableOptions()
            .getParameters()
            .get(METADATA_LOCATION_PROP);

    // A second thread refreshes: it has loaded the new table and its etag from BigQuery and is
    // still reading the new metadata file, so current() does not return it yet.
    CountDownLatch readingMetadata = new CountDownLatch(1);
    CountDownLatch commitAttempted = new CountDownLatch(1);
    doAnswer(
            invocation -> {
              readingMetadata.countDown();
              commitAttempted.await(30, TimeUnit.SECONDS);
              return invocation.callRealMethod();
            })
        .doCallRealMethod()
        .when(io)
        .newInputFile(otherLocation);

    ExecutorService executor = Executors.newSingleThreadExecutor();
    try {
      Future<?> refresh = executor.submit(() -> ops.refresh());
      assertThat(readingMetadata.await(30, TimeUnit.SECONDS)).isTrue();

      assertThatThrownBy(() -> ops.commit(base, withProperty(base, "writer", "stale")))
          .isInstanceOf(CommitFailedException.class)
          .hasMessageContaining("is not same as the current table metadata location");
      commitAttempted.countDown();
      refresh.get(30, TimeUnit.SECONDS);
    } finally {
      commitAttempted.countDown();
      executor.shutdownNow();
    }

    assertThat(ops.refresh().properties())
        .as("the commit of the other writer must not be overwritten")
        .containsEntry("writer", "other");
  }

  @Test
  void commitSucceedsWhileAnotherThreadRefreshes() throws Exception {
    Table tableWithEtag = createTestTable().setEtag("etag");
    reset(client);
    when(client.load(TABLE_REFERENCE)).thenReturn(tableWithEtag);
    when(client.update(any(), any())).thenAnswer(invocation -> invocation.getArgument(1));
    tableOps.refresh();
    TableMetadata base = tableOps.current();

    // A second thread refreshes and is still waiting for BigQuery to answer.
    CountDownLatch loading = new CountDownLatch(1);
    CountDownLatch commitAttempted = new CountDownLatch(1);
    when(client.load(TABLE_REFERENCE))
        .thenAnswer(
            invocation -> {
              loading.countDown();
              commitAttempted.await(30, TimeUnit.SECONDS);
              return tableWithEtag;
            })
        .thenReturn(tableWithEtag);

    ExecutorService executor = Executors.newSingleThreadExecutor();
    try {
      Future<?> refresh = executor.submit(() -> tableOps.refresh());
      assertThat(loading.await(30, TimeUnit.SECONDS)).isTrue();

      assertThatNoException()
          .isThrownBy(() -> tableOps.commit(base, withProperty(base, "writer", "committer")));
      commitAttempted.countDown();
      refresh.get(30, TimeUnit.SECONDS);
    } finally {
      commitAttempted.countDown();
      executor.shutdownNow();
    }

    verify(client, times(1)).update(any(), any());
  }

  /** Applies an update like BigQuery does for a patch request that carries the etag. */
  private static Table compareAndSet(AtomicReference<Table> catalogState, Table sent) {
    Table current = catalogState.get();
    if (!current.getEtag().equals(sent.getEtag())) {
      throw new CommitFailedException("412 Precondition Failed: etag mismatch");
    }

    Table updated = sent.clone().setEtag(current.getEtag() + "-next");
    catalogState.set(updated);
    return updated;
  }

  private static TableMetadata withProperty(TableMetadata base, String key, String value) {
    return TableMetadata.buildFrom(base).setProperties(ImmutableMap.of(key, value)).build();
  }

  /** Creates a test table to have Iceberg metadata files in place. */
  private Table createTestTable() throws Exception {
    when(client.load(TABLE_REFERENCE))
        .thenThrow(new NoSuchTableException("error message getTable"));
    return createTestTable(tempFolder, catalog, TABLE_REFERENCE);
  }

  public static Table createTestTable(
      File tempFolder,
      BigQueryMetastoreCatalog bigQueryMetastoreCatalog,
      TableReference tableReference)
      throws IOException {
    Schema schema = SCHEMA;
    TableIdentifier tableIdentifier =
        TableIdentifier.of(tableReference.getDatasetId(), tableReference.getTableId());
    String tableDir = tempFolder.toPath().resolve(tableReference.getTableId()).toString();

    bigQueryMetastoreCatalog
        .buildTable(tableIdentifier, schema)
        .withLocation(tableDir)
        .createTransaction()
        .commitTransaction();

    Optional<String> metadataLocation = metadataFilePath(tableDir);
    assertThat(metadataLocation).isPresent();
    return new Table()
        .setTableReference(tableReference)
        .setExternalCatalogTableOptions(
            new ExternalCatalogTableOptions()
                .setStorageDescriptor(new StorageDescriptor().setLocationUri(tableDir))
                .setParameters(
                    Collections.singletonMap(METADATA_LOCATION_PROP, metadataLocation.get())));
  }

  private static Optional<String> metadataFilePath(String tableDir) throws IOException {
    for (File file :
        FileUtils.listFiles(new File(tableDir), TrueFileFilter.INSTANCE, TrueFileFilter.INSTANCE)) {
      if (file.getCanonicalPath().endsWith(".json")) {
        return Optional.of(file.getCanonicalPath());
      }
    }

    return Optional.empty();
  }
}
