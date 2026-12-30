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
package org.apache.iceberg.hive;

import static org.apache.iceberg.types.Types.NestedField.required;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.any;
import static org.mockito.Mockito.anyBoolean;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.File;
import java.io.IOException;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hive.metastore.api.Table;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.Schema;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.AlreadyExistsException;
import org.apache.iceberg.exceptions.CommitFailedException;
import org.apache.iceberg.exceptions.CommitStateUnknownException;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.view.BaseView;
import org.apache.iceberg.view.ImmutableSQLViewRepresentation;
import org.apache.iceberg.view.ImmutableViewVersion;
import org.apache.iceberg.view.View;
import org.apache.iceberg.view.ViewMetadata;
import org.apache.thrift.TException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.platform.commons.support.ReflectionSupport;

/** Test Hive locks and Hive errors and retry during commits. */
public class TestHiveViewCommits {

  private static final String VIEW_NAME = "test_iceberg_view";
  private static final String DB_NAME = "hivedb";
  private static final Namespace NS = Namespace.of(DB_NAME);
  private static final Schema SCHEMA =
      new Schema(
          5,
          required(3, "id", Types.IntegerType.get(), "unique ID"),
          required(4, "data", Types.StringType.get()));
  private static final TableIdentifier VIEW_IDENTIFIER = TableIdentifier.of(NS, VIEW_NAME);
  private static final TableIdentifier NEW_VIEW_IDENTIFIER = TableIdentifier.of(NS, "created_view");
  private static final String VIEW_QUERY = "select * from ns.tbl";

  @RegisterExtension
  protected static final HiveMetastoreExtension HIVE_METASTORE_EXTENSION =
      HiveMetastoreExtension.builder().withDatabase(DB_NAME).build();

  private View view;
  private Path viewLocation;

  private static HiveCatalog catalog;

  @BeforeAll
  public static void initCatalog() {
    catalog =
        (HiveCatalog)
            CatalogUtil.loadCatalog(
                HiveCatalog.class.getName(),
                CatalogUtil.ICEBERG_CATALOG_TYPE_HIVE,
                ImmutableMap.of(
                    CatalogProperties.CLIENT_POOL_CACHE_EVICTION_INTERVAL_MS,
                    String.valueOf(TimeUnit.SECONDS.toMillis(10))),
                HIVE_METASTORE_EXTENSION.hiveConf());
  }

  @BeforeEach
  public void createTestView() {
    view =
        catalog
            .buildView(VIEW_IDENTIFIER)
            .withSchema(SCHEMA)
            .withDefaultNamespace(NS)
            .withQuery("hive", VIEW_QUERY)
            .create();
    viewLocation = new Path(view.location());
  }

  @AfterEach
  public void dropTestView() throws IOException {
    viewLocation.getFileSystem(HIVE_METASTORE_EXTENSION.hiveConf()).delete(viewLocation, true);
    catalog.dropView(VIEW_IDENTIFIER);
  }

  @Test
  public void testViewQueryIsUpdatedOnCommit() throws Exception {
    HiveViewOperations ops = (HiveViewOperations) ((BaseView) view).operations();
    assertThat(view.currentVersion().representations())
        .containsExactly(
            ImmutableSQLViewRepresentation.builder().sql(VIEW_QUERY).dialect("hive").build());

    Table hmsTable = ops.loadHmsTable();
    assertThat(hmsTable.getViewOriginalText()).isEqualTo(VIEW_QUERY);
    assertThat(hmsTable.getViewExpandedText()).isEqualTo(VIEW_QUERY);

    String newQuery = "select * from ns.tbl2 limit 10";
    view =
        catalog
            .buildView(VIEW_IDENTIFIER)
            .withSchema(SCHEMA)
            .withDefaultNamespace(NS)
            .withQuery("hive", newQuery)
            .replace();

    assertThat(view.currentVersion().representations())
        .containsExactly(
            ImmutableSQLViewRepresentation.builder().sql(newQuery).dialect("hive").build());

    Table updatedHmsTable = ops.loadHmsTable();
    assertThat(updatedHmsTable.getViewOriginalText()).isEqualTo(newQuery);
    assertThat(updatedHmsTable.getViewExpandedText()).isEqualTo(newQuery);
  }

  @Test
  public void testSuppressUnlockExceptions() {
    HiveViewOperations ops = (HiveViewOperations) ((BaseView) view).operations();
    ViewMetadata metadataV1 = ops.current();
    assertThat(metadataV1.properties()).hasSize(0);

    view.updateProperties().set("k1", "v1").commit();
    ops.refresh();
    ViewMetadata metadataV2 = ops.current();
    assertThat(metadataV2.properties()).hasSize(1).containsEntry("k1", "v1");

    HiveViewOperations spyOps = spy(ops);

    AtomicReference<HiveLock> lockRef = new AtomicReference<>();

    when(spyOps.lockObject())
        .thenAnswer(
            i -> {
              HiveLock lock = (HiveLock) i.callRealMethod();
              lockRef.set(lock);
              return lock;
            });

    try {
      spyOps.commit(metadataV2, metadataV1);
      HiveLock spyLock = spy(lockRef.get());
      doThrow(new RuntimeException()).when(spyLock).unlock();
    } finally {
      lockRef.get().unlock();
    }

    ops.refresh();

    // the commit must succeed
    assertThat(ops.current().properties()).hasSize(0).isEqualTo(metadataV1.properties());
  }

  /**
   * Pretends we throw an error while persisting, and not found with check state, commit state
   * should be treated as unknown, because in reality the persisting may still succeed, just not yet
   * by the time of checking.
   */
  @Test
  public void testThriftExceptionUnknownStateIfNotInHistoryFailureOnCommit()
      throws TException, InterruptedException {
    HiveViewOperations ops = (HiveViewOperations) ((BaseView) view).operations();
    ViewMetadata metadataV1 = ops.current();
    assertThat(metadataV1.properties()).hasSize(0);

    view.updateProperties().set("k1", "v1").commit();
    ops.refresh();
    ViewMetadata metadataV2 = ops.current();
    assertThat(metadataV2.properties()).hasSize(1).containsEntry("k1", "v1");

    HiveViewOperations spyOps = spy(ops);

    failCommitAndThrowException(spyOps);

    assertThatThrownBy(() -> spyOps.commit(metadataV2, metadataV1))
        .isInstanceOf(CommitStateUnknownException.class)
        .hasMessageStartingWith("Datacenter on fire");

    ops.refresh();

    assertThat(ops.current()).as("Current metadata should not have changed").isEqualTo(metadataV2);
    assertThat(metadataFileExists(metadataV2)).as("Current metadata should still exist").isTrue();
    assertThat(metadataFileCount(metadataV2))
        .as(
            "New metadata files should still exist, new location not in history but"
                + " the commit may still succeed")
        .isEqualTo(2);
  }

  /** Pretends we throw an unclear error while persisting a create-view commit for a new view. */
  @Test
  public void testThriftExceptionUnknownStateOnCreateCommitWhenViewNeverPersisted()
      throws TException, InterruptedException {
    TableIdentifier createIdentifier = TableIdentifier.of(NS, "create_commit_failed_view");
    HiveViewOperations ops = (HiveViewOperations) catalog.newViewOps(createIdentifier);
    HiveViewOperations spyOps = spy(ops);

    failCommitAndThrowException(spyOps);

    Path createLocation = new Path(viewLocation.getParent(), "create_commit_failed_view");
    ViewMetadata metadata =
        ViewMetadata.builder()
            .setLocation(createLocation.toString())
            .setProperties(
                ImmutableMap.of(
                    TableProperties.COMMIT_NUM_STATUS_CHECKS, "1",
                    TableProperties.COMMIT_STATUS_CHECKS_MIN_WAIT_MS, "1",
                    TableProperties.COMMIT_STATUS_CHECKS_MAX_WAIT_MS, "10",
                    TableProperties.COMMIT_STATUS_CHECKS_TOTAL_WAIT_MS, "100"))
            .setCurrentVersion(
                ImmutableViewVersion.builder()
                    .versionId(1)
                    .schemaId(SCHEMA.schemaId())
                    .timestampMillis(System.currentTimeMillis())
                    .defaultNamespace(NS)
                    .putSummary("operation", "create")
                    .addRepresentations(
                        ImmutableSQLViewRepresentation.builder()
                            .sql(VIEW_QUERY)
                            .dialect("hive")
                            .build())
                    .build(),
                SCHEMA)
            .build();

    assertThatThrownBy(() -> spyOps.commit(null, metadata))
        .isInstanceOf(CommitStateUnknownException.class)
        .hasMessageStartingWith("Datacenter on fire");

    assertThat(catalog.viewExists(createIdentifier))
        .as("The view should not have been created")
        .isFalse();

    // the configured status check must run to completion: once from current(), once from
    // inside checkCurrentMetadataLocation, which resolves the null metadata instead of throwing
    verify(spyOps, times(2)).refresh();
  }

  /** Pretends we throw an error while persisting that actually does commit serverside. */
  @Test
  public void testThriftExceptionSuccessOnCommit() throws TException, InterruptedException {
    HiveViewOperations ops = (HiveViewOperations) ((BaseView) view).operations();

    ViewMetadata metadataV1 = ops.current();
    assertThat(metadataV1.properties()).hasSize(0);

    view.updateProperties().set("k1", "v1").commit();
    ops.refresh();
    ViewMetadata metadataV2 = ops.current();
    assertThat(metadataV2.properties()).hasSize(1).containsEntry("k1", "v1");

    HiveViewOperations spyOps = spy(ops);

    // Simulate a communication error after a successful commit
    commitAndThrowException(ops, spyOps);
    spyOps.commit(metadataV2, metadataV1);

    assertThat(ops.current()).as("Current metadata should have not changed").isEqualTo(metadataV2);
    assertThat(metadataFileExists(metadataV2))
        .as("Current metadata file should still exist")
        .isTrue();
    assertThat(metadataFileCount(metadataV2))
        .as("Commit should have been successful and new metadata file should be made")
        .isEqualTo(2);
  }

  /**
   * Pretends we throw an exception while persisting and don't know what happened, can't check to
   * find out, but in reality the commit failed
   */
  @Test
  public void testThriftExceptionUnknownFailedCommit() throws TException, InterruptedException {
    HiveViewOperations ops = (HiveViewOperations) ((BaseView) view).operations();
    ViewMetadata metadataV1 = ops.current();
    assertThat(metadataV1.properties()).hasSize(0);

    view.updateProperties().set("k1", "v1").commit();
    ops.refresh();
    ViewMetadata metadataV2 = ops.current();
    assertThat(metadataV2.properties()).hasSize(1).containsEntry("k1", "v1");

    HiveViewOperations spyOps = spy(ops);

    failCommitAndThrowException(spyOps);
    breakFallbackCatalogCommitCheck(spyOps);

    assertThatThrownBy(() -> spyOps.commit(metadataV2, metadataV1))
        .isInstanceOf(CommitStateUnknownException.class)
        .hasMessageStartingWith("Datacenter on fire");

    ops.refresh();

    assertThat(ops.current()).as("Current metadata should not have changed").isEqualTo(metadataV2);
    assertThat(metadataFileExists(metadataV2))
        .as("Current metadata file should still exist")
        .isTrue();
    assertThat(metadataFileCount(metadataV2))
        .as("Client could not determine outcome so new metadata file should also exist")
        .isEqualTo(2);
  }

  /**
   * Pretends we throw an exception while persisting and don't know what happened, can't check to
   * find out, but in reality the commit succeeded
   */
  @Test
  public void testThriftExceptionsUnknownSuccessCommit() throws TException, InterruptedException {
    HiveViewOperations ops = (HiveViewOperations) ((BaseView) view).operations();
    ViewMetadata metadataV1 = ops.current();
    assertThat(metadataV1.properties()).hasSize(0);

    view.updateProperties().set("k1", "v1").commit();
    ops.refresh();

    ViewMetadata metadataV2 = ops.current();

    assertThat(metadataV2.properties()).hasSize(1);

    HiveViewOperations spyOps = spy(ops);

    commitAndThrowException(ops, spyOps);
    breakFallbackCatalogCommitCheck(spyOps);

    assertThatThrownBy(() -> spyOps.commit(metadataV2, metadataV1))
        .isInstanceOf(CommitStateUnknownException.class)
        .hasMessageStartingWith("Datacenter on fire");

    ops.refresh();
    ViewMetadata metadataV3 = ops.current();

    assertThat(metadataV3).as("Current metadata should have changed").isNotEqualTo(metadataV2);
    assertThat(metadataFileExists(metadataV3))
        .as("Current metadata file should still exist")
        .isTrue();
    assertThat(metadataFileCount(metadataV3))
        .as("Commit should have been successful with updated properties at metadataV2")
        .isEqualTo(2);
  }

  /**
   * Pretends we threw an exception while persisting, the commit succeeded, the lock expired, and a
   * second committer placed a commit on top of ours before the first committer was able to check if
   * their commit succeeded or not
   *
   * <p>Timeline:
   *
   * <ul>
   *   <li>Client 1 commits which throws an exception but succeeded
   *   <li>Client 1's lock expires while waiting to do the recheck for commit success
   *   <li>Client 2 acquires a lock, commits successfully on top of client 1's commit and release
   *       lock
   *   <li>Client 1 check's to see if their commit was successful
   * </ul>
   *
   * <p>This tests to make sure a disconnected client 1 doesn't think their commit failed just
   * because it isn't the current one during the recheck phase.
   */
  @Test
  public void testThriftExceptionConcurrentCommit() throws TException, InterruptedException {
    HiveViewOperations ops = (HiveViewOperations) ((BaseView) view).operations();
    ViewMetadata metadataV1 = ops.current();
    assertThat(metadataV1.properties()).hasSize(0);

    view.updateProperties().set("k0", "v0").commit();
    ops.refresh();
    ViewMetadata metadataV2 = ops.current();
    assertThat(metadataV2.properties()).hasSize(1).containsEntry("k0", "v0");

    HiveViewOperations spyOps = spy(ops);

    AtomicReference<HiveLock> lock = new AtomicReference<>();
    doAnswer(
            l -> {
              lock.set(ops.lockObject());
              return lock.get();
            })
        .when(spyOps)
        .lockObject();

    concurrentCommitAndThrowException(ops, spyOps, (BaseView) view, lock);

    //    This commit should fail and concurrent commit should succeed even though this commit
    //    throws an exception after the persist operation succeeds
    assertThatThrownBy(() -> spyOps.commit(metadataV2, metadataV1))
        .isInstanceOf(CommitStateUnknownException.class)
        .hasMessageContaining("Datacenter on fire");

    ops.refresh();
    ViewMetadata metadataV3 = ops.current();

    assertThat(metadataV3).as("Current metadata should have changed").isNotEqualTo(metadataV2);
    assertThat(metadataFileExists(metadataV3))
        .as("Current metadata file should still exist")
        .isTrue();
    assertThat(metadataV3.properties())
        .as("The new properties from the concurrent commit should have been successful")
        .hasSize(2);
  }

  @Test
  public void testInvalidObjectException() {
    TableIdentifier badTi = TableIdentifier.of(DB_NAME, "`test_iceberg_view`");
    assertThatThrownBy(
            () ->
                catalog
                    .buildView(badTi)
                    .withSchema(SCHEMA)
                    .withDefaultNamespace(NS)
                    .withQuery("hive", "select * from ns.tbl")
                    .create())
        .isInstanceOf(ValidationException.class)
        .hasMessage("Invalid Hive object for " + DB_NAME + "." + "`test_iceberg_view`");
  }

  @Test
  void alreadyExistsSuccessOnCreate() throws TException, InterruptedException {
    HiveViewOperations ops = (HiveViewOperations) catalog.newViewOps(NEW_VIEW_IDENTIFIER);
    ViewMetadata metadata = newViewMetadata();
    HiveViewOperations spyOps = spy(ops);
    createAndThrowAlreadyExists(ops, spyOps);

    try {
      spyOps.commit(null, metadata);

      assertThat(metadataFileExists(ops.refresh()))
          .as("Current metadata file should still exist")
          .isTrue();
    } finally {
      catalog.dropView(NEW_VIEW_IDENTIFIER);
    }
  }

  @Test
  void alreadyExistsConcurrentCreate() throws TException, InterruptedException {
    HiveViewOperations ops = (HiveViewOperations) catalog.newViewOps(NEW_VIEW_IDENTIFIER);
    ViewMetadata metadata = newViewMetadata();
    HiveViewOperations spyOps = spy(ops);
    doReturn(new NoLock()).when(spyOps).lockObject();
    doAnswer(
            i -> {
              catalog
                  .buildView(NEW_VIEW_IDENTIFIER)
                  .withSchema(SCHEMA)
                  .withDefaultNamespace(NS)
                  .withQuery("hive", VIEW_QUERY)
                  .create();
              return i.callRealMethod();
            })
        .when(spyOps)
        .persistTable(any(), anyBoolean(), any());

    try {
      assertThatThrownBy(() -> spyOps.commit(null, metadata))
          .isInstanceOf(AlreadyExistsException.class)
          .hasMessage("View already exists: %s", NEW_VIEW_IDENTIFIER);
      assertThat(metadataFileCount(ops.refresh()))
          .as("Only the metadata file of the concurrently created view should exist")
          .isEqualTo(1);
    } finally {
      catalog.dropView(NEW_VIEW_IDENTIFIER);
    }
  }

  @Test
  void alreadyExistsConcurrentTableCreate() throws TException, InterruptedException {
    HiveViewOperations ops = (HiveViewOperations) catalog.newViewOps(NEW_VIEW_IDENTIFIER);
    ViewMetadata metadata = newViewMetadata();
    HiveViewOperations spyOps = spy(ops);
    doReturn(new NoLock()).when(spyOps).lockObject();
    doAnswer(
            i -> {
              catalog.createTable(NEW_VIEW_IDENTIFIER, SCHEMA);
              return i.callRealMethod();
            })
        .when(spyOps)
        .persistTable(any(), anyBoolean(), any());

    try {
      assertThatThrownBy(() -> spyOps.commit(null, metadata))
          .isInstanceOf(AlreadyExistsException.class)
          .hasMessage("View already exists: %s", NEW_VIEW_IDENTIFIER);
      assertThat(
              new File(metadata.location().replace("file:", ""), "metadata")
                  .listFiles(file -> file.getName().endsWith("metadata.json")))
          .as("Only the metadata file of the concurrently created table should exist")
          .hasSize(1);
    } finally {
      catalog.dropTable(NEW_VIEW_IDENTIFIER, true);
    }
  }

  @Test
  void alreadyExistsUnknownOnCreate() throws TException, InterruptedException {
    HiveViewOperations ops = (HiveViewOperations) catalog.newViewOps(NEW_VIEW_IDENTIFIER);
    ViewMetadata metadata = newViewMetadata();
    HiveViewOperations spyOps = spy(ops);
    createAndThrowAlreadyExists(ops, spyOps);
    breakFallbackCatalogCommitCheck(spyOps);

    try {
      assertThatThrownBy(() -> spyOps.commit(null, metadata))
          .isInstanceOf(CommitStateUnknownException.class)
          .hasMessageStartingWith("Table already exists");
      assertThat(metadataFileExists(ops.refresh()))
          .as("Current metadata file should still exist")
          .isTrue();
    } finally {
      catalog.dropView(NEW_VIEW_IDENTIFIER);
    }
  }

  @Test
  void alreadyExistsCheckOOMOnCreate() throws TException, InterruptedException {
    HiveViewOperations ops = (HiveViewOperations) catalog.newViewOps(NEW_VIEW_IDENTIFIER);
    ViewMetadata metadata = newViewMetadata();
    HiveViewOperations spyOps = spy(ops);
    createAndThrowAlreadyExists(ops, spyOps);
    when(spyOps.refresh()).thenThrow(new OutOfMemoryError());

    try {
      assertThatThrownBy(() -> spyOps.commit(null, metadata))
          .isInstanceOf(OutOfMemoryError.class)
          .hasMessage(null);
      assertThat(metadataFileExists(ops.refresh()))
          .as("Current metadata file should still exist")
          .isTrue();
    } finally {
      catalog.dropView(NEW_VIEW_IDENTIFIER);
    }
  }

  /** Uses NoLock and pretends we throw an error because of a concurrent commit */
  @Test
  public void testNoLockThriftExceptionConcurrentCommit() throws TException, InterruptedException {
    HiveViewOperations ops = (HiveViewOperations) ((BaseView) view).operations();
    ViewMetadata metadataV1 = ops.current();
    assertThat(metadataV1.properties()).hasSize(0);

    view.updateProperties().set("k1", "v1").commit();
    ops.refresh();
    ViewMetadata metadataV2 = ops.current();
    assertThat(metadataV2.properties()).hasSize(1).containsEntry("k1", "v1");

    HiveViewOperations spyOps = spy(ops);

    // Sets NoLock
    doReturn(new NoLock()).when(spyOps).lockObject();

    // Simulate a concurrent view modification error
    doThrow(
            new RuntimeException(
                "MetaException(message:The table has been modified. The parameter value for key 'metadata_location' is"))
        .when(spyOps)
        .persistTable(any(), anyBoolean(), any());

    ViewMetadata newMetadata =
        ViewMetadata.buildFrom(metadataV2).setProperties(ImmutableMap.of("k2", "v2")).build();

    // Should throw a CommitFailedException so the commit could be retried
    assertThatThrownBy(() -> spyOps.commit(metadataV2, newMetadata))
        .isInstanceOf(CommitFailedException.class)
        .hasMessageContaining("The view hivedb.test_iceberg_view has been modified concurrently");

    ops.refresh();

    assertThat(ops.current()).as("Current metadata should not have changed").isEqualTo(metadataV2);
    assertThat(metadataFileExists(metadataV2)).as("Current metadata should still exist").isTrue();
    assertThat(metadataFileCount(metadataV2))
        .as("Only previously committed metadata files should exist")
        .isEqualTo(2);
  }

  @Test
  void noLockConcurrentModificationErrorAfterSuccessfulCommit()
      throws TException, InterruptedException {
    HiveViewOperations ops = (HiveViewOperations) ((BaseView) view).operations();
    ViewMetadata metadataV1 = ops.current();

    view.updateProperties().set("k1", "v1").commit();
    ops.refresh();
    ViewMetadata metadataV2 = ops.current();

    HiveViewOperations spyOps = spy(ops);
    doReturn(new NoLock()).when(spyOps).lockObject();

    // Simulate the HMS client retrying an alter that was already applied
    doAnswer(
            i -> {
              Table tbl = i.getArgument(0, Table.class);
              String location = i.getArgument(2, String.class);
              ops.persistTable(tbl, true, location);
              throw new RuntimeException(
                  "MetaException(message:The table has been modified. The parameter value for key 'metadata_location' is");
            })
        .when(spyOps)
        .persistTable(any(), anyBoolean(), any());

    spyOps.commit(metadataV2, metadataV1);

    ops.refresh();
    assertThat(ops.current().metadataFileLocation()).isEqualTo(metadataV1.metadataFileLocation());
    assertThat(metadataFileExists(ops.current()))
        .as("Committed metadata should still exist after the retried alter")
        .isTrue();
  }

  @Test
  public void testLockExceptionUnknownSuccessCommit() throws TException, InterruptedException {
    HiveViewOperations ops = (HiveViewOperations) ((BaseView) view).operations();
    ViewMetadata metadataV1 = ops.current();
    assertThat(metadataV1.properties()).hasSize(0);

    view.updateProperties().set("k1", "v1").commit();
    ops.refresh();
    ViewMetadata metadataV2 = ops.current();
    assertThat(metadataV2.properties()).hasSize(1).containsEntry("k1", "v1");

    HiveViewOperations spyOps = spy(ops);

    // Simulate a communication error after a successful commit
    doAnswer(
            i -> {
              org.apache.hadoop.hive.metastore.api.Table tbl =
                  i.getArgument(0, org.apache.hadoop.hive.metastore.api.Table.class);
              String location = i.getArgument(2, String.class);
              ops.persistTable(tbl, true, location);
              throw new LockException("Datacenter on fire");
            })
        .when(spyOps)
        .persistTable(any(), anyBoolean(), any());

    assertThatThrownBy(() -> spyOps.commit(metadataV2, metadataV1))
        .hasMessageContaining("Failed to heartbeat for hive lock while")
        .isInstanceOf(CommitStateUnknownException.class);

    ops.refresh();

    assertThat(metadataV2.location())
        .as("Current metadata should have changed to metadata V1")
        .isEqualTo(metadataV1.location());
    assertThat(metadataFileExists(metadataV2))
        .as("Current metadata file should still exist")
        .isTrue();
    assertThat(metadataFileCount(metadataV2)).as("New metadata file should exist").isEqualTo(2);
  }

  @Test
  public void testSuccessCommitWhenCheckCommitStatusOOM() throws TException, InterruptedException {
    HiveViewOperations ops = (HiveViewOperations) ((BaseView) view).operations();
    ViewMetadata metadataV1 = ops.current();
    assertThat(metadataV1.properties()).hasSize(0);

    view.updateProperties().set("k1", "v1").commit();
    ops.refresh();
    ViewMetadata metadataV2 = ops.current();
    assertThat(metadataV2.properties()).hasSize(1).containsEntry("k1", "v1");

    HiveViewOperations spyOps = spy(ops);

    // Simulate a communication error after a successful commit
    doAnswer(
            i -> {
              org.apache.hadoop.hive.metastore.api.Table tbl =
                  i.getArgument(0, org.apache.hadoop.hive.metastore.api.Table.class);
              String location = i.getArgument(2, String.class);
              ops.persistTable(tbl, true, location);
              throw new UnknownError();
            })
        .when(spyOps)
        .persistTable(any(), anyBoolean(), any());
    try {
      ReflectionSupport.invokeMethod(
          ops.getClass()
              .getSuperclass()
              .getSuperclass()
              .getDeclaredMethod(
                  "checkCommitStatus", String.class, String.class, Map.class, Supplier.class),
          doThrow(new OutOfMemoryError()).when(spyOps),
          anyString(),
          anyString(),
          any(),
          any());
    } catch (Exception e) {
      throw new RuntimeException(e);
    }

    assertThatThrownBy(() -> spyOps.commit(metadataV2, metadataV1))
        .isInstanceOf(OutOfMemoryError.class)
        .hasMessage(null);

    ops.refresh();

    assertThat(metadataV2.location())
        .as("Current metadata should have changed to metadata V1")
        .isEqualTo(metadataV1.location());
    assertThat(metadataFileExists(metadataV2))
        .as("Current metadata file should still exist")
        .isTrue();
    assertThat(metadataFileCount(metadataV2)).as("New metadata file should exist").isEqualTo(2);
  }

  @Test
  public void testCommitExceptionWithoutMessage() throws TException, InterruptedException {
    HiveViewOperations ops = (HiveViewOperations) ((BaseView) view).operations();
    ViewMetadata metadataV1 = ops.current();
    assertThat(metadataV1.properties()).hasSize(0);

    view.updateProperties().set("k1", "v1").commit();

    ops.refresh();

    HiveViewOperations spyOps = spy(ops);
    doThrow(new RuntimeException()).when(spyOps).persistTable(any(), anyBoolean(), any());

    assertThatThrownBy(() -> spyOps.commit(ops.current(), metadataV1))
        .isInstanceOf(CommitStateUnknownException.class)
        .hasMessageStartingWith("null\nCannot determine whether the commit was successful or not");
  }

  @Test
  public void testRegisterViewFailurePreservesMetadataFile() {
    HiveViewOperations ops = (HiveViewOperations) ((BaseView) view).operations();
    ViewMetadata metadata = ops.current();
    String metadataLocation = metadata.metadataFileLocation();
    assertThat(metadataFileExists(metadata))
        .as("Metadata file should exist before registerView")
        .isTrue();

    TableIdentifier invalidIdentifier = TableIdentifier.of(DB_NAME, "`invalid_view`");
    assertThatThrownBy(() -> catalog.registerView(invalidIdentifier, metadataLocation))
        .isInstanceOf(ValidationException.class)
        .hasMessage("Invalid Hive object for %s.%s", DB_NAME, "`invalid_view`");

    assertThat(metadataFileExists(metadata))
        .as("Registered metadata file should still exist after failed commit")
        .isTrue();
  }

  private void commitAndThrowException(
      HiveViewOperations realOperations, HiveViewOperations spyOperations)
      throws TException, InterruptedException {
    // Simulate a communication error after a successful commit
    doAnswer(
            i -> {
              org.apache.hadoop.hive.metastore.api.Table tbl =
                  i.getArgument(0, org.apache.hadoop.hive.metastore.api.Table.class);
              String location = i.getArgument(2, String.class);
              realOperations.persistTable(tbl, true, location);
              throw new TException("Datacenter on fire");
            })
        .when(spyOperations)
        .persistTable(any(), anyBoolean(), any());
  }

  private ViewMetadata newViewMetadata() {
    return ViewMetadata.builder()
        .setLocation(catalog.defaultWarehouseLocation(NEW_VIEW_IDENTIFIER))
        .setCurrentVersion(
            ImmutableViewVersion.builder()
                .versionId(1)
                .schemaId(SCHEMA.schemaId())
                .timestampMillis(System.currentTimeMillis())
                .defaultNamespace(NS)
                .addRepresentations(
                    ImmutableSQLViewRepresentation.builder()
                        .sql(VIEW_QUERY)
                        .dialect("hive")
                        .build())
                .build(),
            SCHEMA)
        .build();
  }

  private void createAndThrowAlreadyExists(
      HiveViewOperations realOperations, HiveViewOperations spyOperations)
      throws TException, InterruptedException {
    doAnswer(
            i -> {
              realOperations.persistTable(i.getArgument(0, Table.class), false, null);
              throw new org.apache.hadoop.hive.metastore.api.AlreadyExistsException(
                  "Table already exists");
            })
        .when(spyOperations)
        .persistTable(any(), anyBoolean(), any());
  }

  private void concurrentCommitAndThrowException(
      HiveViewOperations realOperations,
      HiveViewOperations spyOperations,
      BaseView baseView,
      AtomicReference<HiveLock> lock)
      throws TException, InterruptedException {
    // Simulate a communication error after a successful commit
    doAnswer(
            i -> {
              org.apache.hadoop.hive.metastore.api.Table tbl =
                  i.getArgument(0, org.apache.hadoop.hive.metastore.api.Table.class);
              String location = i.getArgument(2, String.class);
              realOperations.persistTable(tbl, true, location);
              // Simulate lock expiration or removal
              lock.get().unlock();
              baseView.operations().refresh();
              baseView.updateProperties().set("k1", "v1").set("k2", "v2").commit();
              throw new TException("Datacenter on fire");
            })
        .when(spyOperations)
        .persistTable(any(), anyBoolean(), any());
  }

  private void failCommitAndThrowException(HiveViewOperations spyOperations)
      throws TException, InterruptedException {
    doThrow(new TException("Datacenter on fire"))
        .when(spyOperations)
        .persistTable(any(), anyBoolean(), any());
  }

  private void breakFallbackCatalogCommitCheck(HiveViewOperations spyOperations) {
    when(spyOperations.refresh())
        .thenThrow(new RuntimeException("Still on fire")); // Failure on commit check
  }

  private boolean metadataFileExists(ViewMetadata metadata) {
    return new File(metadata.metadataFileLocation().replace("file:", "")).exists();
  }

  private int metadataFileCount(ViewMetadata metadata) {
    return new File(metadata.metadataFileLocation().replace("file:", ""))
        .getParentFile()
        .listFiles(file -> file.getName().endsWith("metadata.json"))
        .length;
  }
}
