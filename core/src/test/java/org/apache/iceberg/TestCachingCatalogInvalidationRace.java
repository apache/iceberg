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

import com.google.common.collect.Maps;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.NoSuchTableException;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.LocationProvider;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.FakeTicker;
import org.junit.jupiter.api.Test;

/**
 * Deterministic regression test for the race reported in #17338: a concurrent {@code
 * CachingCatalog#invalidateTable()} must not be overwritten by the unconditional {@code put()} on
 * the metadata-table path of {@code CachingCatalog#loadTable(TableIdentifier)}.
 *
 * <p>The interleaving is forced with a latch instead of timing:
 *
 * <ol>
 *   <li>a loader thread starts {@code loadTable(table.partitions)}: the metadata-table wrapper is
 *       built and cached, then the underlying data table is cached;</li>
 *   <li>building the final wrapper instance (via {@code
 *       MetadataTableUtils.createMetadataTableInstance}) calls {@code TableOperations.current()},
 *       which the stub parks on a latch — the cache now holds the metadata-table entry, the load
 *       is still in flight and no cache lock is held;</li>
 *   <li>the main thread invalidates the metadata-table entry while the loader is parked and waits
 *       until the invalidation completed;</li>
 *   <li>only then is the loader released to publish its result.</li>
 * </ol>
 *
 * <p>Before the fix, the unconditional {@code tableCache.put()} resurrects the entry that the
 * invalidation just removed, so the stale entry stays visible in the cache until the TTL expires.
 * After the fix the publication is a conditional update that only replaces the exact instance
 * loaded by this call, so the invalidated (absent) entry stays absent and the next loadTable()
 * reloads it from the catalog.
 */
public class TestCachingCatalogInvalidationRace {

  private static final Duration EXPIRATION = Duration.ofMinutes(5);
  private static final TableIdentifier BASE_IDENT = TableIdentifier.of("test", "ns", "tbl");
  private static final TableIdentifier META_IDENT =
      TableIdentifier.of("test", "ns", "tbl", "partitions");

  @Test
  public void testInvalidateDuringMetadataLoadIsNotResurrected() throws Exception {
    CountDownLatch windowOpen = new CountDownLatch(1);
    CountDownLatch releaseWindow = new CountDownLatch(1);

    FakeCatalog catalog = new FakeCatalog(windowOpen, releaseWindow);
    TestableCachingCatalog cachingCatalog =
        TestableCachingCatalog.wrap(catalog, EXPIRATION, new FakeTicker());

    AtomicReference<Throwable> loaderFailure = new AtomicReference<>();
    Thread loader =
        new Thread(
            () -> {
              try {
                cachingCatalog.loadTable(META_IDENT);
              } catch (Throwable t) {
                loaderFailure.set(t);
              }
            },
            "caching-catalog-loader");
    loader.start();

    // The loader parks while building the final wrapper: both the metadata-table and data-table
    // entries are already cached, the load is still in flight and no cache lock is held
    // (see StubTableOperations).
    assertThat(windowOpen.await(30, TimeUnit.SECONDS))
        .as("loader must reach the window between caching the entry and publishing the wrapper")
        .isTrue();

    try {
      assertThat(cachingCatalog.cache().asMap())
          .as("precondition: the metadata-table entry is cached while the loader is parked")
          .containsKey(META_IDENT);

      // Invalidate while the loader is parked, i.e. strictly inside the window.
      AtomicReference<Throwable> invalidatorFailure = new AtomicReference<>();
      CountDownLatch invalidateDone = new CountDownLatch(1);
      Thread invalidator =
          new Thread(
              () -> {
                try {
                  cachingCatalog.invalidateTable(META_IDENT);
                } catch (Throwable t) {
                  invalidatorFailure.set(t);
                } finally {
                  invalidateDone.countDown();
                }
              },
              "caching-catalog-invalidator");
      invalidator.start();

      assertThat(invalidateDone.await(30, TimeUnit.SECONDS))
          .as("invalidateTable() must complete while the loader is parked")
          .isTrue();
      assertThat(invalidatorFailure.get()).isNull();
      assertThat(cachingCatalog.cache().asMap())
          .as("the invalidated entry must be absent while the load is still in flight")
          .doesNotContainKey(META_IDENT);
    } finally {
      // Always release the loader, even if an assertion above fails.
      releaseWindow.countDown();
    }

    loader.join(TimeUnit.SECONDS.toMillis(30));

    assertThat(loaderFailure.get()).as("loader must not fail").isNull();
    assertThat(loader.isAlive()).isFalse();

    // The in-flight load must not resurrect the invalidated entry.
    assertThat(cachingCatalog.cache().asMap())
        .as(
            "an in-flight loadTable() must not resurrect an entry invalidated during the load "
                + "(issue #17338)")
        .doesNotContainKey(META_IDENT);

    // The next load reloads from the catalog and caches again.
    Table reloaded = cachingCatalog.loadTable(META_IDENT);
    assertThat(reloaded).isInstanceOf(BaseMetadataTable.class);
    assertThat(cachingCatalog.cache().asMap()).containsKey(META_IDENT);
  }

  /** In-memory catalog returning a real {@link BaseTable} and a metadata-table wrapper. */
  static class FakeCatalog implements Catalog {
    private final Map<TableIdentifier, Table> tables = Maps.newConcurrentMap<>();
    private final StubTableOperations baseOps;

    FakeCatalog(CountDownLatch windowOpen, CountDownLatch releaseWindow) {
      TableMetadata metadata =
          TableMetadata.newTableMetadata(
              new Schema(Types.NestedField.required(1, "id", Types.LongType.get())),
              PartitionSpec.unpartitioned(),
              SortOrder.unsorted(),
              "file:///fake/tbl",
              Map.of());
      this.baseOps = new StubTableOperations(metadata, windowOpen, releaseWindow);
      tables.put(BASE_IDENT, new BaseTable(baseOps, "test.ns.tbl"));
    }

    @Override
    public Table loadTable(TableIdentifier ident) {
      if (META_IDENT.equals(ident)) {
        Table base = tables.get(BASE_IDENT);
        return MetadataTableUtils.createMetadataTableInstance(base, MetadataTableType.PARTITIONS);
      }

      if (BASE_IDENT.equals(ident)) {
        // The data-table load has begun; arm the stub so that the next TableOperations.current()
        // call (the one made by CachingCatalog while building the final wrapper, after both
        // cache reads) parks and opens the race window.
        baseOps.armParkOnce();
        return tables.get(BASE_IDENT);
      }

      throw new NoSuchTableException("Table does not exist: %s", ident);
    }

    @Override
    public void invalidateTable(TableIdentifier ident) {
      // No external state to invalidate; the race target is the CachingCatalog cache itself.
    }

    @Override
    public List<TableIdentifier> listTables(Namespace namespace) {
      return List.of(BASE_IDENT);
    }

    @Override
    public boolean dropTable(TableIdentifier ident, boolean purge) {
      return tables.remove(ident) != null;
    }

    @Override
    public void renameTable(TableIdentifier from, TableIdentifier to) {
      throw new UnsupportedOperationException("not needed for this test");
    }

    @Override
    public TableBuilder buildTable(TableIdentifier identifier, Schema schema) {
      throw new UnsupportedOperationException("not needed for this test");
    }

    @Override
    public String name() {
      return "fake";
    }
  }

  /**
   * Minimal {@link TableOperations} backed by immutable in-memory metadata.
   *
   * <p>{@link #armParkOnce()} makes the next {@link #current()} call park on a latch. The test
   * arms it when the data-table load starts, so the parked call is the one made by {@code
   * CachingCatalog.loadTable()} while building the final metadata-table wrapper: at that point
   * both cache entries exist and no cache lock is held, which is exactly the window in which the
   * original unconditional {@code put()} raced with {@code invalidateTable()}.
   */
  static class StubTableOperations implements TableOperations {
    private final TableMetadata metadata;
    private final CountDownLatch windowOpen;
    private final CountDownLatch releaseWindow;
    private boolean parkArmed = false;

    StubTableOperations(
        TableMetadata metadata, CountDownLatch windowOpen, CountDownLatch releaseWindow) {
      this.metadata = metadata;
      this.windowOpen = windowOpen;
      this.releaseWindow = releaseWindow;
    }

    synchronized void armParkOnce() {
      parkArmed = true;
    }

    @Override
    public TableMetadata current() {
      boolean park = false;
      synchronized (this) {
        if (parkArmed) {
          parkArmed = false;
          park = true;
        }
      }

      if (park) {
        windowOpen.countDown();
        try {
          if (!releaseWindow.await(30, TimeUnit.SECONDS)) {
            throw new IllegalStateException("test window was never released");
          }
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
          throw new IllegalStateException(e);
        }
      }
      return metadata;
    }

    @Override
    public TableMetadata refresh() {
      return metadata;
    }

    @Override
    public void commit(TableMetadata base, TableMetadata newMetadata) {
      throw new UnsupportedOperationException("not needed for this test");
    }

    @Override
    public FileIO io() {
      throw new UnsupportedOperationException("not needed for this test");
    }

    @Override
    public String metadataFileLocation(String fileName) {
      return "file:///fake/" + fileName;
    }

    @Override
    public LocationProvider locationProvider() {
      throw new UnsupportedOperationException("not needed for this test");
    }
  }
}
