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
package org.apache.iceberg.spark.extensions;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.execution.SparkPlan;
import org.apache.spark.sql.execution.datasources.v2.BatchScanExec;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/**
 * Verifies the read side of the SCALAR index at the SQL level: once {@code build_scalar_index} has
 * populated an index, a subsequent equality query on the indexed column returns the correct row --
 * functional correctness, which never depends on pruning actually kicking in. Whether {@code
 * FileScanTaskFilteringScan} (the mechanism that actually enforces pruning) narrows the planned
 * file set correctly is verified separately and in isolation by {@code
 * TestFileScanTaskFilteringScan}: {@code Dataset#inputFiles()} does not reflect Iceberg's
 * DataSourceV2 scans in this Spark version, so it is not a usable signal at this level.
 */
public class TestScalarIndexScanPruning extends ExtensionsTestBase {

  @AfterEach
  public void removeTable() {
    sql("DROP TABLE IF EXISTS %s", tableName);
  }

  @Test
  public void testEqualityQueryReturnsCorrectRowAfterIndexBuild() {
    sql("CREATE TABLE %s (id bigint NOT NULL, data string) USING iceberg", tableName);
    // Separate INSERTs so the rows land in separate data files -- otherwise there is nothing for
    // the index to prune between.
    sql("INSERT INTO TABLE %s VALUES (1, 'aaa')", tableName);
    sql("INSERT INTO TABLE %s VALUES (2, 'bbb')", tableName);
    sql("INSERT INTO TABLE %s VALUES (3, 'ccc')", tableName);

    sql(
        "CALL %s.system.build_scalar_index(table => '%s', columns => array('data'),"
            + " transform => 'HASH')",
        catalogName, tableIdent);

    List<Object[]> result = sql("SELECT id, data FROM %s WHERE data = 'bbb'", tableName);
    assertThat(result).hasSize(1);
    assertThat(result.get(0)[0]).isEqualTo(2L);
    assertThat(result.get(0)[1]).isEqualTo("bbb");
  }

  @Test
  public void testEqualityQueryOnAbsentValueReturnsNoRows() {
    sql("CREATE TABLE %s (id bigint NOT NULL, data string) USING iceberg", tableName);
    sql("INSERT INTO TABLE %s VALUES (1, 'aaa')", tableName);
    sql("INSERT INTO TABLE %s VALUES (2, 'bbb')", tableName);

    sql(
        "CALL %s.system.build_scalar_index(table => '%s', columns => array('data'),"
            + " transform => 'HASH')",
        catalogName, tableIdent);

    List<Object[]> result = sql("SELECT id FROM %s WHERE data = 'does-not-exist'", tableName);
    assertThat(result).isEmpty();
  }

  @Test
  public void testQueryStillCorrectWithoutAnyIndex() {
    // Sanity check that nothing about tryPruneUsingScalarIndex breaks a table with no index at
    // all -- this is the common case (most tables), so it must be a complete no-op.
    sql("CREATE TABLE %s (id bigint NOT NULL, data string) USING iceberg", tableName);
    sql("INSERT INTO TABLE %s VALUES (1, 'aaa'), (2, 'bbb')", tableName);

    List<Object[]> result = sql("SELECT id FROM %s WHERE data = 'bbb'", tableName);
    assertThat(result).hasSize(1);
    assertThat(result.get(0)[0]).isEqualTo(2L);
  }

  @Test
  public void testQueryCorrectAfterTableChangesSinceIndexBuild() {
    // Exercises the covered/uncovered-files staleness path: a commit lands after the index is
    // built, so the index's snapshot no longer matches table.currentSnapshot() exactly.
    sql("CREATE TABLE %s (id bigint NOT NULL, data string) USING iceberg", tableName);
    sql("INSERT INTO TABLE %s VALUES (1, 'aaa')", tableName);
    sql("INSERT INTO TABLE %s VALUES (2, 'bbb')", tableName);

    sql(
        "CALL %s.system.build_scalar_index(table => '%s', columns => array('data'),"
            + " transform => 'HASH')",
        catalogName, tableIdent);

    // New commit after the index was built -- this row lives only in an "uncovered" file.
    sql("INSERT INTO TABLE %s VALUES (3, 'ccc')", tableName);

    // Covered file, resolvable via the (now-stale) index.
    List<Object[]> covered = sql("SELECT id, data FROM %s WHERE data = 'aaa'", tableName);
    assertThat(covered).hasSize(1);
    assertThat(covered.get(0)[0]).isEqualTo(1L);

    // Uncovered file, added after the index's snapshot -- must still be found even though the
    // index knows nothing about it.
    List<Object[]> uncovered = sql("SELECT id, data FROM %s WHERE data = 'ccc'", tableName);
    assertThat(uncovered).hasSize(1);
    assertThat(uncovered.get(0)[0]).isEqualTo(3L);

    // Absent from both covered and uncovered files -- must still return empty.
    List<Object[]> absent = sql("SELECT id FROM %s WHERE data = 'does-not-exist'", tableName);
    assertThat(absent).isEmpty();
  }

  @Test
  public void testQueryCorrectAfterCompactionSinceIndexBuild() {
    // Compaction is a non-append snapshot between the index's snapshot and the current one --
    // uncoveredFilePathsSince must detect this and force a full fallback (not prune at all),
    // rather than resolve matches against file paths compaction may have rewritten away. Without
    // that safeguard, a row physically moved during compaction into a file outside both the
    // index's covered matches and the (incomplete) uncovered set would silently never be scanned.
    sql("CREATE TABLE %s (id bigint NOT NULL, data string) USING iceberg", tableName);
    sql("INSERT INTO TABLE %s VALUES (1, 'aaa')", tableName);
    sql("INSERT INTO TABLE %s VALUES (2, 'bbb')", tableName);

    sql(
        "CALL %s.system.build_scalar_index(table => '%s', columns => array('data'),"
            + " transform => 'HASH')",
        catalogName, tableIdent);

    sql("CALL %s.system.rewrite_data_files(table => '%s')", catalogName, tableIdent);

    List<Object[]> result = sql("SELECT id, data FROM %s WHERE data = 'aaa'", tableName);
    assertThat(result).hasSize(1);
    assertThat(result.get(0)[0]).isEqualTo(1L);
    assertThat(result.get(0)[1]).isEqualTo("aaa");
  }

  @Test
  public void testRangeQueryResolvesViaIdentityIndex() {
    sql("CREATE TABLE %s (id bigint NOT NULL, data string) USING iceberg", tableName);
    sql("INSERT INTO TABLE %s VALUES (1, 'a')", tableName);
    sql("INSERT INTO TABLE %s VALUES (5, 'b')", tableName);
    sql("INSERT INTO TABLE %s VALUES (10, 'c')", tableName);

    sql(
        "CALL %s.system.build_scalar_index(table => '%s', columns => array('id'),"
            + " transform => 'IDENTITY')",
        catalogName, tableIdent);

    // A two-sided range -- Spark decomposes this into two range predicates on the same column,
    // which tryPruneUsingScalarIndex must combine into a single [lower, upper] bound.
    List<Object[]> between = sql("SELECT id, data FROM %s WHERE id > 3 AND id < 8", tableName);
    assertThat(between).hasSize(1);
    assertThat(between.get(0)[0]).isEqualTo(5L);
    assertThat(between.get(0)[1]).isEqualTo("b");

    // A one-sided range.
    List<Object[]> atLeast = sql("SELECT id FROM %s WHERE id >= 5", tableName);
    assertThat(atLeast).extracting(r -> r[0]).containsExactlyInAnyOrder(5L, 10L);

    // A range matching nothing.
    List<Object[]> none = sql("SELECT id FROM %s WHERE id > 100", tableName);
    assertThat(none).isEmpty();
  }

  @Test
  public void testRangeQueryFallsBackSafelyForHashIndex() {
    // HASH scatters values across buckets, so a range predicate cannot be resolved via a
    // HASH-transform index -- must still return correct results via the normal (residual-filter)
    // path rather than attempt to use the index for something it cannot answer.
    sql("CREATE TABLE %s (id bigint NOT NULL, data string) USING iceberg", tableName);
    sql("INSERT INTO TABLE %s VALUES (1, 'a')", tableName);
    sql("INSERT INTO TABLE %s VALUES (5, 'b')", tableName);
    sql("INSERT INTO TABLE %s VALUES (10, 'c')", tableName);

    sql(
        "CALL %s.system.build_scalar_index(table => '%s', columns => array('id'),"
            + " transform => 'HASH')",
        catalogName, tableIdent);

    List<Object[]> result = sql("SELECT id, data FROM %s WHERE id > 3 AND id < 8", tableName);
    assertThat(result).hasSize(1);
    assertThat(result.get(0)[0]).isEqualTo(5L);
    assertThat(result.get(0)[1]).isEqualTo("b");
  }

  @Test
  public void testInPredicateResolvesViaHashIndex() {
    sql("CREATE TABLE %s (id bigint NOT NULL, data string) USING iceberg", tableName);
    sql("INSERT INTO TABLE %s VALUES (1, 'aaa')", tableName);
    sql("INSERT INTO TABLE %s VALUES (2, 'bbb')", tableName);
    sql("INSERT INTO TABLE %s VALUES (3, 'ccc')", tableName);

    sql(
        "CALL %s.system.build_scalar_index(table => '%s', columns => array('data'),"
            + " transform => 'HASH')",
        catalogName, tableIdent);

    List<Object[]> result = sql("SELECT id, data FROM %s WHERE data IN ('aaa', 'ccc')", tableName);
    assertThat(result).extracting(r -> r[0]).containsExactlyInAnyOrder(1L, 3L);

    // A mix of present and absent values -- must return only the present one.
    List<Object[]> mixed =
        sql("SELECT id FROM %s WHERE data IN ('bbb', 'does-not-exist')", tableName);
    assertThat(mixed).extracting(r -> r[0]).containsExactly(2L);

    // No values present at all.
    List<Object[]> none =
        sql("SELECT id FROM %s WHERE data IN ('does-not-exist-1', 'does-not-exist-2')", tableName);
    assertThat(none).isEmpty();
  }

  @Test
  public void testInPredicateResolvesViaIdentityIndex() {
    sql("CREATE TABLE %s (id bigint NOT NULL, data string) USING iceberg", tableName);
    sql("INSERT INTO TABLE %s VALUES (1, 'a')", tableName);
    sql("INSERT INTO TABLE %s VALUES (5, 'b')", tableName);
    sql("INSERT INTO TABLE %s VALUES (10, 'c')", tableName);

    sql(
        "CALL %s.system.build_scalar_index(table => '%s', columns => array('id'),"
            + " transform => 'IDENTITY')",
        catalogName, tableIdent);

    List<Object[]> result = sql("SELECT id, data FROM %s WHERE id IN (1, 10)", tableName);
    assertThat(result).extracting(r -> r[0]).containsExactlyInAnyOrder(1L, 10L);
  }

  @Test
  public void testPlanningCostBoundFallsBackSafely() {
    // Forces a query to resolve to more candidate leaf files than an aggressively low
    // scalar-index.max-candidate-leaf-files bound allows, and confirms correctness is preserved
    // via the normal fallback path regardless -- this doesn't prove the bound is what caused the
    // fallback (a correct result looks the same either way from SQL), only that setting one
    // doesn't break anything.
    sql("CREATE TABLE %s (id bigint NOT NULL, data string) USING iceberg", tableName);
    sql("INSERT INTO TABLE %s VALUES (1, 'a')", tableName);
    sql("INSERT INTO TABLE %s VALUES (300, 'z')", tableName);

    sql(
        "CALL %s.system.build_scalar_index(table => '%s', columns => array('id'),"
            + " transform => 'IDENTITY', options => map('target-leaf-files', '2'))",
        catalogName, tableIdent);

    sql(
        "ALTER TABLE %s SET TBLPROPERTIES ('scalar-index.max-candidate-leaf-files' = '1')",
        tableName);

    List<Object[]> result = sql("SELECT id, data FROM %s WHERE id IN (1, 300)", tableName);
    assertThat(result).extracting(r -> r[0]).containsExactlyInAnyOrder(1L, 300L);
  }

  @Test
  public void testQueryCorrectAfterKeyColumnTypePromotion() {
    // A HASH index built on an int column, then promoted int -> long, then made stale by a new
    // append. -1 hashes to a different bucket as int vs long, so the stale index would resolve 0
    // covered matches and prune to the uncovered file only, dropping the covered row that actually
    // matches -- a wrong (empty) result. The type-promotion guard must detect the changed key type
    // and fall back to normal planning so the row is still returned.
    sql("CREATE TABLE %s (id int NOT NULL, data string) USING iceberg", tableName);
    sql("INSERT INTO TABLE %s VALUES (-1, 'neg')", tableName);
    sql("INSERT INTO TABLE %s VALUES (2, 'two')", tableName);

    sql(
        "CALL %s.system.build_scalar_index(table => '%s', columns => array('id'),"
            + " transform => 'HASH')",
        catalogName, tableIdent);

    sql("ALTER TABLE %s ALTER COLUMN id TYPE bigint", tableName);
    // New append after the promotion, so the index is also stale (has an uncovered file).
    sql("INSERT INTO TABLE %s VALUES (100, 'hundred')", tableName);

    List<Object[]> result = sql("SELECT data FROM %s WHERE id = -1", tableName);
    assertThat(result).hasSize(1);
    assertThat(result.get(0)[0]).isEqualTo("neg");
  }

  @Test
  public void testCompositeZorderIndexEqualityReturnsCorrectRow() {
    sql("CREATE TABLE %s (id bigint NOT NULL, data string) USING iceberg", tableName);
    // Separate INSERTs so the rows land in separate data files -- otherwise there is nothing for
    // the index to prune between.
    sql("INSERT INTO TABLE %s VALUES (1, 'aaa')", tableName);
    sql("INSERT INTO TABLE %s VALUES (2, 'bbb')", tableName);
    sql("INSERT INTO TABLE %s VALUES (3, 'ccc')", tableName);

    sql(
        "CALL %s.system.build_scalar_index(table => '%s', columns => array('id', 'data'),"
            + " transform => 'ZORDER')",
        catalogName, tableIdent);

    // Both key columns are constrained, so the composite index resolves a bounding Z-range; the
    // residual (id = 2 AND data = 'bbb') re-check must still return exactly the matching row.
    List<Object[]> result = sql("SELECT id, data FROM %s WHERE id = 2 AND data = 'bbb'", tableName);
    assertThat(result).hasSize(1);
    assertThat(result.get(0)[0]).isEqualTo(2L);
    assertThat(result.get(0)[1]).isEqualTo("bbb");
  }

  @Test
  public void absentKeyPrunesToNoFiles() {
    createThreeFileTable();
    sql(
        "CALL %s.system.build_scalar_index(table => '%s', columns => array('data'),"
            + " transform => 'HASH')",
        catalogName, tableIdent);

    assertPrunedToNoFiles("data = 'does-not-exist'", "concat(data, '') = 'does-not-exist'");
    assertPrunedToNoFiles(
        "data IN ('missing-1', 'missing-2')", "concat(data, '') IN ('missing-1', 'missing-2')");
    assertThat(plannedInputPartitions("data = 'bbb'")).isEqualTo(1);
  }

  @Test
  public void absentCompositeKeyPrunesToNoFiles() {
    createThreeFileTable();
    sql(
        "CALL %s.system.build_scalar_index(table => '%s', columns => array('id', 'data'),"
            + " transform => 'ZORDER')",
        catalogName, tableIdent);

    assertPrunedToNoFiles(
        "id = 2 AND data = 'does-not-exist'", "id + 0 = 2 AND concat(data, '') = 'does-not-exist'");
    assertPrunedToNoFiles(
        "id IN (1, 3) AND data IN ('missing-1', 'missing-2')",
        "id + 0 IN (1, 3) AND concat(data, '') IN ('missing-1', 'missing-2')");
  }

  @Test
  public void absentKeyStillReadsFilesAppendedAfterTheIndex() {
    createThreeFileTable();
    sql(
        "CALL %s.system.build_scalar_index(table => '%s', columns => array('data'),"
            + " transform => 'HASH')",
        catalogName, tableIdent);
    // A single file, so its min/max bounds span both rows.
    sql(
        "INSERT INTO TABLE %s SELECT /*+ COALESCE(1) */ * FROM VALUES (4, 'ddd'), (5, 'fff')",
        tableName);

    // Absent from the covered files, present in the uncovered one.
    List<Object[]> appended = sql("SELECT id FROM %s WHERE data = 'ddd'", tableName);
    assertThat(appended).extracting(r -> r[0]).containsExactly(4L);
    assertThat(plannedInputPartitions("data = 'ddd'")).isEqualTo(1);

    // Absent everywhere, but within the uncovered file's min/max bounds so column stats cannot
    // skip it: only the uncovered file is read.
    assertThat(sql("SELECT id FROM %s WHERE data = 'eee'", tableName)).isEmpty();
    assertThat(plannedInputPartitions("data = 'eee'")).isEqualTo(1);
  }

  private void createThreeFileTable() {
    // A file open cost above the split size plans every data file as its own input partition, so
    // the partition count is the number of files read.
    sql(
        "CREATE TABLE %s (id bigint NOT NULL, data string) USING iceberg"
            + " TBLPROPERTIES ('read.split.open-file-cost' = '1073741824')",
        tableName);
    sql("INSERT INTO TABLE %s VALUES (1, 'aaa')", tableName);
    sql("INSERT INTO TABLE %s VALUES (2, 'bbb')", tableName);
    sql("INSERT INTO TABLE %s VALUES (3, 'ccc')", tableName);
  }

  /**
   * Asserts that {@code indexedPredicate} plans no input partitions and returns the same rows as
   * {@code equivalentPredicate}, which is equivalent but cannot be resolved through an index.
   */
  private void assertPrunedToNoFiles(String indexedPredicate, String equivalentPredicate) {
    List<Object[]> expected =
        sql("SELECT id, data FROM %s WHERE %s ORDER BY id", tableName, equivalentPredicate);
    List<Object[]> actual =
        sql("SELECT id, data FROM %s WHERE %s ORDER BY id", tableName, indexedPredicate);

    assertEquals("Pruned scan must match the unpruned result", expected, actual);
    assertThat(actual).isEmpty();
    assertThat(plannedInputPartitions(indexedPredicate)).isZero();
  }

  private int plannedInputPartitions(String predicate) {
    Dataset<Row> df = spark.sql(String.format("SELECT id FROM %s WHERE %s", tableName, predicate));
    List<SparkPlan> scans = SparkPlanUtil.collectBatchScans(df.queryExecution().executedPlan());
    assertThat(scans).hasSize(1);
    return ((BatchScanExec) scans.get(0)).scan().toBatch().planInputPartitions().length;
  }
}
