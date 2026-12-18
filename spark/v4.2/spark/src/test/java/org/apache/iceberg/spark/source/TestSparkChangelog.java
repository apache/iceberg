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
package org.apache.iceberg.spark.source;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.withSettings;

import java.util.Map;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.spark.SparkReadOptions;
import org.apache.iceberg.spark.TestBaseWithCatalog;
import org.apache.spark.sql.connector.catalog.ChangelogContext;
import org.apache.spark.sql.connector.catalog.ChangelogContext.DeduplicationMode;
import org.apache.spark.sql.connector.catalog.ChangelogRange;
import org.apache.spark.sql.connector.expressions.Expression;
import org.apache.spark.sql.connector.expressions.Expressions;
import org.apache.spark.sql.connector.expressions.filter.Predicate;
import org.apache.spark.sql.connector.read.Scan;
import org.apache.spark.sql.connector.read.ScanBuilder;
import org.apache.spark.sql.connector.read.SupportsPushDownLimit;
import org.apache.spark.sql.connector.read.SupportsPushDownRequiredColumns;
import org.apache.spark.sql.connector.read.SupportsPushDownV2Filters;
import org.apache.spark.sql.connector.read.SupportsReportStatistics;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.sql.util.CaseInsensitiveStringMap;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class TestSparkChangelog extends TestBaseWithCatalog {

  @BeforeEach
  void createTable() {
    sql(
        "CREATE TABLE %s (id bigint) USING iceberg TBLPROPERTIES ('format-version'='2')",
        tableName);
  }

  @AfterEach
  void removeTable() {
    sql("DROP TABLE IF EXISTS %s", tableName);
  }

  @Test
  void plansEmptyScan() {
    Scan scan =
        buildScan(validationCatalog.loadTable(tableIdent), new ChangelogRange.UnboundedRange());
    assertThat(((SupportsReportStatistics) scan).estimateStatistics().numRows()).hasValue(0L);
  }

  @Test
  void exposesNativeScanSchema() {
    Scan scan =
        buildScan(validationCatalog.loadTable(tableIdent), new ChangelogRange.UnboundedRange());
    assertThat(scan.readSchema().fieldNames())
        .containsExactly(
            "id",
            "_row_id",
            "_last_updated_sequence_number",
            "_change_type",
            "_commit_version",
            "_commit_timestamp");
  }

  @Test
  void prunesDataColumnsNamedLikeHiddenTableMetadata() {
    sql("ALTER TABLE %s ADD COLUMN _file BIGINT", tableName);
    SparkChangelog changelog = rawChangelog(new ChangelogRange.UnboundedRange());
    ScanBuilder builder = changelog.newScanBuilder(CaseInsensitiveStringMap.empty());
    StructType requested = new StructType().add(changelog.sparkSchema().apply("_file"));
    ((SupportsPushDownRequiredColumns) builder).pruneColumns(requested);

    assertThat(builder.build().readSchema()).isEqualTo(requested);
  }

  @Test
  void prunesColumnsAndPreservesRequiredRowLineage() {
    sql("ALTER TABLE %s SET TBLPROPERTIES ('format-version'='3')", tableName);
    SparkChangelog changelog =
        new SparkChangelog(
            validationCatalog.loadTable(tableIdent),
            new ChangelogContext(
                new ChangelogRange.UnboundedRange(), DeduplicationMode.NONE, true));
    StructType schema = changelog.sparkSchema();
    StructType requested =
        new StructType()
            .add(schema.apply("_row_id"))
            .add(schema.apply("_last_updated_sequence_number"))
            .add(schema.apply("_commit_version"));
    ScanBuilder builder = changelog.newScanBuilder(CaseInsensitiveStringMap.empty());
    ((SupportsPushDownRequiredColumns) builder).pruneColumns(requested);

    assertThat(builder.build().readSchema()).isEqualTo(requested);
  }

  @Test
  void pushesDataPredicatesAndLeavesCommitPredicatesForSpark() {
    sql("INSERT INTO %s VALUES (1)", tableName);
    sql("INSERT INTO %s VALUES (2)", tableName);
    SparkChangelog changelog = rawChangelog(new ChangelogRange.UnboundedRange());
    SupportsPushDownV2Filters builder =
        (SupportsPushDownV2Filters) changelog.newScanBuilder(CaseInsensitiveStringMap.empty());
    Predicate data =
        new Predicate("=", new Expression[] {Expressions.column("id"), Expressions.literal(1L)});
    Predicate commit =
        new Predicate(
            "=", new Expression[] {Expressions.column("_commit_version"), Expressions.literal(1L)});

    assertThat(builder.pushPredicates(new Predicate[] {data, commit}))
        .containsExactlyInAnyOrder(data, commit);
    assertThat(builder.pushedPredicates()).containsExactly(data);
    assertThat(((SupportsReportStatistics) builder.build()).estimateStatistics().numRows())
        .hasValue(1L);
  }

  @Test
  void partiallyPushesLimit() {
    SparkChangelog changelog = rawChangelog(new ChangelogRange.UnboundedRange());
    SupportsPushDownLimit builder =
        (SupportsPushDownLimit) changelog.newScanBuilder(CaseInsensitiveStringMap.empty());

    assertThat(builder.pushLimit(1)).isTrue();
    assertThat(builder.isPartiallyPushed()).isTrue();
  }

  @ParameterizedTest
  @CsvSource({
    "true, true, true, 3",
    "true, true, false, 1",
    "true, false, true, 2",
    "true, false, false, 0",
    "false, true, true, 3",
    "false, true, false, 1",
    "false, false, true, 2",
    "false, false, false, 0"
  })
  void plansCommitRange(
      boolean byVersion, boolean startInclusive, boolean endInclusive, long expectedRows) {
    sql("INSERT INTO %s VALUES (1)", tableName);
    Table table = validationCatalog.loadTable(tableIdent);
    Snapshot start = table.currentSnapshot();
    waitUntilAfter(start.timestampMillis());
    sql("INSERT INTO %s VALUES (2), (3)", tableName);
    table.refresh();
    Snapshot end = table.currentSnapshot();
    ChangelogRange range =
        byVersion
            ? new ChangelogRange.VersionRange(
                Long.toString(start.sequenceNumber()),
                Optional.of(Long.toString(end.sequenceNumber())),
                startInclusive,
                endInclusive)
            : new ChangelogRange.TimestampRange(
                TimeUnit.MILLISECONDS.toMicros(start.timestampMillis()),
                Optional.of(TimeUnit.MILLISECONDS.toMicros(end.timestampMillis())),
                startInclusive,
                endInclusive);

    Scan scan = buildScan(table, range);
    assertThat(((SupportsReportStatistics) scan).estimateStatistics().numRows())
        .hasValue(expectedRows);
  }

  @Test
  void skipsCommitsWithTimestampsOutsideTheRange() {
    sql("INSERT INTO %s VALUES (1)", tableName);
    Table table = validationCatalog.loadTable(tableIdent);
    Snapshot first = table.currentSnapshot();
    sql("INSERT INTO %s VALUES (2)", tableName);
    table.refresh();
    Snapshot second = table.currentSnapshot();
    sql("INSERT INTO %s VALUES (3)", tableName);
    table.refresh();

    Table skewed =
        mock(
            Table.class,
            withSettings()
                .extraInterfaces(HasTableOperations.class)
                .defaultAnswer(delegatesTo(table)));
    Snapshot skewedSnapshot = mock(Snapshot.class, delegatesTo(second));
    when(skewedSnapshot.timestampMillis()).thenReturn(first.timestampMillis() - 1);
    when(skewed.snapshot(second.snapshotId())).thenReturn(skewedSnapshot);

    ChangelogRange range =
        new ChangelogRange.TimestampRange(
            TimeUnit.MILLISECONDS.toMicros(first.timestampMillis()), Optional.empty(), true, true);
    Scan scan = buildScan(skewed, range);
    assertThat(((SupportsReportStatistics) scan).estimateStatistics().numRows()).hasValue(2L);
  }

  @Test
  void includesStartingSnapshotWithExpiredParent() {
    sql("INSERT INTO %s VALUES (1)", tableName);
    Table table = validationCatalog.loadTable(tableIdent);
    long parentId = table.currentSnapshot().snapshotId();
    sql("INSERT INTO %s VALUES (2), (3)", tableName);
    table.refresh();
    long startVersion = table.currentSnapshot().sequenceNumber();
    table.expireSnapshots().expireSnapshotId(parentId).commit();
    assertThat(table.snapshot(parentId)).isNull();

    ChangelogRange range =
        new ChangelogRange.VersionRange(Long.toString(startVersion), Optional.empty(), true, true);
    Scan scan = buildScan(table, range);
    assertThat(((SupportsReportStatistics) scan).estimateStatistics().numRows()).hasValue(2L);
  }

  @Test
  void rejectsUnknownVersion() {
    ChangelogRange range = new ChangelogRange.VersionRange("1", Optional.empty(), true, true);
    Table table = validationCatalog.loadTable(tableIdent);
    assertThatThrownBy(() -> buildScan(table, range))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Cannot find Iceberg snapshot with sequence number: 1");
  }

  @Test
  void distinguishesCommitRanges() {
    sql("INSERT INTO %s VALUES (1)", tableName);
    Table table = validationCatalog.loadTable(tableIdent);
    String first = Long.toString(table.currentSnapshot().sequenceNumber());
    sql("INSERT INTO %s VALUES (2)", tableName);
    table.refresh();
    String second = Long.toString(table.currentSnapshot().sequenceNumber());

    ChangelogRange firstCommit =
        new ChangelogRange.VersionRange(first, Optional.of(first), true, true);
    ChangelogRange secondCommit =
        new ChangelogRange.VersionRange(second, Optional.of(second), true, true);
    assertThat(buildScan(table, firstCommit))
        .isEqualTo(buildScan(table, firstCommit))
        .isNotEqualTo(buildScan(table, secondCommit));
  }

  @Test
  void distinguishesChangelogSourcesWithTheSameProjection() {
    sql("INSERT INTO %s VALUES (1)", tableName);
    Table table = validationCatalog.loadTable(tableIdent);
    ScanBuilder cdc =
        rawChangelog(new ChangelogRange.UnboundedRange())
            .newScanBuilder(CaseInsensitiveStringMap.empty());
    ScanBuilder changes =
        new SparkChangelogTable(table)
            .newScanBuilder(
                new CaseInsensitiveStringMap(
                    Map.of(
                        SparkReadOptions.END_SNAPSHOT_ID,
                        Long.toString(table.currentSnapshot().snapshotId()))));
    StructType projection = new StructType().add("_change_type", "string", false);
    ((SupportsPushDownRequiredColumns) cdc).pruneColumns(projection);
    ((SupportsPushDownRequiredColumns) changes).pruneColumns(projection);

    Scan cdcScan = cdc.build();
    Scan tableScan = changes.build();
    assertThat(cdcScan.readSchema()).isEqualTo(tableScan.readSchema());
    assertThat(cdcScan).isNotEqualTo(tableScan);
  }

  @Test
  void rejectsNativeBatchReading() {
    Scan scan =
        buildScan(validationCatalog.loadTable(tableIdent), new ChangelogRange.UnboundedRange());
    assertThatThrownBy(scan::toBatch)
        .isInstanceOf(UnsupportedOperationException.class)
        .hasMessage("Spark CDC batch reading is not implemented");
  }

  private static Scan buildScan(Table table, ChangelogRange range) {
    SparkChangelog changelog =
        new SparkChangelog(table, new ChangelogContext(range, DeduplicationMode.NONE, false));
    return changelog.newScanBuilder(CaseInsensitiveStringMap.empty()).build();
  }

  private SparkChangelog rawChangelog(ChangelogRange range) {
    return new SparkChangelog(
        validationCatalog.loadTable(tableIdent),
        new ChangelogContext(range, DeduplicationMode.NONE, false));
  }
}
