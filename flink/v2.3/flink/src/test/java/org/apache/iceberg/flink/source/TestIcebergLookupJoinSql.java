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
package org.apache.iceberg.flink.source;

import static org.apache.iceberg.types.Types.NestedField.required;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.time.Duration;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.table.connector.source.lookup.LookupOptions;
import org.apache.flink.table.connector.source.lookup.LookupOptions.LookupCacheType;
import org.apache.flink.table.connector.source.lookup.LookupOptions.ReloadStrategy;
import org.apache.flink.table.connector.source.lookup.cache.trigger.PeriodicCacheReloadTrigger.ScheduleMode;
import org.apache.flink.types.Row;
import org.apache.flink.util.CloseableIterator;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericAppenderHelper;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.flink.FlinkConfigOptions;
import org.apache.iceberg.flink.TestFixtures;
import org.apache.iceberg.flink.source.lookup.IcebergLookupOptions;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Tests SQL lookup join with Iceberg table source. */
class TestIcebergLookupJoinSql extends TestSqlBase {
  private static final long RELOAD_TIMEOUT_MS = 10_000L;

  private static final Schema DIM_SCHEMA =
      new Schema(
          required(1, "user_id", Types.LongType.get()),
          required(2, "name", Types.StringType.get()),
          required(3, "city", Types.StringType.get()));

  @BeforeEach
  @Override
  public void before() throws IOException {
    setUpTableEnv(getStreamingTableEnv());
  }

  @Test
  void lookupJoinReturnsMatchedAndUnmatchedRows() throws Exception {
    createDefaultDimTable();

    TableEnvironment streamEnv = getStreamingTableEnv();
    createOrdersTable(streamEnv, "orders", 5);

    String joinSql = lookupJoinSql("o.order_id, o.user_id, u.name, u.city", "orders");

    assertThat(SqlHelpers.sql(streamEnv, joinSql))
        .containsExactlyInAnyOrder(
            Row.of(1L, 1L, "alice", "beijing"),
            Row.of(2L, 2L, "bob", "shanghai"),
            Row.of(3L, 3L, "carol", "guangzhou"),
            Row.of(4L, 4L, null, null),
            Row.of(5L, 5L, null, null));
  }

  @Test
  void lookupJoinWithFilterConditionInJoin() throws Exception {
    Table dimTable =
        CATALOG_EXTENSION.catalog().createTable(TestFixtures.TABLE_IDENTIFIER, DIM_SCHEMA);
    GenericAppenderHelper helper =
        new GenericAppenderHelper(dimTable, FileFormat.PARQUET, temporaryFolder);
    helper.appendToTable(
        helper.writeFile(
            Lists.newArrayList(
                dimRecord(1L, "alice", "beijing"), dimRecord(3L, "carol", "beijing"))));
    DataFile shanghaiFile = helper.writeFile(Lists.newArrayList(dimRecord(2L, "bob", "shanghai")));
    helper.appendToTable(shanghaiFile);

    // The filter must be pushed to the dimension table scan, which skips this file by its
    // column stats. Otherwise loading the cache fails on the missing file.
    dimTable.io().deleteFile(shanghaiFile.location());

    TableEnvironment streamEnv = getStreamingTableEnv();
    createOrdersTable(streamEnv, "orders_with_filter", 4);

    String joinSql =
        lookupJoinSql(
            "o.order_id, o.user_id, u.name, u.city",
            "orders_with_filter",
            null,
            "u.city = 'beijing'");

    assertThat(SqlHelpers.sql(streamEnv, joinSql))
        .containsExactlyInAnyOrder(
            Row.of(1L, 1L, "alice", "beijing"),
            Row.of(2L, 2L, null, null),
            Row.of(3L, 3L, "carol", "beijing"),
            Row.of(4L, 4L, null, null));
  }

  @Test
  void lookupJoinWithDuplicateKeysInDimTable() throws Exception {
    // The dimension table has two rows sharing the same join key, so every probe row
    // matching that key must be joined with both of them.
    createDimTable(
        dimRecord(1L, "alice", "beijing"),
        dimRecord(1L, "alice-2", "shanghai"),
        dimRecord(2L, "bob", "shanghai"));

    TableEnvironment streamEnv = getStreamingTableEnv();
    createOrdersTable(streamEnv, "orders_duplicate_keys", 3);

    String joinSql =
        lookupJoinSql("o.order_id, o.user_id, u.name, u.city", "orders_duplicate_keys");

    assertThat(SqlHelpers.sql(streamEnv, joinSql))
        .containsExactlyInAnyOrder(
            Row.of(1L, 1L, "alice", "beijing"),
            Row.of(1L, 1L, "alice-2", "shanghai"),
            Row.of(2L, 2L, "bob", "shanghai"),
            Row.of(3L, 3L, null, null));
  }

  @Test
  void lookupJoinWithOptionsInTableDdl() throws Exception {
    createDefaultDimTable();

    TableEnvironment streamEnv = getStreamingTableEnv();
    createOrdersTable(streamEnv, "orders_ddl", 3);

    SqlHelpers.sql(
        streamEnv,
        "CREATE TABLE default_catalog.default_database.dim_users_ddl (\n"
            + "  user_id BIGINT,\n"
            + "  name    STRING,\n"
            + "  city    STRING\n"
            + ") WITH (\n"
            + "  'connector' = 'iceberg',\n"
            + "  'catalog-name' = 'iceberg_catalog',\n"
            + "  'catalog-type' = 'hadoop',\n"
            + "  'warehouse' = '%s',\n"
            + "  'catalog-database' = '%s',\n"
            + "  'catalog-table' = '%s',\n"
            + "  'lookup.cache' = 'FULL'\n"
            + ")",
        CATALOG_EXTENSION.warehouse(),
        TestFixtures.DATABASE,
        TestFixtures.TABLE);

    String joinSql =
        "SELECT o.order_id, o.user_id, u.name, u.city\n"
            + "FROM orders_ddl AS o\n"
            + "LEFT JOIN default_catalog.default_database.dim_users_ddl\n"
            + "  FOR SYSTEM_TIME AS OF o.proc_time AS u\n"
            + "  ON o.user_id = u.user_id";

    assertThat(SqlHelpers.sql(streamEnv, joinSql))
        .containsExactlyInAnyOrder(
            Row.of(1L, 1L, "alice", "beijing"),
            Row.of(2L, 2L, "bob", "shanghai"),
            Row.of(3L, 3L, "carol", "guangzhou"));
  }

  @Test
  void lookupJoinReloadsFullCacheFromNewSnapshot() throws Exception {
    Table dimTable =
        CATALOG_EXTENSION.catalog().createTable(TestFixtures.TABLE_IDENTIFIER, DIM_SCHEMA);
    GenericAppenderHelper helper =
        new GenericAppenderHelper(dimTable, FileFormat.PARQUET, temporaryFolder);
    helper.appendToTable(
        helper.writeFile(
            Lists.newArrayList(
                dimRecord(1L, "alice", "beijing"),
                dimRecord(2L, "bob", "shanghai"),
                dimRecord(3L, "carol", "guangzhou"))));

    TableEnvironment streamEnv = getStreamingTableEnv();
    // The probe emits randomized keys until the test stops it, so the reload has time to pick up
    // the snapshot appended below.
    createRepeatingOrdersTable(streamEnv, "orders_reload_new_snapshot", 10);

    String joinSql =
        lookupJoinSql(
            "o.user_id, u.name",
            "orders_reload_new_snapshot",
            "OPTIONS('lookup.full-cache.reload-strategy'='PERIODIC', "
                + "'lookup.full-cache.periodic-reload.interval'='500 ms', "
                + "'lookup.full-cache.periodic-reload.schedule-mode'='FIXED_RATE')",
            null);

    try (CloseableIterator<Row> iter = streamEnv.executeSql(joinSql).collect()) {
      // The first row proves that the lookup function is open and the cache is loaded from the
      // snapshot that does not contain the row appended next.
      assertThat(iter.next()).isNotNull();

      helper.appendToTable(
          helper.writeFile(Lists.newArrayList(dimRecord(10L, "henry", "shenzhen"))));

      long deadline = System.currentTimeMillis() + RELOAD_TIMEOUT_MS;
      boolean reloaded = false;
      while (!reloaded && System.currentTimeMillis() < deadline) {
        reloaded = "henry".equals(iter.next().getField(1));
      }

      assertThat(reloaded).as("A reload must replace the cache with the latest snapshot").isTrue();
    }
  }

  @Test
  void lookupJoinReloadsFullCacheFromFlinkConfig() throws Exception {
    Table dimTable =
        CATALOG_EXTENSION.catalog().createTable(TestFixtures.TABLE_IDENTIFIER, DIM_SCHEMA);
    GenericAppenderHelper helper =
        new GenericAppenderHelper(dimTable, FileFormat.PARQUET, temporaryFolder);
    helper.appendToTable(
        helper.writeFile(
            Lists.newArrayList(
                dimRecord(1L, "alice", "beijing"),
                dimRecord(2L, "bob", "shanghai"),
                dimRecord(3L, "carol", "guangzhou"))));

    TableEnvironment streamEnv = getStreamingTableEnv();
    streamEnv
        .getConfig()
        .set(IcebergLookupOptions.FULL_CACHE_RELOAD_STRATEGY_OPTION, ReloadStrategy.PERIODIC);
    streamEnv
        .getConfig()
        .set(
            IcebergLookupOptions.FULL_CACHE_PERIODIC_RELOAD_INTERVAL_OPTION,
            Duration.ofMillis(500));
    streamEnv
        .getConfig()
        .set(
            IcebergLookupOptions.FULL_CACHE_PERIODIC_RELOAD_SCHEDULE_MODE_OPTION,
            ScheduleMode.FIXED_RATE);
    createRepeatingOrdersTable(streamEnv, "orders_reload_flink_config", 10);

    String joinSql = lookupJoinSql("o.user_id, u.name", "orders_reload_flink_config");

    try (CloseableIterator<Row> iter = streamEnv.executeSql(joinSql).collect()) {
      assertThat(iter.next())
          .as("The lookup function must emit a row before the appended commit")
          .isNotNull();

      helper.appendToTable(
          helper.writeFile(Lists.newArrayList(dimRecord(10L, "henry", "shenzhen"))));

      long deadline = System.currentTimeMillis() + RELOAD_TIMEOUT_MS;
      boolean reloaded = false;
      while (!reloaded && System.currentTimeMillis() < deadline) {
        reloaded = "henry".equals(iter.next().getField(1));
      }

      assertThat(reloaded)
          .as("Reload options from the Flink configuration must reload the cache")
          .isTrue();
    }
  }

  @Test
  void lookupJoinWithTimedReloadOptionsInTableDdl() throws Exception {
    createDefaultDimTable();

    TableEnvironment streamEnv = getStreamingTableEnv();
    createOrdersTable(streamEnv, "orders_timed_reload", 3);

    SqlHelpers.sql(
        streamEnv,
        "CREATE TABLE default_catalog.default_database.dim_users_timed_reload (\n"
            + "  user_id BIGINT,\n"
            + "  name    STRING,\n"
            + "  city    STRING\n"
            + ") WITH (\n"
            + "  'connector' = 'iceberg',\n"
            + "  'catalog-name' = 'iceberg_catalog',\n"
            + "  'catalog-type' = 'hadoop',\n"
            + "  'warehouse' = '%s',\n"
            + "  'catalog-database' = '%s',\n"
            + "  'catalog-table' = '%s',\n"
            + "  'lookup.cache' = 'FULL',\n"
            + "  'lookup.full-cache.reload-strategy' = 'TIMED',\n"
            + "  'lookup.full-cache.timed-reload.iso-time' = '02:30'\n"
            + ")",
        CATALOG_EXTENSION.warehouse(),
        TestFixtures.DATABASE,
        TestFixtures.TABLE);

    String joinSql =
        "SELECT o.order_id, u.name\n"
            + "FROM orders_timed_reload AS o\n"
            + "LEFT JOIN default_catalog.default_database.dim_users_timed_reload\n"
            + "  FOR SYSTEM_TIME AS OF o.proc_time AS u\n"
            + "  ON o.user_id = u.user_id";

    assertThat(SqlHelpers.sql(streamEnv, joinSql))
        .as("The timed reload options must be accepted as table options")
        .containsExactlyInAnyOrder(Row.of(1L, "alice"), Row.of(2L, "bob"), Row.of(3L, "carol"));
  }

  @Test
  void lookupJoinAcceptsFullCacheType() throws Exception {
    createDimTable(dimRecord(1L, "alice", "beijing"));

    TableEnvironment streamEnv = getStreamingTableEnv();
    createOrdersTable(streamEnv, "orders_full_cache_options", 1);

    String joinSql =
        lookupJoinSql(
            "o.order_id, u.name",
            "orders_full_cache_options",
            "OPTIONS('lookup.cache'='FULL')",
            null);

    assertThat(SqlHelpers.sql(streamEnv, joinSql)).containsExactly(Row.of(1L, "alice"));
  }

  @Test
  void lookupJoinRejectsUnsupportedCacheType() throws Exception {
    createDimTable(dimRecord(1L, "alice", "beijing"));

    TableEnvironment streamEnv = getStreamingTableEnv();
    createOrdersTable(streamEnv, "orders_unsupported_cache", 1);

    String joinSql =
        lookupJoinSql(
            "o.order_id, u.name",
            "orders_unsupported_cache",
            "OPTIONS('lookup.cache'='PARTIAL')",
            null);

    assertThatThrownBy(() -> SqlHelpers.sql(streamEnv, joinSql))
        .as("An Iceberg table cannot be point-looked-up, so PARTIAL must be rejected")
        .hasStackTraceContaining("only supports lookup.cache=FULL");
  }

  @Test
  void lookupJoinRejectsUnsupportedCacheTypeFromFlinkConfig() throws Exception {
    createDimTable(dimRecord(1L, "alice", "beijing"));

    TableEnvironment streamEnv = getStreamingTableEnv();
    streamEnv.getConfig().set(IcebergLookupOptions.CACHE_TYPE_OPTION, LookupCacheType.PARTIAL);
    createOrdersTable(streamEnv, "orders_unsupported_cache_flink_config", 1);

    String joinSql = lookupJoinSql("o.order_id, u.name", "orders_unsupported_cache_flink_config");

    assertThatThrownBy(() -> SqlHelpers.sql(streamEnv, joinSql))
        .as("The lookup.cache setting from the Flink configuration must be validated")
        .rootCause()
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage(
            "Iceberg lookup join only supports lookup.cache=FULL, but it is set to 'PARTIAL'. "
                + "NONE and PARTIAL are not supported, "
                + "because an Iceberg table cannot be point-looked-up.");
  }

  @Test
  void lookupJoinCacheTypeHintOverridesFlinkConfig() throws Exception {
    createDimTable(dimRecord(1L, "alice", "beijing"));

    TableEnvironment streamEnv = getStreamingTableEnv();
    streamEnv.getConfig().set(IcebergLookupOptions.CACHE_TYPE_OPTION, LookupCacheType.PARTIAL);
    createOrdersTable(streamEnv, "orders_cache_type_hint_precedence", 1);

    String hintJoinSql =
        lookupJoinSql(
            "o.order_id, u.name",
            "orders_cache_type_hint_precedence",
            "OPTIONS('lookup.cache'='FULL')",
            null);

    assertThat(SqlHelpers.sql(streamEnv, hintJoinSql))
        .as("A query hint must take precedence over the Flink configuration")
        .containsExactly(Row.of(1L, "alice"));
  }

  @Test
  void lookupJoinReloadHintOverridesFlinkConfig() throws Exception {
    createDimTable(dimRecord(1L, "alice", "beijing"));

    TableEnvironment streamEnv = getStreamingTableEnv();
    streamEnv
        .getConfig()
        .set(IcebergLookupOptions.FULL_CACHE_RELOAD_STRATEGY_OPTION, ReloadStrategy.TIMED);
    createOrdersTable(streamEnv, "orders_reload_hint_precedence", 1);

    assertThatThrownBy(
            () ->
                SqlHelpers.sql(
                    streamEnv,
                    lookupJoinSql("o.order_id, u.name", "orders_reload_hint_precedence")))
        .as("The timed reload strategy from Flink configuration requires a time of day")
        .rootCause()
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining(LookupOptions.FULL_CACHE_TIMED_RELOAD_ISO_TIME.key());

    String hintJoinSql =
        lookupJoinSql(
            "o.order_id, u.name",
            "orders_reload_hint_precedence",
            "OPTIONS('lookup.full-cache.reload-strategy'='PERIODIC', "
                + "'lookup.full-cache.periodic-reload.interval'='5 min')",
            null);

    assertThat(SqlHelpers.sql(streamEnv, hintJoinSql))
        .as("A query hint must take precedence over the Flink configuration")
        .containsExactly(Row.of(1L, "alice"));
  }

  @Test
  void lookupJoinRejectsPeriodicReloadWithoutInterval() throws Exception {
    createDimTable(dimRecord(1L, "alice", "beijing"));

    TableEnvironment streamEnv = getStreamingTableEnv();
    createOrdersTable(streamEnv, "orders_reload_without_interval", 1);

    String joinSql =
        lookupJoinSql(
            "o.order_id, u.name",
            "orders_reload_without_interval",
            "OPTIONS('lookup.cache'='FULL', 'lookup.full-cache.reload-strategy'='PERIODIC')",
            null);

    assertThatThrownBy(() -> SqlHelpers.sql(streamEnv, joinSql))
        .as("The reload configured in the SQL options is validated while planning the join")
        .hasStackTraceContaining("lookup.full-cache.periodic-reload.interval");
  }

  @Test
  void lookupJoinLoadsCacheEagerlyByDefault() throws Exception {
    String dataFileLocation = createEmptyProbeAndUnreadableDimTable();

    TableEnvironment streamEnv = getStreamingTableEnv();

    assertThatThrownBy(
            () -> SqlHelpers.sql(streamEnv, lookupJoinSql("o.user_id, u.name", "probe_empty")))
        .as("The cache is loaded when the lookup function is opened, so the job fails at startup")
        .rootCause()
        .hasMessageContaining(dataFileLocation);
  }

  @Test
  void lookupJoinLoadsCacheLazilyWhenEagerLoadDisabled() throws Exception {
    createEmptyProbeAndUnreadableDimTable();

    TableEnvironment streamEnv = getStreamingTableEnv();

    assertThat(
            SqlHelpers.sql(
                streamEnv,
                lookupJoinSql(
                    "o.user_id, u.name",
                    "probe_empty",
                    "OPTIONS('lookup.full-cache.eager-load'='false')",
                    null)))
        .as("The cache is loaded on the first lookup, and no probe row is ever looked up")
        .isEmpty();
  }

  @Test
  void lookupJoinEagerLoadHintOverridesFlinkConfig() throws Exception {
    String dataFileLocation = createEmptyProbeAndUnreadableDimTable();

    TableEnvironment streamEnv = getStreamingTableEnv();
    streamEnv.getConfig().set(IcebergLookupOptions.FULL_CACHE_EAGER_LOAD_OPTION, false);

    assertThat(SqlHelpers.sql(streamEnv, lookupJoinSql("o.user_id, u.name", "probe_empty")))
        .as("The Flink configuration must disable eager loading")
        .isEmpty();

    assertThatThrownBy(
            () ->
                SqlHelpers.sql(
                    streamEnv,
                    lookupJoinSql(
                        "o.user_id, u.name",
                        "probe_empty",
                        "OPTIONS('lookup.full-cache.eager-load'='true')",
                        null)))
        .as("A query hint must take precedence over the Flink configuration")
        .rootCause()
        .isInstanceOf(FileNotFoundException.class)
        .hasMessageContaining(dataFileLocation);
  }

  @Test
  void lookupJoinWithReorderedDimColumns() throws Exception {
    createDimTable(dimRecord(1L, "alice", "beijing"), dimRecord(2L, "bob", "shanghai"));

    TableEnvironment streamEnv = getStreamingTableEnv();
    createOrdersTable(streamEnv, "orders_reordered", 2);

    String joinSql = lookupJoinSql("o.order_id, u.city, u.name", "orders_reordered");

    assertThat(SqlHelpers.sql(streamEnv, joinSql))
        .containsExactlyInAnyOrder(Row.of(1L, "beijing", "alice"), Row.of(2L, "shanghai", "bob"));
  }

  private static String lookupJoinSql(String selectClause, String probeTable) {
    return lookupJoinSql(selectClause, probeTable, null, null);
  }

  private static String lookupJoinSql(
      String selectClause, String probeTable, String options, String extraCondition) {
    return String.format(
        "SELECT %s\n"
            + "FROM %s AS o\n"
            + "LEFT JOIN iceberg_catalog.`%s`.`%s`\n"
            + "%s"
            + "  FOR SYSTEM_TIME AS OF o.proc_time AS u\n"
            + "  ON o.user_id = u.user_id%s",
        selectClause,
        probeTable,
        TestFixtures.DATABASE,
        TestFixtures.TABLE,
        options == null ? "" : "  /*+ " + options + " */\n",
        extraCondition == null ? "" : " AND " + extraCondition);
  }

  private void createDefaultDimTable() throws IOException {
    createDimTable(
        dimRecord(1L, "alice", "beijing"),
        dimRecord(2L, "bob", "shanghai"),
        dimRecord(3L, "carol", "guangzhou"));
  }

  private void createDimTable(Record... records) throws IOException {
    Table dimTable =
        CATALOG_EXTENSION.catalog().createTable(TestFixtures.TABLE_IDENTIFIER, DIM_SCHEMA);
    GenericAppenderHelper helper =
        new GenericAppenderHelper(dimTable, FileFormat.PARQUET, temporaryFolder);
    DataFile dataFile = helper.writeFile(Lists.newArrayList(records));
    helper.appendToTable(dataFile);
  }

  private static void createRepeatingOrdersTable(
      TableEnvironment tableEnvironment, String tableName, int numberOfKeys) {
    SqlHelpers.sql(
        tableEnvironment,
        "CREATE TEMPORARY TABLE %s (\n"
            + "  user_id  BIGINT,\n"
            + "  proc_time AS PROCTIME()\n"
            + ") WITH (\n"
            + "  'connector' = 'datagen',\n"
            + "  'fields.user_id.kind' = 'random',\n"
            + "  'fields.user_id.min' = '1',\n"
            + "  'fields.user_id.max' = '%d',\n"
            + "  'rows-per-second' = '50'\n"
            + ")",
        tableName,
        numberOfKeys);
  }

  private static void createOrdersTable(
      TableEnvironment tableEnvironment, String tableName, int numberOfRows) {
    SqlHelpers.sql(
        tableEnvironment,
        "CREATE TEMPORARY TABLE %s (\n"
            + "  order_id BIGINT,\n"
            + "  user_id  BIGINT,\n"
            + "  proc_time AS PROCTIME()\n"
            + ") WITH (\n"
            + "  'connector' = 'datagen',\n"
            + "  'number-of-rows' = '%d',\n"
            + "  'fields.order_id.kind' = 'sequence',\n"
            + "  'fields.order_id.start' = '1',\n"
            + "  'fields.order_id.end' = '%d',\n"
            + "  'fields.user_id.kind' = 'sequence',\n"
            + "  'fields.user_id.start' = '1',\n"
            + "  'fields.user_id.end' = '%d'\n"
            + ")",
        tableName,
        numberOfRows,
        numberOfRows,
        numberOfRows);
  }

  private static Record dimRecord(long userId, String name, String city) {
    Record record = GenericRecord.create(DIM_SCHEMA);
    record.setField("user_id", userId);
    record.setField("name", name);
    record.setField("city", city);
    return record;
  }

  private static void setUpTableEnv(TableEnvironment tableEnvironment) {
    Configuration tableConf = tableEnvironment.getConfig().getConfiguration();
    tableConf.set(FlinkConfigOptions.TABLE_EXEC_ICEBERG_USE_FLIP27_SOURCE, true);
    tableConf.set(FlinkConfigOptions.TABLE_EXEC_ICEBERG_INFER_SOURCE_PARALLELISM, false);

    tableEnvironment.getConfig().set("table.exec.resource.default-parallelism", "1");
    SqlHelpers.sql(
        tableEnvironment,
        "create catalog iceberg_catalog with ('type'='iceberg', 'catalog-type'='hadoop', 'warehouse'='%s')",
        CATALOG_EXTENSION.warehouse());
    SqlHelpers.sql(tableEnvironment, "use catalog iceberg_catalog");
  }

  private String createEmptyProbeAndUnreadableDimTable() throws IOException {
    Table dimTable =
        CATALOG_EXTENSION.catalog().createTable(TestFixtures.TABLE_IDENTIFIER, DIM_SCHEMA);
    GenericAppenderHelper helper =
        new GenericAppenderHelper(dimTable, FileFormat.PARQUET, temporaryFolder);
    DataFile dataFile = helper.writeFile(Lists.newArrayList(dimRecord(1L, "alice", "beijing")));
    helper.appendToTable(dataFile);

    CATALOG_EXTENSION
        .catalog()
        .createTable(TableIdentifier.of(TestFixtures.DATABASE, "probe_empty"), DIM_SCHEMA);

    SqlHelpers.sql(
        getStreamingTableEnv(),
        "CREATE TEMPORARY TABLE probe_empty (\n"
            + "  user_id BIGINT,\n"
            + "  name    STRING,\n"
            + "  city    STRING,\n"
            + "  proc_time AS PROCTIME()\n"
            + ") WITH (\n"
            + "  'connector' = 'iceberg',\n"
            + "  'catalog-name' = 'iceberg_catalog',\n"
            + "  'catalog-type' = 'hadoop',\n"
            + "  'warehouse' = '%s',\n"
            + "  'catalog-database' = '%s',\n"
            + "  'catalog-table' = 'probe_empty'\n"
            + ")",
        CATALOG_EXTENSION.warehouse(),
        TestFixtures.DATABASE);

    dimTable.io().deleteFile(dataFile.location());
    return dataFile.location();
  }
}
