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
package org.apache.iceberg.spark.procedures;

import static org.assertj.core.api.Assertions.assertThat;

import org.apache.iceberg.spark.Spark3Util;
import org.apache.iceberg.spark.SparkSQLProperties;
import org.apache.iceberg.spark.TestBaseWithCatalog;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.classic.SparkSession;
import org.apache.spark.sql.internal.SQLConf;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class TestCreateChangelogViewProcedureWithoutExtensions extends TestBaseWithCatalog {

  @BeforeEach
  void createTable() {
    assertThat(Spark3Util.extensionsEnabled(spark)).isFalse();
    spark.conf().set(SparkSQLProperties.PRESERVE_DATA_GROUPING, "true");
    spark.conf().set(SQLConf.V2_BUCKETING_ENABLED().key(), "true");
    spark.conf().set(SQLConf.V2_BUCKETING_ALLOW_JOIN_KEYS_SUBSET_OF_PARTITION_KEYS().key(), "true");
    spark.conf().set(SQLConf.ADAPTIVE_EXECUTION_ENABLED().key(), "false");
    spark.conf().set(SQLConf.PARTITION_OVERWRITE_MODE().key(), "static");

    sql(
        "CREATE TABLE %s (id INT, data STRING) USING iceberg PARTITIONED BY (bucket(8, id))",
        tableName);
  }

  @AfterEach
  void removeTableAndView() {
    sql("DROP VIEW IF EXISTS changelog");
    sql("DROP TABLE IF EXISTS %s", tableName);
  }

  @Test
  void bucketedUpdatesRetainShuffle() {
    sql("INSERT INTO %s VALUES (1, 'a'), (2, 'b')", tableName);
    long startSnapshotId = validationCatalog.loadTable(tableIdent).currentSnapshot().snapshotId();
    sql(
        "CALL %s.system.create_changelog_view(table => '%s', changelog_view => 'changelog', "
            + "options => map('start-snapshot-id', '%s'), compute_updates => true, "
            + "identifier_columns => array('id'))",
        catalogName, tableName, startSnapshotId);

    sql("INSERT OVERWRITE %s VALUES (1, 'c'), (2, 'b')", tableName);

    Dataset<Row> changes = spark.table("changelog").select("id", "data", "_change_type");
    assertThat(changes.collectAsList())
        .containsExactlyInAnyOrder(
            RowFactory.create(1, "a", "UPDATE_BEFORE"), RowFactory.create(1, "c", "UPDATE_AFTER"));
    assertThat(changes.queryExecution().executedPlan().toString()).containsOnlyOnce("Exchange");
  }

  @Test
  void configuredButUnavailableExtensionRetainsShuffle() {
    sql("INSERT INTO %s VALUES (1, 'a')", tableName);
    SparkSession session = ((SparkSession) spark).cloneSession();
    session
        .sessionState()
        .conf()
        .setConfString(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions");
    session.sql(
        String.format(
            "CALL %s.system.create_changelog_view(table => '%s', changelog_view => 'changelog')",
            catalogName, tableName));

    Dataset<Row> changes = session.table("changelog").select("id", "data", "_change_type");
    assertThat(changes.collectAsList()).containsExactly(RowFactory.create(1, "a", "INSERT"));
    assertThat(changes.queryExecution().executedPlan().toString()).contains("Exchange");
  }
}
