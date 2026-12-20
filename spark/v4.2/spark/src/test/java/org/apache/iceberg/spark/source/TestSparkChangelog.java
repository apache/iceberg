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

import java.util.Map;
import org.apache.iceberg.Table;
import org.apache.iceberg.spark.SparkSQLProperties;
import org.apache.iceberg.spark.TestBaseWithCatalog;
import org.apache.spark.sql.connector.catalog.ChangelogContext;
import org.apache.spark.sql.connector.catalog.ChangelogRange;
import org.apache.spark.sql.connector.read.SupportsReportPartitioning;
import org.apache.spark.sql.connector.read.partitioning.UnknownPartitioning;
import org.apache.spark.sql.util.CaseInsensitiveStringMap;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

class TestSparkChangelog extends TestBaseWithCatalog {

  @AfterEach
  void removeTable() {
    sql("DROP TABLE IF EXISTS %s", tableName);
  }

  @Test
  void directChangelogScanReportsUnknownPartitioning() {
    sql("CREATE TABLE %s (id INT) USING iceberg PARTITIONED BY (bucket(8, id))", tableName);
    sql("INSERT INTO %s VALUES (1), (2)", tableName);

    withSQLConf(
        Map.of(SparkSQLProperties.PRESERVE_DATA_GROUPING, "true"),
        () -> {
          SparkChangelogTable changes =
              new SparkChangelogTable(validationCatalog.loadTable(tableIdent));
          SupportsReportPartitioning scan =
              (SupportsReportPartitioning)
                  changes.newScanBuilder(CaseInsensitiveStringMap.empty()).build();
          assertThat(scan.outputPartitioning()).isInstanceOf(UnknownPartitioning.class);
        });
  }

  @Test
  void directChangelogScanPacksSmallFiles() {
    sql("CREATE TABLE %s (id INT) USING iceberg PARTITIONED BY (id)", tableName);
    sql("INSERT INTO %s VALUES (1), (2), (3), (4), (5)", tableName);

    withSQLConf(
        Map.of(SparkSQLProperties.PRESERVE_DATA_GROUPING, "false"),
        () -> assertThat(spark.table(tableName + ".changes").javaRDD().getNumPartitions()).isOne());
  }

  @Test
  void rejectsNativeChangelogScan() {
    sql(
        "CREATE TABLE %s (id bigint, data string) USING iceberg "
            + "TBLPROPERTIES ('format-version'='2', 'write.update.mode'='copy-on-write')",
        tableName);
    Table table = validationCatalog.loadTable(tableIdent);
    SparkChangelog changelog =
        new SparkChangelog(
            table,
            new ChangelogContext(
                new ChangelogRange.UnboundedRange(),
                ChangelogContext.DeduplicationMode.NONE,
                false));

    assertThatThrownBy(() -> changelog.newScanBuilder(CaseInsensitiveStringMap.empty()))
        .isInstanceOf(UnsupportedOperationException.class)
        .hasMessage("Spark CDC scan is not implemented");
  }
}
