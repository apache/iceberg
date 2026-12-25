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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.file.Path;
import org.apache.flink.configuration.CoreOptions;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.types.Row;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.expressions.Literal;
import org.apache.iceberg.flink.FlinkCatalog;
import org.apache.iceberg.flink.FlinkConfigOptions;
import org.apache.iceberg.flink.SqlBase;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class TestFlinkInitialDefaults extends SqlBase {
  @TempDir private Path warehouse;
  private TableEnvironment tableEnv;

  @Override
  protected TableEnvironment getTableEnv() {
    return tableEnv;
  }

  @ParameterizedTest
  @CsvSource({
    "false, parquet",
    "true, parquet",
    "false, avro",
    "true, avro",
    "false, orc",
    "true, orc"
  })
  void handlesInitialDefaultAfterSchemaEvolution(boolean useFlip27Source, String fileFormat)
      throws Exception {
    tableEnv = TableEnvironment.create(EnvironmentSettings.inBatchMode());
    tableEnv
        .getConfig()
        .getConfiguration()
        .set(CoreOptions.DEFAULT_PARALLELISM, 1)
        .set(FlinkConfigOptions.TABLE_EXEC_ICEBERG_USE_FLIP27_SOURCE, useFlip27Source);
    sql(
        "CREATE CATALOG ice WITH ('type'='iceberg', 'catalog-type'='hadoop', 'warehouse'='%s')",
        warehouse.toUri());
    try {
      sql("USE CATALOG ice");
      sql("CREATE DATABASE db");
      sql("USE db");
      sql(
          "CREATE TABLE t (id INT) WITH ('format-version'='3', 'write.format.default'='%s')",
          fileFormat);
      exec("INSERT INTO t VALUES (1)").await();

      int initialDefault = 7;
      FlinkCatalog flinkCatalog = (FlinkCatalog) tableEnv.getCatalog("ice").orElseThrow();
      Table table = flinkCatalog.catalog().loadTable(TableIdentifier.of("db", "t"));
      table.refresh();
      table
          .updateSchema()
          .addColumn("added", Types.IntegerType.get(), Literal.of(initialDefault))
          .commit();
      exec("INSERT INTO t VALUES (2, CAST(NULL AS INT))").await();

      if (fileFormat.equals("orc")) {
        assertThatThrownBy(() -> sql("SELECT added, id FROM t"))
            .rootCause()
            .isInstanceOf(UnsupportedOperationException.class)
            .hasMessage("ORC cannot read default value for field added (int): %s", initialDefault);
      } else {
        assertThat(sql("SELECT added, id FROM t"))
            .containsExactlyInAnyOrder(Row.of(initialDefault, 1), Row.of(null, 2));
        assertThat(sql("SELECT id FROM t WHERE added = %s", initialDefault))
            .containsExactly(Row.of(1));
      }
    } finally {
      dropCatalog("ice", true);
    }
  }
}
