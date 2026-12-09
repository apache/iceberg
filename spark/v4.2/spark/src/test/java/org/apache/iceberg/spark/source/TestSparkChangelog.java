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

import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.File;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.types.Types;
import org.apache.spark.sql.connector.catalog.ChangelogContext;
import org.apache.spark.sql.connector.catalog.ChangelogRange;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class TestSparkChangelog {

  @TempDir private File temp;

  @AfterEach
  void after() {
    TestTables.clearTables();
  }

  @Test
  void nativeChangelogScanIsNotImplemented() {
    Table table =
        TestTables.create(
            temp,
            "cdc_skeleton",
            new Schema(Types.NestedField.optional(1, "id", Types.IntegerType.get())),
            PartitionSpec.unpartitioned());
    SparkChangelog changelog =
        new SparkChangelog(
            table,
            new ChangelogContext(
                new ChangelogRange.UnboundedRange(),
                ChangelogContext.DeduplicationMode.NONE,
                false));

    assertThatThrownBy(() -> changelog.newScanBuilder(null))
        .isInstanceOf(UnsupportedOperationException.class)
        .hasMessage("Spark CDC scan is not implemented");
  }
}
