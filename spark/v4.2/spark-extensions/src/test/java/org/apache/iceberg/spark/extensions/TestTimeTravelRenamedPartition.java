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
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

public class TestTimeTravelRenamedPartition extends ExtensionsTestBase {

  @AfterEach
  public void removeTable() {
    sql("DROP TABLE IF EXISTS %s", tableName);
  }

  @Test
  public void testFilterAfterColumnAndPartitionRename() {
    sql("CREATE TABLE %s (x INT, p INT) USING iceberg PARTITIONED BY (p)", tableName);
    sql("INSERT INTO %s VALUES (1, 10), (2, 10), (3, 20)", tableName);
    sql("ALTER TABLE %s CREATE TAG t1", tableName);
    sql("ALTER TABLE %s RENAME COLUMN x TO y", tableName);
    sql("ALTER TABLE %s RENAME COLUMN p TO x", tableName);
    sql("INSERT INTO %s VALUES (4, 30)", tableName);

    List<Object[]> pushed = sql("SELECT * FROM %s VERSION AS OF 't1' WHERE x = 1", tableName);

    assertThat(pushed).containsExactly(row(1, 10));
  }
}
