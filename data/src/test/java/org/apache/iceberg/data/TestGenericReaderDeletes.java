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
package org.apache.iceberg.data;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.File;
import java.io.IOException;
import java.util.List;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.Files;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TestHelpers.Row;
import org.apache.iceberg.TestTables;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.relocated.com.google.common.collect.Iterables;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.StructLikeSet;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

public class TestGenericReaderDeletes extends DeleteReadTests {
  @TempDir private File tableDir;

  @Override
  protected Table createTable(String name, Schema schema, PartitionSpec spec) throws IOException {
    return TestTables.create(tableDir, name, schema, spec, formatVersion);
  }

  @Override
  protected void dropTable(String name) {
    TestTables.clearTables();
  }

  @Override
  public StructLikeSet rowSet(String name, Table table, String... columns) throws IOException {
    Types.StructType schema = table.schema().select(columns).asStruct();
    StructLikeSet set = StructLikeSet.create(schema);
    try (CloseableIterable<Record> reader = IcebergGenerics.read(table).select(columns).build()) {
      Iterables.addAll(
          set,
          CloseableIterable.transform(
              reader, record -> new InternalRecordWrapper(schema).wrap(record)));
    }
    return set;
  }

  @Override
  protected boolean expectPruned() {
    return false;
  }

  @Test
  public void testEqualityDeleteWithSchemaEvolution() throws IOException {
    table.updateSchema().addColumn("status", Types.StringType.get()).commit();

    GenericRecord recordWithStatus = GenericRecord.create(table.schema());
    List<Record> recordsWithStatus =
        Lists.newArrayList(
            recordWithStatus.copy("id", 200, "data", "h", "status", "ACTIVE"),
            recordWithStatus.copy("id", 201, "data", "i", "status", "INACTIVE"),
            recordWithStatus.copy("id", 202, "data", "j", "status", "ACTIVE"));
    DataFile dataFileWithStatus =
        FileHelpers.writeDataFile(
            table,
            Files.localOutput(temp.resolve("junit" + System.nanoTime()).toFile()),
            Row.of(0),
            recordsWithStatus);
    table.newAppend().appendFile(dataFileWithStatus).commit();

    Schema deleteSchema = table.schema().select("status");
    Record deleteRecord = GenericRecord.create(deleteSchema);
    DeleteFile eqDeletes =
        FileHelpers.writeDeleteFile(
            table,
            Files.localOutput(temp.resolve("junit" + System.nanoTime()).toFile()),
            Row.of(0),
            Lists.newArrayList(deleteRecord.copy("status", "INACTIVE")),
            deleteSchema);
    table.newRowDelta().addDeletes(eqDeletes).commit();

    table.updateSchema().deleteColumn("status").commit();

    GenericRecord record = GenericRecord.create(table.schema());
    List<Record> expectedRecords = Lists.newArrayList(records);
    expectedRecords.add(record.copy("id", 200, "data", "h"));
    expectedRecords.add(record.copy("id", 202, "data", "j"));

    StructLikeSet expected = rowSetWithoutIds(table, expectedRecords);
    StructLikeSet actual = rowSet(tableName, table, "*");

    assertThat(actual).as("Table should contain expected rows").isEqualTo(expected);
  }
}
