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
import org.apache.iceberg.Files;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TestTables;
import org.apache.iceberg.deletes.EqualityDeleteWriter;
import org.apache.iceberg.formats.FormatModelRegistry;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.relocated.com.google.common.collect.Iterables;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.StructLikeSet;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

public class TestGenericReaderDeletes extends DeleteReadTests {
  @TempDir private File tableDir;

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void equalityDeleteWithNullNestedKey(boolean nullParentInDelete) throws IOException {
    String key = "structData.structInnerData";
    Schema deleteSchema = table.schema().select(key);
    Record nullKey = GenericRecord.create(deleteSchema.findType("structData").asStructType());
    Record row = records.get(0);
    Record kept = row.copy("id", 132, "structData", nullKey.copy("structInnerData", "keep"));
    DataFile extraRows =
        FileHelpers.writeDataFile(
            table,
            Files.localOutput(temp.resolve("data").toFile()),
            dataFile.partition(),
            List.of(row.copy("id", 131, "structData", nullKey), kept));
    table.newAppend().appendFile(extraRows).commit();

    OutputFile output = Files.localOutput(temp.resolve("delete").toFile());
    EqualityDeleteWriter<Record> writer =
        FormatModelRegistry.equalityDeleteWriteBuilder(
                format, Record.class, table.encryption().encrypt(output))
            .schema(deleteSchema)
            .spec(table.spec())
            .partition(dataFile.partition())
            .equalityFieldIds(deleteSchema.findField(key).fieldId())
            .build();
    try (writer) {
      Record delete = GenericRecord.create(deleteSchema);
      delete.setField("structData", nullParentInDelete ? null : nullKey);
      writer.write(delete);
    }

    // Exercise row matching independently of delete file pruning.
    table.newRowDelta().addDeletes(writer.toDeleteFile().copyWithoutStats()).commit();

    try (CloseableIterable<Record> rows = IcebergGenerics.read(table).build()) {
      assertThat(rows).containsExactly(kept);
    }
  }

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
}
