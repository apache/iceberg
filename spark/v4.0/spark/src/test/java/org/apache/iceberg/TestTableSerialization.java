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
package org.apache.iceberg;

import static org.apache.iceberg.types.Types.NestedField.optional;
import static org.apache.iceberg.types.Types.NestedField.required;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import org.apache.iceberg.hadoop.HadoopTables;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.spark.source.SerializableTableWithSize;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.Parameter;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;

@ParameterizedClass(name = "isObjectStoreEnabled = {0}")
@MethodSource("parameters")
public class TestTableSerialization {

  public static List<String> parameters() {
    return Arrays.asList("true", "false");
  }

  private static final HadoopTables TABLES = new HadoopTables();

  @Parameter private String isObjectStoreEnabled;

  private static final Schema SCHEMA =
      new Schema(
          required(1, "id", Types.LongType.get()),
          optional(2, "data", Types.StringType.get()),
          required(3, "date", Types.StringType.get()),
          optional(4, "double", Types.DoubleType.get()));

  private static final PartitionSpec SPEC =
      PartitionSpec.builderFor(SCHEMA).identity("date").build();

  private static final SortOrder SORT_ORDER = SortOrder.builderFor(SCHEMA).asc("id").build();

  @TempDir private Path temp;
  private Table table;

  @BeforeEach
  public void initTable() throws IOException {
    Map<String, String> props =
        ImmutableMap.of("k1", "v1", TableProperties.OBJECT_STORE_ENABLED, isObjectStoreEnabled);

    File tableLocation = Files.createTempDirectory(temp, "junit").toFile();
    assertThat(tableLocation.delete()).isTrue();

    this.table = TABLES.create(SCHEMA, SPEC, SORT_ORDER, props, tableLocation.toString());
  }

  @Test
  public void testCloseSerializableTableKryoSerialization() throws Exception {
    for (Table tbl : tables()) {
      Table spyTable = spy(tbl);
      FileIO spyIO = spy(tbl.io());
      when(spyTable.io()).thenReturn(spyIO);

      Table serializableTable = SerializableTableWithSize.copyOf(spyTable);

      Table serializableTableCopy = spy(KryoHelpers.roundTripSerialize(serializableTable));
      FileIO spyFileIOCopy = spy(serializableTableCopy.io());
      when(serializableTableCopy.io()).thenReturn(spyFileIOCopy);

      ((AutoCloseable) serializableTable).close(); // mimics close on the driver
      ((AutoCloseable) serializableTableCopy).close(); // mimics close on executors

      verify(spyIO, never()).close();
      verify(spyFileIOCopy, times(1)).close();
    }
  }

  @Test
  public void testCloseSerializableTableJavaSerialization() throws Exception {
    for (Table tbl : tables()) {
      Table spyTable = spy(tbl);
      FileIO spyIO = spy(tbl.io());
      when(spyTable.io()).thenReturn(spyIO);

      Table serializableTable = SerializableTableWithSize.copyOf(spyTable);

      Table serializableTableCopy = spy(TestHelpers.roundTripSerialize(serializableTable));
      FileIO spyFileIOCopy = spy(serializableTableCopy.io());
      when(serializableTableCopy.io()).thenReturn(spyFileIOCopy);

      ((AutoCloseable) serializableTable).close(); // mimics close on the driver
      ((AutoCloseable) serializableTableCopy).close(); // mimics close on executors

      verify(spyIO, never()).close();
      verify(spyFileIOCopy, times(1)).close();
    }
  }

  @Test
  public void testSerializableTableKryoSerialization() throws IOException {
    Table serializableTable = SerializableTableWithSize.copyOf(table);
    TestHelpers.assertSerializedAndLoadedMetadata(
        table, KryoHelpers.roundTripSerialize(serializableTable));
  }

  @Test
  public void testSerializableMetadataTableKryoSerialization() throws IOException {
    for (MetadataTableType type : MetadataTableType.values()) {
      TableOperations ops = ((HasTableOperations) table).operations();
      Table metadataTable =
          MetadataTableUtils.createMetadataTableInstance(ops, table.name(), "meta", type);
      Table serializableMetadataTable = SerializableTableWithSize.copyOf(metadataTable);

      TestHelpers.assertSerializedAndLoadedMetadata(
          metadataTable, KryoHelpers.roundTripSerialize(serializableMetadataTable));
    }
  }

  @Test
  public void testSerializableTransactionTableKryoSerialization() throws IOException {
    Transaction txn = table.newTransaction();

    txn.updateProperties().set("k1", "v1").commit();

    Table txnTable = txn.table();
    Table serializableTxnTable = SerializableTableWithSize.copyOf(txnTable);

    TestHelpers.assertSerializedMetadata(
        txnTable, KryoHelpers.roundTripSerialize(serializableTxnTable));
  }

  @Test
  public void testLocationProviderExceptionIsDeferred() {
    Table spyTable = spy(table);
    RuntimeException failure = new RuntimeException("location provider failure");
    when(spyTable.locationProvider()).thenThrow(failure);

    Table serializableTable = SerializableTableWithSize.copyOf(spyTable);
    assertThat(serializableTable).isNotNull();

    assertThatThrownBy(serializableTable::locationProvider).isSameAs(failure);
    verify(spyTable, times(1)).locationProvider();
  }

  @Test
  public void testLocationProviderExceptionJavaSerialization()
      throws IOException, ClassNotFoundException {
    Table spyTable = spy(table);
    RuntimeException failure = new RuntimeException("location provider failure");
    when(spyTable.locationProvider()).thenThrow(failure);

    Table serializableTable = SerializableTableWithSize.copyOf(spyTable);
    Table deserialized = TestHelpers.roundTripSerialize(serializableTable);

    assertThatThrownBy(deserialized::locationProvider)
        .isInstanceOf(RuntimeException.class)
        .hasMessage("location provider failure");
  }

  @Test
  public void testLocationProviderExceptionKryoSerialization() throws IOException {
    Table spyTable = spy(table);
    RuntimeException failure = new RuntimeException("location provider failure");
    when(spyTable.locationProvider()).thenThrow(failure);

    Table serializableTable = SerializableTableWithSize.copyOf(spyTable);
    Table deserialized = KryoHelpers.roundTripSerialize(serializableTable);

    assertThatThrownBy(deserialized::locationProvider)
        .isInstanceOf(RuntimeException.class)
        .hasMessage("location provider failure");
  }

  private List<Table> tables() {
    List<Table> tables = Lists.newArrayList();

    tables.add(table);

    for (MetadataTableType type : MetadataTableType.values()) {
      Table metadataTable = MetadataTableUtils.createMetadataTableInstance(table, type);
      tables.add(metadataTable);
    }

    return tables;
  }
}
