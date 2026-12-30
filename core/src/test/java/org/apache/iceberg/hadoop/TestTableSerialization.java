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
package org.apache.iceberg.hadoop;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.io.UncheckedIOException;
import java.util.Arrays;
import java.util.Set;
import java.util.stream.Stream;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.MetadataTableType;
import org.apache.iceberg.MetadataTableUtils;
import org.apache.iceberg.PositionDeletesScanTask;
import org.apache.iceberg.PositionDeletesTable;
import org.apache.iceberg.ScanTask;
import org.apache.iceberg.SerializableTable;
import org.apache.iceberg.StaticTableOperations;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.TableUtil;
import org.apache.iceberg.TestHelpers;
import org.apache.iceberg.Transaction;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.relocated.com.google.common.collect.Sets;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;

public class TestTableSerialization extends HadoopTableTestBase {

  @Test
  public void testSerializableTable() throws IOException, ClassNotFoundException {
    table.replaceSortOrder().asc("id").commit();

    table.updateProperties().set("k1", "v1").set("k2", "v2").commit();

    table.updateSchema().addColumn("new_col", Types.IntegerType.get()).commit();

    TestHelpers.assertSerializedAndLoadedMetadata(table, TestHelpers.roundTripSerialize(table));
    Table serializableTable = SerializableTable.copyOf(table);
    TestHelpers.assertSerializedAndLoadedMetadata(
        serializableTable, TestHelpers.KryoHelpers.roundTripSerialize(serializableTable));
    assertThat(serializableTable).isInstanceOf(HasTableOperations.class);
    assertThat(((HasTableOperations) serializableTable).operations())
        .isInstanceOf(StaticTableOperations.class);
    assertThat(TableUtil.formatVersion(serializableTable)).isEqualTo(2);
    assertThat(TableUtil.metadataFileLocation(serializableTable))
        .isEqualTo(TableUtil.metadataFileLocation(table));
  }

  @Test
  public void testSerializableTableSortOrdersWithDroppedColumn()
      throws IOException, ClassNotFoundException {
    table.updateSchema().addColumn("ts", Types.LongType.get()).commit();
    table.replaceSortOrder().asc("id").asc("ts").commit();

    // historical sort order 1 still references "ts" after the column is dropped
    table.replaceSortOrder().asc("id").commit();
    table.updateSchema().deleteColumn("ts").commit();

    TestHelpers.assertSerializedAndLoadedMetadata(table, TestHelpers.roundTripSerialize(table));
    Table serializableTable = SerializableTable.copyOf(table);
    TestHelpers.assertSerializedAndLoadedMetadata(
        serializableTable, TestHelpers.KryoHelpers.roundTripSerialize(serializableTable));
  }

  @Test
  void serializableTableSpecsWithDroppedSourceColumn() throws IOException, ClassNotFoundException {
    table.updateSchema().addColumn("part", Types.LongType.get()).commit();
    table.updateSpec().addField("part").commit();
    Types.StructType expectedType = table.specs().get(1).partitionType();

    // historical spec 1 still references "part" after the column is dropped
    table.updateSpec().removeField("part").commit();
    table.updateSchema().deleteColumn("part").commit();

    Table serializableTable = SerializableTable.copyOf(table);
    assertThat(serializableTable.specs().get(1).partitionType()).isEqualTo(expectedType);
    assertThat(TestHelpers.roundTripSerialize(serializableTable).specs().get(1).partitionType())
        .isEqualTo(expectedType);
    assertThat(
            TestHelpers.KryoHelpers.roundTripSerialize(serializableTable)
                .specs()
                .get(1)
                .partitionType())
        .isEqualTo(expectedType);
  }

  @Test
  public void testSerializableTableWithSnapshot() throws IOException, ClassNotFoundException {
    table.newAppend().appendFile(FILE_A).commit();
    TestHelpers.assertSerializedAndLoadedMetadata(table, TestHelpers.roundTripSerialize(table));
    Table serializableTable = SerializableTable.copyOf(table);
    TestHelpers.assertSerializedAndLoadedMetadata(
        serializableTable, TestHelpers.KryoHelpers.roundTripSerialize(serializableTable));
  }

  @Test
  public void testSerializableTxnTable() throws IOException, ClassNotFoundException {
    table.replaceSortOrder().asc("id").commit();

    table.updateProperties().set("k1", "v1").set("k2", "v2").commit();

    table.updateSchema().addColumn("new_col", Types.IntegerType.get()).commit();

    Transaction txn = table.newTransaction();

    txn.updateProperties().set("k3", "v3").commit();

    // txn tables have metadata locations as null so we check only serialized metadata
    TestHelpers.assertSerializedMetadata(txn.table(), TestHelpers.roundTripSerialize(txn.table()));
  }

  @ParameterizedTest
  @EnumSource(MetadataTableType.class)
  public void testSerializableMetadataTable(MetadataTableType type)
      throws IOException, ClassNotFoundException {
    Table metadataTable = getMetaDataTable(table, type);
    TestHelpers.assertSerializedAndLoadedMetadata(
        metadataTable, TestHelpers.roundTripSerialize(metadataTable));
    Table serializableTable = SerializableTable.copyOf(metadataTable);
    TestHelpers.assertSerializedAndLoadedMetadata(
        serializableTable, TestHelpers.KryoHelpers.roundTripSerialize(serializableTable));
    assertThatThrownBy(() -> ((HasTableOperations) serializableTable).operations())
        .isInstanceOf(UnsupportedOperationException.class)
        .hasMessageEndingWith("does not support operations()");
    assertThat(TableUtil.metadataFileLocation(serializableTable))
        .isEqualTo(TableUtil.metadataFileLocation(table));
    assertThat(TableUtil.formatVersion(serializableTable))
        .isEqualTo(((BaseTable) table).operations().current().formatVersion());
  }

  @Test
  public void testSerializableTablePlanning() throws IOException {
    table.newAppend().appendFile(FILE_A).commit();

    byte[] serialized = serializeToBytes(table);

    Set<CharSequence> expected = getFiles(table);

    table.newAppend().appendFile(FILE_B).commit();

    Table deserialized = deserializeFromBytes(serialized);

    Set<CharSequence> deserializedFiles = getFiles(deserialized);

    // Checks that the deserialized data stays the same
    assertThat(deserializedFiles).isEqualTo(expected);

    // We expect that the files changed in the meantime
    assertThat(deserializedFiles).isNotEqualTo(getFiles(table));
  }

  private static Stream<Arguments> serializableMetadataTables() {
    return Stream.of(true, false)
        .flatMap(
            fromSerialized ->
                Arrays.stream(MetadataTableType.values())
                    .map(type -> Arguments.of(fromSerialized, type)));
  }

  @ParameterizedTest
  @MethodSource("serializableMetadataTables")
  public void serializableMetadataTablesPlanning(boolean fromSerialized, MetadataTableType type)
      throws IOException {
    table.updateProperties().set(TableProperties.FORMAT_VERSION, "2").commit();
    table.newAppend().appendFile(FILE_A).commit();

    Table sourceTable =
        fromSerialized ? (SerializableTable) SerializableTable.copyOf(table) : table;

    Table metaTable = MetadataTableUtils.createMetadataTableInstance(sourceTable, type);
    // Serialize the table
    byte[] serialized = serializeToBytes(metaTable);

    // Collect the expected result
    Set<CharSequence> expected = getFiles(metaTable);

    table.newAppend().appendFile(FILE_B).commit();
    table.newRowDelta().addDeletes(FILE_B_DELETES).commit();

    // Collect the deserialized data
    Set<CharSequence> deserializedFiles = getFiles(deserializeFromBytes(serialized));

    // Checks that the deserialized data stays the same
    assertThat(deserializedFiles).isEqualTo(expected);

    // Collect the current data
    Set<CharSequence> newFiles = getFiles(getMetaDataTable(table, type));

    // Expect that the new data is changed in the meantime
    assertThat(deserializedFiles).isNotEqualTo(newFiles);
  }

  @Test
  public void testMetadataTableFromSerializedTable() {
    table.newAppend().appendFile(FILE_A).commit();

    SerializableTable serializableTable = (SerializableTable) SerializableTable.copyOf(table);

    Table metaFromOriginal =
        MetadataTableUtils.createMetadataTableInstance(table, MetadataTableType.ENTRIES);
    Table metaFromSerializable =
        MetadataTableUtils.createMetadataTableInstance(
            serializableTable, MetadataTableType.ENTRIES);

    // Check that the data is correct
    TestHelpers.assertSerializedAndLoadedMetadata(metaFromOriginal, metaFromSerializable);
  }

  private static Table getMetaDataTable(Table table, MetadataTableType type) {
    return TABLES.load(
        ((HasTableOperations) table).operations().current().metadataFileLocation() + "#" + type);
  }

  @Test
  public void testLocationProviderExceptionIsDeferred() {
    Table spyTable = spy(table);
    RuntimeException failure = new RuntimeException("location provider failure");
    when(spyTable.locationProvider()).thenThrow(failure);

    // SerializableTable.copyOf should not throw an exception even if locationProvider fails
    Table serializableTable = SerializableTable.copyOf(spyTable);
    assertThat(serializableTable).isNotNull();

    // The exception should be thrown when locationProvider() is actually called
    assertThatThrownBy(serializableTable::locationProvider).isSameAs(failure);

    // Verify that the original table's locationProvider was called during construction
    verify(spyTable, times(1)).locationProvider();
  }

  @Test
  public void testLocationProviderExceptionJavaSerialization()
      throws IOException, ClassNotFoundException {
    Table spyTable = spy(table);
    RuntimeException failure = new RuntimeException("location provider failure");
    when(spyTable.locationProvider()).thenThrow(failure);

    Table serializableTable = SerializableTable.copyOf(spyTable);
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

    Table serializableTable = SerializableTable.copyOf(spyTable);
    Table deserialized = TestHelpers.KryoHelpers.roundTripSerialize(serializableTable);

    assertThatThrownBy(deserialized::locationProvider)
        .isInstanceOf(RuntimeException.class)
        .hasMessage("location provider failure");
  }

  private static Set<CharSequence> getFiles(Table table) throws IOException {
    Set<CharSequence> files = Sets.newHashSet();
    if (table instanceof PositionDeletesTable
        || (table instanceof SerializableTable.SerializableMetadataTable
            && ((SerializableTable.SerializableMetadataTable) table)
                .type()
                .equals(MetadataTableType.POSITION_DELETES))) {
      try (CloseableIterable<ScanTask> tasks = table.newBatchScan().planFiles()) {
        for (ScanTask task : tasks) {
          files.add(((PositionDeletesScanTask) task).file().location());
        }
      }
    } else {
      try (CloseableIterable<FileScanTask> tasks = table.newScan().planFiles()) {
        for (FileScanTask task : tasks) {
          files.add(task.file().location());
        }
      }
    }
    return files;
  }

  private static byte[] serializeToBytes(Object obj) {
    try (ByteArrayOutputStream baos = new ByteArrayOutputStream();
        ObjectOutputStream oos = new ObjectOutputStream(baos)) {
      oos.writeObject(obj);
      return baos.toByteArray();
    } catch (IOException e) {
      throw new UncheckedIOException("Failed to serialize object", e);
    }
  }

  @SuppressWarnings("unchecked")
  private static <T> T deserializeFromBytes(byte[] bytes) {
    if (bytes == null) {
      return null;
    }

    try (ByteArrayInputStream bais = new ByteArrayInputStream(bytes);
        ObjectInputStream ois = new ObjectInputStream(bais)) {
      return (T) ois.readObject();
    } catch (IOException e) {
      throw new UncheckedIOException("Failed to deserialize object", e);
    } catch (ClassNotFoundException e) {
      throw new RuntimeException("Could not read object ", e);
    }
  }
}
