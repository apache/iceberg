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
package org.apache.iceberg.flink.sink.dynamic;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

import java.io.File;
import java.io.IOException;
import java.net.URI;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Set;
import javax.annotation.Nonnull;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.metrics.groups.UnregisteredMetricsGroup;
import org.apache.flink.table.data.RowData;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.common.DynFields;
import org.apache.iceberg.data.RegistryBasedFileWriterFactory;
import org.apache.iceberg.flink.FlinkWriteOptions;
import org.apache.iceberg.flink.SimpleDataUtil;
import org.apache.iceberg.flink.sink.TestFlinkIcebergSinkBase;
import org.apache.iceberg.io.BaseTaskWriter;
import org.apache.iceberg.io.FileWriterFactory;
import org.apache.iceberg.io.TaskWriter;
import org.apache.iceberg.io.WriteResult;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.relocated.com.google.common.collect.Sets;
import org.junit.jupiter.api.Test;

class TestDynamicWriter extends TestFlinkIcebergSinkBase {

  private static final TableIdentifier TABLE1 = TableIdentifier.of("myTable1");
  private static final TableIdentifier TABLE2 = TableIdentifier.of("myTable2");

  @Test
  void testDynamicWriter() throws Exception {
    Catalog catalog = CATALOG_EXTENSION.catalog();
    Table table1 = catalog.createTable(TABLE1, SimpleDataUtil.SCHEMA);
    Table table2 = catalog.createTable(TABLE2, SimpleDataUtil.SCHEMA);

    DynamicWriter dynamicWriter = createDynamicWriter(catalog);

    DynamicRecordInternal record1 = getDynamicRecordInternal(table1);
    DynamicRecordInternal record2 = getDynamicRecordInternal(table2);

    assertThat(getNumDataFiles(table1)).isEqualTo(0);

    dynamicWriter.write(record1, null);
    dynamicWriter.write(record2, null);
    Collection<DynamicWriteResult> writeResults = dynamicWriter.prepareCommit();

    assertThat(writeResults).hasSize(2);
    assertThat(getNumDataFiles(table1)).isEqualTo(1);
    assertThat(
            dynamicWriter
                .getMetrics()
                .writerMetrics(TABLE1.name())
                .getFlushedDataFiles()
                .getCount())
        .isEqualTo(1);
    assertThat(
            dynamicWriter
                .getMetrics()
                .writerMetrics(TABLE2.name())
                .getFlushedDataFiles()
                .getCount())
        .isEqualTo(1);

    WriteResult wr1 = writeResults.iterator().next().writeResult();
    assertThat(wr1.dataFiles().length).isEqualTo(1);
    assertThat(wr1.dataFiles()[0].format()).isEqualTo(FileFormat.PARQUET);
    assertThat(wr1.deleteFiles()).isEmpty();

    dynamicWriter.write(record1, null);
    dynamicWriter.write(record2, null);
    writeResults = dynamicWriter.prepareCommit();

    assertThat(writeResults).hasSize(2);
    assertThat(getNumDataFiles(table1)).isEqualTo(2);
    assertThat(
            dynamicWriter
                .getMetrics()
                .writerMetrics(TABLE1.name())
                .getFlushedDataFiles()
                .getCount())
        .isEqualTo(2);
    assertThat(
            dynamicWriter
                .getMetrics()
                .writerMetrics(TABLE2.name())
                .getFlushedDataFiles()
                .getCount())
        .isEqualTo(2);

    WriteResult wr2 = writeResults.iterator().next().writeResult();
    assertThat(wr2.dataFiles().length).isEqualTo(1);
    assertThat(wr2.dataFiles()[0].format()).isEqualTo(FileFormat.PARQUET);
    assertThat(wr2.deleteFiles()).isEmpty();

    dynamicWriter.close();
  }

  @Test
  void testDynamicWriterPropertiesDefault() throws Exception {
    Catalog catalog = CATALOG_EXTENSION.catalog();
    Table table1 =
        catalog.createTable(
            TABLE1,
            SimpleDataUtil.SCHEMA,
            null,
            ImmutableMap.of("write.parquet.compression-codec", "zstd"));

    DynamicWriter dynamicWriter = createDynamicWriter(catalog);
    DynamicRecordInternal record1 = getDynamicRecordInternal(table1);

    assertThat(getNumDataFiles(table1)).isEqualTo(0);

    dynamicWriter.write(record1, null);
    Map<String, String> properties = properties(dynamicWriter);
    assertThat(properties).containsEntry("write.parquet.compression-codec", "zstd");

    dynamicWriter.close();
  }

  @Test
  void testFlinkConfigOverridesTableProperties() throws Exception {
    Catalog catalog = CATALOG_EXTENSION.catalog();
    Table table1 =
        catalog.createTable(
            TABLE1,
            SimpleDataUtil.SCHEMA,
            null,
            ImmutableMap.of("write.parquet.compression-codec", "zstd"));

    Configuration flinkConfig = new Configuration();
    flinkConfig.set(FlinkWriteOptions.COMPRESSION_CODEC, "snappy");

    DynamicWriter dynamicWriter =
        new DynamicWriter(
            catalog,
            Map.of(),
            flinkConfig,
            100,
            new DynamicWriterMetrics(UnregisteredMetricsGroup.createSinkWriterMetricGroup()),
            0,
            0);
    DynamicRecordInternal record1 = getDynamicRecordInternal(table1);

    dynamicWriter.write(record1, null);
    Map<String, String> properties = properties(dynamicWriter);
    assertThat(properties).containsEntry("write.parquet.compression-codec", "snappy");

    dynamicWriter.close();
  }

  @Test
  void testWritePropertiesOverrideFlinkConfig() throws Exception {
    Catalog catalog = CATALOG_EXTENSION.catalog();
    Table table1 = catalog.createTable(TABLE1, SimpleDataUtil.SCHEMA);

    Configuration flinkConfig = new Configuration();
    flinkConfig.set(FlinkWriteOptions.COMPRESSION_CODEC, "snappy");

    DynamicWriter dynamicWriter =
        new DynamicWriter(
            catalog,
            ImmutableMap.of("compression-codec", "gzip"),
            flinkConfig,
            100,
            new DynamicWriterMetrics(UnregisteredMetricsGroup.createSinkWriterMetricGroup()),
            0,
            0);
    DynamicRecordInternal record1 = getDynamicRecordInternal(table1);

    dynamicWriter.write(record1, null);
    Map<String, String> properties = properties(dynamicWriter);
    assertThat(properties).containsEntry("write.parquet.compression-codec", "gzip");

    dynamicWriter.close();
  }

  @Test
  void testFlinkConfigFileFormat() throws Exception {
    Catalog catalog = CATALOG_EXTENSION.catalog();
    Table table1 = catalog.createTable(TABLE1, SimpleDataUtil.SCHEMA);

    Configuration flinkConfig = new Configuration();
    flinkConfig.set(FlinkWriteOptions.WRITE_FORMAT, "orc");

    DynamicWriter dynamicWriter =
        new DynamicWriter(
            catalog,
            Map.of(),
            flinkConfig,
            100,
            new DynamicWriterMetrics(UnregisteredMetricsGroup.createSinkWriterMetricGroup()),
            0,
            0);
    DynamicRecordInternal record1 = getDynamicRecordInternal(table1);

    dynamicWriter.write(record1, null);
    dynamicWriter.prepareCommit();

    File dataDir = new File(URI.create(table1.location()).getPath(), "data");
    File[] files = dataDir.listFiles((dir, name) -> name.endsWith(".orc"));
    assertThat(files).isNotNull().hasSize(1);

    dynamicWriter.close();
  }

  @Test
  void testFlinkConfigTargetFileSize() throws Exception {
    Catalog catalog = CATALOG_EXTENSION.catalog();
    Table table1 = catalog.createTable(TABLE1, SimpleDataUtil.SCHEMA);

    Configuration flinkConfig = new Configuration();
    flinkConfig.set(FlinkWriteOptions.TARGET_FILE_SIZE_BYTES, 2048L);

    DynamicWriter dynamicWriter =
        new DynamicWriter(
            catalog,
            Map.of(),
            flinkConfig,
            100,
            new DynamicWriterMetrics(UnregisteredMetricsGroup.createSinkWriterMetricGroup()),
            0,
            0);
    DynamicRecordInternal record1 = getDynamicRecordInternal(table1);

    dynamicWriter.write(record1, null);
    dynamicWriter.prepareCommit();

    assertThat(getNumDataFiles(table1)).isEqualTo(1);

    dynamicWriter.close();
  }

  @Test
  void testDynamicWriterUpsert() throws Exception {
    Catalog catalog = CATALOG_EXTENSION.catalog();
    DynamicWriter dyamicWriter = createDynamicWriter(catalog);
    Table table1 = CATALOG_EXTENSION.catalog().createTable(TABLE1, SimpleDataUtil.SCHEMA);

    DynamicRecordInternal record = getDynamicRecordInternal(table1);
    record.setUpsertMode(true);
    record.setEqualityFieldIds(Sets.newHashSet(1));

    dyamicWriter.write(record, null);
    dyamicWriter.prepareCommit();

    assertThat(
            dyamicWriter
                .getMetrics()
                .writerMetrics(TABLE1.name())
                .getFlushedDeleteFiles()
                .getCount())
        .isEqualTo(1);
    assertThat(
            dyamicWriter.getMetrics().writerMetrics(TABLE1.name()).getFlushedDataFiles().getCount())
        .isEqualTo(1);
  }

  @Test
  void testDynamicWriterUpsertNoEqualityFields() {
    Catalog catalog = CATALOG_EXTENSION.catalog();
    DynamicWriter dyamicWriter = createDynamicWriter(catalog);
    Table table1 = CATALOG_EXTENSION.catalog().createTable(TABLE1, SimpleDataUtil.SCHEMA);

    DynamicRecordInternal record = getDynamicRecordInternal(table1);
    record.setUpsertMode(true);

    assertThatThrownBy(() -> dyamicWriter.write(record, null))
        .isInstanceOf(IllegalStateException.class)
        .hasMessage(
            "Equality field columns shouldn't be empty when configuring to use UPSERT data.");
  }

  @Test
  void testUniqueFileSuffixOnFactoryRecreation() throws Exception {
    Catalog catalog = CATALOG_EXTENSION.catalog();
    Table table1 = catalog.createTable(TABLE1, SimpleDataUtil.SCHEMA);

    DynamicWriter dynamicWriter = createDynamicWriter(catalog);
    DynamicRecordInternal record1 = getDynamicRecordInternal(table1);

    dynamicWriter.write(record1, null);
    dynamicWriter.prepareCommit();

    File dataDir1 = new File(URI.create(table1.location()).getPath(), "data");
    File[] files = dataDir1.listFiles((dir, name) -> !name.startsWith("."));
    assertThat(files).isNotNull().hasSize(1);
    File firstFile = files[0];

    // Clear cache which must create new unique files names for the output files
    dynamicWriter.getTaskWriterFactories().clear();

    dynamicWriter.write(record1, null);
    dynamicWriter.prepareCommit();

    files =
        dataDir1.listFiles(
            (dir, name) -> !name.startsWith(".") && !name.equals(firstFile.getName()));
    assertThat(files).isNotNull().hasSize(1);
    File secondFile = files[0];

    // File names must be different
    assertThat(firstFile.getName()).isNotEqualTo(secondFile.getName());
  }

  @Test
  void writesToRecreatedTable() throws Exception {
    CloseCountingCatalog catalog = new CloseCountingCatalog();
    catalog.createNamespace(Namespace.empty());
    Table table = catalog.createTable(TABLE1, SimpleDataUtil.SCHEMA);
    String oldLocation = table.location();
    DynamicWriter dynamicWriter = createDynamicWriter(catalog);

    dynamicWriter.write(getDynamicRecordInternal(table), null);
    Collection<DynamicWriteResult> initialResults = dynamicWriter.prepareCommit();
    assertThat(initialResults).hasSize(1);
    String initialLocation =
        initialResults.iterator().next().writeResult().dataFiles()[0].location();
    assertThat(initialLocation).startsWith(oldLocation);
    assertThat(table.io().newInputFile(initialLocation).exists()).isTrue();

    catalog.dropTable(TABLE1, true);
    String newLocation = oldLocation + "-recreated";
    Table recreatedTable =
        catalog.createTable(
            TABLE1, SimpleDataUtil.SCHEMA, PartitionSpec.unpartitioned(), newLocation, Map.of());

    dynamicWriter.write(getDynamicRecordInternal(recreatedTable), null);
    Collection<DynamicWriteResult> writeResults = dynamicWriter.prepareCommit();

    assertThat(writeResults).hasSize(1);
    String recreatedFileLocation =
        writeResults.iterator().next().writeResult().dataFiles()[0].location();
    assertThat(recreatedFileLocation).startsWith(newLocation);
    assertThat(recreatedTable.io().newInputFile(recreatedFileLocation).exists()).isTrue();
    dynamicWriter.close();
  }

  @Test
  void closesCatalogOnClose() throws Exception {
    CloseCountingCatalog catalog = new CloseCountingCatalog();

    createDynamicWriter(catalog).close();

    assertThat(catalog.closeCount()).isEqualTo(1);
  }

  @Test
  void closesCatalogWhenAbortingTaskWriterFails() {
    CloseCountingCatalog catalog = new CloseCountingCatalog();
    DynamicWriter dynamicWriter = createDynamicWriter(catalog);
    DynFields.BoundField<Map<WriteTarget, TaskWriter<RowData>>> writers =
        DynFields.builder().hiddenImpl(DynamicWriter.class, "writers").build(dynamicWriter);
    writers
        .get()
        .put(
            new WriteTarget(TABLE1.name(), null, 0, 0, false, Set.of()),
            new FailingAbortTaskWriter());

    assertThatCode(dynamicWriter::close).doesNotThrowAnyException();
    assertThat(catalog.closeCount()).isEqualTo(1);
  }

  @Test
  void testCloseAbortsUncommittedWriters() throws Exception {
    Catalog catalog = CATALOG_EXTENSION.catalog();
    Table table1 = catalog.createTable(TABLE1, SimpleDataUtil.SCHEMA);
    Table table2 = catalog.createTable(TABLE2, SimpleDataUtil.SCHEMA);
    DynamicWriter dynamicWriter = createDynamicWriter(catalog);
    dynamicWriter.write(getDynamicRecordInternal(table1), null);
    dynamicWriter.write(getDynamicRecordInternal(table2), null);

    dynamicWriter.close();

    assertThat(getNumDataFiles(table1)).isEqualTo(0);
    assertThat(getNumDataFiles(table2)).isEqualTo(0);
  }

  @Test
  void testCloseDoesNotFailWhenWriterCloseFails() throws Exception {
    DynamicWriter dynamicWriter = createDynamicWriter(CATALOG_EXTENSION.catalog());
    DynFields.BoundField<Map<WriteTarget, TaskWriter<RowData>>> writers =
        DynFields.builder().hiddenImpl(DynamicWriter.class, "writers").build(dynamicWriter);
    TaskWriter<RowData> writer1 = mock(TaskWriter.class);
    TaskWriter<RowData> writer2 = mock(TaskWriter.class);
    for (TaskWriter<RowData> writer : List.of(writer1, writer2)) {
      doThrow(new RuntimeException("Storage is not reachable")).when(writer).close();
      // As BaseTaskWriter: abort closes the writer before it deletes the completed files.
      doAnswer(
              invocation -> {
                writer.close();
                return null;
              })
          .when(writer)
          .abort();
    }

    writers.get().put(new WriteTarget("table1", "main", 0, 0, false, Sets.newHashSet()), writer1);
    writers.get().put(new WriteTarget("table2", "main", 0, 0, false, Sets.newHashSet()), writer2);

    assertThatCode(dynamicWriter::close).doesNotThrowAnyException();

    verify(writer1).abort();
    verify(writer2).abort();
  }

  private static @Nonnull DynamicWriter createDynamicWriter(
      Catalog catalog, Map<String, String> properties) {
    DynamicWriter dynamicWriter =
        new DynamicWriter(
            catalog,
            properties,
            new Configuration(),
            100,
            new DynamicWriterMetrics(UnregisteredMetricsGroup.createSinkWriterMetricGroup()),
            0,
            0);
    return dynamicWriter;
  }

  private static @Nonnull DynamicWriter createDynamicWriter(Catalog catalog) {
    return createDynamicWriter(catalog, Map.of());
  }

  private static @Nonnull DynamicRecordInternal getDynamicRecordInternal(Table table1) {
    DynamicRecordInternal record = new DynamicRecordInternal();
    record.setTableName(TableIdentifier.parse(table1.name()).name());
    record.setSchema(table1.schema());
    record.setSpec(table1.spec());
    record.setRowData(SimpleDataUtil.createRowData(1, "test"));
    return record;
  }

  private static int getNumDataFiles(Table table) {
    File dataDir = new File(URI.create(table.location()).getPath(), "data");
    if (dataDir.exists()) {
      return dataDir.listFiles((dir, name) -> !name.startsWith(".")).length;
    }
    return 0;
  }

  private Map<String, String> properties(DynamicWriter dynamicWriter) {
    DynFields.BoundField<Map<WriteTarget, TaskWriter<RowData>>> writerField =
        DynFields.builder().hiddenImpl(dynamicWriter.getClass(), "writers").build(dynamicWriter);

    DynFields.BoundField<FileWriterFactory<?>> writerFactoryField =
        DynFields.builder()
            .hiddenImpl(BaseTaskWriter.class, "writerFactory")
            .build(writerField.get().values().iterator().next());
    DynFields.BoundField<Map<String, String>> propsField =
        DynFields.builder()
            .hiddenImpl(RegistryBasedFileWriterFactory.class, "writerProperties")
            .build(writerFactoryField.get());
    return propsField.get();
  }

  @Test
  void abortsTaskWritersWhenClosingCatalogFails() {
    CloseCountingCatalog catalog = new CloseCountingCatalog().failOnClose();
    DynamicWriter dynamicWriter = createDynamicWriter(catalog);
    AbortTrackingTaskWriter taskWriter = new AbortTrackingTaskWriter();
    DynFields.BoundField<Map<WriteTarget, TaskWriter<RowData>>> writers =
        DynFields.builder().hiddenImpl(DynamicWriter.class, "writers").build(dynamicWriter);
    writers.get().put(new WriteTarget(TABLE1.name(), null, 0, 0, false, Set.of()), taskWriter);

    assertThatThrownBy(dynamicWriter::close)
        .isInstanceOf(IOException.class)
        .hasMessage("Failed to close catalog");
    assertThat(taskWriter.aborted()).isTrue();
  }

  private static class FailingAbortTaskWriter implements TaskWriter<RowData> {
    @Override
    public void write(RowData row) {}

    @Override
    public void abort() throws IOException {
      throw new IOException("Failed to abort task writer");
    }

    @Override
    public WriteResult complete() {
      return WriteResult.builder().build();
    }

    @Override
    public void close() {}
  }

  private static class AbortTrackingTaskWriter implements TaskWriter<RowData> {
    private boolean aborted = false;

    boolean aborted() {
      return aborted;
    }

    @Override
    public void write(RowData row) {}

    @Override
    public void abort() {
      aborted = true;
    }

    @Override
    public WriteResult complete() {
      return WriteResult.builder().build();
    }

    @Override
    public void close() {}
  }
}
