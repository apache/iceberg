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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.core.JsonGenerator;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.File;
import java.io.IOException;
import java.io.StringWriter;
import java.util.Arrays;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.hadoop.HadoopFileIO;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.CloseableIterator;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.io.SeekableInputStream;
import org.apache.iceberg.io.StorageCredential;
import org.apache.iceberg.io.SupportsStorageCredentials;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableList;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.relocated.com.google.common.collect.Sets;
import org.apache.iceberg.types.TypeUtil;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.JsonUtil;
import org.apache.iceberg.util.PartitionUtil;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

public class TestFilesTableTaskParser {
  @Test
  public void nullCheck() throws Exception {
    StringWriter writer = new StringWriter();
    try (JsonGenerator generator = JsonUtil.factory().createGenerator(writer)) {
      assertThatThrownBy(() -> FilesTableTaskParser.toJson(null, generator))
          .isInstanceOf(IllegalArgumentException.class)
          .hasMessage("Invalid files task: null");

      assertThatThrownBy(() -> FilesTableTaskParser.toJson(createTask(), null))
          .isInstanceOf(IllegalArgumentException.class)
          .hasMessage("Invalid JSON generator: null");

      assertThatThrownBy(() -> FilesTableTaskParser.fromJson(null))
          .isInstanceOf(IllegalArgumentException.class)
          .hasMessage("Invalid JSON node for files task: null");
    }
  }

  @Test
  public void invalidJsonNode() throws Exception {
    String jsonStr = "{\"str\":\"1\", \"arr\":[]}";
    ObjectMapper mapper = new ObjectMapper();
    JsonNode rootNode = mapper.reader().readTree(jsonStr);

    assertThatThrownBy(() -> FilesTableTaskParser.fromJson(rootNode.get("str")))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("Invalid JSON node for files task: non-object ");

    assertThatThrownBy(() -> FilesTableTaskParser.fromJson(rootNode.get("arr")))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("Invalid JSON node for files task: non-object ");
  }

  @Test
  public void testParser() {
    BaseFilesTable.ManifestReadTask task = createTask();
    String jsonStr = ScanTaskParser.toJson(task);
    assertThat(jsonStr).isEqualTo(taskJson());
    BaseFilesTable.ManifestReadTask deserializedTask =
        (BaseFilesTable.ManifestReadTask) ScanTaskParser.fromJson(jsonStr, false);
    assertTaskEquals(task, deserializedTask);
  }

  @Test
  void parserWithStorageCredentials() {
    TestCatalogUtil.TestFileIOWithStorageCredentials fileIO =
        new TestCatalogUtil.TestFileIOWithStorageCredentials();
    fileIO.initialize(ImmutableMap.of("k1", "v1", "k2", "v2"));
    StorageCredential credential =
        StorageCredential.create(
            "s3://bucket",
            ImmutableMap.of("s3.access-key-id", "key", "s3.secret-access-key", "secret"));
    fileIO.setCredentials(ImmutableList.of(credential));

    Schema schema = TestBase.SCHEMA;
    Map<Integer, PartitionSpec> specsById =
        PartitionUtil.indexSpecs(
            Arrays.asList(PartitionSpec.builderFor(schema).bucket("data", 16).build()));
    ManifestFile manifestFile = TestManifestFileParser.createManifestFile();
    BaseFilesTable.ManifestReadTask task =
        new BaseFilesTable.ManifestReadTask(
            schema, fileIO, specsById, manifestFile, schema, Expressions.equal("id", 1));

    String jsonStr = ScanTaskParser.toJson(task);
    assertThat(jsonStr).contains("\"storage-credentials\":[{\"prefix\":\"s3://bucket\"");

    BaseFilesTable.ManifestReadTask deserializedTask =
        (BaseFilesTable.ManifestReadTask) ScanTaskParser.fromJson(jsonStr, false);
    assertTaskEquals(task, deserializedTask);

    assertThat(deserializedTask.io()).isInstanceOf(SupportsStorageCredentials.class);
    assertThat(((SupportsStorageCredentials) deserializedTask.io()).credentials())
        .containsExactly(credential);
  }

  @Test
  void closesRestoredFileIOWhenRowIteratorClosed(@TempDir File tempDir) throws IOException {
    ManifestFile manifestFile = writeManifest(tempDir);
    String trackingId = UUID.randomUUID().toString();
    try {
      BaseFilesTable.ManifestReadTask task =
          newManifestReadTask(manifestFile, TrackingFileIO.create(trackingId));
      BaseFilesTable.ManifestReadTask deserializedTask =
          (BaseFilesTable.ManifestReadTask)
              ScanTaskParser.fromJson(ScanTaskParser.toJson(task), false);

      CloseableIterable<StructLike> rows = deserializedTask.rows();
      try (CloseableIterator<StructLike> iter = rows.iterator()) {
        assertThat(iter).toIterable().hasSize(1);
      }

      assertThat(TrackingFileIO.closeCount(trackingId)).isEqualTo(1);
      rows.close();
      assertThat(TrackingFileIO.closeCount(trackingId)).isEqualTo(1);
    } finally {
      TrackingFileIO.remove(trackingId);
    }
  }

  @Test
  void closesRestoredFileIOWhenRowsIterableClosed(@TempDir File tempDir) throws IOException {
    ManifestFile manifestFile = writeManifest(tempDir);
    String trackingId = UUID.randomUUID().toString();
    try {
      BaseFilesTable.ManifestReadTask task =
          newManifestReadTask(manifestFile, TrackingFileIO.create(trackingId));
      BaseFilesTable.ManifestReadTask deserializedTask =
          (BaseFilesTable.ManifestReadTask)
              ScanTaskParser.fromJson(ScanTaskParser.toJson(task), false);

      try (CloseableIterable<StructLike> rows = deserializedTask.rows()) {
        assertThat(rows).isNotNull();
      }

      assertThat(TrackingFileIO.closeCount(trackingId)).isEqualTo(1);
    } finally {
      TrackingFileIO.remove(trackingId);
    }
  }

  @Test
  void closesRestoredFileIOOnlyAfterLastIteratorClosed(@TempDir File tempDir) throws IOException {
    ManifestFile manifestFile = writeManifest(tempDir);
    String trackingId = UUID.randomUUID().toString();
    try {
      BaseFilesTable.ManifestReadTask task =
          newManifestReadTask(manifestFile, TrackingFileIO.create(trackingId));
      BaseFilesTable.ManifestReadTask deserializedTask =
          (BaseFilesTable.ManifestReadTask)
              ScanTaskParser.fromJson(ScanTaskParser.toJson(task), false);

      CloseableIterable<StructLike> rows = deserializedTask.rows();
      CloseableIterator<StructLike> first = rows.iterator();
      CloseableIterator<StructLike> second = rows.iterator();

      first.close();
      assertThat(TrackingFileIO.closeCount(trackingId)).isZero();

      second.close();
      assertThat(TrackingFileIO.closeCount(trackingId)).isEqualTo(1);
    } finally {
      TrackingFileIO.remove(trackingId);
    }
  }

  @Test
  void closesRestoredFileIOWhenRowsFails(@TempDir File tempDir) throws IOException {
    ManifestFile manifestFile = writeManifest(tempDir);
    String trackingId = UUID.randomUUID().toString();
    try {
      BaseFilesTable.ManifestReadTask task =
          newManifestReadTask(
              manifestFile, TrackingFileIO.create(trackingId, TrackingFileIO.FAIL_ON_OPEN));
      BaseFilesTable.ManifestReadTask deserializedTask =
          (BaseFilesTable.ManifestReadTask)
              ScanTaskParser.fromJson(ScanTaskParser.toJson(task), false);

      assertThatThrownBy(deserializedTask::rows)
          .isInstanceOf(RuntimeException.class)
          .hasMessage("Failed to open input file");
      assertThat(TrackingFileIO.closeCount(trackingId)).isEqualTo(1);
    } finally {
      TrackingFileIO.remove(trackingId);
    }
  }

  @Test
  void closesRestoredFileIOWhenIteratorCreationFails(@TempDir File tempDir) throws IOException {
    ManifestFile manifestFile = writeManifest(tempDir);
    String trackingId = UUID.randomUUID().toString();
    try {
      BaseFilesTable.ManifestReadTask task =
          newManifestReadTask(
              manifestFile, TrackingFileIO.create(trackingId, TrackingFileIO.FAIL_ON_STREAM));
      BaseFilesTable.ManifestReadTask deserializedTask =
          (BaseFilesTable.ManifestReadTask)
              ScanTaskParser.fromJson(ScanTaskParser.toJson(task), false);

      CloseableIterable<StructLike> rows = deserializedTask.rows();
      assertThatThrownBy(rows::iterator)
          .isInstanceOf(RuntimeException.class)
          .hasMessage("Failed to open stream");
      assertThat(TrackingFileIO.closeCount(trackingId)).isEqualTo(1);
    } finally {
      TrackingFileIO.remove(trackingId);
    }
  }

  @Test
  void closesRestoredFileIOWhenTaskParsingFails(@TempDir File tempDir) throws IOException {
    ManifestFile manifestFile = writeManifest(tempDir);
    String trackingId = UUID.randomUUID().toString();
    try {
      BaseFilesTable.ManifestReadTask task =
          newManifestReadTask(manifestFile, TrackingFileIO.create(trackingId));
      ObjectNode taskNode = (ObjectNode) JsonUtil.mapper().readTree(ScanTaskParser.toJson(task));
      taskNode.put("partition-specs", 1);
      String invalidJson = taskNode.toString();

      assertThatThrownBy(() -> ScanTaskParser.fromJson(invalidJson, false))
          .isInstanceOf(IllegalArgumentException.class)
          .hasMessage("Invalid JSON node for partition specs: non-array (1)");
      assertThat(TrackingFileIO.closeCount(trackingId)).isEqualTo(1);
    } finally {
      TrackingFileIO.remove(trackingId);
    }
  }

  @Test
  void doesNotCloseSharedFileIO(@TempDir File tempDir) throws IOException {
    ManifestFile manifestFile = writeManifest(tempDir);
    String trackingId = UUID.randomUUID().toString();
    try {
      TrackingFileIO sharedIO = TrackingFileIO.create(trackingId);
      BaseFilesTable.ManifestReadTask task = newManifestReadTask(manifestFile, sharedIO);

      try (CloseableIterable<StructLike> rows = task.rows();
          CloseableIterator<StructLike> iter = rows.iterator()) {
        assertThat(iter).toIterable().hasSize(1);
      }

      assertThat(TrackingFileIO.closeCount(trackingId)).isZero();
    } finally {
      TrackingFileIO.remove(trackingId);
    }
  }

  static ManifestFile writeManifest(File tempDir) throws IOException {
    PartitionSpec spec = PartitionSpec.unpartitioned();
    File manifest = new File(tempDir, "manifest.avro");
    try (ManifestWriter<DataFile> writer =
        ManifestFiles.write(2, spec, Files.localOutput(manifest), 1L)) {
      writer.add(
          DataFiles.builder(spec)
              .withPath("file:///data/a.parquet")
              .withFormat(FileFormat.PARQUET)
              .withFileSizeInBytes(10)
              .withRecordCount(1)
              .build());
      writer.close();
      return writer.toManifestFile();
    }
  }

  private BaseFilesTable.ManifestReadTask newManifestReadTask(
      ManifestFile manifestFile, FileIO fileIO) {
    Schema projection =
        TypeUtil.selectNot(
            new Schema(DataFile.getType(Types.StructType.of()).fields()),
            Sets.newHashSet(DataFile.PARTITION_ID));
    Map<Integer, PartitionSpec> specsById =
        PartitionUtil.indexSpecs(ImmutableList.of(PartitionSpec.unpartitioned()));
    return new BaseFilesTable.ManifestReadTask(
        TestBase.SCHEMA, fileIO, specsById, manifestFile, projection, Expressions.alwaysTrue());
  }

  public static class TrackingFileIO implements FileIO {
    static final String TRACKING_ID = "tracking-id";
    static final String FAIL_ON_OPEN = "fail-on-open";
    static final String FAIL_ON_STREAM = "fail-on-stream";
    private static final Map<String, AtomicInteger> CLOSE_COUNTS = Maps.newConcurrentMap();

    private Map<String, String> properties = ImmutableMap.of();

    public TrackingFileIO() {}

    static TrackingFileIO create(String trackingId) {
      return create(trackingId, null);
    }

    static TrackingFileIO create(String trackingId, String failureMode) {
      CLOSE_COUNTS.put(trackingId, new AtomicInteger(0));
      TrackingFileIO fileIO = new TrackingFileIO();
      ImmutableMap.Builder<String, String> props =
          ImmutableMap.<String, String>builder().put(TRACKING_ID, trackingId);
      if (failureMode != null) {
        props.put(failureMode, "true");
      }

      fileIO.initialize(props.buildOrThrow());
      return fileIO;
    }

    static int closeCount(String trackingId) {
      return CLOSE_COUNTS.get(trackingId).get();
    }

    static void remove(String trackingId) {
      CLOSE_COUNTS.remove(trackingId);
    }

    @Override
    public void initialize(Map<String, String> props) {
      this.properties = props;
    }

    @Override
    public Map<String, String> properties() {
      return properties;
    }

    @Override
    public InputFile newInputFile(String path) {
      if (Boolean.parseBoolean(properties.get(FAIL_ON_OPEN))) {
        throw new RuntimeException("Failed to open input file");
      }

      InputFile local = Files.localInput(path);
      if (Boolean.parseBoolean(properties.get(FAIL_ON_STREAM))) {
        return new InputFile() {
          @Override
          public long getLength() {
            return local.getLength();
          }

          @Override
          public SeekableInputStream newStream() {
            throw new RuntimeException("Failed to open stream");
          }

          @Override
          public String location() {
            return local.location();
          }

          @Override
          public boolean exists() {
            return local.exists();
          }
        };
      }

      return local;
    }

    @Override
    public OutputFile newOutputFile(String path) {
      return Files.localOutput(path);
    }

    @Override
    public void deleteFile(String path) {
      throw new UnsupportedOperationException("Not supported");
    }

    @Override
    public void close() {
      CLOSE_COUNTS
          .computeIfAbsent(properties.get(TRACKING_ID), key -> new AtomicInteger(0))
          .incrementAndGet();
    }
  }

  private BaseFilesTable.ManifestReadTask createTask() {
    Schema schema = TestBase.SCHEMA;
    HadoopFileIO fileIO = new HadoopFileIO();
    fileIO.initialize(ImmutableMap.of("k1", "v1", "k2", "v2"));
    Map<Integer, PartitionSpec> specsById =
        PartitionUtil.indexSpecs(
            Arrays.asList(PartitionSpec.builderFor(schema).bucket("data", 16).build()));
    ManifestFile manifestFile = TestManifestFileParser.createManifestFile();
    return new BaseFilesTable.ManifestReadTask(
        schema, fileIO, specsById, manifestFile, schema, Expressions.equal("id", 1));
  }

  private String taskJson() {
    return "{\"task-type\":\"files-table-task\","
        + "\"schema\":{\"type\":\"struct\",\"schema-id\":0,\"fields\":[{"
        + "\"id\":3,\"name\":\"id\",\"required\":true,\"type\":\"int\"},"
        + "{\"id\":4,\"name\":\"data\",\"required\":true,\"type\":\"string\"}]},"
        + "\"projection\":{\"type\":\"struct\",\"schema-id\":0,\"fields\":[{"
        + "\"id\":3,\"name\":\"id\",\"required\":true,\"type\":\"int\"},"
        + "{\"id\":4,\"name\":\"data\",\"required\":true,\"type\":\"string\"}]},"
        + "\"file-io\":{\"io-impl\":\"org.apache.iceberg.hadoop.HadoopFileIO\","
        + "\"properties\":{\"k1\":\"v1\",\"k2\":\"v2\"}},"
        + "\"partition-specs\":[{\"spec-id\":0,\"fields\":[{"
        + "\"name\":\"data_bucket\",\"transform\":\"bucket[16]\",\"source-id\":4,\"field-id\":1000}]}],"
        + "\"residual-filter\":{\"type\":\"eq\",\"term\":\"id\",\"value\":1},"
        + "\"manifest-file\":{\"path\":\"/path/input.m0.avro\","
        + "\"length\":5878,\"partition-spec-id\":0,\"content\":0,\"sequence-number\":1,\"min-sequence-number\":2,"
        + "\"added-snapshot-id\":12345678901234567,"
        + "\"added-files-count\":1,\"existing-files-count\":3,\"deleted-files-count\":0,"
        + "\"added-rows-count\":10,\"existing-rows-count\":30,\"deleted-rows-count\":0,"
        + "\"partition-field-summary\":[{\"contains-null\":true,\"contains-nan\":false,"
        + "\"lower-bound\":\"0A000000\",\"upper-bound\":\"64000000\"}],\"key-metadata\":\"DB030000\","
        + "\"first-row-id\":10}}";
  }

  private void assertTaskEquals(
      BaseFilesTable.ManifestReadTask expected, BaseFilesTable.ManifestReadTask actual) {
    assertThat(actual.schema().asStruct())
        .as("Schema should match")
        .isEqualTo(expected.schema().asStruct());
    assertThat(actual.projection().asStruct())
        .as("Projected schema should match")
        .isEqualTo(expected.projection().asStruct());

    FileIO expectedIO = expected.io();
    FileIO actualIO = actual.io();
    assertThat(actualIO.properties()).isEqualTo(expectedIO.properties());
    if (expectedIO instanceof SupportsStorageCredentials) {
      assertThat(actualIO).isInstanceOf(SupportsStorageCredentials.class);
      assertThat(((SupportsStorageCredentials) actualIO).credentials())
          .isEqualTo(((SupportsStorageCredentials) expectedIO).credentials());
    }

    assertThat(actual.specsById()).isEqualTo(expected.specsById());
    assertThat(actual.residual().toString()).isEqualTo(expected.residual().toString());
    assertThat(actual.manifest()).isEqualTo(expected.manifest());
  }
}
