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
import org.apache.iceberg.TestFilesTableTaskParser.TrackingFileIO;
import org.apache.iceberg.encryption.PlaintextEncryptionManager;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.hadoop.HadoopFileIO;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.CloseableIterator;
import org.apache.iceberg.io.FileAppender;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableList;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.util.JsonUtil;
import org.apache.iceberg.util.PartitionUtil;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

public class TestAllManifestsTableTaskParser {
  @Test
  public void nullCheck() throws Exception {
    StringWriter writer = new StringWriter();
    try (JsonGenerator generator = JsonUtil.factory().createGenerator(writer)) {
      assertThatThrownBy(() -> AllManifestsTableTaskParser.toJson(null, generator))
          .isInstanceOf(IllegalArgumentException.class)
          .hasMessage("Invalid manifest task: null");

      assertThatThrownBy(() -> AllManifestsTableTaskParser.toJson(createTask(), null))
          .isInstanceOf(IllegalArgumentException.class)
          .hasMessage("Invalid JSON generator: null");

      assertThatThrownBy(() -> AllManifestsTableTaskParser.fromJson(null))
          .isInstanceOf(IllegalArgumentException.class)
          .hasMessage("Invalid JSON node for manifest task: null");
    }
  }

  @Test
  public void invalidJsonNode() throws Exception {
    String jsonStr = "{\"str\":\"1\", \"arr\":[]}";
    ObjectMapper mapper = new ObjectMapper();
    JsonNode rootNode = mapper.reader().readTree(jsonStr);

    assertThatThrownBy(() -> AllManifestsTableTaskParser.fromJson(rootNode.get("str")))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("Invalid JSON node for manifest task: non-object ");

    assertThatThrownBy(() -> AllManifestsTableTaskParser.fromJson(rootNode.get("arr")))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("Invalid JSON node for manifest task: non-object ");
  }

  @Test
  public void testParser() {
    AllManifestsTable.ManifestListReadTask task = createTask();
    String jsonStr = ScanTaskParser.toJson(task);
    assertThat(jsonStr).isEqualTo(taskJson());
    AllManifestsTable.ManifestListReadTask deserializedTask =
        (AllManifestsTable.ManifestListReadTask) ScanTaskParser.fromJson(jsonStr, false);
    assertTaskEquals(task, deserializedTask);
  }

  @Test
  void closesRestoredFileIOWhenRowIteratorClosed(@TempDir File tempDir) throws IOException {
    ManifestListFile manifestListFile = writeManifestList(tempDir);
    String trackingId = UUID.randomUUID().toString();
    try {
      AllManifestsTable.ManifestListReadTask task =
          newManifestListReadTask(manifestListFile, TrackingFileIO.create(trackingId));
      AllManifestsTable.ManifestListReadTask deserializedTask =
          (AllManifestsTable.ManifestListReadTask)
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
  void closesRestoredFileIOWhenTaskParsingFails(@TempDir File tempDir) throws IOException {
    ManifestListFile manifestListFile = writeManifestList(tempDir);
    String trackingId = UUID.randomUUID().toString();
    try {
      AllManifestsTable.ManifestListReadTask task =
          newManifestListReadTask(manifestListFile, TrackingFileIO.create(trackingId));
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
    ManifestListFile manifestListFile = writeManifestList(tempDir);
    String trackingId = UUID.randomUUID().toString();
    try {
      TrackingFileIO sharedIO = TrackingFileIO.create(trackingId);
      AllManifestsTable.ManifestListReadTask task =
          newManifestListReadTask(manifestListFile, sharedIO);

      try (CloseableIterable<StructLike> rows = task.rows();
          CloseableIterator<StructLike> iter = rows.iterator()) {
        assertThat(iter).toIterable().hasSize(1);
      }

      assertThat(TrackingFileIO.closeCount(trackingId)).isZero();
    } finally {
      TrackingFileIO.remove(trackingId);
    }
  }

  private ManifestListFile writeManifestList(File tempDir) throws IOException {
    ManifestFile manifestFile = TestFilesTableTaskParser.writeManifest(tempDir);
    OutputFile manifestList = Files.localOutput(new File(tempDir, "manifest-list.avro"));
    try (FileAppender<ManifestFile> writer =
        ManifestLists.write(
            2, manifestList, PlaintextEncryptionManager.instance(), 1L, 0L, 1L, 0L)) {
      writer.add(manifestFile);
    }

    return new BaseManifestListFile(manifestList.location(), null);
  }

  private AllManifestsTable.ManifestListReadTask newManifestListReadTask(
      ManifestListFile manifestListFile, FileIO fileIO) {
    Map<Integer, PartitionSpec> specsById =
        PartitionUtil.indexSpecs(ImmutableList.of(PartitionSpec.unpartitioned()));
    return new AllManifestsTable.ManifestListReadTask(
        TestBase.SCHEMA,
        fileIO,
        AllManifestsTable.MANIFEST_FILE_SCHEMA,
        specsById,
        manifestListFile,
        Expressions.alwaysTrue(),
        1L);
  }

  private AllManifestsTable.ManifestListReadTask createTask() {
    Schema dataTableSchema = TestBase.SCHEMA;
    HadoopFileIO fileIO = new HadoopFileIO();
    fileIO.initialize(ImmutableMap.of("k1", "v1", "k2", "v2"));
    Map<Integer, PartitionSpec> specsById =
        PartitionUtil.indexSpecs(
            Arrays.asList(PartitionSpec.builderFor(dataTableSchema).bucket("data", 16).build()));

    return new AllManifestsTable.ManifestListReadTask(
        dataTableSchema,
        fileIO,
        AllManifestsTable.MANIFEST_FILE_SCHEMA,
        specsById,
        new BaseManifestListFile("/path/manifest-list-file.avro", "a"),
        Expressions.equal("id", 1),
        1L);
  }

  private String taskJson() {
    return "{\"task-type\":\"all-manifests-table-task\","
        + "\"data-table-schema\":{\"type\":\"struct\",\"schema-id\":0,"
        + "\"fields\":[{\"id\":3,\"name\":\"id\",\"required\":true,\"type\":\"int\"},"
        + "{\"id\":4,\"name\":\"data\",\"required\":true,\"type\":\"string\"}]},"
        + "\"file-io\":{\"io-impl\":\"org.apache.iceberg.hadoop.HadoopFileIO\","
        + "\"properties\":{\"k1\":\"v1\",\"k2\":\"v2\"}},"
        + "\"schema\":{\"type\":\"struct\",\"schema-id\":0,\"fields\":[{"
        + "\"id\":14,\"name\":\"content\",\"required\":true,\"type\":\"int\"},"
        + "{\"id\":1,\"name\":\"path\",\"required\":true,\"type\":\"string\"},"
        + "{\"id\":2,\"name\":\"length\",\"required\":true,\"type\":\"long\"},"
        + "{\"id\":3,\"name\":\"partition_spec_id\",\"required\":false,\"type\":\"int\"},"
        + "{\"id\":4,\"name\":\"added_snapshot_id\",\"required\":false,\"type\":\"long\"},"
        + "{\"id\":5,\"name\":\"added_data_files_count\",\"required\":false,\"type\":\"int\"},"
        + "{\"id\":6,\"name\":\"existing_data_files_count\",\"required\":false,\"type\":\"int\"},"
        + "{\"id\":7,\"name\":\"deleted_data_files_count\",\"required\":false,\"type\":\"int\"},"
        + "{\"id\":15,\"name\":\"added_delete_files_count\",\"required\":true,\"type\":\"int\"},"
        + "{\"id\":16,\"name\":\"existing_delete_files_count\",\"required\":true,\"type\":\"int\"},"
        + "{\"id\":17,\"name\":\"deleted_delete_files_count\",\"required\":true,\"type\":\"int\"},"
        + "{\"id\":8,\"name\":\"partition_summaries\",\"required\":false,\"type\":"
        + "{\"type\":\"list\",\"element-id\":9,\"element\":{\"type\":\"struct\",\"fields\":[{"
        + "\"id\":10,\"name\":\"contains_null\",\"required\":true,\"type\":\"boolean\"},"
        + "{\"id\":11,\"name\":\"contains_nan\",\"required\":true,\"type\":\"boolean\"},"
        + "{\"id\":12,\"name\":\"lower_bound\",\"required\":false,\"type\":\"string\"},"
        + "{\"id\":13,\"name\":\"upper_bound\",\"required\":false,\"type\":\"string\"}]},\"element-required\":true}},"
        + "{\"id\":18,\"name\":\"reference_snapshot_id\",\"required\":true,\"type\":\"long\"},"
        + "{\"id\":19,\"name\":\"key_metadata\",\"required\":false,\"type\":\"binary\"}]},"
        + "\"partition-specs\":[{\"spec-id\":0,\"fields\":[{\"name\":\"data_bucket\","
        + "\"transform\":\"bucket[16]\",\"source-id\":4,\"field-id\":1000}]}],"
        + "\"manifest-list-Location\":\"/path/manifest-list-file.avro\","
        + "\"manifest-list-key-id\":\"a\","
        + "\"residual-filter\":{\"type\":\"eq\",\"term\":\"id\",\"value\":1},"
        + "\"reference-snapshot-id\":1}";
  }

  private void assertTaskEquals(
      AllManifestsTable.ManifestListReadTask expected,
      AllManifestsTable.ManifestListReadTask actual) {

    HadoopFileIO expectedIO = (HadoopFileIO) expected.io();
    HadoopFileIO actualIO = (HadoopFileIO) expected.io();
    assertThat(actualIO.properties()).isEqualTo(expectedIO.properties());

    assertThat(actual.dataTableSchema().asStruct())
        .as("Data table schema should match")
        .isEqualTo(expected.dataTableSchema().asStruct());
    assertThat(actual.schema().asStruct())
        .as("Schema should match")
        .isEqualTo(expected.schema().asStruct());

    assertThat(actual.specsById()).isEqualTo(expected.specsById());
    assertThat(actual.manifestList().location()).isEqualTo(expected.manifestList().location());
    assertThat(actual.manifestList().encryptionKeyID())
        .isEqualTo(expected.manifestList().encryptionKeyID());
    assertThat(actual.residual().toString()).isEqualTo(expected.residual().toString());
    assertThat(actual.referenceSnapshotId()).isEqualTo(expected.referenceSnapshotId());
  }
}
