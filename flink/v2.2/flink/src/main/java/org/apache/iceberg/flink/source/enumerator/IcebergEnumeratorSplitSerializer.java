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
package org.apache.iceberg.flink.source.enumerator;

import java.io.IOException;
import java.util.Collection;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.flink.core.memory.DataInputDeserializer;
import org.apache.flink.core.memory.DataOutputView;
import org.apache.flink.util.StringUtils;
import org.apache.iceberg.BaseCombinedScanTask;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.FileScanTaskParser;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.PartitionSpecParser;
import org.apache.iceberg.ScanTaskParser;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SchemaParser;
import org.apache.iceberg.flink.source.split.IcebergSourceSplit;
import org.apache.iceberg.flink.source.split.IcebergSourceSplitState;
import org.apache.iceberg.flink.source.split.IcebergSourceSplitStatus;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.util.JsonUtil;
import org.apache.iceberg.util.Pair;

final class IcebergEnumeratorSplitSerializer {
  private static final int INLINE_TASK = -1;

  private IcebergEnumeratorSplitSerializer() {}

  static void serialize(DataOutputView out, Collection<IcebergSourceSplitState> splits)
      throws IOException {
    Map<Pair<String, String>, Integer> dictionary = new LinkedHashMap<>();
    IdentityHashMap<Schema, String> schemaJson = new IdentityHashMap<>();
    IdentityHashMap<PartitionSpec, String> specJson = new IdentityHashMap<>();
    IdentityHashMap<FileScanTask, Integer> taskDefinitions = new IdentityHashMap<>();

    for (IcebergSourceSplitState split : splits) {
      for (FileScanTask task : split.split().task().tasks()) {
        if (FileScanTaskParser.supportsJsonWithoutSchemaAndSpec(task)) {
          // IDs alone cannot identify a spec together with its bound schema.
          Pair<String, String> definition =
              Pair.of(
                  schemaJson.computeIfAbsent(task.schema(), SchemaParser::toJson),
                  specJson.computeIfAbsent(task.spec(), PartitionSpecParser::toJson));
          taskDefinitions.put(
              task, dictionary.computeIfAbsent(definition, key -> dictionary.size()));
        }
      }
    }

    out.writeInt(dictionary.size());
    for (Pair<String, String> definition : dictionary.keySet()) {
      StringUtils.writeString(definition.first(), out);
      StringUtils.writeString(definition.second(), out);
    }

    out.writeInt(splits.size());
    for (IcebergSourceSplitState splitState : splits) {
      IcebergSourceSplit split = splitState.split();
      Collection<FileScanTask> tasks = split.task().tasks();
      Preconditions.checkArgument(
          split.fileOffset() >= 0 && split.fileOffset() < tasks.size(),
          "Invalid file offset: %s. Should be within the range of [0, %s)",
          split.fileOffset(),
          tasks.size());

      out.writeInt(split.fileOffset());
      out.writeLong(split.recordOffset());
      out.writeInt(tasks.size());

      for (FileScanTask task : tasks) {
        Integer definitionId = taskDefinitions.get(task);
        if (definitionId != null) {
          out.writeInt(definitionId);
          StringUtils.writeString(FileScanTaskParser.toJsonWithoutSchemaAndSpec(task), out);
        } else {
          out.writeInt(INLINE_TASK);
          StringUtils.writeString(ScanTaskParser.toJson(task), out);
        }
      }

      out.writeUTF(splitState.status().name());
    }
  }

  static Collection<IcebergSourceSplitState> deserialize(
      DataInputDeserializer in, boolean caseSensitive) throws IOException {
    int dictionarySize = in.readInt();
    List<Definition> dictionary = Lists.newArrayListWithCapacity(dictionarySize);
    for (int i = 0; i < dictionarySize; i++) {
      dictionary.add(new Definition(StringUtils.readString(in), StringUtils.readString(in)));
    }

    int splitCount = in.readInt();
    List<IcebergSourceSplitState> splits = Lists.newArrayListWithCapacity(splitCount);
    for (int i = 0; i < splitCount; i++) {
      int fileOffset = in.readInt();
      long recordOffset = in.readLong();
      FileScanTask[] tasks = new FileScanTask[in.readInt()];
      for (int j = 0; j < tasks.length; j++) {
        int definitionId = in.readInt();
        String taskJson = StringUtils.readString(in);
        if (definitionId == INLINE_TASK) {
          tasks[j] = ScanTaskParser.fromJson(taskJson, caseSensitive);
        } else {
          if (definitionId < 0 || definitionId >= dictionary.size()) {
            throw new IOException("Invalid scan task definition ID: " + definitionId);
          }

          tasks[j] = dictionary.get(definitionId).readTask(taskJson, caseSensitive);
        }
      }

      // The list constructor merges adjacent file ranges, changing the file offset.
      IcebergSourceSplit split =
          IcebergSourceSplit.fromCombinedScanTask(
              new BaseCombinedScanTask(tasks), fileOffset, recordOffset);
      splits.add(
          new IcebergSourceSplitState(split, IcebergSourceSplitStatus.valueOf(in.readUTF())));
    }

    return splits;
  }

  private static class Definition {
    private final String schemaJson;
    private final String specJson;
    private final PartitionSpec spec;

    Definition(String schemaJson, String specJson) {
      this.schemaJson = schemaJson;
      this.specJson = specJson;
      Schema schema = SchemaParser.fromJson(schemaJson);
      this.spec = JsonUtil.parse(specJson, node -> PartitionSpecParser.fromJson(schema, node));
    }

    FileScanTask readTask(String taskJson, boolean caseSensitive) {
      return FileScanTaskParser.fromJsonWithoutSchemaAndSpec(
          taskJson, schemaJson, specJson, spec, caseSensitive);
    }
  }
}
