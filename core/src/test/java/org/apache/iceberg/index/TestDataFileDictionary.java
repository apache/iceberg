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
package org.apache.iceberg.index;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.File;
import java.nio.file.Path;
import java.util.List;
import org.apache.iceberg.Files;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableList;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class TestDataFileDictionary {

  @TempDir private Path tempDir;

  @Test
  void readsPathsInFileIdOrder() {
    File file = new File(tempDir.toFile(), "data-files.avro");
    List<String> paths = Lists.newArrayList();
    for (int i = 0; i < 1_000; i++) {
      paths.add("s3://bucket/table/data/file-" + i + ".parquet");
    }

    DataFileDictionary.write(Files.localOutput(file), paths);

    assertThat(DataFileDictionary.read(Files.localInput(file))).containsExactlyElementsOf(paths);
  }

  @Test
  void emptyDictionary() {
    File file = new File(tempDir.toFile(), "empty.avro");

    DataFileDictionary.write(Files.localOutput(file), ImmutableList.of());

    assertThat(DataFileDictionary.read(Files.localInput(file))).isEmpty();
  }
}
