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
package org.apache.iceberg.flink.data;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.File;
import java.io.IOException;
import java.nio.file.Path;
import java.util.Map;
import org.apache.flink.table.data.GenericMapData;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.types.logical.IntType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.MultisetType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.VarCharType;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.Files;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.encryption.EncryptedFiles;
import org.apache.iceberg.flink.FlinkSchemaUtil;
import org.apache.iceberg.flink.TestHelpers;
import org.apache.iceberg.formats.FormatModelRegistry;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.DataWriter;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableList;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

class TestFlinkMultisetWrite {

  private static final Map<Object, Object> STRING_TAGS =
      ImmutableMap.of(StringData.fromString("a"), 2, StringData.fromString("b"), 1);
  private static final Map<Object, Object> INT_TAGS = ImmutableMap.of(7, 2, 9, 1);

  @TempDir private Path temp;

  private void assertRoundTrip(FileFormat format, LogicalType elementType, Map<Object, Object> tags)
      throws IOException {
    RowType flinkType =
        RowType.of(
            new LogicalType[] {new IntType(false), new MultisetType(true, elementType)},
            new String[] {"id", "tags"});
    Schema schema = new Schema(FlinkSchemaUtil.convert(flinkType).asStructType().fields());
    RowData row = GenericRowData.of(1, tags == null ? null : new GenericMapData(tags));
    File file = File.createTempFile("junit", null, temp.toFile());
    assertThat(file.delete()).isTrue();

    try (DataWriter<RowData> writer =
        FormatModelRegistry.<RowData, RowType>dataWriteBuilder(
                format,
                RowData.class,
                EncryptedFiles.plainAsEncryptedOutput(Files.localOutput(file)))
            .schema(schema)
            .engineSchema(flinkType)
            .spec(PartitionSpec.unpartitioned())
            .build()) {
      writer.write(row);
    }

    try (CloseableIterable<RowData> reader =
        FormatModelRegistry.<RowData, RowType>readBuilder(
                format, RowData.class, Files.localInput(file))
            .project(schema)
            .build()) {
      TestHelpers.assertRows(
          ImmutableList.copyOf(reader), ImmutableList.of(row), FlinkSchemaUtil.convert(schema));
    }
  }

  @ParameterizedTest
  @EnumSource(
      value = FileFormat.class,
      names = {"AVRO", "ORC", "PARQUET"})
  void roundTripsMultiset(FileFormat format) throws IOException {
    assertRoundTrip(format, new VarCharType(false, VarCharType.MAX_LENGTH), STRING_TAGS);
  }

  @ParameterizedTest
  @EnumSource(
      value = FileFormat.class,
      names = {"AVRO", "ORC", "PARQUET"})
  void roundTripsMultisetWithNullableElementType(FileFormat format) throws IOException {
    assertRoundTrip(format, new VarCharType(true, VarCharType.MAX_LENGTH), STRING_TAGS);
  }

  // Avro writes maps with non-string keys as arrays of key/value records
  @ParameterizedTest
  @EnumSource(
      value = FileFormat.class,
      names = {"AVRO", "ORC", "PARQUET"})
  void roundTripsMultisetOfInt(FileFormat format) throws IOException {
    assertRoundTrip(format, new IntType(false), INT_TAGS);
  }

  @ParameterizedTest
  @EnumSource(
      value = FileFormat.class,
      names = {"AVRO", "ORC", "PARQUET"})
  void roundTripsNullMultiset(FileFormat format) throws IOException {
    assertRoundTrip(format, new VarCharType(false, VarCharType.MAX_LENGTH), null);
  }
}
