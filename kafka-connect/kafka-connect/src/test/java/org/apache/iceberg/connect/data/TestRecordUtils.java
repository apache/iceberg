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
package org.apache.iceberg.connect.data;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.connect.IcebergSinkConfig;
import org.apache.iceberg.connect.events.TableReference;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.io.TaskWriter;
import org.apache.iceberg.relocated.com.google.common.base.Splitter;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.types.Types;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

public class TestRecordUtils extends WriterTestBase {

  private IcebergSinkConfig config;

  @BeforeEach
  public void initConfig() {
    this.config = mock(IcebergSinkConfig.class);
    when(config.replaceNullWithDefault()).thenReturn(true);
  }

  @Test
  public void testExtractFromRecordValueStruct() {
    Schema valSchema = SchemaBuilder.struct().field("key", Schema.INT64_SCHEMA).build();
    Struct val = new Struct(valSchema).put("key", 123L);
    Object result =
        RecordUtils.extractFromRecordValue(val, Splitter.on('.').splitToList("key"), config);
    assertThat(result).isEqualTo(123L);
  }

  @Test
  public void testExtractFromRecordValueStructNested() {
    Schema idSchema = SchemaBuilder.struct().field("key", Schema.INT64_SCHEMA).build();
    Schema dataSchema = SchemaBuilder.struct().field("id", idSchema).build();
    Schema valSchema = SchemaBuilder.struct().field("data", dataSchema).build();

    Struct id = new Struct(idSchema).put("key", 123L);
    Struct data = new Struct(dataSchema).put("id", id);
    Struct val = new Struct(valSchema).put("data", data);

    Object result =
        RecordUtils.extractFromRecordValue(
            val, Splitter.on('.').splitToList("data.id.key"), config);
    assertThat(result).isEqualTo(123L);
  }

  @Test
  public void testExtractFromRecordValueStructNull() {
    Schema valSchema = SchemaBuilder.struct().field("key", Schema.INT64_SCHEMA).build();
    Struct val = new Struct(valSchema).put("key", 123L);

    Object result =
        RecordUtils.extractFromRecordValue(val, Splitter.on('.').splitToList(""), config);
    assertThat(result).isNull();

    result = RecordUtils.extractFromRecordValue(val, Splitter.on('.').splitToList("xkey"), config);
    assertThat(result).isNull();
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void testExtractFromRecordValueStructReplaceNullWithDefault(
      boolean replaceNullWithDefault) {
    when(config.replaceNullWithDefault()).thenReturn(replaceNullWithDefault);

    Schema valSchema =
        SchemaBuilder.struct()
            .field("key", SchemaBuilder.string().optional().defaultValue("default").build())
            .build();
    Struct val = new Struct(valSchema).put("key", null);

    Object result =
        RecordUtils.extractFromRecordValue(val, Splitter.on('.').splitToList("key"), config);
    if (replaceNullWithDefault) {
      assertThat(result).isEqualTo("default");
    } else {
      assertThat(result).isNull();
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void testExtractFromRecordValueStructNestedReplaceNullWithDefault(
      boolean replaceNullWithDefault) {
    when(config.replaceNullWithDefault()).thenReturn(replaceNullWithDefault);

    Schema idSchema =
        SchemaBuilder.struct()
            .field("key", SchemaBuilder.int64().optional().defaultValue(123L).build())
            .build();
    Schema dataSchema = SchemaBuilder.struct().field("id", idSchema).build();
    Schema valSchema = SchemaBuilder.struct().field("data", dataSchema).build();

    Struct id = new Struct(idSchema).put("key", null);
    Struct data = new Struct(dataSchema).put("id", id);
    Struct val = new Struct(valSchema).put("data", data);

    Object result =
        RecordUtils.extractFromRecordValue(
            val, Splitter.on('.').splitToList("data.id.key"), config);
    if (replaceNullWithDefault) {
      assertThat(result).isEqualTo(123L);
    } else {
      assertThat(result).isNull();
    }
  }

  @Test
  public void testExtractFromRecordValueMap() {
    Map<String, Object> val = ImmutableMap.of("key", 123L);
    Object result =
        RecordUtils.extractFromRecordValue(val, Splitter.on('.').splitToList("key"), config);
    assertThat(result).isEqualTo(123L);
  }

  @Test
  public void testExtractFromRecordValueMapNested() {
    Map<String, Object> id = ImmutableMap.of("key", 123L);
    Map<String, Object> data = ImmutableMap.of("id", id);
    Map<String, Object> val = ImmutableMap.of("data", data);

    Object result =
        RecordUtils.extractFromRecordValue(
            val, Splitter.on('.').splitToList("data.id.key"), config);
    assertThat(result).isEqualTo(123L);
  }

  @Test
  public void testExtractFromRecordValueMapNull() {
    Map<String, Object> val = ImmutableMap.of("key", 123L);

    Object result =
        RecordUtils.extractFromRecordValue(val, Splitter.on('.').splitToList(""), config);
    assertThat(result).isNull();

    result = RecordUtils.extractFromRecordValue(val, Splitter.on('.').splitToList("xkey"), config);
    assertThat(result).isNull();
  }

  @Test
  public void createTableWriterWithNonMatchingNamespace() {
    Map<String, String> props =
        ImmutableMap.of(
            "iceberg.catalog.type", "rest",
            "topics", "source-topic",
            "iceberg.tables", "default.events",
            "iceberg.table.default.events.id-columns", "missing_col");
    IcebergSinkConfig sinkConfig = new IcebergSinkConfig(props);
    TableReference tableReference =
        TableReference.of(
            "test_catalog", TableIdentifier.of("default", "events"), UUID.randomUUID());

    // the per-table id-columns config is only found when looked up by the full table identifier
    assertThatThrownBy(() -> RecordUtils.createTableWriter(table, tableReference, sinkConfig))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage(
            "ID column not found: missing_col (table: default.events, top-level columns: id, data, id2)");
  }

  @Test
  public void createTableWriterWithIdColumnCaseMismatch() {
    Map<String, String> props =
        ImmutableMap.of(
            "iceberg.catalog.type", "rest",
            "topics", "source-topic",
            "iceberg.tables", "default.events",
            "iceberg.table.default.events.id-columns", "ID");
    IcebergSinkConfig sinkConfig = new IcebergSinkConfig(props);
    TableReference tableReference =
        TableReference.of(
            "test_catalog", TableIdentifier.of("default", "events"), UUID.randomUUID());

    assertThatThrownBy(() -> RecordUtils.createTableWriter(table, tableReference, sinkConfig))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage(
            "ID column not found: ID (table: default.events, top-level columns: id, data, id2)");
  }

  @Test
  public void createTableWriterWithIdColumnCaseInsensitive() throws IOException {
    Map<String, String> props =
        ImmutableMap.of(
            "iceberg.catalog.type", "rest",
            "topics", "source-topic",
            "iceberg.tables", "default.events",
            "iceberg.tables.schema-case-insensitive", "true",
            "iceberg.table.default.events.id-columns", "ID");
    IcebergSinkConfig sinkConfig = new IcebergSinkConfig(props);
    TableReference tableReference =
        TableReference.of(
            "test_catalog", TableIdentifier.of("default", "events"), UUID.randomUUID());

    try (TaskWriter<Record> writer =
        RecordUtils.createTableWriter(table, tableReference, sinkConfig)) {
      assertThat(writer).isNotNull();
    }
  }

  @Test
  public void idColumnFieldIdsCaseInsensitive() {
    TableIdentifier tableId = TableIdentifier.of("default", "events");

    assertThat(RecordUtils.idColumnFieldIds(SCHEMA, List.of("ID"), true, tableId))
        .isEqualTo(Set.of(1));
    assertThatThrownBy(() -> RecordUtils.idColumnFieldIds(SCHEMA, List.of("ID"), false, tableId))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageStartingWith("ID column not found: ID");
  }

  @Test
  public void idColumnFieldIdsPrefersExactMatchWithCaseCollision() {
    org.apache.iceberg.Schema schema =
        new org.apache.iceberg.Schema(
            Types.NestedField.required(1, "id", Types.LongType.get()),
            Types.NestedField.required(2, "data", Types.StringType.get()),
            Types.NestedField.required(3, "DATA", Types.StringType.get()),
            Types.NestedField.required(4, "ID", Types.LongType.get()));
    TableIdentifier tableId = TableIdentifier.of("default", "events");

    // data/DATA and id/ID collide in a lower-case index, but exact names still resolve
    assertThat(RecordUtils.idColumnFieldIds(schema, List.of("id"), true, tableId))
        .isEqualTo(Set.of(1));
    assertThat(RecordUtils.idColumnFieldIds(schema, List.of("ID"), true, tableId))
        .isEqualTo(Set.of(4));
  }

  @Test
  public void idColumnFieldIdsCaseCollisionNamesTableAndColumn() {
    org.apache.iceberg.Schema schema =
        new org.apache.iceberg.Schema(
            Types.NestedField.required(1, "id", Types.LongType.get()),
            Types.NestedField.required(2, "data", Types.StringType.get()),
            Types.NestedField.required(3, "DATA", Types.StringType.get()));
    TableIdentifier tableId = TableIdentifier.of("default", "events");

    // no exact match for Id, and data/DATA make the case-insensitive lookup fail
    assertThatThrownBy(() -> RecordUtils.idColumnFieldIds(schema, List.of("Id"), true, tableId))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageStartingWith(
            "Cannot resolve ID column Id case-insensitively (table: default.events)")
        .hasMessageContaining("collide")
        .hasCauseInstanceOf(IllegalArgumentException.class);
  }
}
