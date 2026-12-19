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

import static org.apache.iceberg.types.Types.NestedField.optional;
import static org.apache.iceberg.types.Types.NestedField.required;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.Collections;
import java.util.Set;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.types.RowKind;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.relocated.com.google.common.collect.Sets;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

class TestDynamicSinkUtil {

  private static final Schema SCHEMA =
      new Schema(
          required(1, "id", Types.IntegerType.get()), optional(2, "data", Types.StringType.get()));

  private static final Schema COLUMNS =
      new Schema(
          required(1, "id", Types.IntegerType.get()),
          optional(2, "optional", Types.StringType.get()),
          required(3, "data", Types.StringType.get()));

  private static final boolean UPSERT = true;
  private static final boolean NO_UPSERT = false;

  @Test
  void validateUpsertSkippedWhenNotUpsert() {
    assertThatCode(
            () ->
                DynamicSinkUtil.validateUpsert(
                    false, PartitionSpec.unpartitioned(), Collections.emptySet()))
        .doesNotThrowAnyException();
  }

  @Test
  void validateUpsertFailsWithoutEqualityFields() {
    assertThatThrownBy(
            () ->
                DynamicSinkUtil.validateUpsert(
                    true, PartitionSpec.unpartitioned(), Collections.emptySet()))
        .isInstanceOf(DynamicRecordException.class)
        .hasMessage(
            "Equality field columns shouldn't be empty when configuring to use UPSERT data.");
  }

  @Test
  void validateUpsertUnpartitionedWithEqualityFields() {
    assertThatCode(
            () ->
                DynamicSinkUtil.validateUpsert(
                    true, PartitionSpec.unpartitioned(), Sets.newHashSet(1)))
        .doesNotThrowAnyException();
  }

  @Test
  void validateUpsertFailsWhenPartitionSourceNotEqualityField() {
    PartitionSpec spec = PartitionSpec.builderFor(SCHEMA).identity("data").build();
    assertThatThrownBy(() -> DynamicSinkUtil.validateUpsert(true, spec, Sets.newHashSet(1)))
        .isInstanceOf(DynamicRecordException.class)
        .hasMessageContaining("should be included in equality fields");
  }

  @Test
  void validateUpsertPartitionedWithPartitionSourceInEqualityFields() {
    PartitionSpec spec = PartitionSpec.builderFor(SCHEMA).identity("data").build();
    assertThatCode(() -> DynamicSinkUtil.validateUpsert(true, spec, Sets.newHashSet(1, 2)))
        .doesNotThrowAnyException();
  }

  @Test
  void equalityFieldMissingFromSchemaIsRecordScoped() {
    assertThatThrownBy(() -> DynamicSinkUtil.getEqualityFieldIds(Sets.newHashSet("nope"), SCHEMA))
        .isInstanceOf(DynamicRecordException.class)
        .hasMessage("Equality field nope does not exist in schema");
  }

  @ParameterizedTest
  @EnumSource(RowKind.class)
  void acceptsRowWithValuesForAllRequiredColumns(RowKind kind) {
    RowData row = GenericRowData.ofKind(kind, 1, null, "a");

    assertThatCode(() -> validate(COLUMNS, row, NO_UPSERT, Set.of())).doesNotThrowAnyException();
    assertThatCode(() -> validate(COLUMNS, row, UPSERT, Set.of(1))).doesNotThrowAnyException();
  }

  @ParameterizedTest
  @EnumSource(
      value = RowKind.class,
      names = {"INSERT", "UPDATE_AFTER"})
  void rejectsNullInRequiredColumnOfRowThatIsWritten(RowKind kind) {
    RowData row = GenericRowData.ofKind(kind, 1, null, null);

    assertThatThrownBy(() -> validate(COLUMNS, row, NO_UPSERT, Set.of()))
        .isInstanceOf(DynamicRecordException.class)
        .hasMessage("Null value for non-nullable field: data");
    assertThatThrownBy(() -> validate(COLUMNS, row, UPSERT, Set.of(1)))
        .isInstanceOf(DynamicRecordException.class)
        .hasMessage("Null value for non-nullable field: data");
  }

  @ParameterizedTest
  @EnumSource(
      value = RowKind.class,
      names = {"DELETE", "UPDATE_BEFORE"})
  void rejectsNullInRequiredColumnOfRowThatDeletesWithoutUpsert(RowKind kind) {
    // the whole row is written to the equality delete file, or as data without equality fields
    RowData row = GenericRowData.ofKind(kind, 1, null, null);

    assertThatThrownBy(() -> validate(COLUMNS, row, NO_UPSERT, Set.of(1)))
        .isInstanceOf(DynamicRecordException.class)
        .hasMessage("Null value for non-nullable field: data");
    assertThatThrownBy(() -> validate(COLUMNS, row, NO_UPSERT, Set.of()))
        .isInstanceOf(DynamicRecordException.class)
        .hasMessage("Null value for non-nullable field: data");
  }

  @Test
  void upsertDeleteOnlyNeedsTheEqualityFields() {
    RowData row = GenericRowData.ofKind(RowKind.DELETE, 1, null, null);

    assertThatCode(() -> validate(COLUMNS, row, UPSERT, Set.of(1))).doesNotThrowAnyException();
  }

  @Test
  void upsertDeleteRejectsNullInRequiredEqualityField() {
    RowData row = GenericRowData.ofKind(RowKind.DELETE, null, null, "a");

    assertThatThrownBy(() -> validate(COLUMNS, row, UPSERT, Set.of(1, 2)))
        .isInstanceOf(DynamicRecordException.class)
        .hasMessage("Null value for non-nullable field: id");
  }

  @Test
  void upsertDeleteAcceptsNullInOptionalEqualityField() {
    RowData row = GenericRowData.ofKind(RowKind.DELETE, 1, null, null);

    assertThatCode(() -> validate(COLUMNS, row, UPSERT, Set.of(1, 2))).doesNotThrowAnyException();
  }

  @Test
  void upsertIgnoresUpdateBefore() {
    RowData row = GenericRowData.ofKind(RowKind.UPDATE_BEFORE, null, null, null);

    assertThatCode(() -> validate(COLUMNS, row, UPSERT, Set.of(1))).doesNotThrowAnyException();
  }

  @Test
  void acceptsAnyRowWithoutRequiredColumns() {
    Schema optionalOnly = new Schema(optional(1, "id", Types.IntegerType.get()));
    RowData row = GenericRowData.of((Object) null);

    assertThatCode(() -> validate(optionalOnly, row, NO_UPSERT, Set.of()))
        .doesNotThrowAnyException();
  }

  @Test
  void onlyChecksTopLevelColumns() {
    Schema nested =
        new Schema(
            optional(
                1, "struct", Types.StructType.of(required(2, "inner", Types.IntegerType.get()))));
    RowData row = GenericRowData.of(GenericRowData.of((Object) null));

    assertThatCode(() -> validate(nested, row, NO_UPSERT, Set.of())).doesNotThrowAnyException();
  }

  private static void validate(
      Schema schema, RowData row, boolean upsertMode, Set<Integer> equalityFieldIds) {
    DynamicSinkUtil.validateRequiredColumns(
        row,
        new TableMetadataCache.ResolvedSchemaInfo(
            schema, CompareSchemasVisitor.Result.SAME, DataConverter.identity()),
        upsertMode,
        equalityFieldIds);
  }
}
