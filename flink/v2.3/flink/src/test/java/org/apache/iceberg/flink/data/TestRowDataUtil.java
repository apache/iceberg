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

import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;

/** Unit tests for {@link RowDataUtil#convertConstant} struct handling. */
public class TestRowDataUtil {

  private static final Types.StructType POINT_TYPE =
      Types.StructType.of(
          Types.NestedField.required(1, "x", Types.IntegerType.get()),
          Types.NestedField.optional(2, "y", Types.IntegerType.get()));

  private static final Types.StructType OUTER_TYPE =
      Types.StructType.of(
          Types.NestedField.required(
              3,
              "point",
              Types.StructType.of(
                  Types.NestedField.required(4, "x", Types.IntegerType.get()),
                  Types.NestedField.optional(5, "y", Types.IntegerType.get()))));

  /** Test 1: basic struct conversion — both fields present and non-null. */
  @Test
  public void testStructConversionBasic() {
    StructLike input = GenericRecord.create(POINT_TYPE);
    input.set(0, 10);
    input.set(1, 20);

    Object result = RowDataUtil.convertConstant(POINT_TYPE, input);

    assertThat(result).isInstanceOf(GenericRowData.class);
    GenericRowData rowData = (GenericRowData) result;
    assertThat(rowData.getArity()).isEqualTo(2);
    assertThat(rowData.getField(0)).isEqualTo(10);
    assertThat(rowData.getField(1)).isEqualTo(20);
  }

  /** Test 2: optional child is null — the field must remain null in the output. */
  @Test
  public void testStructConversionWithNullChild() {
    StructLike input = GenericRecord.create(POINT_TYPE);
    input.set(0, 0);
    input.set(1, null);

    Object result = RowDataUtil.convertConstant(POINT_TYPE, input);

    assertThat(result).isInstanceOf(GenericRowData.class);
    GenericRowData rowData = (GenericRowData) result;
    assertThat(rowData.getArity()).isEqualTo(2);
    assertThat(rowData.getField(0)).isEqualTo(0);
    assertThat(rowData.isNullAt(1)).isTrue();
  }

  /** Test 3: nested struct — the inner struct must be converted to a nested GenericRowData. */
  @Test
  public void testNestedStructConversion() {
    Types.StructType innerType = OUTER_TYPE.fields().get(0).type().asStructType();
    StructLike inner = GenericRecord.create(innerType);
    inner.set(0, 10);
    inner.set(1, 20);

    StructLike outer = GenericRecord.create(OUTER_TYPE);
    outer.set(0, inner);

    Object result = RowDataUtil.convertConstant(OUTER_TYPE, outer);

    assertThat(result).isInstanceOf(GenericRowData.class);
    GenericRowData outerRow = (GenericRowData) result;
    assertThat(outerRow.getArity()).isEqualTo(1);

    Object innerField = outerRow.getField(0);
    assertThat(innerField).isInstanceOf(GenericRowData.class);
    GenericRowData innerRow = (GenericRowData) innerField;
    assertThat(innerRow.getArity()).isEqualTo(2);
    assertThat(innerRow.getField(0)).isEqualTo(10);
    assertThat(innerRow.getField(1)).isEqualTo(20);
  }

  /** Test 4: null parent struct must return null, not an empty RowData. */
  @Test
  public void testNullStructReturnsNull() {
    Object result = RowDataUtil.convertConstant(POINT_TYPE, null);
    assertThat(result).isNull();
  }

  /** Test 5: a non-StructLike value under a STRUCT type falls through unchanged. */
  @Test
  public void testNonStructLikeValuePassesThrough() {
    // A RowData value (already converted) must not be re-wrapped.
    RowData alreadyConverted = new GenericRowData(2);
    Object result = RowDataUtil.convertConstant(POINT_TYPE, alreadyConverted);
    assertThat(result).isSameAs(alreadyConverted);
  }

  /**
   * Test 6: a StructLike whose size is smaller than the struct type. Trailing fields that the
   * source does not carry must be padded with null rather than throwing an index-out-of-bounds.
   */
  @Test
  public void testStructConversionWithFewerSourceFieldsThanType() {
    // Build a one-field struct type to act as the "source" (older schema).
    Types.StructType oneFieldType =
        Types.StructType.of(Types.NestedField.required(1, "x", Types.IntegerType.get()));
    StructLike oneField = GenericRecord.create(oneFieldType);
    oneField.set(0, 7);

    // Convert it against POINT_TYPE which has two fields: x and y.
    Object result = RowDataUtil.convertConstant(POINT_TYPE, oneField);

    assertThat(result).isInstanceOf(GenericRowData.class);
    GenericRowData rowData = (GenericRowData) result;
    assertThat(rowData.getArity()).isEqualTo(2);
    assertThat(rowData.getField(0)).isEqualTo(7);
    assertThat(rowData.isNullAt(1)).isTrue();
  }

  /** Existing primitive conversions must continue to work after the STRUCT case is added. */
  @Test
  public void testPrimitiveConversionsUnaffected() {
    assertThat(RowDataUtil.convertConstant(Types.IntegerType.get(), 42)).isEqualTo(42);
    assertThat(RowDataUtil.convertConstant(Types.LongType.get(), 99L)).isEqualTo(99L);
    assertThat(RowDataUtil.convertConstant(Types.BooleanType.get(), true)).isEqualTo(true);
    assertThat(RowDataUtil.convertConstant(Types.StringType.get(), "hello")).hasToString("hello");
    assertThat(RowDataUtil.convertConstant(Types.IntegerType.get(), null)).isNull();
  }
}
