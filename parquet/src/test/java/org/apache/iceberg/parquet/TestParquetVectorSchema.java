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
package org.apache.iceberg.parquet;

import static org.apache.iceberg.types.Types.NestedField.optional;
import static org.apache.iceberg.types.Types.NestedField.required;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.apache.iceberg.Schema;
import org.apache.iceberg.mapping.MappingUtil;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.types.Types.VectorType.ElementType;
import org.apache.parquet.schema.GroupType;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.MessageTypeParser;
import org.apache.parquet.schema.PrimitiveType;
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName;
import org.apache.parquet.schema.Type;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

public class TestParquetVectorSchema {
  private static final int DIMENSION = 4;

  private static Schema schemaOf(ElementType elementType) {
    return new Schema(
        required(1, "id", Types.LongType.get()),
        optional(2, "embedding", Types.VectorType.of(elementType, DIMENSION)),
        required(3, "required_embedding", Types.VectorType.of(elementType, DIMENSION)));
  }

  @ParameterizedTest
  @EnumSource(ElementType.class)
  public void testSchemaRoundTrip(ElementType elementType) {
    Schema schema = schemaOf(elementType);

    MessageType parquet = ParquetSchemaUtil.convert(schema, "table");

    // a vector must not be dropped or turned into a list or struct on the way back
    assertThat(ParquetSchemaUtil.convert(parquet).asStruct()).isEqualTo(schema.asStruct());
    assertThat(ParquetSchemaUtil.convertAndPrune(parquet).asStruct()).isEqualTo(schema.asStruct());
  }

  @ParameterizedTest
  @EnumSource(ElementType.class)
  public void testVectorUsesCanonicalFiniteVectorStructure(ElementType elementType) {
    MessageType parquet = ParquetSchemaUtil.convert(schemaOf(elementType), "table");

    GroupType optionalVector = parquet.getType("embedding").asGroupType();
    assertThat(optionalVector.getId().intValue()).isEqualTo(2);
    assertThat(optionalVector.isRepetition(Type.Repetition.OPTIONAL)).isTrue();
    assertThat(optionalVector.getLogicalTypeAnnotation())
        .isEqualTo(LogicalTypeAnnotation.finiteVectorType(DIMENSION));

    assertThat(parquet.getType("required_embedding").isRepetition(Type.Repetition.REQUIRED))
        .isTrue();

    GroupType list = optionalVector.getType(0).asGroupType();
    assertThat(list.getName()).isEqualTo("list");
    assertThat(list.isRepetition(Type.Repetition.REPEATED)).isTrue();

    // elements are always required and carry no field id
    PrimitiveType element = list.getType(0).asPrimitiveType();
    assertThat(element.getName()).isEqualTo("element");
    assertThat(element.isRepetition(Type.Repetition.REQUIRED)).isTrue();
    assertThat(element.getId()).isNull();
  }

  @ParameterizedTest
  @EnumSource(ElementType.class)
  public void testElementPhysicalTypes(ElementType elementType) {
    MessageType parquet = ParquetSchemaUtil.convert(schemaOf(elementType), "table");
    PrimitiveType element =
        parquet
            .getType("embedding")
            .asGroupType()
            .getType(0)
            .asGroupType()
            .getType(0)
            .asPrimitiveType();

    switch (elementType) {
      case INT8:
        assertElement(element, PrimitiveTypeName.INT32, LogicalTypeAnnotation.intType(8, true));
        break;
      case INT16:
        assertElement(element, PrimitiveTypeName.INT32, LogicalTypeAnnotation.intType(16, true));
        break;
      case INT32:
        assertElement(element, PrimitiveTypeName.INT32, null);
        break;
      case INT64:
        assertElement(element, PrimitiveTypeName.INT64, null);
        break;
      case FLOAT16:
        assertElement(
            element, PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY, LogicalTypeAnnotation.float16Type());
        assertThat(element.getTypeLength()).isEqualTo(2);
        break;
      case FLOAT32:
        assertElement(element, PrimitiveTypeName.FLOAT, null);
        break;
      case FLOAT64:
        assertElement(element, PrimitiveTypeName.DOUBLE, null);
        break;
      default:
        throw new IllegalStateException("Unexpected element type: " + elementType);
    }
  }

  @ParameterizedTest
  @EnumSource(ElementType.class)
  public void testRemoveIdsAndApplyNameMapping(ElementType elementType) {
    Schema schema = schemaOf(elementType);
    MessageType withIds = ParquetSchemaUtil.convert(schema, "table");

    MessageType withoutIds = RemoveIds.removeIds(withIds);
    assertThat(ParquetSchemaUtil.hasIds(withoutIds)).isFalse();
    assertThat(withoutIds.getType("embedding").asGroupType().getLogicalTypeAnnotation())
        .isEqualTo(LogicalTypeAnnotation.finiteVectorType(DIMENSION));

    MessageType mapped = ParquetSchemaUtil.applyNameMapping(withoutIds, MappingUtil.create(schema));
    assertThat(ParquetSchemaUtil.hasIds(mapped)).isTrue();
    assertThat(ParquetSchemaUtil.convert(mapped).asStruct()).isEqualTo(schema.asStruct());
  }

  @ParameterizedTest
  @EnumSource(ElementType.class)
  public void testHasIdsForVectorOnly(ElementType elementType) {
    // a file whose only field id is on the vector group must be recognized as having ids
    Schema schema =
        new Schema(optional(10, "embedding", Types.VectorType.of(elementType, DIMENSION)));
    assertThat(ParquetSchemaUtil.hasIds(ParquetSchemaUtil.convert(schema, "table"))).isTrue();
  }

  @ParameterizedTest
  @EnumSource(
      value = ElementType.class,
      names = {"INT32", "FLOAT32"})
  public void testDimensionIsPreserved(ElementType elementType) {
    Schema schema = new Schema(optional(1, "v", Types.VectorType.of(elementType, 1536)));

    Types.VectorType actual =
        (Types.VectorType)
            ParquetSchemaUtil.convert(ParquetSchemaUtil.convert(schema, "t")).findField("v").type();

    assertThat(actual.dimension()).isEqualTo(1536);
    assertThat(actual.elementType()).isEqualTo(elementType);
  }

  @Test
  public void testUnsupportedElementTypeIsRejected() {
    MessageType decimalElements =
        MessageTypeParser.parseMessageType(
            "message t { optional group v (FINITE_VECTOR(3)) = 1 {"
                + " repeated group list { required int32 element (DECIMAL(9,2)); } } }");

    assertThatThrownBy(() -> ParquetSchemaUtil.convert(decimalElements))
        .isInstanceOf(UnsupportedOperationException.class)
        .hasMessageContaining("Unsupported Parquet vector element type");
  }

  @Test
  public void testUnsignedIntegerElementTypeIsRejected() {
    MessageType unsigned =
        MessageTypeParser.parseMessageType(
            "message t { optional group v (FINITE_VECTOR(3)) = 1 {"
                + " repeated group list { required int32 element (INTEGER(8,false)); } } }");

    assertThatThrownBy(() -> ParquetSchemaUtil.convert(unsigned))
        .isInstanceOf(UnsupportedOperationException.class)
        .hasMessageContaining("Unsupported Parquet vector element type");
  }

  private static void assertElement(
      PrimitiveType element, PrimitiveTypeName physical, LogicalTypeAnnotation logical) {
    assertThat(element.getPrimitiveTypeName()).isEqualTo(physical);
    assertThat(element.getLogicalTypeAnnotation()).isEqualTo(logical);
  }
}
