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

import static org.apache.iceberg.types.Types.NestedField.optional;
import static org.apache.iceberg.types.Types.NestedField.required;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.databind.JsonNode;
import java.io.IOException;
import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.util.UUID;
import java.util.stream.Stream;
import org.apache.iceberg.data.DataTestBase;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.expressions.Literal;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.collect.Sets;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.DateTimeUtil;
import org.apache.iceberg.util.JsonUtil;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

public class TestSchemaParser extends DataTestBase {
  @Override
  protected boolean supportsUnknown() {
    return true;
  }

  @Override
  protected boolean supportsTimestampNanos() {
    return true;
  }

  @Override
  protected boolean supportsVariant() {
    return true;
  }

  @Override
  protected boolean supportsGeospatial() {
    return true;
  }

  @Override
  protected boolean supportsFile() {
    return true;
  }

  @Override
  protected void writeAndValidate(Schema schema) throws IOException {
    Schema serialized = SchemaParser.fromJson(SchemaParser.toJson(schema));
    assertThat(serialized.asStruct()).isEqualTo(schema.asStruct());
  }

  @Test
  public void testSchemaId() {
    Schema schema = new Schema(34, required(1, "id", Types.LongType.get()));

    Schema serialized = SchemaParser.fromJson(SchemaParser.toJson(schema));
    assertThat(serialized.schemaId()).isEqualTo(schema.schemaId());
  }

  @Test
  public void testIdentifierColumns() {
    Schema schema =
        new Schema(
            Lists.newArrayList(
                required(1, "id-1", Types.LongType.get()),
                required(2, "id-2", Types.LongType.get()),
                optional(3, "data", Types.StringType.get())),
            Sets.newHashSet(1, 2));

    Schema serialized = SchemaParser.fromJson(SchemaParser.toJson(schema));
    assertThat(serialized.identifierFieldIds()).isEqualTo(Sets.newHashSet(1, 2));
  }

  @Test
  public void testDocStrings() {
    Schema schema =
        new Schema(
            required(1, "id", Types.LongType.get(), "unique identifier"),
            Types.NestedField.optional("data")
                .withId(2)
                .ofType(Types.StringType.get())
                .withDoc("payload")
                .build());

    Schema serialized = SchemaParser.fromJson(SchemaParser.toJson(schema));
    assertThat(serialized.findField("id").doc()).isEqualTo("unique identifier");
    assertThat(serialized.findField("data").doc()).isEqualTo("payload");
  }

  private static Stream<Arguments> primitiveTypesAndDefaults() {
    return Stream.of(
        Arguments.of(Types.BooleanType.get(), Literal.of(false)),
        Arguments.of(Types.IntegerType.get(), Literal.of(34)),
        Arguments.of(Types.LongType.get(), Literal.of(4900000000L)),
        Arguments.of(Types.FloatType.get(), Literal.of(12.21F)),
        Arguments.of(Types.DoubleType.get(), Literal.of(-0.0D)),
        Arguments.of(Types.DateType.get(), Literal.of(DateTimeUtil.isoDateToDays("2024-12-17"))),
        // Arguments.of(Types.TimeType.get(), DateTimeUtil.isoTimeToMicros("23:59:59.999999")),
        Arguments.of(
            Types.TimestampType.withZone(),
            Literal.of(DateTimeUtil.isoTimestamptzToMicros("2024-12-17T23:59:59.999999+00:00"))),
        Arguments.of(
            Types.TimestampNanoType.withZone(),
            Expressions.nanos(
                DateTimeUtil.isoTimestamptzToNanos("2024-12-17T23:59:59.123456789+00:00"))),
        Arguments.of(
            Types.TimestampType.withoutZone(),
            Literal.of(DateTimeUtil.isoTimestampToMicros("2024-12-17T23:59:59.999999"))),
        Arguments.of(
            Types.TimestampNanoType.withoutZone(),
            Expressions.nanos(DateTimeUtil.isoTimestampToNanos("2024-12-17T23:59:59.123456789"))),
        Arguments.of(Types.StringType.get(), Literal.of("iceberg")),
        Arguments.of(Types.UUIDType.get(), Literal.of(UUID.randomUUID())),
        Arguments.of(
            Types.FixedType.ofLength(4),
            Literal.of(ByteBuffer.wrap(new byte[] {0x0a, 0x0b, 0x0c, 0x0d}))),
        Arguments.of(Types.BinaryType.get(), Literal.of(ByteBuffer.wrap(new byte[] {0x0a, 0x0b}))),
        Arguments.of(Types.DecimalType.of(9, 2), Literal.of(new BigDecimal("12.34"))));
  }

  @ParameterizedTest
  @MethodSource("primitiveTypesAndDefaults")
  public void testPrimitiveTypeDefaultValues(Type.PrimitiveType type, Literal<?> defaultValue) {
    Schema schema =
        new Schema(
            required(1, "id", Types.LongType.get()),
            Types.NestedField.required("col_with_default")
                .withId(2)
                .ofType(type)
                .withInitialDefault(defaultValue)
                .withWriteDefault(defaultValue)
                .build());

    Schema serialized = SchemaParser.fromJson(SchemaParser.toJson(schema));
    assertThat(serialized.findField("col_with_default").initialDefault())
        .isEqualTo(defaultValue.value());
    assertThat(serialized.findField("col_with_default").writeDefault())
        .isEqualTo(defaultValue.value());
  }

  @Test
  void emptyStructDefaultFromJson() {
    String json =
        """
        {"type": "struct", "schema-id": 0, "fields": [
          {"id": 1, "name": "point", "required": false, "initial-default": {}, "write-default": {},
           "type": {"type": "struct", "fields": [
             {"id": 2, "name": "x", "required": false, "type": "int", "initial-default": 0}]}}]}
        """;

    Types.NestedField point = SchemaParser.fromJson(json).findField("point");
    assertThat(point.initialDefaultLiteral()).isEqualTo(Literal.emptyStruct());
    assertThat(point.writeDefaultLiteral()).isEqualTo(Literal.emptyStruct());
  }

  @Test
  void emptyStructDefaultToJson() throws IOException {
    Types.NestedField field =
        optional("x")
            .withId(2)
            .ofType(Types.IntegerType.get())
            .withInitialDefault(Literal.of(0))
            .build();
    Schema schema =
        new Schema(
            optional("point")
                .withId(1)
                .ofType(Types.StructType.of(field))
                .withInitialDefault(Literal.emptyStruct())
                .build());

    JsonNode point = JsonUtil.mapper().readTree(SchemaParser.toJson(schema)).get("fields").get(0);
    assertThat(point.get("initial-default")).isEqualTo(JsonUtil.mapper().createObjectNode());
  }

  @Test
  void nonEmptyStructDefaultFromJsonIsRejected() {
    String json =
        """
        {"type": "struct", "schema-id": 0, "fields": [
          {"id": 1, "name": "point", "required": false, "initial-default": {"2": 0},
           "type": {"type": "struct", "fields": [
             {"id": 2, "name": "x", "required": false, "type": "int"}]}}]}
        """;

    assertThatThrownBy(() -> SchemaParser.fromJson(json))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageEndingWith("{\"2\":0} (must be an empty object)");
  }

  @Test
  void roundTripsAMapWithAFileKey() throws IOException {
    writeAndValidate(
        new Schema(
            optional(
                1,
                "byFile",
                Types.MapType.ofOptional(2, 20, Types.FileType.of(2), Types.StringType.get()))));
  }

  @Test
  void parsesTheFileTypeNameInAnyCase() {
    String json =
        "{\"type\":\"struct\",\"schema-id\":0,\"fields\":["
            + "{\"id\":5,\"name\":\"photo\",\"required\":false,\"type\":\"FILE\"}]}";

    assertThat(SchemaParser.fromJson(json).asStruct())
        .isEqualTo(new Schema(optional(5, "photo", Types.FileType.of(5))).asStruct());
  }

  @Test
  void rejectsAFileTypeWithoutAnEnclosingId() {
    assertThatThrownBy(() -> SchemaParser.fromJson("\"file\""))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Cannot parse file type without an enclosing field ID");
  }
}
