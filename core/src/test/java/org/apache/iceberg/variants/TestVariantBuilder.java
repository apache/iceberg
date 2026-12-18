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
package org.apache.iceberg.variants;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.function.Consumer;
import java.util.stream.Stream;
import org.apache.iceberg.relocated.com.google.common.base.Strings;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.util.ByteBuffers;
import org.junit.jupiter.api.Named;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

class TestVariantBuilder {
  private static final VariantMetadata EMPTY = Variants.emptyMetadata();
  private static final VariantMetadata FIELDS = Variants.metadata("a", "b", "c", "d");
  private static final String NAME_3_BYTE = new String(Character.toChars(0xFFFF));
  private static final String NAME_4_BYTE = new String(Character.toChars(0x10000));

  private static Stream<Arguments> primitives() {
    List<VariantPrimitive<?>> values = Lists.newArrayList(VariantTestHelper.PRIMITIVES);
    values.addAll(Lists.newArrayList(VariantTestHelper.UNSUPPORTED_PRIMITIVES));
    values.add(Variants.of(""));
    values.add(Variants.of("☃"));
    values.add(Variants.of(Strings.repeat("x", 63)));
    values.add(Variants.of(Strings.repeat("x", 64)));
    values.add(Variants.of(ByteBuffer.allocate(0)));
    values.add(Variants.of(Float.intBitsToFloat(0x7fc00001)));
    values.add(Variants.of(Double.longBitsToDouble(0x7ff8000000000001L)));
    values.add(Variants.of(new BigDecimal("999999999")));
    values.add(Variants.of(new BigDecimal("-999999999")));
    values.add(Variants.of(new BigDecimal("999999999999999999")));
    values.add(Variants.of(new BigDecimal("-999999999999999999")));
    values.add(Variants.of(new BigDecimal("99999999999999999999999999999999999999")));
    values.add(Variants.of(new BigDecimal("-99999999999999999999999999999999999999")));
    values.add(Variants.of(new BigDecimal("0.999999999")));
    values.add(Variants.of(new BigDecimal("0.999999999999999999")));
    values.add(Variants.of(new BigDecimal("-1.0000000000000000001")));
    values.add(Variants.of(new BigDecimal("1E-38")));
    return values.stream().map(value -> Arguments.of(Named.of(value.toString(), value)));
  }

  @ParameterizedTest
  @MethodSource("primitives")
  void primitiveMatchesWriteTo(VariantPrimitive<?> primitive) {
    VariantBuilder builder = new VariantBuilder(EMPTY);
    append(builder, primitive);

    assertBuilt(builder, EMPTY, primitive);
  }

  @Test
  void byteBufferInputsKeepTheirPosition() {
    ByteBuffer utf8 = ByteBuffer.wrap("xx☃ iceberg".getBytes(StandardCharsets.UTF_8));
    utf8.position(2);
    ByteBuffer binary = ByteBuffer.wrap(new byte[] {9, 9, 1, 2, 3});
    binary.position(2);
    ByteBuffer unscaled = ByteBuffer.wrap(new byte[] {9, 9, (byte) 0xFF, 0x0C});
    unscaled.position(2);
    UUID uuid = UUID.fromString("f24f9b64-81fa-49d1-b74e-8c09a6e31c56");
    ByteBuffer uuidBytes =
        ByteBuffer.allocate(18)
            .putLong(2, uuid.getMostSignificantBits())
            .putLong(10, uuid.getLeastSignificantBits());
    uuidBytes.position(2);

    VariantBuilder builder = new VariantBuilder(EMPTY);
    builder.startArray();
    builder.appendString(utf8);
    builder.appendBinary(binary);
    builder.appendDecimal16(unscaled, 1);
    builder.appendUUID(uuidBytes);
    builder.endArray();

    VariantValue expected =
        array(
            Variants.of("☃ iceberg"),
            Variants.of(ByteBuffer.wrap(new byte[] {1, 2, 3})),
            Variants.of(PhysicalType.DECIMAL16, new BigDecimal("-24.4")),
            Variants.ofUUID(uuid));
    assertBuilt(builder, EMPTY, expected);
    assertThat(utf8.position()).isEqualTo(2);
    assertThat(binary.position()).isEqualTo(2);
    assertThat(unscaled.position()).isEqualTo(2);
    assertThat(uuidBytes.position()).isEqualTo(2);
  }

  private static Stream<Arguments> objects() {
    return Stream.of(
        Arguments.of(Named.of("empty", ImmutableMap.of())),
        Arguments.of(
            Named.of(
                "in name order",
                ImmutableMap.of(
                    "a", Variants.of(1), "b", Variants.of("two"), "c", Variants.ofNull()))),
        Arguments.of(
            Named.of(
                "out of name order",
                ImmutableMap.of(
                    "d", Variants.of(4), "a", Variants.of(true), "c", Variants.of(3L)))),
        Arguments.of(
            Named.of(
                "container values",
                ImmutableMap.of(
                    "b",
                    object(FIELDS, ImmutableMap.of("d", Variants.of(1), "a", Variants.of(2))),
                    "a",
                    array(Variants.of(1), Variants.of("x"))))),
        Arguments.of(
            Named.of(
                "field over 255 bytes",
                ImmutableMap.of("a", Variants.of(Strings.repeat("x", 300))))));
  }

  @ParameterizedTest
  @MethodSource("objects")
  void objectMatchesExpectedLayout(Map<String, VariantValue> fields) {
    VariantBuilder builder = new VariantBuilder(FIELDS);
    appendObject(builder, fields);

    assertBuilt(builder, FIELDS, object(FIELDS, fields));
  }

  @Test
  void fieldIdMatchesExpectedLayout() {
    VariantBuilder builder = new VariantBuilder(FIELDS);
    builder.startObject();
    builder.appendFieldId(FIELDS.id("c"));
    builder.appendInt(3);
    builder.endObject();

    assertBuilt(builder, FIELDS, object(FIELDS, ImmutableMap.of("c", Variants.of(3))));
  }

  @Test
  void fieldsUseUtf8NameOrder() {
    VariantMetadata metadata = Variants.metadata(NAME_4_BYTE, NAME_3_BYTE);
    Map<String, VariantValue> fields =
        ImmutableMap.of(NAME_4_BYTE, Variants.of(4), NAME_3_BYTE, Variants.of(3));
    VariantBuilder builder = new VariantBuilder(metadata);
    appendObject(builder, fields);

    assertBuilt(builder, metadata, object(metadata, fields));
    VariantObject object = builder.build().value().asObject();
    assertThat(object.fieldNames()).containsExactly(NAME_3_BYTE, NAME_4_BYTE);
  }

  @ParameterizedTest
  @ValueSource(ints = {255, 256})
  void largeObjectMatchesExpectedLayout(int numFields) {
    List<String> names = Lists.newArrayList();
    for (int index = 0; index < numFields; index += 1) {
      names.add(String.format("f%03d", index));
    }

    VariantMetadata metadata = Variants.metadata(names);
    Map<String, VariantValue> fields = Maps.newLinkedHashMap();
    for (int index = numFields - 1; index >= 0; index -= 1) {
      fields.put(names.get(index), Variants.of(Strings.repeat("v", index % 100)));
    }

    VariantBuilder builder = new VariantBuilder(metadata);
    appendObject(builder, fields);

    assertBuilt(builder, metadata, object(metadata, fields));
  }

  @Test
  void objectWithDataOver64KBMatchesExpectedLayout() {
    VariantValue big = Variants.of(Strings.repeat("x", 70_000));
    VariantBuilder builder = new VariantBuilder(FIELDS);
    builder.startObject();
    builder.appendKey("b");
    builder.appendValue(big);
    builder.appendKey("a");
    builder.appendInt(1);
    builder.endObject();

    assertBuilt(builder, FIELDS, object(FIELDS, ImmutableMap.of("b", big, "a", Variants.of(1))));
  }

  @Test
  void arrayWithDataOver64KBMatchesExpectedLayout() {
    VariantValue big = Variants.of(Strings.repeat("x", 70_000));
    VariantBuilder builder = new VariantBuilder(EMPTY);
    builder.startArray();
    builder.appendValue(big);
    builder.appendInt(1);
    builder.endArray();

    assertBuilt(builder, EMPTY, array(big, Variants.of(1)));
  }

  @ParameterizedTest
  @ValueSource(ints = {0, 1, 255, 256})
  void arrayMatchesExpectedLayout(int numElements) {
    VariantValue[] elements = new VariantValue[numElements];
    VariantBuilder builder = new VariantBuilder(EMPTY);
    builder.startArray();
    for (int index = 0; index < numElements; index += 1) {
      elements[index] = index % 2 == 0 ? Variants.of(index) : Variants.of("e" + index);
      builder.appendValue(elements[index]);
    }
    builder.endArray();

    assertBuilt(builder, EMPTY, array(elements));
  }

  @Test
  void nestedContainersMatchExpectedLayout() {
    VariantValue inner = array(Variants.of(1), Variants.of(2));
    VariantValue object = object(FIELDS, ImmutableMap.of("d", inner, "a", array()));
    VariantValue expected = array(object, Variants.ofNull());

    VariantBuilder builder = new VariantBuilder(FIELDS);
    builder.startArray();
    builder.startObject();
    builder.appendKey("d");
    builder.startArray();
    builder.appendInt(1);
    builder.appendInt(2);
    builder.endArray();
    builder.appendKey("a");
    builder.startArray();
    builder.endArray();
    builder.endObject();
    builder.appendNull();
    builder.endArray();

    assertBuilt(builder, FIELDS, expected);
  }

  @Test
  void nestingUpToMaxDepthIsReadable() {
    VariantBuilder builder = new VariantBuilder(EMPTY);
    for (int level = 0; level < VariantUtil.MAX_VARIANT_DEPTH; level += 1) {
      builder.startArray();
    }

    builder.appendInt(34);
    for (int level = 0; level < VariantUtil.MAX_VARIANT_DEPTH; level += 1) {
      builder.endArray();
    }

    VariantValue value = builder.build().value();
    for (int level = 0; level < VariantUtil.MAX_VARIANT_DEPTH; level += 1) {
      value = value.asArray().get(0);
    }

    VariantTestUtil.assertEqual(Variants.of(34), value);
  }

  @Test
  void resetReusesBuilder() {
    VariantBuilder builder = new VariantBuilder(FIELDS);
    builder.startObject();
    builder.appendKey("a");
    builder.appendString(Strings.repeat("long ", 100));
    builder.endObject();

    builder.reset();
    builder.appendInt(34);

    assertBuilt(builder, FIELDS, Variants.of(34));
  }

  @Test
  void resetDiscardsUnfinishedValue() {
    VariantBuilder builder = new VariantBuilder(FIELDS);
    builder.startArray();
    builder.startObject();
    builder.appendKey("a");

    builder.reset();
    builder.appendInt(34);

    assertBuilt(builder, FIELDS, Variants.of(34));
  }

  @Test
  void reusedBuilderSortsALargerObject() {
    VariantBuilder builder = new VariantBuilder(FIELDS);
    appendObject(builder, ImmutableMap.of("b", Variants.of(1), "a", Variants.of(2)));
    builder.reset();

    Map<String, VariantValue> fields =
        ImmutableMap.of(
            "d", Variants.of(Strings.repeat("d", 300)),
            "c", Variants.of(3),
            "b", Variants.of(Strings.repeat("b", 200)),
            "a", Variants.of(1));
    appendObject(builder, fields);

    assertBuilt(builder, FIELDS, object(FIELDS, fields));
  }

  @ParameterizedTest
  @MethodSource("invalidValues")
  void rejectedValueLeavesBuilderUnchanged(
      Consumer<VariantBuilder> call, Class<? extends Exception> type, String message) {
    VariantBuilder builder = new VariantBuilder(FIELDS);
    builder.startArray();
    builder.appendInt(1);

    assertThatThrownBy(() -> call.accept(builder)).isInstanceOf(type).hasMessage(message);

    builder.appendInt(2);
    builder.endArray();

    assertBuilt(builder, FIELDS, array(Variants.of(1), Variants.of(2)));
  }

  @Test
  void duplicateFieldLeavesObjectOpen() {
    VariantBuilder builder = new VariantBuilder(FIELDS);
    builder.startArray();
    builder.appendInt(7);
    builder.startObject();
    builder.appendKey("b");
    builder.appendInt(1);
    builder.appendKey("b");
    builder.appendInt(2);

    assertThatThrownBy(builder::endObject)
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Cannot add duplicate field: b");
    assertThatThrownBy(builder::endArray)
        .isInstanceOf(IllegalStateException.class)
        .hasMessage("Cannot end an array: no array is open");
    assertThatThrownBy(builder::value)
        .isInstanceOf(IllegalStateException.class)
        .hasMessage("Cannot get value: no value is complete");
  }

  @Test
  void buildCopiesValue() {
    VariantBuilder builder = new VariantBuilder(FIELDS);
    builder.startObject();
    builder.appendKey("b");
    builder.appendString("iceberg");
    builder.endObject();
    Variant variant = builder.build();

    builder.reset();
    builder.appendInt(1);

    assertThat(variant.metadata()).isSameAs(FIELDS);
    VariantTestUtil.assertEqual(
        object(FIELDS, ImmutableMap.of("b", Variants.of("iceberg"))), variant.value());
  }

  @Test
  void nullMetadataFails() {
    assertThatThrownBy(() -> new VariantBuilder(null))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Invalid metadata: null");
  }

  private static Stream<Arguments> misuse() {
    return Stream.of(
        misuse(
            "duplicate key out of order",
            builder -> {
              builder.startObject();
              builder.appendKey("b");
              builder.appendInt(1);
              builder.appendKey("a");
              builder.appendInt(2);
              builder.appendKey("b");
              builder.appendInt(3);
            },
            VariantBuilder::endObject,
            IllegalArgumentException.class,
            "Cannot add duplicate field: b"),
        misuse(
            "unknown key",
            VariantBuilder::startObject,
            builder -> builder.appendKey("z"),
            IllegalArgumentException.class,
            "Cannot find field name in metadata: z"),
        misuse(
            "field ID past the dictionary",
            VariantBuilder::startObject,
            builder -> builder.appendFieldId(4),
            IllegalArgumentException.class,
            "Invalid field ID: 4"),
        misuse(
            "negative field ID",
            VariantBuilder::startObject,
            builder -> builder.appendFieldId(-1),
            IllegalArgumentException.class,
            "Invalid field ID: -1"),
        misuse(
            "key outside an object",
            builder -> builder.appendKey("a"),
            IllegalStateException.class,
            "Cannot add a key: no object is open"),
        misuse(
            "key inside an array",
            VariantBuilder::startArray,
            builder -> builder.appendKey("a"),
            IllegalStateException.class,
            "Cannot add a key: no object is open"),
        misuse(
            "two keys in a row",
            builder -> {
              builder.startObject();
              builder.appendKey("a");
            },
            builder -> builder.appendKey("b"),
            IllegalStateException.class,
            "Cannot add a key: the previous key has no value"),
        misuse(
            "value without a key",
            VariantBuilder::startObject,
            builder -> builder.appendInt(1),
            IllegalStateException.class,
            "Cannot add an object field without a key"),
        misuse(
            "end object without a value",
            builder -> {
              builder.startObject();
              builder.appendKey("a");
            },
            VariantBuilder::endObject,
            IllegalStateException.class,
            "Cannot end an object: the last key has no value"),
        misuse(
            "end object with nothing open",
            VariantBuilder::endObject,
            IllegalStateException.class,
            "Cannot end an object: no object is open"),
        misuse(
            "end object inside an array",
            VariantBuilder::startArray,
            VariantBuilder::endObject,
            IllegalStateException.class,
            "Cannot end an object: no object is open"),
        misuse(
            "end array with nothing open",
            VariantBuilder::endArray,
            IllegalStateException.class,
            "Cannot end an array: no array is open"),
        misuse(
            "end array inside an object",
            VariantBuilder::startObject,
            VariantBuilder::endArray,
            IllegalStateException.class,
            "Cannot end an array: no array is open"),
        misuse(
            "second value",
            builder -> builder.appendInt(1),
            builder -> builder.appendInt(2),
            IllegalStateException.class,
            "Cannot append a second value: call reset() first"),
        misuse(
            "value before it is complete",
            VariantBuilder::startObject,
            VariantBuilder::value,
            IllegalStateException.class,
            "Cannot get value: no value is complete"),
        misuse(
            "empty builder",
            VariantBuilder::value,
            IllegalStateException.class,
            "Cannot get value: no value is complete"));
  }

  private static Stream<Arguments> invalidValues() {
    return Stream.of(
        invalid(
            "decimal4 with 10 digits",
            builder -> builder.appendDecimal4(1_000_000_000, 0),
            IllegalArgumentException.class,
            "Invalid decimal4 value: 1000000000 has more than 9 digits"),
        invalid(
            "negative decimal4 with 10 digits",
            builder -> builder.appendDecimal4(-1_000_000_000, 0),
            IllegalArgumentException.class,
            "Invalid decimal4 value: -1000000000 has more than 9 digits"),
        invalid(
            "decimal8 with 19 digits",
            builder -> builder.appendDecimal8(1_000_000_000_000_000_000L, 0),
            IllegalArgumentException.class,
            "Invalid decimal8 value: 1000000000000000000 has more than 18 digits"),
        invalid(
            "negative decimal8 with 19 digits",
            builder -> builder.appendDecimal8(-1_000_000_000_000_000_000L, 0),
            IllegalArgumentException.class,
            "Invalid decimal8 value: -1000000000000000000 has more than 18 digits"),
        invalid(
            "decimal16 with 39 digits",
            builder -> builder.appendDecimal16(unscaled16(BigInteger.TEN.pow(38)), 0),
            IllegalArgumentException.class,
            "Invalid decimal16 value: 100000000000000000000000000000000000000 has more than 38"
                + " digits"),
        invalid(
            "negative decimal16 with 39 digits",
            builder -> builder.appendDecimal16(unscaled16(BigInteger.TEN.pow(38).negate()), 0),
            IllegalArgumentException.class,
            "Invalid decimal16 value: -100000000000000000000000000000000000000 has more than 38"
                + " digits"),
        invalid(
            "empty decimal16",
            builder -> builder.appendDecimal16(ByteBuffer.allocate(0), 0),
            IllegalArgumentException.class,
            "Invalid decimal16 unscaled value length: 0"),
        invalid(
            "decimal16 longer than 16 bytes",
            builder -> builder.appendDecimal16(ByteBuffer.allocate(17), 0),
            IllegalArgumentException.class,
            "Invalid decimal16 unscaled value length: 17"),
        invalid(
            "short UUID",
            builder -> builder.appendUUID(ByteBuffer.allocate(15)),
            IllegalArgumentException.class,
            "Invalid UUID length: 15"),
        invalid(
            "negative decimal scale",
            builder -> builder.appendDecimal4(1, -1),
            IllegalArgumentException.class,
            "Invalid decimal scale: -1 (must be between 0 and 9)"),
        invalid(
            "decimal4 scale over 9",
            builder -> builder.appendDecimal4(1, 10),
            IllegalArgumentException.class,
            "Invalid decimal scale: 10 (must be between 0 and 9)"),
        invalid(
            "decimal8 scale over 18",
            builder -> builder.appendDecimal8(1L, 19),
            IllegalArgumentException.class,
            "Invalid decimal scale: 19 (must be between 0 and 18)"),
        invalid(
            "decimal16 scale over 38",
            builder -> builder.appendDecimal16(ByteBuffer.wrap(new byte[] {1}), 39),
            IllegalArgumentException.class,
            "Invalid decimal scale: 39 (must be between 0 and 38)"),
        invalid(
            "value whose size does not match what it writes",
            builder -> builder.appendValue(new WrongSizeValue()),
            IllegalStateException.class,
            "Wrote 1 bytes for a value but expected 5 (writeTo and sizeInBytes disagree)"));
  }

  @ParameterizedTest
  @MethodSource("misuse")
  void misuseFails(
      Consumer<VariantBuilder> setup,
      Consumer<VariantBuilder> call,
      Class<? extends Exception> type,
      String message) {
    VariantBuilder builder = new VariantBuilder(FIELDS);
    setup.accept(builder);

    assertThatThrownBy(() -> call.accept(builder)).isInstanceOf(type).hasMessage(message);
  }

  private static Arguments invalid(
      String name, Consumer<VariantBuilder> call, Class<? extends Exception> type, String message) {
    return Arguments.of(Named.of(name, call), type, message);
  }

  private static Arguments misuse(
      String name, Consumer<VariantBuilder> call, Class<? extends Exception> type, String message) {
    return misuse(name, builder -> {}, call, type, message);
  }

  private static Arguments misuse(
      String name,
      Consumer<VariantBuilder> setup,
      Consumer<VariantBuilder> call,
      Class<? extends Exception> type,
      String message) {
    return Arguments.of(Named.of(name, setup), call, type, message);
  }

  private static void append(VariantBuilder builder, VariantPrimitive<?> primitive) {
    Object value = primitive.get();
    switch (primitive.type()) {
      case NULL -> builder.appendNull();
      case BOOLEAN_TRUE, BOOLEAN_FALSE -> builder.appendBoolean((Boolean) value);
      case INT8 -> builder.appendByte((Byte) value);
      case INT16 -> builder.appendShort((Short) value);
      case INT32 -> builder.appendInt((Integer) value);
      case INT64 -> builder.appendLong((Long) value);
      case FLOAT -> builder.appendFloat((Float) value);
      case DOUBLE -> builder.appendDouble((Double) value);
      case DATE -> builder.appendDate((Integer) value);
      case TIMESTAMPTZ -> builder.appendTimestamptz((Long) value);
      case TIMESTAMPNTZ -> builder.appendTimestampntz((Long) value);
      case TIMESTAMPTZ_NANOS -> builder.appendTimestamptzNanos((Long) value);
      case TIMESTAMPNTZ_NANOS -> builder.appendTimestampntzNanos((Long) value);
      case TIME -> builder.appendTime((Long) value);
      case DECIMAL4 -> {
        BigDecimal decimal = (BigDecimal) value;
        builder.appendDecimal4(decimal.unscaledValue().intValueExact(), decimal.scale());
      }
      case DECIMAL8 -> {
        BigDecimal decimal = (BigDecimal) value;
        builder.appendDecimal8(decimal.unscaledValue().longValueExact(), decimal.scale());
      }
      case DECIMAL16 -> {
        BigDecimal decimal = (BigDecimal) value;
        builder.appendDecimal16(
            ByteBuffer.wrap(decimal.unscaledValue().toByteArray()), decimal.scale());
      }
      case BINARY -> builder.appendBinary((ByteBuffer) value);
      case STRING -> builder.appendString((String) value);
      case UUID -> builder.appendUUID((UUID) value);
      default -> throw new IllegalArgumentException("Unexpected type: " + primitive.type());
    }
  }

  private static void appendObject(VariantBuilder builder, Map<String, VariantValue> fields) {
    builder.startObject();
    fields.forEach(
        (name, value) -> {
          builder.appendKey(name);
          builder.appendValue(value);
        });
    builder.endObject();
  }

  private static VariantValue object(VariantMetadata metadata, Map<String, VariantValue> fields) {
    return VariantValue.from(metadata, VariantTestUtil.createObject(metadata, fields));
  }

  private static VariantValue array(VariantValue... elements) {
    return VariantValue.from(FIELDS, VariantTestUtil.createArray(elements));
  }

  private static ByteBuffer unscaled16(BigInteger value) {
    byte[] bytes = value.toByteArray();
    byte[] padded = new byte[16];
    System.arraycopy(bytes, 0, padded, 16 - bytes.length, bytes.length);
    return ByteBuffer.wrap(padded);
  }

  private static class WrongSizeValue implements VariantValue {
    @Override
    public PhysicalType type() {
      return PhysicalType.INT32;
    }

    @Override
    public int sizeInBytes() {
      return 5;
    }

    @Override
    public int writeTo(ByteBuffer buffer, int offset) {
      buffer.put(offset, PrimitiveWrapper.INT32_HEADER);
      return 1;
    }
  }

  private static void assertBuilt(
      VariantBuilder builder, VariantMetadata metadata, VariantValue expected) {
    assertThat(ByteBuffers.toByteArray(builder.value())).isEqualTo(serialize(expected));
    VariantTestUtil.assertEqual(expected, VariantValue.from(metadata, builder.value()));
  }

  private static byte[] serialize(VariantValue value) {
    ByteBuffer buffer = ByteBuffer.allocate(value.sizeInBytes()).order(ByteOrder.LITTLE_ENDIAN);
    value.writeTo(buffer, 0);
    return buffer.array();
  }
}
