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
import java.util.Random;
import org.apache.iceberg.TestHelpers;
import org.apache.iceberg.types.Conversions;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.RandomUtil;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.FieldSource;

public class TestPrimitiveWrapper {
  private static final VariantPrimitive<?>[] PRIMITIVES =
      new VariantPrimitive[] {
        Variants.ofNull(),
        Variants.of(true),
        Variants.of(false),
        Variants.of((byte) 34),
        Variants.of((byte) -34),
        Variants.of((short) 1234),
        Variants.of((short) -1234),
        Variants.of(12345),
        Variants.of(-12345),
        Variants.of(9876543210L),
        Variants.of(-9876543210L),
        Variants.of(10.11F),
        Variants.of(-10.11F),
        Variants.of(14.3D),
        Variants.of(-14.3D),
        Variants.ofIsoDate("2024-11-07"),
        Variants.ofIsoDate("1957-11-07"),
        Variants.ofIsoTimestamptz("2024-11-07T12:33:54.123456+00:00"),
        Variants.ofIsoTimestamptz("1957-11-07T12:33:54.123456+00:00"),
        Variants.ofIsoTimestampntz("2024-11-07T12:33:54.123456"),
        Variants.ofIsoTimestampntz("1957-11-07T12:33:54.123456"),
        Variants.of(new BigDecimal("12345.6789")), // decimal4
        Variants.of(new BigDecimal("-12345.6789")), // decimal4
        Variants.of(new BigDecimal("123456789.987654321")), // decimal8
        Variants.of(new BigDecimal("-123456789.987654321")), // decimal8
        Variants.of(new BigDecimal("9876543210.123456789")), // decimal16
        Variants.of(new BigDecimal("-9876543210.123456789")), // decimal16
        Variants.of(ByteBuffer.wrap(new byte[] {0x0a, 0x0b, 0x0c, 0x0d})),
        Variants.of(
            "icebergicebergicebergicebergicebergicebergicebergicebergiceberg"), // short string of
        // 63 (9*7) chars
        Variants.of(RandomUtil.generateString(64, new Random(1))), // string of 64 chars
      };

  @ParameterizedTest
  @FieldSource("PRIMITIVES")
  public void testPrimitiveValueSerialization(VariantPrimitive<?> primitive) {
    // write the value to the middle of a large buffer
    int size = primitive.sizeInBytes();
    ByteBuffer buffer = ByteBuffer.allocate(size + 1000).order(ByteOrder.LITTLE_ENDIAN);
    primitive.writeTo(buffer, 300);

    // create a copy that is limited to the value range
    ByteBuffer readBuffer = buffer.duplicate().order(ByteOrder.LITTLE_ENDIAN);
    readBuffer.position(300);
    readBuffer.limit(300 + size);

    // read and validate the serialized bytes
    VariantValue actual = Variants.value(SerializedMetadata.EMPTY_V1_METADATA, readBuffer);
    assertThat(actual.type()).isEqualTo(primitive.type());
    assertThat(actual).isInstanceOf(VariantPrimitive.class);
    assertThat(actual.asPrimitive().get()).isEqualTo(primitive.get());
  }

  @ParameterizedTest
  @FieldSource("PRIMITIVES")
  public void testByteBufferConversion(VariantPrimitive<?> primitive) {
    VariantMetadata primitiveMetadata = Variants.metadata("$['primitive']");
    Variant expectedVariant = Variant.of(primitiveMetadata, primitive);
    ByteBuffer convertedValue = Conversions.toByteBuffer(Types.VariantType.get(), expectedVariant);
    Variant readValue = Conversions.fromByteBuffer(Types.VariantType.get(), convertedValue);

    VariantTestUtil.assertEqual(expectedVariant.metadata(), readValue.metadata());
    VariantTestUtil.assertEqual(expectedVariant.value(), readValue.value());
  }

  @ParameterizedTest
  @FieldSource("PRIMITIVES")
  public void testSerialization(VariantPrimitive<?> primitive) throws Exception {
    VariantTestUtil.assertEqual(primitive, TestHelpers.roundTripSerialize(primitive));
    VariantTestUtil.assertEqual(primitive, TestHelpers.KryoHelpers.roundTripSerialize(primitive));
  }

  @ParameterizedTest
  @CsvSource({
    "0, DECIMAL4, 0",
    "0E-10, DECIMAL8, 0E-10",
    "0E+5, DECIMAL4, 0",
    "0E+40, DECIMAL4, 0",
    "0.5, DECIMAL4, 0.5",
    "999999999, DECIMAL4, 999999999",
    "1E-9, DECIMAL4, 1E-9",
    "1E-10, DECIMAL8, 1E-10",
    "-1E-10, DECIMAL8, -1E-10",
    "123456.7890, DECIMAL8, 123456.7890",
    "1E-18, DECIMAL8, 1E-18",
    "1E-19, DECIMAL16, 1E-19",
    "-1E-19, DECIMAL16, -1E-19",
    "1E-38, DECIMAL16, 1E-38",
    "1E+3, DECIMAL4, 1000",
    "-1.5E+8, DECIMAL4, -150000000",
    "1E+8, DECIMAL4, 100000000",
    "1E+9, DECIMAL8, 1000000000",
    "1E+17, DECIMAL8, 100000000000000000",
    "1E+18, DECIMAL16, 1000000000000000000",
    "1E+37, DECIMAL16, 10000000000000000000000000000000000000"
  })
  void decimalUsesSmallestTypeForPrecisionAndScale(
      String input, PhysicalType expectedType, String expectedValue) {
    VariantPrimitive<BigDecimal> primitive = Variants.of(new BigDecimal(input));

    assertThat(primitive.type()).isEqualTo(expectedType);
    assertThat(primitive.get()).isEqualTo(new BigDecimal(expectedValue));

    ByteBuffer buffer = ByteBuffer.allocate(primitive.sizeInBytes()).order(ByteOrder.LITTLE_ENDIAN);
    primitive.writeTo(buffer, 0);
    VariantValue read = VariantValue.from(Variants.emptyMetadata(), buffer);
    assertThat(read.type()).isEqualTo(expectedType);
    assertThat(read.asPrimitive().get()).isEqualTo(new BigDecimal(expectedValue));
  }

  @ParameterizedTest
  @CsvSource({
    "1E-39, 39",
    "0E-39, 39",
    "1E+38, 39",
    "-1E+38, 39",
    "123456789012345678901234567890123456789, 39",
    "1234567890123456789012345678901234567890, 40"
  })
  void decimalOver38DigitsFails(String input, long precision) {
    assertThatThrownBy(() -> Variants.of(new BigDecimal(input)))
        .isInstanceOf(UnsupportedOperationException.class)
        .hasMessage("Unsupported decimal precision: %s", precision);
  }

  @Test
  void decimalWithExtremeNegativeScaleFails() {
    BigDecimal value = new BigDecimal(BigInteger.ONE, Integer.MIN_VALUE);

    assertThatThrownBy(() -> Variants.of(value))
        .isInstanceOf(UnsupportedOperationException.class)
        .hasMessage("Unsupported decimal precision: %s", 1L - Integer.MIN_VALUE);
  }

  @ParameterizedTest
  @CsvSource({"DECIMAL4, 1E+3, -3", "DECIMAL8, 1E-39, 39", "DECIMAL16, 1E-40, 40"})
  void decimalWithInvalidScaleFailsToWrite(PhysicalType type, String input, int scale) {
    VariantPrimitive<BigDecimal> primitive = Variants.of(type, new BigDecimal(input));
    ByteBuffer buffer = ByteBuffer.allocate(primitive.sizeInBytes()).order(ByteOrder.LITTLE_ENDIAN);

    assertThatThrownBy(() -> primitive.writeTo(buffer, 0))
        .isInstanceOf(IllegalStateException.class)
        .hasMessage("Invalid decimal scale: %s (must be between 0 and 38)", scale);
  }

  @Test
  void decimal16LargerThan16BytesFails() {
    BigDecimal value = new BigDecimal(BigInteger.ONE.shiftLeft(127));
    VariantPrimitive<BigDecimal> primitive = Variants.of(PhysicalType.DECIMAL16, value);
    ByteBuffer buffer = ByteBuffer.allocate(primitive.sizeInBytes()).order(ByteOrder.LITTLE_ENDIAN);

    assertThatThrownBy(() -> primitive.writeTo(buffer, 0))
        .isInstanceOf(IllegalStateException.class)
        .hasMessage("Invalid decimal16 value: %s needs more than 16 bytes", value);
  }
}
