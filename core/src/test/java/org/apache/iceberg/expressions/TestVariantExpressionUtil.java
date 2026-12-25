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
package org.apache.iceberg.expressions;

import static org.assertj.core.api.Assertions.assertThat;

import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.util.List;
import java.util.UUID;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.variants.PhysicalType;
import org.apache.iceberg.variants.VariantPrimitive;
import org.apache.iceberg.variants.Variants;
import org.junit.jupiter.api.Test;

class TestVariantExpressionUtil {
  private static final List<VariantPrimitive<?>> VALUES =
      List.of(
          Variants.of(true),
          Variants.of(false),
          Variants.of((byte) 1),
          Variants.of((short) 1),
          Variants.of(1),
          Variants.of(1L),
          Variants.of(1.0F),
          Variants.of(1.0D),
          Variants.of(new BigDecimal("1.25")),
          Variants.of(new BigDecimal("12345678901.25")),
          Variants.of(new BigDecimal("1234567890123456789.25")),
          Variants.ofDate(1),
          Variants.ofTime(1L),
          Variants.ofTimestamptz(1L),
          Variants.ofTimestampntz(1L),
          Variants.ofTimestamptzNanos(1L),
          Variants.ofTimestampntzNanos(1L),
          Variants.of("a"),
          Variants.of(ByteBuffer.wrap(new byte[] {1})),
          Variants.ofUUID(UUID.randomUUID()));

  private static final List<Type> TYPES =
      List.of(
          Types.BooleanType.get(),
          Types.IntegerType.get(),
          Types.LongType.get(),
          Types.FloatType.get(),
          Types.DoubleType.get(),
          Types.DecimalType.of(9, 2),
          Types.DecimalType.of(38, 0),
          Types.DateType.get(),
          Types.TimeType.get(),
          Types.TimestampType.withZone(),
          Types.TimestampType.withoutZone(),
          Types.TimestampNanoType.withZone(),
          Types.TimestampNanoType.withoutZone(),
          Types.StringType.get(),
          Types.BinaryType.get(),
          Types.FixedType.ofLength(1),
          Types.UUIDType.get());

  @Test
  void testCastsWithoutConversionMatchesCastTo() {
    for (VariantPrimitive<?> value : VALUES) {
      int scale = value.get() instanceof BigDecimal ? ((BigDecimal) value.get()).scale() : 0;
      for (Type type : TYPES) {
        if (VariantExpressionUtil.castsWithoutConversion(value.type(), scale, type)) {
          Object cast = VariantExpressionUtil.castTo(value, type);
          assertThat(cast).as("Cast %s to %s", value, type).isNotNull();
          if (cast instanceof Number && !(cast instanceof BigDecimal)) {
            assertThat(((Number) cast).doubleValue())
                .isEqualTo(((Number) value.get()).doubleValue());
          } else {
            assertThat(cast).isEqualTo(value.get());
          }
        }
      }
    }
  }

  @Test
  void testCastsWithoutConversion() {
    assertThat(castable(PhysicalType.INT8, Types.IntegerType.get())).isTrue();
    assertThat(castable(PhysicalType.INT16, Types.IntegerType.get())).isTrue();
    assertThat(castable(PhysicalType.INT32, Types.LongType.get())).isTrue();
    assertThat(castable(PhysicalType.FLOAT, Types.DoubleType.get())).isTrue();
    assertThat(castable(PhysicalType.BOOLEAN_TRUE, Types.BooleanType.get())).isTrue();
    assertThat(castable(PhysicalType.STRING, Types.StringType.get())).isTrue();
    assertThat(
            VariantExpressionUtil.castsWithoutConversion(
                PhysicalType.DECIMAL4, 2, Types.DecimalType.of(10, 2)))
        .isTrue();

    assertThat(castable(PhysicalType.INT64, Types.IntegerType.get())).isFalse();
    assertThat(castable(PhysicalType.INT32, Types.StringType.get())).isFalse();
    assertThat(castable(PhysicalType.INT64, Types.DoubleType.get())).isFalse();
    assertThat(castable(PhysicalType.DATE, Types.TimestampType.withoutZone())).isFalse();
    assertThat(castable(PhysicalType.TIMESTAMPNTZ, Types.DateType.get())).isFalse();
    assertThat(castable(PhysicalType.TIMESTAMPNTZ_NANOS, Types.TimestampType.withoutZone()))
        .isFalse();
    assertThat(castable(PhysicalType.BINARY, Types.FixedType.ofLength(1))).isFalse();
    assertThat(
            VariantExpressionUtil.castsWithoutConversion(
                PhysicalType.DECIMAL4, 2, Types.DecimalType.of(10, 0)))
        .isFalse();
  }

  private static boolean castable(PhysicalType physicalType, Type type) {
    return VariantExpressionUtil.castsWithoutConversion(physicalType, 0, type);
  }
}
