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
package org.apache.iceberg.expressions.v2;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.time.LocalDate;
import java.time.LocalTime;
import java.util.UUID;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.DateTimeUtil;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

class TestLiteralConversions {
  // a long value that does not convert exactly to double
  private static final long BEYOND_DOUBLE = 9007199254740993L;
  // a long value that does not convert exactly to float
  private static final long BEYOND_FLOAT = 16777217L;
  private static final long MIDNIGHT_MICROS = 18628L * 86400 * 1000 * 1000;

  static Object[][] intAndLongConversions() {
    return new Object[][] {
      {Literal.of(34), Types.LongType.get(), 34L},
      {Literal.of(34), Types.FloatType.get(), 34.0F},
      {Literal.of(1 << 25), Types.FloatType.get(), (float) (1 << 25)},
      {Literal.of((int) BEYOND_FLOAT), Types.FloatType.get(), null},
      {Literal.of(Integer.MAX_VALUE), Types.FloatType.get(), null},
      {Literal.of(34), Types.DoubleType.get(), 34.0D},
      {Literal.of(34), Types.DateType.get(), null},
      {Literal.of(34), Types.DecimalType.of(10, 2), new BigDecimal("34.00")},
      {Literal.of(0), Types.DecimalType.of(0, 0), null},
      {Literal.of(Integer.MAX_VALUE), Types.LongType.get(), (long) Integer.MAX_VALUE},
      {Literal.of(34L), Types.IntegerType.get(), 34},
      {Literal.of(3000000000L), Types.IntegerType.get(), null},
      {Literal.of(34L), Types.FloatType.get(), 34.0F},
      {Literal.of(BEYOND_FLOAT), Types.FloatType.get(), null},
      {Literal.of(Long.MAX_VALUE), Types.FloatType.get(), null},
      {Literal.of(34L), Types.DoubleType.get(), 34.0D},
      {Literal.of(1L << 60), Types.DoubleType.get(), (double) (1L << 60)},
      {Literal.of(Long.MIN_VALUE), Types.DoubleType.get(), (double) Long.MIN_VALUE},
      {Literal.of(BEYOND_DOUBLE), Types.DoubleType.get(), null},
      {Literal.of(Long.MAX_VALUE), Types.DoubleType.get(), null},
      {Literal.of(34L), Types.DateType.get(), null},
      {Literal.of(3000000000L), Types.DateType.get(), null},
      {Literal.of(34L), Types.TimeType.get(), null},
      {Literal.of(-1L), Types.TimeType.get(), null},
      {Literal.of(86_399_999_999L), Types.TimeType.get(), null},
      {Literal.of(86_400_000_000L), Types.TimeType.get(), null},
      {Literal.of(34L), Types.DecimalType.of(10, 2), new BigDecimal("34.00")},
      {Literal.of(34L), Types.TimestampType.withoutZone(), null},
      {Literal.of(34L), Types.TimestampType.withZone(), null},
      {Literal.of(34L), Types.TimestampNanoType.withoutZone(), null},
      {Literal.of(34L), Types.TimestampNanoType.withZone(), null},
      {Literal.of(Long.MAX_VALUE), Types.TimestampNanoType.withoutZone(), null}
    };
  }

  static Object[][] floatingPointConversions() {
    return new Object[][] {
      {Literal.of(1.5F), Types.DoubleType.get(), 1.5D},
      {Literal.of(5.0F), Types.IntegerType.get(), 5},
      {Literal.of(5.5F), Types.IntegerType.get(), null},
      {Literal.of(5.0F), Types.LongType.get(), 5L},
      {Literal.of(1.0E30F), Types.LongType.get(), null},
      {Literal.of(0.1F), Types.DecimalType.of(9, 1), new BigDecimal("0.1")},
      {Literal.of(Float.NaN), Types.DecimalType.of(9, 1), null},
      {Literal.of(Float.NEGATIVE_INFINITY), Types.DecimalType.of(9, 1), null},
      {Literal.of(34.0F), Types.DateType.get(), null},
      {Literal.of(34.0F), Types.TimeType.get(), null},
      {Literal.of(34.0F), Types.TimestampType.withoutZone(), null},
      {Literal.of(1.5D), Types.FloatType.get(), 1.5F},
      {Literal.of(0.1D), Types.FloatType.get(), null},
      {Literal.of(1.0E300D), Types.FloatType.get(), null},
      {Literal.of(5.0D), Types.IntegerType.get(), 5},
      {Literal.of(5.5D), Types.IntegerType.get(), null},
      {Literal.of(1.0E30D), Types.IntegerType.get(), null},
      {Literal.of(5.0D), Types.LongType.get(), 5L},
      {Literal.of(5.5D), Types.LongType.get(), null},
      {Literal.of(1.0E19D), Types.LongType.get(), null},
      {Literal.of(1.0E30D), Types.LongType.get(), null},
      {Literal.of(-1.0E30D), Types.LongType.get(), null},
      {Literal.of(0.1D), Types.DecimalType.of(10, 2), new BigDecimal("0.10")},
      {Literal.of(1.234D), Types.DecimalType.of(10, 2), null},
      {Literal.of(1234.0D), Types.DecimalType.of(3, 0), null},
      {Literal.of(Double.NaN), Types.DecimalType.of(10, 2), null},
      {Literal.of(Double.POSITIVE_INFINITY), Types.DecimalType.of(10, 2), null},
      {Literal.of(34.0D), Types.DateType.get(), null},
      {Literal.of(34.0D), Types.TimeType.get(), null},
      {Literal.of(34.0D), Types.TimestampType.withoutZone(), null}
    };
  }

  static Object[][] timestampConversions() {
    return new Object[][] {
      {
        Literal.of(Types.TimestampType.withoutZone(), 34L),
        Types.TimestampNanoType.withoutZone(),
        34000L
      },
      {Literal.of(Types.TimestampType.withZone(), 34L), Types.TimestampNanoType.withZone(), 34000L},
      {
        Literal.of(Types.TimestampType.withoutZone(), Long.MAX_VALUE),
        Types.TimestampNanoType.withoutZone(),
        null
      },
      {
        Literal.of(Types.TimestampNanoType.withoutZone(), 34000L),
        Types.TimestampType.withoutZone(),
        34L
      },
      {Literal.of(Types.TimestampNanoType.withZone(), 34000L), Types.TimestampType.withZone(), 34L},
      {
        Literal.of(Types.TimestampNanoType.withoutZone(), 34001L),
        Types.TimestampType.withoutZone(),
        null
      },
      {Literal.of(Types.TimestampType.withoutZone(), 34L), Types.TimestampType.withZone(), null},
      {Literal.of(Types.TimestampType.withZone(), 34L), Types.TimestampType.withoutZone(), null},
      {
        Literal.of(Types.TimestampType.withoutZone(), 34L), Types.TimestampNanoType.withZone(), null
      },
      {
        Literal.of(Types.TimestampNanoType.withZone(), 34000L),
        Types.TimestampType.withoutZone(),
        null
      },
      {
        Literal.of(Types.TimestampType.withoutZone(), MIDNIGHT_MICROS + 1),
        Types.DateType.get(),
        null
      },
      {
        Literal.of(Types.TimestampNanoType.withoutZone(), MIDNIGHT_MICROS * 1000),
        Types.DateType.get(),
        null
      }
    };
  }

  static Object[][] decimalConversions() {
    return new Object[][] {
      {
        Literal.of(Types.DecimalType.of(10, 3), new BigDecimal("1.230")),
        Types.DecimalType.of(10, 2),
        new BigDecimal("1.23")
      },
      {
        Literal.of(Types.DecimalType.of(10, 3), new BigDecimal("1.234")),
        Types.DecimalType.of(10, 2),
        null
      },
      {Literal.of(new BigDecimal("5.00")), Types.IntegerType.get(), 5},
      {Literal.of(new BigDecimal("5.50")), Types.IntegerType.get(), null},
      {Literal.of(new BigDecimal("3000000000")), Types.IntegerType.get(), null},
      {Literal.of(new BigDecimal("3000000000")), Types.LongType.get(), 3000000000L},
      {Literal.of(new BigDecimal("0E+5")), Types.DecimalType.of(5, 2), new BigDecimal("0.00")},
      {Literal.of(new BigDecimal("34")), Types.DateType.get(), null},
      {Literal.of(new BigDecimal("34")), Types.TimeType.get(), null},
      {Literal.of(new BigDecimal("34")), Types.TimestampType.withoutZone(), null},
      {Literal.of(new BigDecimal("1.5")), Types.FloatType.get(), null},
      {Literal.of(new BigDecimal("1.5")), Types.DoubleType.get(), null}
    };
  }

  static Object[][] stringConversions() {
    return new Object[][] {
      {Literal.of("2021-01-01"), Types.DateType.get(), (int) LocalDate.of(2021, 1, 1).toEpochDay()},
      {
        Literal.of("+5000000-01-01"),
        Types.DateType.get(),
        Math.toIntExact(LocalDate.of(5_000_000, 1, 1).toEpochDay())
      },
      {Literal.of("+6000000-01-01"), Types.DateType.get(), null},
      {Literal.of("-6000000-01-01"), Types.DateType.get(), null},
      {Literal.of("01:02:03"), Types.TimeType.get(), LocalTime.of(1, 2, 3).toNanoOfDay() / 1000},
      {
        Literal.of("2021-01-01T00:00:00"),
        Types.TimestampType.withoutZone(),
        DateTimeUtil.isoTimestampToMicros("2021-01-01T00:00:00")
      },
      {
        Literal.of("2021-01-01T00:00:00+00:00"),
        Types.TimestampType.withZone(),
        DateTimeUtil.isoTimestamptzToMicros("2021-01-01T00:00:00+00:00")
      },
      {
        Literal.of("2021-01-01T00:00:00"),
        Types.TimestampNanoType.withoutZone(),
        DateTimeUtil.isoTimestampToNanos("2021-01-01T00:00:00")
      },
      {
        Literal.of("2021-01-01T00:00:00+00:00"),
        Types.TimestampNanoType.withZone(),
        DateTimeUtil.isoTimestamptzToNanos("2021-01-01T00:00:00+00:00")
      },
      {
        Literal.of("106d3ab8-f9ef-4c34-969a-3cd5d6d3e63b"),
        Types.UUIDType.get(),
        UUID.fromString("106d3ab8-f9ef-4c34-969a-3cd5d6d3e63b")
      },
      {
        Literal.of("106D3AB8-F9EF-4C34-969A-3CD5D6D3E63B"),
        Types.UUIDType.get(),
        UUID.fromString("106d3ab8-f9ef-4c34-969a-3cd5d6d3e63b")
      },
      {Literal.of("100000000-0-0-0-0"), Types.UUIDType.get(), null},
      {Literal.of("1-1-1-1-1"), Types.UUIDType.get(), null},
      {Literal.of("12.34"), Types.DecimalType.of(10, 2), new BigDecimal("12.34")},
      {Literal.of("1.5E+3"), Types.DecimalType.of(10, 2), new BigDecimal("1500.00")},
      {Literal.of("99999999.99"), Types.DecimalType.of(10, 2), new BigDecimal("99999999.99")},
      {Literal.of("100000000"), Types.DecimalType.of(10, 2), null},
      {Literal.of("0.01"), Types.DecimalType.of(10, 2), new BigDecimal("0.01")},
      {Literal.of("2021-01-01T00:00:00"), Types.TimestampType.withZone(), null},
      {Literal.of("2021-01-01T00:00:00+00:00"), Types.TimestampType.withoutZone(), null},
      {Literal.of("00:00:00.0000001"), Types.TimeType.get(), null},
      {Literal.of("1970-01-01T00:00:00.0000001"), Types.TimestampType.withoutZone(), null},
      {Literal.of("1970-01-01T00:00:00.0000001+00:00"), Types.TimestampType.withZone(), null},
      {Literal.of("1970-01-01T00:00:00.000000100"), Types.TimestampNanoType.withoutZone(), 100L},
      {Literal.of("1970-01-01T00:00:00.000000100+00:00"), Types.TimestampNanoType.withZone(), 100L},
      {Literal.of("bogus"), Types.DateType.get(), null},
      {Literal.of("bogus"), Types.TimeType.get(), null},
      {Literal.of("bogus"), Types.TimestampType.withoutZone(), null},
      {Literal.of("bogus"), Types.TimestampType.withZone(), null},
      {Literal.of("bogus"), Types.TimestampNanoType.withoutZone(), null},
      {Literal.of("bogus"), Types.TimestampNanoType.withZone(), null},
      {Literal.of("bogus"), Types.UUIDType.get(), null},
      {Literal.of("bogus"), Types.DecimalType.of(10, 2), null},
      {Literal.of("0102"), Types.FixedType.ofLength(2), null},
      {Literal.of("0102"), Types.BinaryType.get(), null}
    };
  }

  static Object[][] otherConversions() {
    return new Object[][] {
      {
        Literal.of(Types.FixedType.ofLength(2), ByteBuffer.wrap(new byte[] {1, 2})),
        Types.BinaryType.get(),
        ByteBuffer.wrap(new byte[] {1, 2})
      },
      {
        Literal.of(Types.BinaryType.get(), ByteBuffer.wrap(new byte[] {1, 2})),
        Types.FixedType.ofLength(2),
        ByteBuffer.wrap(new byte[] {1, 2})
      },
      {
        Literal.of(Types.BinaryType.get(), ByteBuffer.wrap(new byte[] {1, 2})),
        Types.FixedType.ofLength(3),
        null
      },
      {Literal.of(true), Types.LongType.get(), null},
      {Literal.of("abc"), Types.BooleanType.get(), null},
      {Literal.of(34), Types.StringType.get(), null},
      {
        Literal.of(UUID.fromString("106d3ab8-f9ef-4c34-969a-3cd5d6d3e63b")),
        Types.StringType.get(),
        null
      },
      {Literal.of(Types.DateType.get(), 34), Types.TimestampType.withoutZone(), null}
    };
  }

  @ParameterizedTest
  @MethodSource({
    "intAndLongConversions",
    "floatingPointConversions",
    "timestampConversions",
    "decimalConversions",
    "stringConversions",
    "otherConversions"
  })
  void conversionMatchesExpected(
      Literal<?> literal, Type.PrimitiveType targetType, Object expected) {
    Literal<?> converted = literal.to(targetType);
    if (expected == null) {
      assertThat(converted).as("Expected no conversion to %s", targetType).isNull();
    } else {
      assertThat(converted).as("Expected conversion to %s", targetType).isNotNull();
      assertThat(converted.type()).isEqualTo(targetType);
      assertThat(converted.value()).isEqualTo(expected);
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"1E+300000000", "1E-300000000"})
  // BigDecimal rescaling ignores interrupts, so the timeout must run the test in a separate thread
  @Timeout(value = 10, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
  void decimalStringWithExtremeExponentDoesNotConvert(String value) {
    assertThat(Literal.of(value).to(Types.DecimalType.of(10, 2))).isNull();
  }

  @Test
  void sameTypeConversionReturnsSameLiteral() {
    Literal<Integer> literal = Literal.of(34);
    assertThat(literal.to(Types.IntegerType.get())).isSameAs(literal);
  }

  @Test
  void nullTargetTypeRejected() {
    assertThatThrownBy(() -> Literal.of(34).to(null))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Invalid target type: null");
  }
}
