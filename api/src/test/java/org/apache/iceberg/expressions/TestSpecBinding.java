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
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.util.List;
import java.util.stream.Stream;
import org.apache.iceberg.Schema;
import org.apache.iceberg.TestHelpers.Row;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.expressions.Expression.Operation;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.DateTimeUtil;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

class TestSpecBinding {
  private static final Schema OPTIONAL =
      new Schema(Types.NestedField.optional(1, "x", Types.IntegerType.get()));
  private static final long ABOVE = (long) Integer.MAX_VALUE + 1;
  private static final long BELOW = (long) Integer.MIN_VALUE - 1;
  private static final long MIDNIGHT = DateTimeUtil.isoTimestampToMicros("2022-08-14T00:00:00");

  @ParameterizedTest
  @MethodSource("outOfRangeCases")
  void outOfRangeComparisonsKeepNullResults(
      Operation op, long literal, boolean nullResult, boolean nonNullResult) {
    Expression expression = Expressions.predicate(op, "x", literal);
    ExpressionEvaluator evaluator = new ExpressionEvaluator(OPTIONAL, expression, true);
    assertThat(evaluator.test(Row.of((Object) null))).isEqualTo(nullResult);
    assertThat(evaluator.test(Row.of(0))).isEqualTo(nonNullResult);
  }

  private static Stream<Arguments> outOfRangeCases() {
    return Stream.of(
        Arguments.of(Operation.LT, ABOVE, false, true),
        Arguments.of(Operation.LT_EQ, ABOVE, false, true),
        Arguments.of(Operation.GT, ABOVE, false, false),
        Arguments.of(Operation.GT_EQ, ABOVE, false, false),
        Arguments.of(Operation.EQ, ABOVE, false, false),
        Arguments.of(Operation.NOT_EQ, ABOVE, true, true),
        Arguments.of(Operation.LT, BELOW, false, false),
        Arguments.of(Operation.LT_EQ, BELOW, false, false),
        Arguments.of(Operation.GT, BELOW, false, true),
        Arguments.of(Operation.GT_EQ, BELOW, false, true),
        Arguments.of(Operation.EQ, BELOW, false, false),
        Arguments.of(Operation.NOT_EQ, BELOW, true, true));
  }

  @ParameterizedTest
  @MethodSource("floatOverflowCases")
  void floatOverflowHandlesInfinitiesAndNaN(
      Operation op, double literal, Float value, boolean expected) {
    Schema schema = new Schema(Types.NestedField.optional(1, "x", Types.FloatType.get()));
    Expression expr = Expressions.predicate(op, "x", literal);
    assertThat(new ExpressionEvaluator(schema, expr, true).test(Row.of(value))).isEqualTo(expected);
  }

  private static Stream<Arguments> floatOverflowCases() {
    return Stream.of(
        Arguments.of(Operation.LT, Double.MAX_VALUE, Float.POSITIVE_INFINITY, false),
        Arguments.of(Operation.GT, Double.MAX_VALUE, Float.POSITIVE_INFINITY, true),
        Arguments.of(Operation.LT, Double.MAX_VALUE, Float.NaN, false),
        Arguments.of(Operation.EQ, Double.POSITIVE_INFINITY, Float.POSITIVE_INFINITY, true),
        Arguments.of(Operation.LT_EQ, Double.POSITIVE_INFINITY, Float.POSITIVE_INFINITY, true),
        Arguments.of(Operation.NOT_EQ, Double.POSITIVE_INFINITY, Float.POSITIVE_INFINITY, false),
        Arguments.of(Operation.GT, -Double.MAX_VALUE, Float.NEGATIVE_INFINITY, false),
        Arguments.of(Operation.LT, -Double.MAX_VALUE, Float.NEGATIVE_INFINITY, true),
        Arguments.of(Operation.EQ, Double.NEGATIVE_INFINITY, Float.NEGATIVE_INFINITY, true),
        Arguments.of(Operation.EQ, 0.1d, 0.1f, false),
        Arguments.of(Operation.GT, 0.1d, 0.1f, true));
  }

  @ParameterizedTest
  @MethodSource("floatSetCases")
  void floatSetDropsMembersThatNoFloatEquals(
      Operation op, double member, Float value, boolean expected) {
    Schema schema = new Schema(Types.NestedField.optional(1, "x", Types.FloatType.get()));
    Expression expr = Expressions.predicate(op, "x", List.of(member));
    assertThat(new ExpressionEvaluator(schema, expr, true).test(Row.of(value))).isEqualTo(expected);
  }

  private static Stream<Arguments> floatSetCases() {
    return Stream.of(
        Arguments.of(Operation.IN, Double.POSITIVE_INFINITY, Float.POSITIVE_INFINITY, true),
        Arguments.of(Operation.NOT_IN, Double.POSITIVE_INFINITY, Float.POSITIVE_INFINITY, false),
        Arguments.of(Operation.IN, Double.NEGATIVE_INFINITY, Float.NEGATIVE_INFINITY, true),
        Arguments.of(Operation.NOT_IN, Double.NEGATIVE_INFINITY, Float.NEGATIVE_INFINITY, false),
        Arguments.of(Operation.IN, Double.MAX_VALUE, Float.POSITIVE_INFINITY, false),
        Arguments.of(Operation.NOT_IN, Double.MAX_VALUE, Float.POSITIVE_INFINITY, true),
        Arguments.of(Operation.IN, 0.1d, 0.1f, false),
        Arguments.of(Operation.NOT_IN, 0.1d, 0.1f, true),
        Arguments.of(Operation.IN, (double) 0.1f, 0.1f, true),
        Arguments.of(Operation.NOT_IN, (double) 0.1f, 0.1f, false),
        Arguments.of(Operation.IN, Double.MIN_VALUE, 0.0f, false),
        Arguments.of(Operation.IN, -0.0d, 0.0f, true),
        Arguments.of(Operation.NOT_IN, -0.0d, 0.0f, false),
        Arguments.of(Operation.IN, 0.0d, -0.0f, true),
        Arguments.of(Operation.NOT_IN, 0.0d, -0.0f, false));
  }

  @ParameterizedTest
  @MethodSource("bindingConversions")
  void specBindingConvertsOnlyExactly(Type type, Object literal, Object expected, String error) {
    Schema schema = new Schema(Types.NestedField.optional(1, "x", type));
    Expression expression = Expressions.equal("x", literal);
    if (error == null) {
      ExpressionEvaluator evaluator = new ExpressionEvaluator(schema, expression, true);
      assertThat(evaluator.test(Row.of(expected))).isTrue();
      assertThat(evaluator.test(Row.of((Object) null))).isFalse();
    } else {
      assertThatThrownBy(() -> new ExpressionEvaluator(schema, expression, true))
          .isInstanceOf(ValidationException.class)
          .hasMessage(error);
    }
  }

  private static Stream<Arguments> bindingConversions() {
    return Stream.concat(exactConversions(), typedLiteralConversions());
  }

  /** Conversions of literals that a JSON value can hold; also checked by the parser tests. */
  static Stream<Arguments> exactConversions() {
    return Stream.of(
        Arguments.of(Types.DecimalType.of(9, 2), "1.5", new BigDecimal("1.50"), null),
        Arguments.of(
            Types.DecimalType.of(9, 2),
            "1.234",
            null,
            "Cannot convert string literal to decimal(9, 2): \"1.234\""),
        Arguments.of(
            Types.TimeType.get(),
            "10:00:00.000001",
            DateTimeUtil.isoTimeToMicros("10:00:00.000001"),
            null),
        Arguments.of(
            Types.TimeType.get(),
            "10:00:00.0000001",
            null,
            "Cannot convert string literal to time exactly: \"10:00:00.0000001\""),
        Arguments.of(
            Types.TimestampType.withoutZone(),
            "2022-08-14T10:00:00.0000001",
            null,
            "Cannot convert string literal to timestamp exactly: \"2022-08-14T10:00:00.0000001\""),
        Arguments.of(
            Types.TimestampType.withoutZone(),
            "2022-08-14T10:00:00+00:00",
            null,
            "Cannot convert string literal to timestamp: \"2022-08-14T10:00:00+00:00\""),
        Arguments.of(
            Types.TimestampType.withZone(),
            "2022-08-14T10:00:00",
            null,
            "Cannot convert string literal to timestamptz: \"2022-08-14T10:00:00\""),
        Arguments.of(Types.FloatType.get(), 16_777_216L, 16_777_216.0f, null),
        Arguments.of(
            Types.FloatType.get(),
            16_777_217L,
            null,
            "Cannot convert long literal to float exactly: 16777217"),
        Arguments.of(
            Types.DoubleType.get(), 9_007_199_254_740_992L, 9_007_199_254_740_992.0d, null),
        Arguments.of(
            Types.DoubleType.get(),
            9_007_199_254_740_993L,
            null,
            "Cannot convert long literal to double exactly: 9007199254740993"),
        Arguments.of(
            Types.UUIDType.get(),
            "not-a-uuid",
            null,
            "Cannot convert string literal to uuid: \"not-a-uuid\""),
        Arguments.of(
            Types.FixedType.ofLength(3),
            ByteBuffer.wrap(new byte[] {1, 2, 3}),
            ByteBuffer.wrap(new byte[] {1, 2, 3}),
            null));
  }

  private static Stream<Arguments> typedLiteralConversions() {
    Literal<Long> timestamptz =
        Literal.of("2022-08-14T00:00:00+00:00").to(Types.TimestampType.withZone());
    Literal<?> date = Literal.of("2022-08-14").to(Types.DateType.get());
    long midnightNanos = DateTimeUtil.microsToNanos(MIDNIGHT);
    double powerOfTwo = Math.pow(2, -44);
    // the literal in the message renders via Double.toString, which differs across JDKs
    String powerOfTwoRejection = "Cannot convert double literal to %s exactly: %s";

    return Stream.of(
        Arguments.of(
            Types.DateType.get(),
            Expressions.micros(MIDNIGHT),
            DateTimeUtil.isoDateToDays("2022-08-14"),
            null),
        Arguments.of(
            Types.DateType.get(),
            Expressions.micros(MIDNIGHT + 1),
            null,
            String.format("Cannot convert timestamp literal to date exactly: %s", MIDNIGHT + 1)),
        Arguments.of(
            Types.TimestampType.withoutZone(), Expressions.nanos(midnightNanos), MIDNIGHT, null),
        Arguments.of(
            Types.TimestampType.withoutZone(),
            Expressions.nanos(midnightNanos + 1),
            null,
            String.format(
                "Cannot convert timestamp_ns literal to timestamp exactly: %s", midnightNanos + 1)),
        Arguments.of(
            Types.TimestampType.withZone(),
            Expressions.micros(MIDNIGHT),
            null,
            "Cannot compare timestamptz and timestamp"),
        Arguments.of(
            Types.TimestampType.withoutZone(),
            timestamptz,
            null,
            "Cannot compare timestamp and timestamptz"),
        Arguments.of(
            Types.TimestampNanoType.withZone(),
            Expressions.micros(MIDNIGHT),
            null,
            "Cannot compare timestamptz_ns and timestamp"),
        Arguments.of(
            Types.TimestampNanoType.withoutZone(),
            timestamptz,
            null,
            "Cannot compare timestamp_ns and timestamptz"),
        Arguments.of(
            Types.TimestampType.withZone(),
            Expressions.nanos(midnightNanos),
            null,
            "Cannot compare timestamptz and timestamp_ns"),
        Arguments.of(
            Types.TimestampType.withZone(), date, null, "Cannot compare timestamptz and date"),
        Arguments.of(
            Types.TimestampNanoType.withZone(),
            date,
            null,
            "Cannot compare timestamptz_ns and date"),
        Arguments.of(Types.TimestampNanoType.withoutZone(), date, midnightNanos, null),
        Arguments.of(
            Types.DateType.get(),
            Expressions.nanos(midnightNanos),
            DateTimeUtil.isoDateToDays("2022-08-14"),
            null),
        Arguments.of(
            Types.DateType.get(),
            Expressions.nanos(midnightNanos + 1),
            null,
            String.format(
                "Cannot convert timestamp_ns literal to date exactly: %s", midnightNanos + 1)),
        Arguments.of(Types.DecimalType.of(9, 2), 0.1d, new BigDecimal("0.10"), null),
        Arguments.of(Types.DecimalType.of(9, 2), 0.01d, new BigDecimal("0.01"), null),
        Arguments.of(
            Types.DecimalType.of(9, 2),
            0.125d,
            null,
            "Cannot convert double literal to decimal(9, 2) exactly: 0.125"),
        Arguments.of(Types.DecimalType.of(9, 3), 0.125d, new BigDecimal("0.125"), null),
        Arguments.of(
            Types.DecimalType.of(38, 28),
            powerOfTwo,
            null,
            String.format(powerOfTwoRejection, "decimal(38, 28)", powerOfTwo)),
        Arguments.of(
            Types.DecimalType.of(38, 29),
            powerOfTwo,
            null,
            String.format(powerOfTwoRejection, "decimal(38, 29)", powerOfTwo)),
        Arguments.of(
            Types.DecimalType.of(38, 30),
            powerOfTwo,
            new BigDecimal("5.6843418860808015E-14").setScale(30),
            null),
        Arguments.of(Types.DecimalType.of(9, 2), 1.1f, new BigDecimal("1.10"), null),
        Arguments.of(Types.DecimalType.of(9, 2), -0.0d, new BigDecimal("0.00"), null),
        Arguments.of(
            Types.DecimalType.of(3, 2),
            10L,
            null,
            "Cannot convert long literal to decimal(3, 2) exactly: 10"),
        Arguments.of(
            Types.DecimalType.of(1, 0),
            10,
            null,
            "Cannot convert int literal to decimal(1, 0) exactly: 10"),
        Arguments.of(
            Types.FixedType.ofLength(3),
            Literal.of(ByteBuffer.wrap(new byte[] {1, 2})),
            null,
            "Cannot convert binary literal to fixed[3] exactly: X'0102'"),
        Arguments.of(
            Types.BinaryType.get(),
            Literal.of(new byte[] {1, 2, 3}).to(Types.FixedType.ofLength(3)),
            ByteBuffer.wrap(new byte[] {1, 2, 3}),
            null));
  }

  @ParameterizedTest
  @MethodSource("setSimplificationCases")
  void setSimplificationsKeepResults(
      Operation op, List<Long> values, Integer value, boolean expected) {
    Expression expression = Expressions.predicate(op, "x", values);
    assertThat(new ExpressionEvaluator(OPTIONAL, expression, true).test(Row.of(value)))
        .isEqualTo(expected);
  }

  private static Stream<Arguments> setSimplificationCases() {
    return Stream.of(
        Arguments.of(Operation.IN, List.of(), null, false),
        Arguments.of(Operation.IN, List.of(), 1, false),
        Arguments.of(Operation.NOT_IN, List.of(), null, true),
        Arguments.of(Operation.NOT_IN, List.of(), 1, true),
        Arguments.of(Operation.IN, List.of(ABOVE), 1, false),
        Arguments.of(Operation.NOT_IN, List.of(ABOVE), null, true),
        Arguments.of(Operation.IN, List.of(1L, ABOVE), 1, true),
        Arguments.of(Operation.IN, List.of(1L, ABOVE), null, false),
        Arguments.of(Operation.NOT_IN, List.of(1L, ABOVE), 1, false),
        Arguments.of(Operation.NOT_IN, List.of(1L, ABOVE), null, true),
        Arguments.of(Operation.IN, List.of(1L, 1L), 1, true),
        Arguments.of(Operation.IN, List.of(1L, 2L, ABOVE), 2, true),
        Arguments.of(Operation.IN, List.of(1L, 2L, ABOVE), null, false),
        Arguments.of(Operation.NOT_IN, List.of(1L, 2L, ABOVE), 3, true),
        Arguments.of(Operation.NOT_IN, List.of(1L, 2L, ABOVE), null, true));
  }

  @ParameterizedTest
  @MethodSource("temporalSetCases")
  void stringSetMembersConvertToTemporalTypes(
      Type type, String member, String other, Object value) {
    Schema schema = new Schema(Types.NestedField.optional(1, "x", type));
    Expression expression = Expressions.in("x", member, other);
    assertThat(new ExpressionEvaluator(schema, expression, true).test(Row.of(value))).isTrue();
  }

  private static Stream<Arguments> temporalSetCases() {
    return Stream.of(
        Arguments.of(
            Types.DateType.get(),
            "2022-08-14",
            "2022-08-15",
            DateTimeUtil.isoDateToDays("2022-08-14")),
        Arguments.of(
            Types.TimestampType.withoutZone(),
            "2022-08-14T10:00:00",
            "2022-08-15T10:00:00",
            DateTimeUtil.isoTimestampToMicros("2022-08-14T10:00:00")));
  }

  @Test
  void isNullOfRequiredFieldInOptionalStructIsEvaluated() {
    Schema schema =
        new Schema(
            Types.NestedField.optional(
                1,
                "parent",
                Types.StructType.of(Types.NestedField.required(2, "x", Types.IntegerType.get()))));
    Expression expr = Expressions.isNull("parent.x");
    assertThat(new ExpressionEvaluator(schema, expr, true).test(Row.of((Object) null))).isTrue();
  }
}
