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

import static org.apache.iceberg.types.Types.NestedField.optional;
import static org.assertj.core.api.Assertions.assertThat;

import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.util.UUID;
import java.util.stream.Stream;
import org.apache.iceberg.Schema;
import org.apache.iceberg.TestHelpers.Row;
import org.apache.iceberg.expressions.Expression.Operation;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

class TestBoundComparisonEval {
  private static final Type INT = Types.IntegerType.get();
  private static final Type LONG = Types.LongType.get();
  private static final Type FLOAT = Types.FloatType.get();
  private static final Type DOUBLE = Types.DoubleType.get();
  private static final Type STRING = Types.StringType.get();
  private static final Type UUID_TYPE = Types.UUIDType.get();
  private static final Type DECIMAL = Types.DecimalType.of(9, 2);
  private static final Type BOOLEAN = Types.BooleanType.get();
  private static final Type FIXED = Types.FixedType.ofLength(1);
  private static final Type BINARY = Types.BinaryType.get();

  @ParameterizedTest(name = "{0} {2} {1}: ({3}, {4}) = {5}")
  @MethodSource("comparisonCases")
  void evaluatesComparisonPerSpec(
      Type leftType, Type rightType, Operation op, Object left, Object right, boolean expected) {
    Schema schema = new Schema(optional(1, "x", leftType), optional(2, "y", rightType));
    Expression bound =
        Binder.bind(
            schema.asStruct(),
            Expressions.predicate(op, Expressions.ref("x"), Expressions.ref("y")),
            true);

    assertThat(((BoundComparison) bound).eval(Row.of(left, right))).isEqualTo(expected);
  }

  private static Stream<Arguments> comparisonCases() {
    return Stream.of(
        // null operands: null = null, and a value is never equal to null
        Arguments.of(INT, INT, Operation.EQ, null, null, true),
        Arguments.of(INT, INT, Operation.NOT_EQ, null, null, false),
        Arguments.of(INT, INT, Operation.LT, null, null, false),
        Arguments.of(INT, INT, Operation.LT_EQ, null, null, true),
        Arguments.of(INT, INT, Operation.GT, null, null, false),
        Arguments.of(INT, INT, Operation.GT_EQ, null, null, true),
        Arguments.of(INT, INT, Operation.EQ, 34, null, false),
        Arguments.of(INT, INT, Operation.NOT_EQ, 34, null, true),
        Arguments.of(INT, INT, Operation.LT, 34, null, false),
        Arguments.of(INT, INT, Operation.LT_EQ, 34, null, false),
        Arguments.of(INT, INT, Operation.GT, null, 34, false),
        Arguments.of(INT, INT, Operation.GT_EQ, null, 34, false),
        // NaN = NaN, and NaN is not ordered
        Arguments.of(DOUBLE, DOUBLE, Operation.EQ, Double.NaN, Double.NaN, true),
        Arguments.of(DOUBLE, DOUBLE, Operation.NOT_EQ, Double.NaN, Double.NaN, false),
        Arguments.of(DOUBLE, DOUBLE, Operation.LT, Double.NaN, Double.NaN, false),
        Arguments.of(DOUBLE, DOUBLE, Operation.LT_EQ, Double.NaN, Double.NaN, true),
        Arguments.of(DOUBLE, DOUBLE, Operation.GT, Double.NaN, 1.0d, false),
        Arguments.of(DOUBLE, DOUBLE, Operation.GT_EQ, Double.NaN, 1.0d, false),
        Arguments.of(DOUBLE, DOUBLE, Operation.EQ, 1.0d, Double.NaN, false),
        Arguments.of(DOUBLE, DOUBLE, Operation.NOT_EQ, 1.0d, Double.NaN, true),
        // null and NaN are not equal and not ordered
        Arguments.of(DOUBLE, DOUBLE, Operation.EQ, null, Double.NaN, false),
        Arguments.of(DOUBLE, DOUBLE, Operation.NOT_EQ, null, Double.NaN, true),
        Arguments.of(DOUBLE, DOUBLE, Operation.LT, null, Double.NaN, false),
        Arguments.of(DOUBLE, DOUBLE, Operation.LT_EQ, null, Double.NaN, false),
        Arguments.of(DOUBLE, DOUBLE, Operation.GT, Double.NaN, null, false),
        Arguments.of(DOUBLE, DOUBLE, Operation.GT_EQ, Double.NaN, null, false),
        // IEEE order where -0.0 equals 0.0
        Arguments.of(DOUBLE, DOUBLE, Operation.EQ, -0.0d, 0.0d, true),
        Arguments.of(DOUBLE, DOUBLE, Operation.LT, -0.0d, 0.0d, false),
        Arguments.of(DOUBLE, DOUBLE, Operation.LT_EQ, 0.0d, -0.0d, true),
        Arguments.of(DOUBLE, DOUBLE, Operation.LT, -1.5d, -0.0d, true),
        // unsigned UUID order
        Arguments.of(
            UUID_TYPE,
            UUID_TYPE,
            Operation.GT,
            new UUID(0x8000000000000000L, 0L),
            new UUID(0L, 0L),
            true),
        Arguments.of(
            UUID_TYPE,
            UUID_TYPE,
            Operation.LT,
            new UUID(0x8000000000000000L, 0L),
            new UUID(0L, 0L),
            false),
        // unsigned byte order
        Arguments.of(FIXED, FIXED, Operation.GT, bytes(0x80), bytes(0x01), true),
        Arguments.of(BINARY, BINARY, Operation.GT, bytes(0x80), bytes(0x01), true),
        // decimals compare by value, signed
        Arguments.of(
            DECIMAL, DECIMAL, Operation.LT, new BigDecimal("-1.00"), new BigDecimal("0.50"), true),
        Arguments.of(
            DECIMAL, DECIMAL, Operation.EQ, new BigDecimal("1.50"), new BigDecimal("1.50"), true),
        // strings compare in UTF-8 byte order: U+FFFD (EF BF BD) sorts before U+1F600 (F0 9F 98 80)
        Arguments.of(STRING, STRING, Operation.LT, "�", "😀", true),
        // STARTS WITH and NOT STARTS WITH with a null value
        Arguments.of(STRING, STRING, Operation.STARTS_WITH, "abc", "ab", true),
        Arguments.of(STRING, STRING, Operation.STARTS_WITH, null, "ab", false),
        Arguments.of(STRING, STRING, Operation.NOT_STARTS_WITH, null, "ab", true),
        Arguments.of(STRING, STRING, Operation.STARTS_WITH, "abc", null, false),
        Arguments.of(STRING, STRING, Operation.NOT_STARTS_WITH, "abc", null, true),
        // booleans: false < true
        Arguments.of(BOOLEAN, BOOLEAN, Operation.LT, false, true, true),
        // promotion: the narrower operand is promoted to the wider type
        Arguments.of(INT, LONG, Operation.EQ, 5, 5L, true),
        Arguments.of(LONG, INT, Operation.EQ, 5L, 5, true),
        Arguments.of(INT, LONG, Operation.LT, 5, 6L, true),
        Arguments.of(FLOAT, DOUBLE, Operation.EQ, 1.5f, 1.5d, true),
        Arguments.of(DOUBLE, FLOAT, Operation.GT, 2.5d, 1.5f, true));
  }

  private static ByteBuffer bytes(int value) {
    return ByteBuffer.wrap(new byte[] {(byte) value});
  }
}
