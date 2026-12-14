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

import static org.apache.iceberg.expressions.v2.Expressions.and;
import static org.apache.iceberg.expressions.v2.Expressions.apply;
import static org.apache.iceberg.expressions.v2.Expressions.bucket;
import static org.apache.iceberg.expressions.v2.Expressions.equal;
import static org.apache.iceberg.expressions.v2.Expressions.greaterThan;
import static org.apache.iceberg.expressions.v2.Expressions.in;
import static org.apache.iceberg.expressions.v2.Expressions.isNaN;
import static org.apache.iceberg.expressions.v2.Expressions.isNull;
import static org.apache.iceberg.expressions.v2.Expressions.lessThan;
import static org.apache.iceberg.expressions.v2.Expressions.not;
import static org.apache.iceberg.expressions.v2.Expressions.notEqual;
import static org.apache.iceberg.expressions.v2.Expressions.notIn;
import static org.apache.iceberg.expressions.v2.Expressions.notNaN;
import static org.apache.iceberg.expressions.v2.Expressions.notNull;
import static org.apache.iceberg.expressions.v2.Expressions.notStartsWith;
import static org.apache.iceberg.expressions.v2.Expressions.or;
import static org.apache.iceberg.expressions.v2.Expressions.ref;
import static org.apache.iceberg.expressions.v2.Expressions.startsWith;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.util.List;
import java.util.UUID;
import java.util.stream.Stream;
import org.apache.avro.util.Utf8;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.TestHelpers;
import org.apache.iceberg.expressions.v2.Expression.Operation;
import org.apache.iceberg.transforms.Transforms;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

class TestEvaluator {
  private static final Types.StructType STRUCT =
      Types.StructType.of(
          Types.NestedField.optional(1, "a", Types.DoubleType.get()),
          Types.NestedField.optional(2, "b", Types.DoubleType.get()),
          Types.NestedField.optional(3, "i", Types.IntegerType.get()),
          Types.NestedField.optional(4, "s", Types.StringType.get()),
          Types.NestedField.optional(5, "d", Types.DecimalType.of(10, 2)),
          Types.NestedField.optional(6, "l", Types.LongType.get()),
          Types.NestedField.optional(7, "f", Types.FloatType.get()));

  private static final Binder BINDER = Binder.of(STRUCT);

  private static final FunctionReference THROWING =
      FunctionReference.of("test", List.of("throwing"));

  private static StructLike row(Object... values) {
    Object[] padded = new Object[STRUCT.fields().size()];
    System.arraycopy(values, 0, padded, 0, values.length);
    return TestHelpers.Row.of(padded);
  }

  private static boolean test(UnboundPredicate predicate, StructLike struct) {
    return BINDER.bind(predicate).test(struct);
  }

  private static Object eval(Expression expression, StructLike struct) {
    if (expression instanceof UnboundPredicate) {
      return BINDER.bind((UnboundPredicate) expression).eval(struct);
    }

    return BINDER.bind((UnboundValueExpression) expression).eval(struct);
  }

  @ParameterizedTest(
      name = "{index}: a={0}, b={1} => eq={2}, notEq={3}, lt={4}, ltEq={5}, gt={6}, gtEq={7}")
  @MethodSource("comparisonTruthTable")
  void comparisonTruthTable(
      Double left,
      Double right,
      boolean eq,
      boolean notEq,
      boolean lt,
      boolean ltEq,
      boolean gt,
      boolean gtEq) {
    StructLike struct = row(left, right);
    assertThat(test(Expressions.predicate(Operation.EQ, ref("a"), ref("b")), struct))
        .as("a = b for %s = %s", left, right)
        .isEqualTo(eq);
    assertThat(test(Expressions.predicate(Operation.NOT_EQ, ref("a"), ref("b")), struct))
        .as("a != b for %s = %s", left, right)
        .isEqualTo(notEq);
    assertThat(test(Expressions.predicate(Operation.LT, ref("a"), ref("b")), struct))
        .as("a < b for %s = %s", left, right)
        .isEqualTo(lt);
    assertThat(test(Expressions.predicate(Operation.LT_EQ, ref("a"), ref("b")), struct))
        .as("a <= b for %s = %s", left, right)
        .isEqualTo(ltEq);
    assertThat(test(Expressions.predicate(Operation.GT, ref("a"), ref("b")), struct))
        .as("a > b for %s = %s", left, right)
        .isEqualTo(gt);
    assertThat(test(Expressions.predicate(Operation.GT_EQ, ref("a"), ref("b")), struct))
        .as("a >= b for %s = %s", left, right)
        .isEqualTo(gtEq);
  }

  static Object[][] comparisonTruthTable() {
    return new Object[][] {
      // (null, null)
      {null, null, true, false, false, true, false, true},
      // (value, null) and (null, value)
      {1.0, null, false, true, false, false, false, false},
      {null, 1.0, false, true, false, false, false, false},
      // (NaN, NaN) and one-sided NaN
      {Double.NaN, Double.NaN, true, false, false, true, false, true},
      {Double.NaN, 1.0, false, true, false, false, false, false},
      {1.0, Double.NaN, false, true, false, false, false, false},
      // negative zero equals zero
      {-0.0, 0.0, true, false, false, true, false, true},
      {0.0, -0.0, true, false, false, true, false, true},
      // equal values
      {1.0, 1.0, true, false, false, true, false, true},
      // ordered values
      {1.0, 2.0, false, true, true, true, false, false},
      {2.0, 1.0, false, true, false, false, true, true}
    };
  }

  @ParameterizedTest(name = "{index}: {0}")
  @MethodSource("orderedValues")
  void comparisonsUseSpecOrdering(Type.PrimitiveType type, Object lower, Object upper) {
    Binder binder = Binder.of(Types.StructType.of(Types.NestedField.optional(1, "value", type)));
    StructLike lowerRow = TestHelpers.Row.of(lower);
    StructLike upperRow = TestHelpers.Row.of(upper);
    assertThat(binder.bind(lessThan(ref("value"), Literal.of(type, upper))).test(lowerRow))
        .isTrue();
    assertThat(binder.bind(greaterThan(ref("value"), Literal.of(type, lower))).test(upperRow))
        .isTrue();
    assertThat(binder.bind(lessThan(ref("value"), Literal.of(type, lower))).test(upperRow))
        .isFalse();
    assertThat(binder.bind(equal(ref("value"), Literal.of(type, lower))).test(lowerRow)).isTrue();
  }

  static Stream<Arguments> orderedValues() {
    return Stream.of(
        Arguments.of(Types.BooleanType.get(), false, true),
        Arguments.of(Types.IntegerType.get(), 5, 6),
        // the remaining pairs are ordered in the opposite direction by signed or UTF-16 comparison
        Arguments.of(
            Types.UUIDType.get(),
            UUID.fromString("10000000-0000-0000-0000-000000000000"),
            UUID.fromString("e0000000-0000-0000-0000-000000000000")),
        Arguments.of(
            Types.BinaryType.get(),
            ByteBuffer.wrap(new byte[] {0x01}),
            ByteBuffer.wrap(new byte[] {(byte) 0xFF})),
        Arguments.of(
            Types.StringType.get(),
            new String(Character.toChars(0xFF61)),
            new String(Character.toChars(0x10000))));
  }

  @ParameterizedTest(name = "{index}: value={0}")
  @MethodSource("stringRepresentations")
  void charSequenceImplementationIndependentStrings(Object rowValue) {
    assertThat(test(equal(ref("s"), "abcd"), row(null, null, null, rowValue))).isTrue();
    assertThat(test(in(ref("s"), "abc", "abcd"), row(null, null, null, rowValue))).isTrue();
    assertThat(test(startsWith(ref("s"), "abc"), row(null, null, null, rowValue))).isTrue();
    assertThat(test(notStartsWith(ref("s"), "abc"), row(null, null, null, rowValue))).isFalse();
    assertThat(test(notEqual(ref("s"), "abcd"), row(null, null, null, rowValue))).isFalse();
  }

  static List<Object> stringRepresentations() {
    return List.of("abcd", new Utf8("abcd"), new StringBuilder("abcd"));
  }

  @Test
  void inNeverMatchesNull() {
    assertThat(test(in(ref("a"), 1.0, 2.0), row((Object) null))).isFalse();
    assertThat(test(notIn(ref("a"), 1.0, 2.0), row((Object) null))).isTrue();
  }

  @Test
  void inNeverMatchesNaN() {
    assertThat(test(in(ref("a"), 1.0, 2.0), row(Double.NaN))).isFalse();
    assertThat(test(notIn(ref("a"), 1.0, 2.0), row(Double.NaN))).isTrue();
  }

  @Test
  void inMatchesValues() {
    assertThat(test(in(ref("i"), 1, 2, 3), row(null, null, 2))).isTrue();
    assertThat(test(in(ref("i"), 1, 2, 3), row(null, null, 4))).isFalse();
    assertThat(test(notIn(ref("i"), 1, 2, 3), row(null, null, 4))).isTrue();
    // -0.0 and 0.0 are the same value
    assertThat(test(in(ref("a"), 0.0), row(-0.0))).isTrue();
  }

  static Object[][] setsWithPromotedChild() {
    UnboundPredicate intAsDouble = in(ref("i"), 1, 2.5);
    UnboundPredicate intAsLong = in(ref("i"), 1, 3000000000L);
    UnboundPredicate intAsDecimal = in(ref("i"), 100, new BigDecimal("2.5"));
    UnboundPredicate wideDecimal = in(ref("d"), 5, 123456789);
    UnboundPredicate longAsDecimal = in(ref("l"), 1, new BigDecimal("2.5"));
    UnboundPredicate floatAsDouble = in(ref("f"), 0.5, 0.1);
    return new Object[][] {
      {intAsDouble, row(null, null, 1), true},
      {intAsDouble, row(null, null, 2), false},
      {intAsDouble, row(), false},
      {intAsLong, row(null, null, 1), true},
      {intAsLong, row(null, null, 2), false},
      {intAsDecimal, row(null, null, 100), true},
      {intAsDecimal, row(null, null, 101), false},
      {intAsDecimal, row(), false},
      {wideDecimal, row(null, null, null, null, new BigDecimal("5.00")), true},
      {wideDecimal, row(null, null, null, null, new BigDecimal("6.00")), false},
      {longAsDecimal, row(null, null, null, null, null, 1L), true},
      {longAsDecimal, row(null, null, null, null, null, 2L), false},
      {floatAsDouble, row(null, null, null, null, null, null, 0.5F), true},
      {floatAsDouble, row(null, null, null, null, null, null, 0.1F), false},
      {floatAsDouble, row(), false}
    };
  }

  @ParameterizedTest(name = "{index}: {0} is {2}")
  @MethodSource("setsWithPromotedChild")
  void inWithPromotedChildMatchesValues(UnboundPredicate predicate, StructLike row, boolean in) {
    assertThat(test(predicate, row)).isEqualTo(in);
    assertThat(test(predicate.negate(), row)).isEqualTo(!in);
  }

  @Test
  void inComparesDecimalsByValue() {
    assertThat(
            test(
                in(ref("d"), new BigDecimal("1.2")),
                row(null, null, null, null, new BigDecimal("1.20"))))
        .isTrue();
    assertThat(
            test(
                in(ref("d"), new BigDecimal("1.23")),
                row(null, null, null, null, new BigDecimal("1.20"))))
        .isFalse();
  }

  @Test
  void emptySetMembership() {
    assertThat(test(in(ref("i")), row(null, null, 1))).isFalse();
    assertThat(test(notIn(ref("i")), row(null, null, 1))).isTrue();
  }

  @Test
  void startsWithNullRow() {
    assertThat(test(startsWith(ref("s"), "abc"), row(null, null, null, null))).isFalse();
    assertThat(test(notStartsWith(ref("s"), "abc"), row(null, null, null, null))).isTrue();
  }

  @Test
  void startsWithPrefixLongerThanValue() {
    assertThat(test(startsWith(ref("s"), "abcdef"), row(null, null, null, "abc"))).isFalse();
    assertThat(test(notStartsWith(ref("s"), "abcdef"), row(null, null, null, "abc"))).isTrue();
  }

  @Test
  void nanTests() {
    assertThat(test(isNaN(ref("a")), row(Double.NaN))).isTrue();
    assertThat(test(isNaN(ref("a")), row(1.0))).isFalse();
    assertThat(test(isNaN(ref("a")), row((Object) null))).isFalse();
    assertThat(test(notNaN(ref("a")), row(Double.NaN))).isFalse();
    assertThat(test(notNaN(ref("a")), row(1.0))).isTrue();
    assertThat(test(notNaN(ref("a")), row((Object) null))).isTrue();
  }

  @Test
  void nullTests() {
    assertThat(test(isNull(ref("a")), row((Object) null))).isTrue();
    assertThat(test(isNull(ref("a")), row(1.0))).isFalse();
    assertThat(test(notNull(ref("a")), row((Object) null))).isFalse();
    assertThat(test(notNull(ref("a")), row(1.0))).isTrue();
  }

  @Test
  void notIsExact() {
    assertThat(test(not(isNull(ref("a"))), row((Object) null))).isFalse();
    assertThat(test(not(isNull(ref("a"))), row(1.0))).isTrue();
    assertThat(test(not(equal(ref("a"), 1.0)), row((Object) null))).isTrue();
    assertThat(test(not(greaterThan(ref("a"), 1.0)), row((Object) null))).isTrue();
  }

  @Test
  void orSkipsRightOperandWhenLeftIsTrue() {
    BoundPredicate predicate = bindWithThrowing(or(isNull(ref("a")), isNull(apply(THROWING))));
    assertThat(predicate.test(row((Object) null))).isTrue();
  }

  @Test
  void orEvaluatesRightOperandWhenLeftIsFalse() {
    BoundPredicate predicate = bindWithThrowing(or(isNull(ref("a")), isNull(apply(THROWING))));
    assertThatThrownBy(() -> predicate.test(row(1.0)))
        .isInstanceOf(UnsupportedOperationException.class)
        .hasMessage("branch must not be evaluated");
  }

  @Test
  void andSkipsRightOperandWhenLeftIsFalse() {
    BoundPredicate predicate = bindWithThrowing(and(notNull(ref("a")), isNull(apply(THROWING))));
    assertThat(predicate.test(row((Object) null))).isFalse();
  }

  private static BoundPredicate bindWithThrowing(UnboundPredicate predicate) {
    return Binder.builder(STRUCT).functions(throwingResolver()).build().bind(predicate);
  }

  private static FunctionResolver throwingResolver() {
    return (function, arguments) ->
        THROWING.equals(function)
            ? new BoundFunction<Boolean>() {
              @Override
              public Type resultType() {
                return Types.BooleanType.get();
              }

              @Override
              public boolean isDeterministic() {
                return true;
              }

              @Override
              public Boolean eval(List<BoundExpression> args, StructLike struct) {
                throw new UnsupportedOperationException("branch must not be evaluated");
              }
            }
            : null;
  }

  @Test
  void orOfLessThanAndIsNull() {
    UnboundPredicate predicate = or(lessThan(ref("i"), 10), isNull(ref("i")));
    assertThat(test(predicate, row(null, null, null))).isTrue();
    assertThat(test(predicate, row(null, null, 5))).isTrue();
    assertThat(test(predicate, row(null, null, 15))).isFalse();
  }

  @Test
  void valueExpressionEvaluation() {
    assertThat(eval(Literal.of(42), row())).isEqualTo(42);
    assertThat(eval(ref("i"), row(null, null, 42))).isEqualTo(42);
    assertThat(eval(bucket(16, ref("s")), row(null, null, null, "abc")))
        .isEqualTo(Transforms.bucket(16).bind(Types.StringType.get()).apply("abc"));
    assertThat(eval(isNull(ref("a")), row((Object) null))).isEqualTo(Boolean.TRUE);
    assertThat(eval(notNaN(ref("a")), row(1.0))).isEqualTo(Boolean.TRUE);
  }

  @Test
  void boundEvaluationIsRepeatable() {
    BoundPredicate bound = BINDER.bind(and(greaterThan(ref("i"), 1), lessThan(ref("i"), 5)));
    StructLike struct = row(null, null, 3);
    assertThat(bound.test(struct)).isTrue();
    assertThat(bound.test(struct)).isTrue();
    assertThat(bound.test(row(null, null, 10))).isFalse();
    assertThat(bound.test(struct)).isTrue();
  }
}
