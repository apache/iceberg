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

import static org.apache.iceberg.expressions.v2.Expressions.alwaysFalse;
import static org.apache.iceberg.expressions.v2.Expressions.alwaysTrue;
import static org.apache.iceberg.expressions.v2.Expressions.and;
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
import static org.apache.iceberg.expressions.v2.Expressions.truncate;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.List;
import java.util.stream.Stream;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.TestHelpers;
import org.apache.iceberg.expressions.v2.Expression.Operation;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;

class TestExpressionHelpers {
  private static final Types.StructType STRUCT =
      Types.StructType.of(
          Types.NestedField.required(1, "x", Types.IntegerType.get()),
          Types.NestedField.optional(2, "y", Types.DoubleType.get()));

  @Test
  void andSimplifiesConstants() {
    UnboundPredicate predicate = isNull(ref("x"));
    assertThat(and(alwaysFalse(), predicate)).isEqualTo(alwaysFalse());
    assertThat(and(predicate, alwaysFalse())).isEqualTo(alwaysFalse());
    assertThat(and(alwaysTrue(), predicate)).isSameAs(predicate);
    assertThat(and(predicate, alwaysTrue())).isSameAs(predicate);
    assertThat(and(alwaysTrue(), alwaysFalse())).isEqualTo(alwaysFalse());
  }

  @Test
  void orSimplifiesConstants() {
    UnboundPredicate predicate = isNull(ref("x"));
    assertThat(or(alwaysTrue(), predicate)).isEqualTo(alwaysTrue());
    assertThat(or(predicate, alwaysTrue())).isEqualTo(alwaysTrue());
    assertThat(or(alwaysFalse(), predicate)).isSameAs(predicate);
    assertThat(or(predicate, alwaysFalse())).isSameAs(predicate);
    assertThat(or(alwaysFalse(), alwaysTrue())).isEqualTo(alwaysTrue());
  }

  @Test
  void notSimplifiesConstants() {
    assertThat(not(alwaysTrue())).isEqualTo(alwaysFalse());
    assertThat(not(alwaysFalse())).isEqualTo(alwaysTrue());
  }

  @Test
  void notSimplifiesDoubleNegation() {
    UnboundPredicate predicate = isNull(ref("x"));
    assertThat(not(not(predicate))).isSameAs(predicate);
    assertThat(not(predicate).negate()).isSameAs(predicate);
  }

  @Test
  void varargsFold() {
    UnboundPredicate first = isNull(ref("x"));
    UnboundPredicate second = isNull(ref("y"));
    UnboundPredicate third = isNaN(ref("y"));
    assertThat(and(first, alwaysTrue(), second, third)).isEqualTo(and(and(first, second), third));
  }

  @Test
  void collectionOverloadsMatchVarargs() {
    assertThat(in("a", List.of(1, 2))).isEqualTo(in("a", 1, 2));
    assertThat(in(ref("a"), List.of(1, 2))).isEqualTo(in(ref("a"), 1, 2));
    assertThat(notIn("a", List.of(1, 2))).isEqualTo(notIn("a", 1, 2));
    assertThat(notIn(ref("a"), List.of(1, 2))).isEqualTo(notIn(ref("a"), 1, 2));
  }

  @Test
  void nanLiteralRejectedInComparisons() {
    assertThatThrownBy(() -> equal(ref("y"), Literal.of(Double.NaN)))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Invalid predicate EQ: NaN literal is not allowed, use isNaN or notNaN");
    assertThatThrownBy(() -> greaterThan(ref("y"), Literal.of(Double.NaN)))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Invalid predicate GT: NaN literal is not allowed, use isNaN or notNaN");
    assertThatThrownBy(() -> equal("y", Double.NaN))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Invalid predicate EQ: NaN literal is not allowed, use isNaN or notNaN");
  }

  @Test
  void nanLiteralRejectedInTests() {
    assertThatThrownBy(() -> isNaN(Literal.of(Double.NaN)))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Invalid predicate IS_NAN: NaN literal is not allowed, use isNaN or notNaN");
    assertThatThrownBy(() -> notNaN(Literal.of(Float.NaN)))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Invalid predicate NOT_NAN: NaN literal is not allowed, use isNaN or notNaN");
    assertThatThrownBy(() -> isNull(Literal.of(Double.NaN)))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Invalid predicate IS_NULL: NaN literal is not allowed, use isNaN or notNaN");
  }

  @Test
  void nanLiteralRejectedInSets() {
    assertThatThrownBy(() -> in(ref("y"), 1.0, Double.NaN))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Invalid IN value: NaN, use isNaN or notNaN");
    assertThatThrownBy(() -> notIn(ref("y"), Literal.of(Double.NaN)))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Invalid NOT_IN value: NaN, use isNaN or notNaN");
  }

  @Test
  void expressionRejectedAsLiteralValue() {
    assertThatThrownBy(() -> equal("a", ref("b")))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Cannot create a literal from an expression: %s", ref("b"));
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("pairedNegations")
  void pairedNegate(UnboundPredicate predicate, UnboundPredicate expected) {
    assertThat(predicate.negate()).isEqualTo(expected);
  }

  static Object[][] pairedNegations() {
    return new Object[][] {
      {isNull(ref("x")), notNull(ref("x"))},
      {notNull(ref("x")), isNull(ref("x"))},
      {isNaN(ref("y")), notNaN(ref("y"))},
      {notNaN(ref("y")), isNaN(ref("y"))},
      {equal(ref("x"), 5), notEqual(ref("x"), 5)},
      {notEqual(ref("x"), 5), equal(ref("x"), 5)},
      {startsWith(ref("s"), "a"), notStartsWith(ref("s"), "a")},
      {notStartsWith(ref("s"), "a"), startsWith(ref("s"), "a")},
      {in(ref("x"), 1, 2), notIn(ref("x"), 1, 2)},
      {notIn(ref("x"), 1, 2), in(ref("x"), 1, 2)}
    };
  }

  @ParameterizedTest
  @EnumSource(
      value = Operation.class,
      names = {"LT", "LT_EQ", "GT", "GT_EQ"})
  void orderingNegateProducesNot(Operation op) {
    UnboundPredicate predicate = Expressions.predicate(op, ref("y"), Literal.of(1.0));
    assertThat(predicate.negate()).isEqualTo(not(predicate));
  }

  @ParameterizedTest(name = "{0} for y={1}")
  @MethodSource("boundNegateCases")
  void boundNegateIsExact(UnboundPredicate predicate, Double value, boolean expected) {
    BoundPredicate bound = predicate.bind(Binder.of(STRUCT));
    StructLike row = TestHelpers.Row.of(1, value);
    assertThat(bound.test(row)).isEqualTo(expected);
    assertThat(bound.negate().test(row)).isEqualTo(!expected);
  }

  static Object[][] boundNegateCases() {
    return new Object[][] {
      {lessThan(ref("y"), 1.0), null, false},
      {lessThan(ref("y"), 1.0), Double.NaN, false},
      {lessThan(ref("y"), 1.0), 2.0, false},
      {lessThan(ref("y"), 1.0), 0.5, true},
      {equal(ref("y"), 1.0), null, false},
      {equal(ref("y"), 1.0), Double.NaN, false},
      {equal(ref("y"), 1.0), 2.0, false},
      {equal(ref("y"), 1.0), 1.0, true},
      {in(ref("x"), 1, 2.5), 0.0, true}
    };
  }

  @Test
  void connectiveNegateUsesDeMorgan() {
    UnboundPredicate predicate = isNull(ref("x"));
    UnboundPredicate other = isNaN(ref("y"));
    assertThat(and(predicate, other).negate()).isEqualTo(or(notNull(ref("x")), notNaN(ref("y"))));
    assertThat(or(predicate, other).negate()).isEqualTo(and(notNull(ref("x")), notNaN(ref("y"))));
  }

  @Test
  void constantNegate() {
    assertThat(alwaysTrue().negate()).isEqualTo(alwaysFalse());
    assertThat(alwaysFalse().negate()).isEqualTo(alwaysTrue());
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("equalExpressions")
  void structurallyEqualExpressionsAreEqual(Object expression, Object same) {
    assertThat(expression).isEqualTo(same).hasSameHashCodeAs(same);
  }

  static Stream<Arguments> equalExpressions() {
    Binder binder = Binder.of(STRUCT);
    return Stream.of(
        Arguments.of(ref("x"), ref("x")),
        Arguments.of(ref(1), ref(1)),
        Arguments.of(equal(ref("x"), 5), equal(ref("x"), 5)),
        Arguments.of(in(ref("x"), 1, 2), in(ref("x"), 1, 2)),
        Arguments.of(not(isNull(ref("x"))), not(isNull(ref("x")))),
        Arguments.of(
            and(isNull(ref("x")), isNaN(ref("y"))), and(isNull(ref("x")), isNaN(ref("y")))),
        Arguments.of(bucket(16, ref("x")), bucket(16, ref("x"))),
        Arguments.of(
            FunctionReference.iceberg("bucket"),
            FunctionReference.of("iceberg_functions", List.of("bucket"))),
        Arguments.of(
            FunctionReference.of("cat", List.of("a", "b")),
            FunctionReference.of("cat", List.of("a", "b"))),
        Arguments.of(equal(ref("x"), 5).bind(binder), equal(ref("x"), 5).bind(binder)),
        Arguments.of(bucket(16, ref("x")).bind(binder), bucket(16, ref("x")).bind(binder)));
  }

  @ParameterizedTest(name = "{0} and {1}")
  @MethodSource("differentExpressions")
  void differentExpressionsAreNotEqual(Object expression, Object other) {
    assertThat(expression).isNotEqualTo(other);
  }

  static Stream<Arguments> differentExpressions() {
    UnboundPredicate predicate = isNull(ref("x"));
    UnboundPredicate other = isNaN(ref("y"));
    return Stream.of(
        Arguments.of(ref("x"), ref(1)),
        Arguments.of(equal(ref("x"), 5), equal(ref("x"), 6)),
        Arguments.of(equal(ref("x"), 5), equal(ref("y"), 5)),
        Arguments.of(equal(ref("x"), 5), notEqual(ref("x"), 5)),
        Arguments.of(equal(ref("x"), 5), lessThan(ref("x"), 5)),
        Arguments.of(in(ref("x"), 1, 2), in(ref("y"), 1, 2)),
        Arguments.of(not(predicate), not(other)),
        Arguments.of(and(predicate, other), and(other, predicate)),
        Arguments.of(and(predicate, other), or(predicate, other)),
        Arguments.of(bucket(16, ref("x")), bucket(8, ref("x"))),
        Arguments.of(bucket(16, ref("x")), truncate(16, ref("x"))),
        Arguments.of(FunctionReference.iceberg("bucket"), FunctionReference.of(List.of("bucket"))));
  }

  @Test
  void comparisonAcceptsLiteralOperands() {
    // literals are both value expressions and bound expressions
    UnboundPredicate predicate = equal(Literal.of(5), Literal.of(6));
    assertThat(predicate.op()).isEqualTo(Operation.EQ);
    Comparison<UnboundValueExpression> comparison = (Comparison<UnboundValueExpression>) predicate;
    assertThat(comparison.left()).isEqualTo(Literal.of(5));
    assertThat(comparison.right()).isEqualTo(Literal.of(6));
  }

  @ParameterizedTest(name = "{1}")
  @MethodSource("expressionStrings")
  void toStringIsReadable(Expression expression, String expected) {
    assertThat(expression).hasToString(expected);
  }

  static Stream<Arguments> expressionStrings() {
    return Stream.of(
        Arguments.of(equal(ref("x"), 5), "ref(name=\"x\") = 5"),
        Arguments.of(notEqual(ref("x"), 5), "ref(name=\"x\") != 5"),
        Arguments.of(lessThan(ref("x"), 5), "ref(name=\"x\") < 5"),
        Arguments.of(greaterThan(ref("x"), 5), "ref(name=\"x\") > 5"),
        Arguments.of(bucket(16, ref("id")), "iceberg_functions.bucket(16, ref(name=\"id\"))"),
        Arguments.of(isNull(ref("x")), "is_null(ref(name=\"x\"))"),
        Arguments.of(in(ref("x"), 1, 2), "ref(name=\"x\") in (1, 2)"),
        Arguments.of(
            and(isNull(ref("x")), isNaN(ref("y"))),
            "(is_null(ref(name=\"x\")) and is_nan(ref(name=\"y\")))"),
        Arguments.of(alwaysTrue(), "true"));
  }

  @ParameterizedTest(name = "{1}")
  @MethodSource("genericPredicates")
  void genericPredicateMatchesTypedFactory(UnboundPredicate generic, UnboundPredicate expected) {
    assertThat(generic).isEqualTo(expected);
  }

  static Stream<Arguments> genericPredicates() {
    return Stream.of(
        Arguments.of(Expressions.predicate(Operation.TRUE), alwaysTrue()),
        Arguments.of(Expressions.predicate(Operation.FALSE), alwaysFalse()),
        Arguments.of(Expressions.predicate(Operation.IS_NULL, ref("x")), isNull(ref("x"))),
        Arguments.of(
            Expressions.predicate(Operation.EQ, ref("x"), Literal.of(5)), equal(ref("x"), 5)),
        Arguments.of(
            Expressions.predicate(Operation.IN, ref("x"), List.of(Literal.of(1), Literal.of(2))),
            in(ref("x"), 1, 2)));
  }

  @ParameterizedTest
  @EnumSource(
      value = Operation.class,
      mode = EnumSource.Mode.EXCLUDE,
      names = {"TRUE", "FALSE"})
  void constantPredicateRejectsOtherOperations(Operation op) {
    assertThatThrownBy(() -> Expressions.predicate(op))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Invalid operation for a constant predicate: %s", op);
  }

  @ParameterizedTest
  @EnumSource(
      value = Operation.class,
      mode = EnumSource.Mode.EXCLUDE,
      names = {"IS_NULL", "NOT_NULL", "IS_NAN", "NOT_NAN"})
  void unaryPredicateRejectsOtherOperations(Operation op) {
    assertThatThrownBy(() -> Expressions.predicate(op, ref("x")))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Invalid operation for a unary predicate: %s", op);
  }

  @ParameterizedTest
  @EnumSource(
      value = Operation.class,
      mode = EnumSource.Mode.EXCLUDE,
      names = {"EQ", "NOT_EQ", "LT", "LT_EQ", "GT", "GT_EQ", "STARTS_WITH", "NOT_STARTS_WITH"})
  void comparisonRejectsOtherOperations(Operation op) {
    assertThatThrownBy(() -> Expressions.predicate(op, ref("x"), Literal.of(5)))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Invalid operation for a comparison: %s", op);
  }

  @ParameterizedTest
  @EnumSource(
      value = Operation.class,
      mode = EnumSource.Mode.EXCLUDE,
      names = {"IN", "NOT_IN"})
  void setPredicateRejectsOtherOperations(Operation op) {
    assertThatThrownBy(() -> Expressions.predicate(op, ref("x"), List.of(Literal.of(1))))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Invalid operation for a set predicate: %s", op);
  }
}
