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
import java.util.List;
import java.util.stream.Stream;
import org.apache.iceberg.Schema;
import org.apache.iceberg.TestHelpers;
import org.apache.iceberg.TestHelpers.Row;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.expressions.Expression.Operation;
import org.apache.iceberg.transforms.Transforms;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

class TestExpressionEvaluator {
  private static final Schema SCHEMA =
      new Schema(Types.NestedField.optional(1, "x", Types.DoubleType.get()));
  private static final Schema COMPARABLE =
      new Schema(
          Types.NestedField.optional(1, "a", Types.IntegerType.get()),
          Types.NestedField.optional(2, "b", Types.IntegerType.get()));

  @ParameterizedTest
  @MethodSource("comparisonCases")
  void comparisonWithNullAndNaN(Operation op, Object value, boolean expected) {
    Expression expression = Expressions.predicate(op, "x", 1.0d);
    assertThat(new ExpressionEvaluator(SCHEMA, expression, true).test(Row.of(value)))
        .isEqualTo(expected);
  }

  private static Stream<Arguments> comparisonCases() {
    return Stream.of(
        Arguments.of(Operation.EQ, null, false),
        Arguments.of(Operation.NOT_EQ, null, true),
        Arguments.of(Operation.LT, null, false),
        Arguments.of(Operation.LT_EQ, null, false),
        Arguments.of(Operation.GT, null, false),
        Arguments.of(Operation.GT_EQ, null, false),
        Arguments.of(Operation.EQ, Double.NaN, false),
        Arguments.of(Operation.NOT_EQ, Double.NaN, true),
        Arguments.of(Operation.LT, Double.NaN, false),
        Arguments.of(Operation.LT_EQ, Double.NaN, false),
        Arguments.of(Operation.GT, Double.NaN, false),
        Arguments.of(Operation.GT_EQ, Double.NaN, false));
  }

  @ParameterizedTest
  @MethodSource("unaryCases")
  void unaryTests(Operation op, Object value, boolean expected) {
    Expression expression = Expressions.predicate(op, "x");
    assertThat(new ExpressionEvaluator(SCHEMA, expression, true).test(Row.of(value)))
        .isEqualTo(expected);
  }

  private static Stream<Arguments> unaryCases() {
    return Stream.of(
        Arguments.of(Operation.IS_NULL, null, true),
        Arguments.of(Operation.IS_NULL, Double.NaN, false),
        Arguments.of(Operation.NOT_NULL, null, false),
        Arguments.of(Operation.NOT_NULL, Double.NaN, true),
        Arguments.of(Operation.IS_NAN, null, false),
        Arguments.of(Operation.IS_NAN, Double.NaN, true),
        Arguments.of(Operation.NOT_NAN, null, true),
        Arguments.of(Operation.NOT_NAN, Double.NaN, false),
        Arguments.of(Operation.IS_NAN, 1.0d, false),
        Arguments.of(Operation.NOT_NAN, 1.0d, true));
  }

  @ParameterizedTest
  @MethodSource("setCases")
  void setTests(Operation op, List<Double> members, Object value, boolean expected) {
    Expression expression = Expressions.predicate(op, "x", members);
    assertThat(new ExpressionEvaluator(SCHEMA, expression, true).test(Row.of(value)))
        .isEqualTo(expected);
  }

  private static Stream<Arguments> setCases() {
    return Stream.of(
        Arguments.of(Operation.IN, List.of(1.0d, 2.0d), null, false),
        Arguments.of(Operation.NOT_IN, List.of(1.0d, 2.0d), null, true),
        Arguments.of(Operation.IN, List.of(1.0d, 2.0d), Double.NaN, false),
        Arguments.of(Operation.NOT_IN, List.of(1.0d, 2.0d), Double.NaN, true),
        Arguments.of(Operation.IN, List.of(1.0d, 2.0d), 1.0d, true),
        Arguments.of(Operation.NOT_IN, List.of(1.0d, 2.0d), 1.0d, false),
        Arguments.of(Operation.IN, List.of(1.0d, 2.0d), 3.0d, false),
        Arguments.of(Operation.NOT_IN, List.of(1.0d, 2.0d), 3.0d, true),
        Arguments.of(Operation.IN, List.of(1.0d), null, false),
        Arguments.of(Operation.NOT_IN, List.of(1.0d), null, true),
        Arguments.of(Operation.NOT_IN, List.of(1.0d), Double.NaN, true),
        Arguments.of(Operation.IN, List.of(), 1.0d, false),
        Arguments.of(Operation.NOT_IN, List.of(), null, true),
        Arguments.of(Operation.NOT_IN, List.of(), Double.NaN, true),
        Arguments.of(Operation.NOT_IN, List.of(), 1.0d, true),
        Arguments.of(Operation.IN, List.of(-0.0d, 1.0d), 0.0d, true),
        Arguments.of(Operation.NOT_IN, List.of(-0.0d, 1.0d), 0.0d, false),
        Arguments.of(Operation.IN, List.of(0.0d, 1.0d), -0.0d, true),
        Arguments.of(Operation.NOT_IN, List.of(0.0d, 1.0d), -0.0d, false));
  }

  @ParameterizedTest
  @MethodSource("decimalSetCases")
  void decimalSetMatchesValuesAtColumnScale(Operation op, BigDecimal value, boolean expected) {
    Schema schema = new Schema(Types.NestedField.optional(1, "d", Types.DecimalType.of(9, 2)));
    Expression expression =
        Expressions.predicate(op, "d", List.of(new BigDecimal("1.5"), new BigDecimal("2.5")));
    assertThat(new ExpressionEvaluator(schema, expression, true).test(Row.of(value)))
        .isEqualTo(expected);
  }

  private static Stream<Arguments> decimalSetCases() {
    return Stream.of(
        Arguments.of(Operation.IN, new BigDecimal("1.50"), true),
        Arguments.of(Operation.NOT_IN, new BigDecimal("1.50"), false),
        Arguments.of(Operation.IN, new BigDecimal("1.51"), false),
        Arguments.of(Operation.NOT_IN, new BigDecimal("1.51"), true));
  }

  @Test
  void nanLiteralMemberRejectedAtBinding() {
    Expression expression =
        Expressions.setPredicate(
            Operation.IN, Expressions.ref("x"), List.of(Literal.of(Double.NaN)));
    assertThatThrownBy(() -> new ExpressionEvaluator(SCHEMA, expression, true))
        .isInstanceOf(ValidationException.class)
        .hasMessage("Invalid expression literal: NaN, use isNaN or notNaN instead");
  }

  @ParameterizedTest
  @MethodSource("prefixCases")
  void stringPrefixTests(Operation op, Object value, boolean expected) {
    Schema schema = new Schema(Types.NestedField.optional(1, "x", Types.StringType.get()));
    Expression expression = Expressions.predicate(op, "x", "ab");
    assertThat(new ExpressionEvaluator(schema, expression, true).test(Row.of(value)))
        .isEqualTo(expected);
  }

  private static Stream<Arguments> prefixCases() {
    return Stream.of(
        Arguments.of(Operation.STARTS_WITH, null, false),
        Arguments.of(Operation.NOT_STARTS_WITH, null, true),
        Arguments.of(Operation.STARTS_WITH, "abc", true),
        Arguments.of(Operation.NOT_STARTS_WITH, "abc", false),
        Arguments.of(Operation.STARTS_WITH, "z", false),
        Arguments.of(Operation.NOT_STARTS_WITH, "z", true));
  }

  @Test
  void valueExpressionCannotBeTested() {
    ExpressionEvaluator evaluator = new ExpressionEvaluator(SCHEMA, Expressions.lit(1), true);
    assertThatThrownBy(() -> evaluator.test(Row.of(1.0d)))
        .isInstanceOf(IllegalStateException.class)
        .hasMessage("Cannot test a value expression");
  }

  @ParameterizedTest
  @MethodSource("boundPredicates")
  void boundInputRejected(Expression unbound) {
    Expression bound = Binder.bind(COMPARABLE.asStruct(), unbound, true);
    assertThatThrownBy(() -> new ExpressionEvaluator(COMPARABLE, bound, true))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Invalid expression, already bound: %s", bound);
  }

  private static Stream<Expression> boundPredicates() {
    return Stream.of(
        Expressions.equal("a", 1),
        Expressions.predicate(Operation.LT, Expressions.ref("a"), Expressions.ref("b")));
  }

  @Test
  void partiallyBoundInputRejected() {
    Expression bound = Binder.bind(SCHEMA.asStruct(), Expressions.equal("x", 1.0d), true);
    Expression mixed = Expressions.and(bound, Expressions.notNull("x"));
    assertThatThrownBy(() -> new ExpressionEvaluator(SCHEMA, mixed, true))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Found partially bound expression");
  }

  @ParameterizedTest
  @MethodSource("nullArguments")
  void nullArgumentRejected(
      Schema schema, Expression expression, FunctionBinder binder, String message) {
    assertThatThrownBy(() -> new ExpressionEvaluator(schema, expression, true, binder))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage(message);
  }

  private static Stream<Arguments> nullArguments() {
    Expression expression = Expressions.notNull("x");
    return Stream.of(
        Arguments.of(null, expression, IcebergFunctions.INSTANCE, "Invalid schema: null"),
        Arguments.of(SCHEMA, null, IcebergFunctions.INSTANCE, "Invalid expression: null"),
        Arguments.of(SCHEMA, expression, null, "Invalid function binder: null"));
  }

  @Test
  void boundValueRejected() {
    Expression bound = Expressions.ref("x").bind(SCHEMA, true, IcebergFunctions.INSTANCE);
    assertThatThrownBy(() -> new ExpressionEvaluator(SCHEMA, bound, true))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Invalid expression, already bound or unsupported: %s", bound);
  }

  @Test
  void unresolvedFunctionFailsAtConstruction() {
    Expression call = Expressions.apply(Expressions.function("custom", "missing"));
    assertThatThrownBy(() -> new ExpressionEvaluator(SCHEMA, call, true))
        .isInstanceOf(ValidationException.class)
        .hasMessage("Cannot resolve function: custom.missing");
  }

  @Test
  void geometryComparisonFailsAtConstruction() {
    Schema schema =
        new Schema(
            Types.NestedField.optional(1, "a", Types.GeometryType.crs84()),
            Types.NestedField.optional(2, "b", Types.GeometryType.crs84()));
    Expression expression =
        Expressions.predicate(Operation.EQ, Expressions.ref("a"), Expressions.ref("b"));
    String type = Types.GeometryType.crs84().toString();
    assertThatThrownBy(() -> new ExpressionEvaluator(schema, expression, true))
        .isInstanceOf(ValidationException.class)
        .hasMessage("Cannot compare %s and %s: no order is defined for %s", type, type, type);
  }

  @Test
  void valueExpressionWithoutReferences() {
    Expression expression =
        Expressions.apply(
            Expressions.function("iceberg_functions", "if_else"),
            Expressions.alwaysTrue(),
            Expressions.lit(1),
            Expressions.lit(2));
    assertThat(new ExpressionEvaluator(SCHEMA, expression, true).evaluate(Row.of(0.0d)))
        .isEqualTo(1);
  }

  @Test
  void ifElsePromotesSelectedBranch() {
    Expression expression =
        Expressions.apply(
            Expressions.function("iceberg_functions", "if_else"),
            Expressions.alwaysTrue(),
            Expressions.lit(1),
            Expressions.lit(2L));
    assertThat(new ExpressionEvaluator(SCHEMA, expression, true).evaluate(Row.of(0.0d)))
        .isEqualTo(1L);
  }

  @Test
  void ifElseAlignsSelectedDecimalScale() {
    Expression expression =
        Expressions.apply(
            Expressions.function("iceberg_functions", "if_else"),
            Expressions.alwaysTrue(),
            Expressions.lit(new BigDecimal("1E+3")),
            Expressions.lit(new BigDecimal("0")));
    assertThat(new ExpressionEvaluator(SCHEMA, expression, true).evaluate(Row.of(0.0d)))
        .isEqualTo(new BigDecimal("1000"));
  }

  @Test
  void bucketWithoutReferences() {
    Expression expression =
        Expressions.apply(
            Expressions.function("iceberg_functions", "bucket"),
            Expressions.lit(16),
            Expressions.lit(123));
    int expected = Transforms.<Integer>bucket(16).bind(Types.IntegerType.get()).apply(123);
    assertThat(new ExpressionEvaluator(SCHEMA, expression, true).evaluate(Row.of(0.0d)))
        .isEqualTo(expected);
  }

  @Test
  void extractCannotBeEvaluated() {
    Schema schema = new Schema(Types.NestedField.optional(1, "v", Types.VariantType.get()));
    UnboundTerm<Object> extract = Expressions.extract("v", "$.a", "int");
    BoundTerm<Object> bound = extract.bind(schema.asStruct(), true);
    assertThatThrownBy(() -> new ExpressionEvaluator(schema, extract, true))
        .isInstanceOf(UnsupportedOperationException.class)
        .hasMessage(
            "Cannot evaluate extract: it is not defined by the expressions spec: %s", bound);
  }

  @ParameterizedTest
  @MethodSource("comparisonTreeCases")
  void comparisonTree(Integer left, Integer right, boolean expected) {
    Expression comparison =
        Expressions.predicate(Operation.LT, Expressions.ref("a"), Expressions.ref("b"));
    Expression expression = Expressions.and(comparison, Expressions.notNull("a"));
    assertThat(new ExpressionEvaluator(COMPARABLE, expression, true).test(Row.of(left, right)))
        .isEqualTo(expected);
  }

  private static Stream<Arguments> comparisonTreeCases() {
    return Stream.of(
        Arguments.of(1, 2, true),
        Arguments.of(2, 1, false),
        Arguments.of(1, null, false),
        Arguments.of(null, 2, false));
  }

  @Test
  void notOfNullComparisonIsTrue() {
    Schema schema = new Schema(Types.NestedField.optional(1, "x", Types.IntegerType.get()));
    Expression expression = Expressions.not(Expressions.lessThan("x", 5));
    assertThat(new ExpressionEvaluator(schema, expression, true).test(Row.of((Object) null)))
        .isTrue();
  }

  @ParameterizedTest
  @MethodSource("org.apache.iceberg.TestHelpers#serializers")
  void comparisonSerialization(TestHelpers.RoundTripSerializer<ExpressionEvaluator> serializer)
      throws Exception {
    Schema schema =
        new Schema(
            Types.NestedField.optional(1, "a", Types.IntegerType.get()),
            Types.NestedField.optional(2, "b", Types.LongType.get()));
    Expression expression =
        Expressions.predicate(Operation.LT, Expressions.ref("a"), Expressions.ref("b"));
    ExpressionEvaluator copy = serializer.apply(new ExpressionEvaluator(schema, expression, true));
    assertThat(copy.test(Row.of(1, 2L))).isTrue();
    assertThat(copy.test(Row.of(null, 2L))).isFalse();
  }

  @ParameterizedTest
  @MethodSource("org.apache.iceberg.TestHelpers#serializers")
  void serialization(TestHelpers.RoundTripSerializer<ExpressionEvaluator> serializer)
      throws Exception {
    Expression expression =
        Expressions.apply(
            Expressions.function("iceberg_functions", "if_else"), Expressions.isNull("x"),
            Expressions.lit(1.0d), Expressions.ref("x"));
    ExpressionEvaluator evaluator = new ExpressionEvaluator(SCHEMA, expression, true);
    ExpressionEvaluator copy = serializer.apply(evaluator);
    assertThat(copy.evaluate(Row.of((Object) null))).isEqualTo(1.0d);
    assertThat(copy.evaluate(Row.of(2.0d))).isEqualTo(2.0d);
  }
}
