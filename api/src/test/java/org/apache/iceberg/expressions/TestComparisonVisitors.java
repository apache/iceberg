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
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.function.Consumer;
import java.util.stream.Stream;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.TestHelpers.Row;
import org.apache.iceberg.TestHelpers.TestDataFile;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Named;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

class TestComparisonVisitors {
  private static final Schema SCHEMA =
      new Schema(
          optional(1, "x", Types.IntegerType.get()), optional(2, "y", Types.IntegerType.get()));
  private static final PartitionSpec SPEC = PartitionSpec.builderFor(SCHEMA).identity("x").build();
  private static final TestDataFile FILE = new TestDataFile("file.parquet", Row.of(1), 50);

  private static final Expression COMPARISON =
      Expressions.predicate(Expression.Operation.LT, Expressions.ref("x"), Expressions.ref("y"));
  private static final Expression IF_ELSE_PREDICATE =
      Expressions.predicate(
          Expression.Operation.EQ,
          Expressions.apply(
              Expressions.function("iceberg_functions", "if_else"),
              Expressions.isNull("x"),
              Expressions.ref("x"),
              Expressions.ref("y")),
          Expressions.lit(1));

  @ParameterizedTest(name = "{0} over {1}")
  @MethodSource("consumersAndNewForms")
  void classicConsumerRejectsNewForm(
      Consumer<Expression> consumer, Expression expr, String messagePrefix) {
    assertThatThrownBy(() -> consumer.accept(expr))
        .isInstanceOf(UnsupportedOperationException.class)
        .hasMessageStartingWith(messagePrefix);
  }

  private static Stream<Arguments> consumersAndNewForms() {
    return Stream.of(
            Arguments.of(
                named(
                    "Evaluator", expr -> new Evaluator(SCHEMA.asStruct(), expr).eval(Row.of(1, 2))),
                "Predicate does not have a term: "),
            Arguments.of(
                named(
                    "InclusiveMetricsEvaluator",
                    expr -> new InclusiveMetricsEvaluator(SCHEMA, expr).eval(FILE)),
                "Predicate does not have a term: "),
            Arguments.of(
                named(
                    "StrictMetricsEvaluator",
                    expr -> new StrictMetricsEvaluator(SCHEMA, expr).eval(FILE)),
                "Predicate does not have a term: "),
            Arguments.of(
                named("Projections.inclusive", expr -> Projections.inclusive(SPEC).project(expr)),
                "Predicate has no single reference: "),
            Arguments.of(
                named("Projections.strict", expr -> Projections.strict(SPEC).project(expr)),
                "Predicate has no single reference: "),
            Arguments.of(
                named(
                    "ResidualEvaluator",
                    expr -> ResidualEvaluator.of(SPEC, expr, true).residualFor(Row.of(1))),
                "Predicate has no single reference: "))
        .flatMap(
            args ->
                Stream.of(
                    Arguments.of(
                        args.get()[0],
                        Named.of("comparison", COMPARISON),
                        "Cannot visit comparison of two value expressions: "),
                    Arguments.of(
                        args.get()[0],
                        Named.of("if_else predicate", IF_ELSE_PREDICATE),
                        args.get()[1])));
  }

  private static Named<Consumer<Expression>> named(String name, Consumer<Expression> consumer) {
    return Named.of(name, consumer);
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void visitorWithoutComparisonSupportRejectsComparison(boolean bound) {
    Expression cmp = bound ? Binder.bind(SCHEMA.asStruct(), COMPARISON, true) : COMPARISON;

    assertThatThrownBy(
            () ->
                ExpressionVisitors.visit(
                    cmp, new ExpressionVisitors.ExpressionVisitor<Boolean>() {}))
        .isInstanceOf(UnsupportedOperationException.class)
        .hasMessage("Cannot visit comparison of two value expressions: %s", cmp);
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void customOrderVisitorWithoutComparisonSupportRejectsComparison(boolean bound) {
    Expression cmp = bound ? Binder.bind(SCHEMA.asStruct(), COMPARISON, true) : COMPARISON;

    assertThatThrownBy(
            () ->
                ExpressionVisitors.visit(
                    cmp, new ExpressionVisitors.CustomOrderExpressionVisitor<Boolean>() {}))
        .isInstanceOf(UnsupportedOperationException.class)
        .hasMessage("Cannot visit comparison of two value expressions: %s", cmp);
  }

  @Test
  void negatingComparisonIsRejected() {
    assertThatThrownBy(() -> Expressions.rewriteNot(Expressions.not(COMPARISON)))
        .isInstanceOf(UnsupportedOperationException.class)
        .hasMessage("%s cannot be negated", COMPARISON);
  }

  @Test
  void rewriteNotKeepsComparison() {
    assertThat(Expressions.rewriteNot(COMPARISON)).isSameAs(COMPARISON);
  }
}
