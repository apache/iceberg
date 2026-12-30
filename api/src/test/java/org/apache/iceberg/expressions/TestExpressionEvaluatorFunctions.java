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

import java.util.List;
import java.util.stream.Stream;
import org.apache.iceberg.Schema;
import org.apache.iceberg.TestHelpers;
import org.apache.iceberg.TestHelpers.Row;
import org.apache.iceberg.expressions.Expression.Operation;
import org.apache.iceberg.transforms.Transforms;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

class TestExpressionEvaluatorFunctions {
  private static final Schema SCHEMA =
      new Schema(
          Types.NestedField.optional(1, "x", Types.IntegerType.get()),
          Types.NestedField.optional(2, "date", Types.DateType.get()),
          Types.NestedField.optional(3, "ts", Types.TimestampType.withoutZone()));
  private static final FunctionReference IF_ELSE =
      Expressions.function("iceberg_functions", "if_else");
  private static final FunctionReference THROW = Expressions.function("custom", "throw");
  private static final FunctionReference ECHO = Expressions.function("custom", "echo");
  private static final FunctionBinder BINDER =
      (function, args) -> {
        if (function.equals(THROW)) {
          return new ThrowingFunction();
        } else if (function.equals(ECHO)) {
          return new EchoFunction();
        }
        return null;
      };

  @ParameterizedTest
  @MethodSource("shortCircuitCases")
  void logicalOperatorsShortCircuit(boolean and, Object value, boolean expected) {
    Expression left = Expressions.notNull("x");
    Expression right =
        Expressions.predicate(Operation.EQ, Expressions.apply(THROW), Expressions.lit(1));
    Expression expression = and ? Expressions.and(left, right) : Expressions.or(left, right);
    assertThat(new ExpressionEvaluator(SCHEMA, expression, true, BINDER).test(Row.of(value, 0, 0L)))
        .isEqualTo(expected);
  }

  private static Stream<Arguments> shortCircuitCases() {
    return Stream.of(Arguments.of(true, null, false), Arguments.of(false, 1, true));
  }

  @ParameterizedTest
  @MethodSource("branchCases")
  void ifElseEvaluatesOnlySelectedBranch(boolean condition, int expected) {
    Expression predicate = condition ? Expressions.alwaysTrue() : Expressions.alwaysFalse();
    Expression trueBranch = condition ? Expressions.lit(expected) : Expressions.apply(THROW);
    Expression falseBranch = condition ? Expressions.apply(THROW) : Expressions.lit(expected);
    Expression expression = Expressions.apply(IF_ELSE, predicate, trueBranch, falseBranch);
    assertThat(new ExpressionEvaluator(SCHEMA, expression, true, BINDER).evaluate(Row.of(1, 0, 0L)))
        .isEqualTo(expected);
  }

  private static Stream<Arguments> branchCases() {
    return Stream.of(Arguments.of(true, 3), Arguments.of(false, 4));
  }

  @ParameterizedTest
  @MethodSource("branchCases")
  void boundCallEvaluatesOnlySelectedBranch(boolean condition, int expected) {
    Expression predicate = condition ? Expressions.notNull("x") : Expressions.isNull("x");
    Expression trueBranch = condition ? Expressions.lit(expected) : Expressions.apply(THROW);
    Expression falseBranch = condition ? Expressions.apply(THROW) : Expressions.lit(expected);
    UnboundValueExpression<Integer, ?> call =
        Expressions.apply(IF_ELSE, predicate, trueBranch, falseBranch);
    assertThat(call.bind(SCHEMA, true, BINDER).eval(Row.of(1, 0, 0L))).isEqualTo(expected);
  }

  @ParameterizedTest
  @MethodSource("echoCases")
  void customBinderReceivesEvaluatedPredicateArgument(Integer value, boolean expected) {
    Expression expression = Expressions.apply(ECHO, Expressions.isNull("x"));
    assertThat(
            new ExpressionEvaluator(SCHEMA, expression, true, BINDER)
                .evaluate(Row.of(value, 0, 0L)))
        .isEqualTo(expected);
  }

  private static Stream<Arguments> echoCases() {
    return Stream.of(Arguments.of(null, true), Arguments.of(1, false));
  }

  @Test
  void boundCallBindsPredicateArgumentsSpecSafely() {
    Expression condition = Expressions.lessThan("x", (long) Integer.MAX_VALUE + 1L);
    UnboundValueExpression<Integer, ?> call =
        Expressions.apply(IF_ELSE, condition, Expressions.lit(1), Expressions.lit(2));
    assertThat(call.bind(SCHEMA, true, BINDER).eval(Row.of(null, 0, 0L))).isEqualTo(2);
  }

  @ParameterizedTest
  @MethodSource("org.apache.iceberg.TestHelpers#serializers")
  void boundCallEvaluatesAfterSerialization(
      TestHelpers.RoundTripSerializer<BoundValueExpression<Integer>> serializer) throws Exception {
    UnboundValueExpression<Integer, ?> call =
        Expressions.apply(IF_ELSE, Expressions.isNull("x"), Expressions.lit(1), Expressions.lit(2));
    BoundValueExpression<Integer> bound = call.bind(SCHEMA, true, BINDER);
    assertThat(bound.eval(Row.of(null, 0, 0L))).isEqualTo(1);
    BoundValueExpression<Integer> copy = serializer.apply(bound);
    assertThat(copy.eval(Row.of(null, 0, 0L))).isEqualTo(1);
    assertThat(copy.eval(Row.of(5, 0, 0L))).isEqualTo(2);
  }

  @Test
  void specBindingIsUsedInsideFunctionChildrenOfPredicates() {
    Expression condition = Expressions.lessThan("x", (long) Integer.MAX_VALUE + 1L);
    UnboundValueExpression<Integer, ?> call =
        Expressions.apply(IF_ELSE, condition, Expressions.lit(1), Expressions.lit(2));
    Expression expression = Expressions.predicate(Operation.EQ, call, Expressions.lit(2));
    assertThat(new ExpressionEvaluator(SCHEMA, expression, true, BINDER).test(Row.of(null, 0, 0L)))
        .isTrue();
  }

  @Test
  void specBindingIsUsedInsideComparisonOperands() {
    Schema schema =
        new Schema(
            Types.NestedField.optional(1, "x", Types.IntegerType.get()),
            Types.NestedField.optional(2, "y", Types.IntegerType.get()));
    Expression condition = Expressions.lessThan("x", (long) Integer.MAX_VALUE + 1L);
    ValueExpression call =
        Expressions.apply(IF_ELSE, condition, Expressions.lit(1), Expressions.lit(2));
    Expression expression = Expressions.predicate(Operation.EQ, call, Expressions.ref("y"));
    assertThat(new ExpressionEvaluator(schema, expression, true, BINDER).test(Row.of(null, 2)))
        .isTrue();
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void bindingDoesNotDiscardEarlierThrowingOperand(boolean and) {
    Schema schema = new Schema(Types.NestedField.required(1, "x", Types.IntegerType.get()));
    Expression throwing =
        Expressions.predicate(Operation.EQ, Expressions.apply(THROW), Expressions.lit(1));
    Expression simplified = and ? Expressions.isNull("x") : Expressions.notNull("x");
    Expression expression =
        and ? Expressions.and(throwing, simplified) : Expressions.or(throwing, simplified);
    ExpressionEvaluator evaluator = new ExpressionEvaluator(schema, expression, true, BINDER);
    assertThatThrownBy(() -> evaluator.test(Row.of(1)))
        .isInstanceOf(IllegalStateException.class)
        .hasMessage("Function was evaluated");
  }

  @Test
  void transformCallEvaluatesTransform() {
    Expression call =
        Expressions.apply(
            Expressions.function("iceberg_functions", "bucket"),
            Expressions.lit(16),
            Expressions.ref("x"));
    int expected = Transforms.<Integer>bucket(16).bind(Types.IntegerType.get()).apply(123);
    assertThat(new ExpressionEvaluator(SCHEMA, call, true).evaluate(Row.of(123, 0, 0L)))
        .isEqualTo(expected);
  }

  private static class ThrowingFunction implements BoundFunction<Integer> {
    @Override
    public Type resultType() {
      return Types.IntegerType.get();
    }

    @Override
    public Integer eval(List<Object> arguments) {
      throw new IllegalStateException("Function was evaluated");
    }
  }

  private static class EchoFunction implements BoundFunction<Boolean> {
    @Override
    public Type resultType() {
      return Types.BooleanType.get();
    }

    @Override
    public Boolean eval(List<Object> arguments) {
      return (Boolean) arguments.get(0);
    }
  }
}
