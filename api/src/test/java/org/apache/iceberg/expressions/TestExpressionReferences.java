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

import java.util.List;
import java.util.Set;
import java.util.stream.Stream;
import org.apache.iceberg.Schema;
import org.apache.iceberg.expressions.Expression.Operation;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

class TestExpressionReferences {
  private static final Schema SCHEMA =
      new Schema(
          optional(1, "x", Types.IntegerType.get()),
          optional(2, "y", Types.IntegerType.get()),
          optional(3, "z", Types.IntegerType.get()),
          optional(4, "v", Types.VariantType.get()));

  private static final FunctionReference FN = Expressions.function("catalog", "f");
  private static final FunctionBinder BINDER = (function, arguments) -> intFunction();

  private static BoundFunction<Object> intFunction() {
    return () -> Types.IntegerType.get();
  }

  @ParameterizedTest
  @MethodSource("referencingExpressions")
  void boundReferencesCollectsEveryReference(Expression expr, Set<Integer> expected) {
    assertThat(Binder.boundReferences(SCHEMA.asStruct(), List.of(expr), true))
        .containsExactlyInAnyOrderElementsOf(expected);
  }

  @ParameterizedTest
  @MethodSource("referencingExpressions")
  void referencedFieldIdsCollectsEveryReference(Expression expr, Set<Integer> expected) {
    Expression bound = Binder.bind(SCHEMA.asStruct(), expr, true);

    assertThat(ExpressionUtil.referencedFieldIds(bound))
        .containsExactlyInAnyOrderElementsOf(expected);
  }

  private static Stream<Arguments> referencingExpressions() {
    return Stream.of(
        Arguments.of(
            Expressions.and(
                Expressions.equal("x", 5), Expressions.not(Expressions.lessThan("y", 3))),
            Set.of(1, 2)),
        Arguments.of(Expressions.isNull(Expressions.extract("v", "$.a", "int")), Set.of(4)),
        Arguments.of(
            Expressions.predicate(
                Operation.EQ,
                Expressions.apply(
                    Expressions.function("iceberg_functions", "if_else"),
                    Expressions.lessThan("x", 5),
                    Expressions.ref("y"),
                    Expressions.lit(0)),
                Expressions.lit(1)),
            Set.of(1, 2)),
        Arguments.of(
            Expressions.predicate(Operation.LT, Expressions.ref("x"), Expressions.ref("y")),
            Set.of(1, 2)));
  }

  @Test
  void boundReferencesRejectsAggregate() {
    assertThatThrownBy(
            () -> Binder.boundReferences(SCHEMA.asStruct(), Expressions.count("x"), true))
        .isInstanceOf(UnsupportedOperationException.class)
        .hasMessage("Cannot visit aggregate expression");
  }

  @Test
  void referencedFieldIdsRejectsAggregate() {
    Expression bound = Binder.bind(SCHEMA.asStruct(), Expressions.count("x"), true);

    assertThatThrownBy(() -> ExpressionUtil.referencedFieldIds(bound))
        .isInstanceOf(UnsupportedOperationException.class)
        .hasMessage("Cannot visit aggregate expression");
  }

  @Test
  void boundReferencesIncludesFunctionArguments() {
    Expression expr =
        Expressions.predicate(
            Operation.EQ,
            Expressions.apply(FN, Expressions.ref("x"), Expressions.ref("y")),
            Expressions.lit(5));
    Expression bound = Binder.bind(SCHEMA.asStruct(), expr, true, BINDER);

    assertThat(Binder.boundReferences(SCHEMA.asStruct(), bound, true))
        .containsExactlyInAnyOrder(1, 2);
  }

  @Test
  void referencedFieldIdsIncludesTransformSource() {
    Expression bound =
        Binder.bind(
            SCHEMA.asStruct(), Expressions.equal(Expressions.<Integer>bucket("y", 16), 5), true);

    assertThat(ExpressionUtil.referencedFieldIds(bound)).containsExactly(2);
  }

  @Test
  void referencedFieldIdsIncludesIdReferences() {
    Expression cmp = Expressions.predicate(Operation.LT, Expressions.ref(1), Expressions.ref(2));

    assertThat(ExpressionUtil.referencedFieldIds(cmp)).containsExactlyInAnyOrder(1, 2);
  }

  @Test
  void referencedFieldIdsIncludesUnboundExtractSource() {
    UnboundExtract<Integer> extract = new UnboundExtract<>(Expressions.ref(4), "$.a", "int");

    assertThat(ExpressionUtil.referencedFieldIds(Expressions.isNull(extract))).containsExactly(4);
  }

  @Test
  void referencedFieldIdsRejectsNamedReference() {
    Expression cmp = Expressions.predicate(Operation.LT, Expressions.ref("x"), Expressions.ref(2));

    assertThatThrownBy(() -> ExpressionUtil.referencedFieldIds(cmp))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Named reference has no field ID: %s", Expressions.ref("x"));
  }

  @ParameterizedTest
  @MethodSource("hasReferenceCases")
  void hasReferencesDetectsAnyReference(Expression expr, boolean expected) {
    assertThat(ExpressionUtil.hasReferences(expr)).isEqualTo(expected);
  }

  private static Stream<Arguments> hasReferenceCases() {
    return Stream.of(
        Arguments.of(Expressions.alwaysTrue(), false),
        Arguments.of(
            Expressions.predicate(
                Operation.EQ, Expressions.apply(FN, Expressions.lit(1)), Expressions.lit(5)),
            false),
        Arguments.of(
            Expressions.predicate(Operation.EQ, Expressions.ref(1), Expressions.lit(5)), true),
        Arguments.of(
            Expressions.predicate(Operation.EQ, Expressions.ref("x"), Expressions.lit(5)), true),
        Arguments.of(
            Expressions.predicate(Operation.LT, Expressions.lit(1), Expressions.lit(2)), false));
  }

  @ParameterizedTest
  @MethodSource("hasNamedReferenceCases")
  void hasNamedReferencesDetectsNamedReferences(Expression expr, boolean expected) {
    assertThat(ExpressionUtil.hasNamedReferences(expr)).isEqualTo(expected);
  }

  private static Stream<Arguments> hasNamedReferenceCases() {
    return Stream.of(
        Arguments.of(
            Expressions.predicate(Operation.EQ, Expressions.ref("x"), Expressions.lit(5)), true),
        Arguments.of(
            Expressions.predicate(Operation.EQ, Expressions.ref(1), Expressions.lit(5)), false),
        Arguments.of(
            Expressions.predicate(Operation.LT, Expressions.ref(1), Expressions.ref("y")), true),
        Arguments.of(Expressions.alwaysFalse(), false));
  }

  @Test
  void boundTransformIsDeterministic() {
    Expression bound =
        Binder.bind(
            SCHEMA.asStruct(), Expressions.equal(Expressions.<Integer>bucket("y", 16), 5), true);

    assertThat(ExpressionUtil.isDeterministic(bound)).isTrue();
  }

  @Test
  void builtInFunctionCallIsDeterministic() {
    ValueExpression ifElse =
        Expressions.apply(
            Expressions.function("iceberg_functions", "if_else"),
            Expressions.isNull("x"),
            Expressions.lit(1),
            Expressions.lit(2));
    Expression bound =
        Binder.bind(
            SCHEMA.asStruct(),
            Expressions.predicate(Operation.EQ, ifElse, Expressions.lit(1)),
            true);

    assertThat(ExpressionUtil.isDeterministic(bound)).isTrue();
  }

  @Test
  void functionWithoutDeterminismIsNotDeterministic() {
    Expression bound =
        Binder.bind(
            SCHEMA.asStruct(),
            Expressions.predicate(Operation.IS_NULL, Expressions.apply(FN, Expressions.ref("x"))),
            true,
            BINDER);

    assertThat(ExpressionUtil.isDeterministic(bound)).isFalse();
  }

  @Test
  void functionWithDeterminismIsDeterministic() {
    FunctionBinder binder = (function, arguments) -> deterministicFunction();
    Expression bound =
        Binder.bind(
            SCHEMA.asStruct(),
            Expressions.predicate(Operation.IS_NULL, Expressions.apply(FN, Expressions.ref("x"))),
            true,
            binder);

    assertThat(ExpressionUtil.isDeterministic(bound)).isTrue();
  }

  private static BoundFunction<Object> deterministicFunction() {
    return new BoundFunction<>() {
      @Override
      public Type resultType() {
        return Types.IntegerType.get();
      }

      @Override
      public boolean isDeterministic() {
        return true;
      }
    };
  }

  @ParameterizedTest
  @MethodSource("unboundExpressions")
  void isDeterministicRejectsUnboundExpression(Expression expr) {
    assertThatThrownBy(() -> ExpressionUtil.isDeterministic(expr))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Cannot check determinism of unbound expression: %s", expr);
  }

  private static Stream<Arguments> unboundExpressions() {
    return Stream.of(
        Arguments.of(
            Expressions.predicate(
                Operation.EQ, Expressions.apply(FN, Expressions.ref("x")), Expressions.lit(5))),
        Arguments.of(Expressions.equal("x", 5)),
        Arguments.of(Expressions.predicate(Operation.LT, Expressions.lit(1), Expressions.lit(2))));
  }

  @Test
  void boundPredicateRefRejectsFunctionCall() {
    Expression bound =
        Binder.bind(
            SCHEMA.asStruct(),
            Expressions.predicate(Operation.IS_NULL, Expressions.apply(FN, Expressions.ref("x"))),
            true,
            BINDER);

    assertThatThrownBy(() -> ((BoundPredicate<?>) bound).ref())
        .isInstanceOf(UnsupportedOperationException.class)
        .hasMessage("Predicate has no single reference: %s", bound);
  }
}
