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

import static org.apache.iceberg.expressions.Expressions.lit;
import static org.apache.iceberg.expressions.Expressions.ref;
import static org.apache.iceberg.types.Types.NestedField.optional;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.List;
import org.apache.iceberg.Schema;
import org.apache.iceberg.expressions.Expression.Operation;
import org.apache.iceberg.types.Types;
import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

class TestComparisonFactories {
  private static final FunctionReference FN = Expressions.function("catalog", "f");

  @ParameterizedTest
  @EnumSource(
      value = Operation.class,
      names = {"LT", "LT_EQ", "GT", "GT_EQ", "EQ", "NOT_EQ", "STARTS_WITH", "NOT_STARTS_WITH"})
  void referenceComparedToLiteralIsClassicPredicate(Operation op) {
    BooleanExpression expr = Expressions.predicate(op, ref("x"), lit(5));

    assertThat(expr).isInstanceOf(UnboundPredicate.class);
    assertThat(expr).hasToString(Expressions.predicate(op, "x", 5).toString());
  }

  @ParameterizedTest
  @CsvSource({"LT,GT", "LT_EQ,GT_EQ", "GT,LT", "GT_EQ,LT_EQ", "EQ,EQ", "NOT_EQ,NOT_EQ"})
  void literalOnLeftFlipsOperation(Operation op, Operation flipped) {
    BooleanExpression expr = Expressions.predicate(op, lit(5), ref("x"));

    assertThat(expr).isInstanceOf(UnboundPredicate.class);
    assertThat(expr).hasToString(Expressions.predicate(flipped, "x", 5).toString());
  }

  @Test
  void startsWithLiteralOnLeftIsComparison() {
    BooleanExpression expr = Expressions.predicate(Operation.STARTS_WITH, lit("abc"), ref("x"));

    assertThat(expr).isInstanceOf(UnboundComparison.class);
    assertThat(expr.op()).isEqualTo(Operation.STARTS_WITH);
  }

  @ParameterizedTest
  @EnumSource(
      value = Operation.class,
      names = {"LT", "LT_EQ", "GT", "GT_EQ", "EQ", "NOT_EQ", "STARTS_WITH", "NOT_STARTS_WITH"})
  void twoReferencesAreComparison(Operation op) {
    BooleanExpression expr = Expressions.predicate(op, ref("x"), ref("y"));

    assertThat(expr).isInstanceOf(UnboundComparison.class);
    assertThat(expr.op()).isEqualTo(op);
  }

  @Test
  void literalPairIsComparison() {
    assertThat(Expressions.predicate(Operation.LT, lit(1), lit(2)))
        .isInstanceOf(UnboundComparison.class);
  }

  @Test
  void functionCallComparedToLiteralIsPredicateOverCall() {
    UnboundValueExpression<Object, ?> call = Expressions.apply(FN, ref("x"));

    BooleanExpression expr = Expressions.predicate(Operation.EQ, call, lit(5));

    assertThat(expr).isInstanceOf(UnboundPredicate.class);
    assertThat(((UnboundPredicate<?>) expr).child()).isSameAs(call);
    assertThat(((UnboundPredicate<?>) expr).literal().value()).isEqualTo(5);
  }

  @Test
  void unaryOverloadTestsFunctionCall() {
    UnboundValueExpression<Object, ?> call = Expressions.apply(FN, ref("x"));

    UnboundPredicate<Object> expr = Expressions.predicate(Operation.IS_NULL, call);

    assertThat(expr.op()).isEqualTo(Operation.IS_NULL);
    assertThat(expr.child()).isSameAs(call);
  }

  @Test
  void unaryOverloadRejectsComparisonOperation() {
    UnboundValueExpression<Object, ?> call = Expressions.apply(FN, ref("x"));

    assertThatThrownBy(() -> Expressions.predicate(Operation.EQ, call))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Cannot create EQ predicate without a value");
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void nanLiteralIsRejected(boolean literalOnLeft) {
    ThrowingCallable call =
        literalOnLeft
            ? () -> Expressions.predicate(Operation.LT, Literal.of(Double.NaN), ref("x"))
            : () -> Expressions.predicate(Operation.LT, ref("x"), Literal.of(Double.NaN));

    assertThatThrownBy(call)
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Invalid expression literal: NaN, use isNaN or notNaN instead");
  }

  @Test
  void unaryOperationIsRejectedForTwoValues() {
    assertThatThrownBy(() -> Expressions.predicate(Operation.IS_NULL, ref("x"), ref("y")))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Cannot create IS_NULL comparison");
  }

  @Test
  void unaryOperationIsRejectedForLiteral() {
    assertThatThrownBy(() -> Expressions.predicate(Operation.IS_NULL, ref("x"), lit(5)))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Cannot create IS_NULL comparison");
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void nullOperandIsRejected(boolean nullOnLeft) {
    ValueExpression missing = null;
    ValueExpression present = ref("x");
    ThrowingCallable call =
        nullOnLeft
            ? () -> Expressions.predicate(Operation.LT, missing, present)
            : () -> Expressions.predicate(Operation.LT, present, missing);

    assertThatThrownBy(call)
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Invalid %s expression: null", nullOnLeft ? "left" : "right");
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void boundOperandIsRejected(boolean boundOnLeft) {
    Schema schema = new Schema(optional(1, "x", Types.IntegerType.get()));
    BoundReference<Object> bound = Expressions.ref("x").bind(schema.asStruct(), true);
    ThrowingCallable call =
        boundOnLeft
            ? () -> Expressions.predicate(Operation.LT, bound, ref("y"))
            : () -> Expressions.predicate(Operation.LT, ref("y"), bound);

    assertThatThrownBy(call)
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage(
            "Invalid %s expression, already bound: %s", boundOnLeft ? "left" : "right", bound);
  }

  @Test
  void setOperationIsRejectedWithSingleValue() {
    UnboundValueExpression<Object, ?> call = Expressions.apply(FN, ref("x"));

    assertThatThrownBy(() -> Expressions.predicate(Operation.EQ, call, List.of(1, 2)))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Cannot create EQ predicate with a set of values");
  }

  @Test
  void setPredicateRejectsNullValues() {
    UnboundValueExpression<Object, ?> call = Expressions.apply(FN, ref("x"));

    assertThatThrownBy(() -> Expressions.predicate(Operation.IN, call, (Iterable<Object>) null))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Invalid values for IN predicate: null");
  }

  @Test
  void setPredicateTestsFunctionCall() {
    UnboundValueExpression<Object, ?> call = Expressions.apply(FN, ref("x"));

    UnboundPredicate<Object> expr = Expressions.predicate(Operation.NOT_IN, call, List.of(1, 2));

    assertThat(expr.op()).isEqualTo(Operation.NOT_IN);
    assertThat(expr.child()).isSameAs(call);
    assertThat(expr.literals()).extracting(Literal::value).containsExactly(1, 2);
  }
}
