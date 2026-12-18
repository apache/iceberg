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
import org.apache.iceberg.Schema;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.transforms.Transforms;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;

class TestFunctionCallBinding {
  private static final Schema SCHEMA =
      new Schema(
          Types.NestedField.optional(1, "number", Types.IntegerType.get()),
          Types.NestedField.optional(2, "date", Types.DateType.get()));

  private static final FunctionReference IF_ELSE =
      Expressions.function("iceberg_functions", "if_else");
  private static final FunctionBinder UNRESOLVED = (function, args) -> null;

  @Test
  void builtInFunctionsBypassCustomBinder() {
    FunctionBinder binder =
        (function, args) -> {
          throw new AssertionError("Custom binder called");
        };
    UnboundValueExpression<?, ?> call =
        Expressions.apply(
            IF_ELSE, Expressions.isNull("number"), Expressions.lit(1), Expressions.lit(2));

    assertThat(call.bind(SCHEMA, true, binder).type()).isEqualTo(Types.IntegerType.get());
  }

  @Test
  void predicateArgumentIsBound() {
    UnboundValueExpression<?, ?> call =
        Expressions.apply(
            IF_ELSE,
            Expressions.and(
                Expressions.greaterThan("number", 0), Expressions.lessThan("number", 10)),
            Expressions.lit(1),
            Expressions.lit(2));

    BoundApply<?> bound = (BoundApply<?>) call.bind(SCHEMA, true, UNRESOLVED);

    assertThat(bound.arguments().get(0)).isInstanceOf(And.class);
    assertThat(Binder.isBound(bound.arguments().get(0))).isTrue();
  }

  @Test
  void partiallyBoundPredicateArgumentIsRejected() {
    Expression mixed =
        Expressions.and(
            Expressions.greaterThan("number", 0).bind(SCHEMA, true, IcebergFunctions.INSTANCE),
            Expressions.lessThan("number", 10));

    assertThatThrownBy(
            () -> Expressions.apply(IF_ELSE, mixed, Expressions.lit(1), Expressions.lit(2)))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Found partially bound expression");
  }

  @Test
  void boundPredicateArgumentIsRejected() {
    Expression bound = Expressions.isNull("number").bind(SCHEMA, true, IcebergFunctions.INSTANCE);

    assertThatThrownBy(
            () -> Expressions.apply(IF_ELSE, bound, Expressions.lit(1), Expressions.lit(2)))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Invalid argument, already bound: %s", bound);
  }

  @Test
  void boundValueArgumentIsRejected() {
    BoundReference<?> bound = Expressions.ref("number").bind(SCHEMA, true, UNRESOLVED);

    assertThatThrownBy(
            () ->
                Expressions.apply(
                    Expressions.function("iceberg_functions", "bucket"),
                    Expressions.lit(16),
                    bound))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Invalid argument, already bound: %s", bound);
  }

  @Test
  void unresolvedFunctionFailsToBind() {
    UnboundValueExpression<?, ?> call = Expressions.apply(Expressions.function(null, "missing"));

    assertThatThrownBy(() -> call.bind(SCHEMA, true, UNRESOLVED))
        .isInstanceOf(ValidationException.class)
        .hasMessage("Cannot resolve function: missing");
  }

  @Test
  void customBinderResolvesOtherCatalogs() {
    UnboundValueExpression<?, ?> call =
        Expressions.apply(Expressions.function("custom", "f"), Expressions.lit(1));
    BoundFunction<Integer> result = () -> Types.IntegerType.get();
    BoundValueExpression<?> bound =
        call.bind(
            SCHEMA,
            true,
            (function, args) -> {
              assertThat(function).isEqualTo(Expressions.function("custom", "f"));
              assertThat(args).hasSize(1);
              return result;
            });

    assertThat(bound.type()).isEqualTo(Types.IntegerType.get());
  }

  @Test
  void functionWithoutCatalogUsesCustomBinder() {
    UnboundValueExpression<?, ?> call = Expressions.apply(Expressions.function(null, "f"));
    BoundFunction<Long> result = () -> Types.LongType.get();

    assertThat(call.bind(SCHEMA, true, (function, args) -> result).type())
        .isEqualTo(Types.LongType.get());
  }

  @Test
  void transformBindsNestedFunctionCall() {
    UnboundValueExpression<?, ?> nested =
        Expressions.apply(
            Expressions.function("iceberg_functions", "identity"), Expressions.lit(123));
    UnboundValueExpression<?, ?> outer =
        Expressions.apply(
            Expressions.function("iceberg_functions", "truncate"), Expressions.lit(10), nested);

    BoundApply<?> bound = (BoundApply<?>) outer.bind(SCHEMA, true, IcebergFunctions.INSTANCE);

    assertThat(bound.type()).isEqualTo(Types.IntegerType.get());
    assertThat(bound.arguments().get(1)).isInstanceOf(BoundApplyFunction.class);
  }

  @Test
  void transformOverIdReferenceBindsToField() {
    UnboundTransform<Integer, ?> unbound =
        new UnboundTransform<>(Expressions.ref(1), Transforms.bucket(16));

    BoundTransform<Integer, ?> bound = unbound.bind(SCHEMA, true, IcebergFunctions.INSTANCE);

    assertThat(bound.ref().fieldId()).isEqualTo(1);
  }

  @Test
  void transformOverIdReferenceRejectsInvalidSourceType() {
    UnboundTransform<Integer, Integer> unbound =
        new UnboundTransform<>(Expressions.ref(1), Transforms.year());

    assertThatThrownBy(() -> unbound.bind(SCHEMA, true, IcebergFunctions.INSTANCE))
        .isInstanceOf(ValidationException.class)
        .hasMessage("Cannot bind: year cannot transform int values from 'number'");
  }

  @Test
  void callsWithEqualReferenceAndArgumentsAreEquivalent() {
    BoundFunction<Integer> function = () -> Types.IntegerType.get();
    Literal<Integer> arg = Expressions.lit(1);
    BoundApplyFunction<Integer> first =
        new BoundApplyFunction<>(Expressions.function("cat", "f"), function, List.of(arg));
    BoundApplyFunction<Integer> second =
        new BoundApplyFunction<>(Expressions.function("cat", "f"), function, List.of(arg));

    assertThat(first.isEquivalentTo(second)).isTrue();
  }

  @Test
  void callsWithDifferentArgumentCountsAreNotEquivalent() {
    FunctionReference ref = Expressions.function(null, "f");
    BoundFunction<Integer> function = () -> Types.IntegerType.get();
    Literal<Integer> argument = Expressions.lit(1);
    BoundApplyFunction<Integer> one = new BoundApplyFunction<>(ref, function, List.of(argument));
    BoundApplyFunction<Integer> two =
        new BoundApplyFunction<>(ref, function, List.of(argument, Expressions.lit(2)));

    assertThat(one.isEquivalentTo(two)).isFalse();
  }
}
