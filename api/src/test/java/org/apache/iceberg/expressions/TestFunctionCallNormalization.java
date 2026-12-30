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

import java.util.stream.Stream;
import org.apache.iceberg.Schema;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

class TestFunctionCallNormalization {
  @ParameterizedTest
  @ValueSource(strings = {"iceberg_functions", "ICEBERG_FUNCTIONS", "Iceberg_Functions"})
  void catalogNameMatchesCaseInsensitively(String catalog) {
    UnboundValueExpression<Object, ?> expr =
        Expressions.apply(
            Expressions.function(catalog, "bucket"), Expressions.lit(16), Expressions.ref("x"));

    assertThat(expr).isInstanceOf(UnboundTransform.class);
  }

  @ParameterizedTest
  @ValueSource(strings = {"identity", "year", "month", "day", "hour", "DAY", "Identity"})
  void specTransformNamesAreNormalized(String name) {
    UnboundValueExpression<Object, ?> expr =
        Expressions.apply(Expressions.function("iceberg_functions", name), Expressions.ref("x"));

    assertThat(expr).isInstanceOf(UnboundTransform.class);
  }

  @ParameterizedTest
  @MethodSource("notNormalizedCalls")
  void nonSpecTransformCallsStayFunctionCalls(String catalog, String name, Expression[] arguments) {
    UnboundValueExpression<Object, ?> expr =
        Expressions.apply(Expressions.function(catalog, name), arguments);

    assertThat(expr).isInstanceOf(UnboundApplyFunction.class);
  }

  private static Stream<Arguments> notNormalizedCalls() {
    Expression ref = Expressions.ref("x");
    return Stream.of(
        Arguments.of("iceberg_functions", "void", new Expression[] {ref}),
        Arguments.of("iceberg_functions", "bucket[16]", new Expression[] {ref}),
        Arguments.of("iceberg_functions", "truncate[4]", new Expression[] {ref}),
        Arguments.of(
            "iceberg_functions",
            "extract",
            new Expression[] {ref, Expressions.lit("$.a"), Expressions.lit("long")}),
        Arguments.of("iceberg_functions", "bucket", new Expression[] {ref}),
        Arguments.of("iceberg_functions", "day", new Expression[] {Expressions.lit(5)}),
        Arguments.of("other_catalog", "identity", new Expression[] {ref}),
        Arguments.of(
            "iceberg_functions", "bucket", new Expression[] {Expressions.lit(1L << 40), ref}));
  }

  @ParameterizedTest
  @ValueSource(longs = {16L, Integer.MAX_VALUE})
  void longWidthInIntRangeIsTransformWidth(long width) {
    UnboundValueExpression<Object, ?> expr =
        Expressions.apply(
            Expressions.function("iceberg_functions", "bucket"),
            Expressions.lit(width),
            Expressions.ref("x"));

    assertThat(expr).isInstanceOf(UnboundTransform.class);
  }

  @ParameterizedTest
  @MethodSource("nonPositiveWidths")
  void nonPositiveWidthIsNotNormalized(Expression width) {
    UnboundValueExpression<Object, ?> expr =
        Expressions.apply(
            Expressions.function("iceberg_functions", "truncate"), width, Expressions.ref("x"));

    assertThat(expr).isInstanceOf(UnboundApplyFunction.class);
  }

  @ParameterizedTest
  @MethodSource("nonPositiveWidths")
  void nonPositiveWidthFailsToBind(Expression width) {
    Schema schema = new Schema(optional(1, "x", Types.IntegerType.get()));
    Expression expr =
        Expressions.predicate(
            Expression.Operation.EQ,
            Expressions.apply(
                Expressions.function("iceberg_functions", "bucket"), width, Expressions.ref("x")),
            Expressions.lit(5));

    assertThatThrownBy(
            () -> Binder.bind(schema.asStruct(), expr, true, (function, arguments) -> null))
        .isInstanceOf(ValidationException.class)
        .hasMessage("Invalid width for function iceberg_functions.bucket: %s", width);
  }

  private static Stream<Arguments> nonPositiveWidths() {
    return Stream.of(
        Arguments.of(Expressions.lit(0)),
        Arguments.of(Expressions.lit(-1)),
        Arguments.of(Expressions.lit(0L)),
        Arguments.of(Expressions.lit(-1L)));
  }
}
