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
import org.apache.iceberg.TestHelpers.Row;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.expressions.Expression.Operation;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

class TestComparisonBinding {
  private static final Schema SCHEMA =
      new Schema(
          optional(1, "i", Types.IntegerType.get()),
          optional(2, "l", Types.LongType.get()),
          optional(3, "f", Types.FloatType.get()),
          optional(4, "d", Types.DoubleType.get()),
          optional(5, "s", Types.StringType.get()),
          optional(6, "dec2", Types.DecimalType.of(9, 2)),
          optional(7, "dec3", Types.DecimalType.of(18, 2)),
          optional(8, "geom", Types.GeometryType.crs84()),
          optional(9, "geog", Types.GeographyType.crs84()));

  @Test
  void bindingResolvesBothOperands() {
    BoundComparison bound =
        (BoundComparison)
            Binder.bind(
                SCHEMA.asStruct(),
                Expressions.predicate(Operation.LT, Expressions.ref("i"), Expressions.ref("l")),
                true);

    assertThat(bound.left()).isInstanceOf(BoundReference.class);
    assertThat(((BoundReference<?>) bound.left()).fieldId()).isEqualTo(1);
    assertThat(bound.right()).isInstanceOf(BoundReference.class);
    assertThat(((BoundReference<?>) bound.right()).fieldId()).isEqualTo(2);
  }

  @ParameterizedTest
  @MethodSource("promotableFields")
  void bindingAlignsTypesWhenPromotionApplies(String left, String right) {
    Expression expr =
        Expressions.predicate(Operation.EQ, Expressions.ref(left), Expressions.ref(right));

    assertThat(Binder.bind(SCHEMA.asStruct(), expr, true)).isInstanceOf(BoundComparison.class);
  }

  private static Stream<Arguments> promotableFields() {
    return Stream.of(
        Arguments.of("i", "l"),
        Arguments.of("l", "i"),
        Arguments.of("f", "d"),
        Arguments.of("d", "f"),
        Arguments.of("dec2", "dec3"),
        Arguments.of("dec3", "dec2"));
  }

  @Test
  void bindingRejectsTypesWithoutPromotion() {
    Expression expr =
        Expressions.predicate(Operation.LT, Expressions.ref("i"), Expressions.ref("d"));

    assertThatThrownBy(() -> Binder.bind(SCHEMA.asStruct(), expr, true))
        .isInstanceOf(ValidationException.class)
        .hasMessage("Cannot compare int and double");
  }

  @ParameterizedTest
  @ValueSource(strings = {"geom", "geog"})
  void bindingRejectsTypesWithoutOrder(String field) {
    Type type = SCHEMA.findType(field);
    Expression expr =
        Expressions.predicate(Operation.EQ, Expressions.ref(field), Expressions.ref(field));

    assertThatThrownBy(() -> Binder.bind(SCHEMA.asStruct(), expr, true))
        .isInstanceOf(ValidationException.class)
        .hasMessage("Cannot compare %s and %s: no order is defined for %s", type, type, type);
  }

  @Test
  void bindingRejectsStartsWithOnNonStringOperand() {
    Expression expr =
        Expressions.predicate(Operation.STARTS_WITH, Expressions.ref("i"), Expressions.ref("s"));

    assertThatThrownBy(() -> Binder.bind(SCHEMA.asStruct(), expr, true))
        .isInstanceOf(ValidationException.class)
        .hasMessage("Operation STARTS_WITH requires string operands, but found int and string");
  }

  @Test
  void bindingRejectsStringLiteralStartsWithOnNonStringOperand() {
    Expression expr =
        Expressions.predicate(Operation.STARTS_WITH, Expressions.lit("abc"), Expressions.ref("i"));

    assertThatThrownBy(() -> Binder.bind(SCHEMA.asStruct(), expr, true))
        .isInstanceOf(ValidationException.class)
        .hasMessage("Operation STARTS_WITH requires string operands, but found string and int");
  }

  @Test
  void bindingRejectsAnAlreadyBoundComparison() {
    Expression bound =
        Binder.bind(
            SCHEMA.asStruct(),
            Expressions.predicate(Operation.LT, Expressions.ref("i"), Expressions.ref("l")),
            true);

    assertThatThrownBy(() -> Binder.bind(SCHEMA.asStruct(), bound, true))
        .isInstanceOf(IllegalStateException.class)
        .hasMessage("Found already bound comparison: %s", bound);
  }

  @Test
  void literalPairBindsToComparison() {
    Expression bound =
        Binder.bind(
            SCHEMA.asStruct(),
            Expressions.predicate(Operation.EQ, Expressions.lit(1), Expressions.lit(1)),
            true);

    assertThat(bound).isInstanceOf(BoundComparison.class);
    assertThat(((BoundComparison) bound).eval(Row.of())).isTrue();
  }

  @Test
  void literalPairConvertsEitherSide() {
    Literal<?> date = Literal.of("2022-08-14").to(Types.DateType.get());
    Expression dateFirst = Expressions.predicate(Operation.EQ, date, Expressions.lit("2022-08-14"));
    Expression stringFirst =
        Expressions.predicate(Operation.EQ, Expressions.lit("2022-08-14"), date);

    assertThat(((BoundComparison) Binder.bind(SCHEMA.asStruct(), dateFirst, true)).eval(Row.of()))
        .isTrue();
    assertThat(((BoundComparison) Binder.bind(SCHEMA.asStruct(), stringFirst, true)).eval(Row.of()))
        .isTrue();
  }

  @Test
  void literalPairWithoutCommonTypeFailsToBind() {
    Expression expr =
        Expressions.predicate(Operation.EQ, Expressions.lit(1L), Expressions.lit("abc"));

    assertThatThrownBy(() -> Binder.bind(SCHEMA.asStruct(), expr, true))
        .isInstanceOf(ValidationException.class)
        .hasMessage("Cannot compare long and string");
  }

  @Test
  void boundComparisonHasNoSingleReference() {
    BoundComparison bound =
        (BoundComparison)
            Binder.bind(
                SCHEMA.asStruct(),
                Expressions.predicate(Operation.LT, Expressions.ref("i"), Expressions.ref("l")),
                true);

    assertThatThrownBy(bound::ref)
        .isInstanceOf(UnsupportedOperationException.class)
        .hasMessage("Comparison has no single reference: %s", bound);
  }

  @ParameterizedTest
  @EnumSource(
      value = Operation.class,
      names = {"LT", "LT_EQ", "GT", "GT_EQ", "EQ", "NOT_EQ"})
  void swappedOperandsAreEquivalentOnlyForEqualityOperations(Operation op) {
    Expression forward =
        Binder.bind(
            SCHEMA.asStruct(),
            Expressions.predicate(op, Expressions.ref("i"), Expressions.ref("l")),
            true);
    Expression swapped =
        Binder.bind(
            SCHEMA.asStruct(),
            Expressions.predicate(op, Expressions.ref("l"), Expressions.ref("i")),
            true);

    boolean expected = op == Operation.EQ || op == Operation.NOT_EQ;
    assertThat(forward.isEquivalentTo(swapped)).isEqualTo(expected);
  }
}
