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
import org.apache.iceberg.TestHelpers.RoundTripSerializer;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.transforms.Transform;
import org.apache.iceberg.transforms.Transforms;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

class TestIcebergFunctions {
  private static final Schema SCHEMA =
      new Schema(
          Types.NestedField.optional(1, "number", Types.IntegerType.get()),
          Types.NestedField.optional(2, "date", Types.DateType.get()),
          Types.NestedField.optional(3, "ts", Types.TimestampType.withoutZone()),
          Types.NestedField.optional(4, "dec", Types.DecimalType.of(9, 0)));

  private static FunctionReference builtin(String name) {
    return Expressions.function("iceberg_functions", name);
  }

  private static BoundReference<?> bound(String name) {
    return Expressions.ref(name).bind(SCHEMA, true, IcebergFunctions.INSTANCE);
  }

  private static Stream<Arguments> transforms() {
    return Stream.of(
        Arguments.of(
            "identity", List.of(bound("number")), List.of(123), Types.IntegerType.get(), 123),
        Arguments.of("year", List.of(bound("date")), List.of(365), Types.IntegerType.get(), 1),
        Arguments.of("month", List.of(bound("date")), List.of(365), Types.IntegerType.get(), 12),
        Arguments.of("day", List.of(bound("date")), List.of(365), Types.DateType.get(), 365),
        Arguments.of(
            "hour", List.of(bound("ts")), List.of(7_200_000_000L), Types.IntegerType.get(), 2),
        Arguments.of(
            "bucket",
            List.of(Expressions.lit(10), bound("number")),
            List.of(10, 123),
            Types.IntegerType.get(),
            4),
        Arguments.of(
            "truncate",
            List.of(Expressions.lit(10), bound("number")),
            List.of(10, 123),
            Types.IntegerType.get(),
            120));
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("transforms")
  void builtInTransformHasResultType(
      String name, List<Expression> args, List<Object> values, Type type, Object expected) {
    assertThat(IcebergFunctions.INSTANCE.bind(builtin(name), args).resultType()).isEqualTo(type);
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("transforms")
  void builtInTransformIsDeterministic(
      String name, List<Expression> args, List<Object> values, Type type, Object expected) {
    assertThat(IcebergFunctions.INSTANCE.bind(builtin(name), args).isDeterministic()).isTrue();
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("transforms")
  void builtInTransformEvaluatesArgumentValues(
      String name, List<Expression> args, List<Object> values, Type type, Object expected) {
    assertThat(IcebergFunctions.INSTANCE.bind(builtin(name), args).eval(values))
        .isEqualTo(expected);
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("transforms")
  void builtInTransformOfNullIsNull(
      String name, List<Expression> args, List<Object> values, Type type, Object expected) {
    List<Object> nullSource = Lists.newArrayList(values);
    nullSource.set(nullSource.size() - 1, null);

    assertThat(IcebergFunctions.INSTANCE.bind(builtin(name), args).eval(nullSource)).isNull();
  }

  @Test
  void transformAcceptsLongWidth() {
    BoundFunction<?> function =
        IcebergFunctions.INSTANCE.bind(
            builtin("truncate"), List.of(Expressions.lit(10L), Expressions.lit(123)));

    assertThat(function.eval(List.of(10L, 123))).isEqualTo(120);
  }

  @Test
  void truncateAlignsNegativeScaleDecimal() {
    BigDecimal value = new BigDecimal("1E+3");
    BoundFunction<?> function =
        IcebergFunctions.INSTANCE.bind(
            builtin("truncate"), List.of(Expressions.lit(10), Expressions.lit(value)));

    assertThat(function.eval(List.of(10, value))).isEqualTo(new BigDecimal("1000"));
  }

  @Test
  void bucketAlignsNegativeScaleDecimal() {
    BigDecimal value = new BigDecimal("1E+3");
    BigDecimal aligned = new BigDecimal("1000");
    BoundFunction<?> function =
        IcebergFunctions.INSTANCE.bind(
            builtin("bucket"), List.of(Expressions.lit(16), Expressions.lit(value)));
    BoundFunction<?> alignedFunction =
        IcebergFunctions.INSTANCE.bind(
            builtin("bucket"), List.of(Expressions.lit(16), Expressions.lit(aligned)));

    assertThat(function.eval(List.of(16, value)))
        .isEqualTo(alignedFunction.eval(List.of(16, aligned)));
  }

  @Test
  void classicPredicateBindingKeepsDecimalScale() {
    BigDecimal value = new BigDecimal("1E+3");
    BoundPredicate<?> bound =
        (BoundPredicate<?>) Expressions.equal("dec", value).bind(SCHEMA.asStruct(), true);

    assertThat(bound.asLiteralPredicate().literal().value()).isEqualTo(value);
  }

  private static Stream<Arguments> ifElseBranches() {
    return Stream.of(
        Arguments.of(Expressions.lit(1), Expressions.lit(2L), Types.LongType.get()),
        Arguments.of(Expressions.lit(1.0), Expressions.lit(2.0F), Types.DoubleType.get()),
        Arguments.of(
            Expressions.lit(new BigDecimal("1.2")),
            Expressions.lit(new BigDecimal("123.4")),
            Types.DecimalType.of(4, 1)));
  }

  @ParameterizedTest
  @MethodSource("ifElseBranches")
  void ifElseResultTypeIsPromotedBranchType(
      Literal<?> trueBranch, Literal<?> falseBranch, Type expected) {
    BoundFunction<?> function =
        IcebergFunctions.INSTANCE.bind(
            builtin("if_else"), List.of(Expressions.alwaysTrue(), trueBranch, falseBranch));

    assertThat(function.resultType()).isEqualTo(expected);
  }

  @Test
  void ifElseIsNotEvaluatedFromArgumentValues() {
    BoundFunction<?> function =
        IcebergFunctions.INSTANCE.bind(
            builtin("if_else"),
            List.of(Expressions.alwaysTrue(), Expressions.lit(1), Expressions.lit(2)));

    assertThatThrownBy(() -> function.eval(List.of(true, 1, 2)))
        .isInstanceOf(UnsupportedOperationException.class)
        .hasMessage(
            "Cannot evaluate if_else from argument values: only the selected branch is evaluated");
  }

  @Test
  void ifElseRejectsIncompatibleBranches() {
    assertThatThrownBy(
            () ->
                IcebergFunctions.INSTANCE.bind(
                    builtin("if_else"),
                    List.of(Expressions.alwaysTrue(), Expressions.lit(1), Expressions.lit("x"))))
        .isInstanceOf(ValidationException.class)
        .hasMessage("Cannot align function argument types: int and string");
  }

  @Test
  void ifElseRequiresPredicate() {
    assertThatThrownBy(
            () ->
                IcebergFunctions.INSTANCE.bind(
                    builtin("if_else"),
                    List.of(Expressions.lit(true), Expressions.lit(1), Expressions.lit(2))))
        .isInstanceOf(ValidationException.class)
        .hasMessage("Invalid predicate argument for function: iceberg_functions.if_else");
  }

  @ParameterizedTest
  @ValueSource(strings = {"unknown", "void", "extract", "bucket[16]"})
  void unknownFunctionFailsToBind(String name) {
    assertThatThrownBy(() -> IcebergFunctions.INSTANCE.bind(builtin(name), List.of()))
        .isInstanceOf(ValidationException.class)
        .hasMessage("Unknown function: iceberg_functions.%s", name);
  }

  private static Stream<Arguments> arities() {
    return Stream.of(
        Arguments.of("identity", 1),
        Arguments.of("year", 1),
        Arguments.of("month", 1),
        Arguments.of("day", 1),
        Arguments.of("hour", 1),
        Arguments.of("bucket", 2),
        Arguments.of("truncate", 2),
        Arguments.of("if_else", 3));
  }

  @ParameterizedTest
  @MethodSource("arities")
  void wrongArgumentCountFailsToBind(String name, int arity) {
    assertThatThrownBy(() -> IcebergFunctions.INSTANCE.bind(builtin(name), List.of()))
        .isInstanceOf(ValidationException.class)
        .hasMessage(
            "Invalid number of arguments for iceberg_functions.%s: expected %s, got 0",
            name, arity);
  }

  private static Stream<Arguments> invalidWidths() {
    return Stream.of("bucket", "truncate")
        .flatMap(
            name ->
                Stream.of(
                        Expressions.lit(0),
                        Expressions.lit(-1),
                        Expressions.lit(0L),
                        Expressions.lit(1L + Integer.MAX_VALUE),
                        Expressions.lit("1"),
                        Expressions.lit(1.0),
                        bound("number"))
                    .map(width -> Arguments.of(name, width)));
  }

  @ParameterizedTest
  @MethodSource("invalidWidths")
  void invalidWidthFailsToBind(String name, Expression width) {
    assertThatThrownBy(
            () -> IcebergFunctions.INSTANCE.bind(builtin(name), List.of(width, Expressions.lit(2))))
        .isInstanceOf(ValidationException.class)
        .hasMessage("Invalid width for function iceberg_functions.%s: %s", name, width);
  }

  @Test
  void transformRejectsInvalidSourceType() {
    assertThatThrownBy(
            () -> IcebergFunctions.INSTANCE.bind(builtin("year"), List.of(Expressions.lit(12))))
        .isInstanceOf(ValidationException.class)
        .hasMessage("Cannot apply iceberg_functions.year to int");
  }

  @Test
  void builtInBinderDoesNotResolveOtherCatalogs() {
    assertThat(IcebergFunctions.INSTANCE.bind(Expressions.function(null, "f"), List.of())).isNull();
    assertThat(IcebergFunctions.INSTANCE.bind(Expressions.function("other", "f"), List.of()))
        .isNull();
  }

  @Test
  void builtInFunctionsRejectNamespace() {
    assertThatThrownBy(
            () ->
                IcebergFunctions.INSTANCE.bind(
                    Expressions.function("iceberg_functions", "ns", "year"),
                    List.of(Expressions.lit(1))))
        .isInstanceOf(ValidationException.class)
        .hasMessage("Unknown function: iceberg_functions.ns.year");
  }

  private static Stream<Arguments> serializersAndFunctions() {
    BoundFunction<?> ifElse =
        IcebergFunctions.INSTANCE.bind(
            builtin("if_else"),
            List.of(Expressions.alwaysTrue(), Expressions.lit(1), Expressions.lit(2L)));
    BoundFunction<?> truncate =
        IcebergFunctions.INSTANCE.bind(
            builtin("truncate"), List.of(Expressions.lit(10), Expressions.lit(123)));
    return TestHelpers.<BoundFunction<?>>serializers()
        .flatMap(
            serializer ->
                Stream.of(
                    Arguments.of(serializer.get()[0], ifElse),
                    Arguments.of(serializer.get()[0], truncate)));
  }

  @ParameterizedTest
  @MethodSource("serializersAndFunctions")
  void builtInFunctionSerializes(
      RoundTripSerializer<BoundFunction<?>> serializer, BoundFunction<?> function)
      throws Exception {
    BoundFunction<?> copy = serializer.apply(function);

    assertThat(copy).isInstanceOf(function.getClass());
    assertThat(copy.resultType()).isEqualTo(function.resultType());
  }

  @ParameterizedTest
  @MethodSource("org.apache.iceberg.TestHelpers#serializers")
  void transformFunctionEvaluatesAfterSerialization(
      RoundTripSerializer<BoundFunction<?>> serializer) throws Exception {
    BoundFunction<?> function =
        IcebergFunctions.INSTANCE.bind(
            builtin("truncate"), List.of(Expressions.lit(10), Expressions.lit(123)));

    assertThat(serializer.apply(function).eval(List.of(10, 123))).isEqualTo(120);
  }

  @ParameterizedTest
  @ValueSource(strings = {"bucket", "truncate"})
  void widthTransformReportsSpecFunctionName(String name) {
    UnboundTransform<Integer, ?> unbound =
        new UnboundTransform<>(Expressions.ref(1), widthTransform(name));
    BoundTransform<Integer, ?> bound = unbound.bind(SCHEMA, true, IcebergFunctions.INSTANCE);

    assertThat(unbound.function()).isEqualTo(builtin(name));
    assertThat(bound.function()).isEqualTo(builtin(name));
  }

  @ParameterizedTest
  @ValueSource(strings = {"bucket", "truncate"})
  void widthTransformArgumentsStartWithWidth(String name) {
    UnboundTransform<Integer, ?> unbound =
        new UnboundTransform<>(Expressions.ref(1), widthTransform(name));
    BoundTransform<Integer, ?> bound = unbound.bind(SCHEMA, true, IcebergFunctions.INSTANCE);

    assertThat(unbound.arguments()).hasSize(2);
    assertThat(((Literal<?>) unbound.arguments().get(0)).value()).isEqualTo(16);
    assertThat(bound.arguments()).hasSize(2);
    assertThat(((Literal<?>) bound.arguments().get(0)).value()).isEqualTo(16);
  }

  private static Transform<Integer, ?> widthTransform(String name) {
    return name.equals("bucket") ? Transforms.bucket(16) : Transforms.truncate(16);
  }

  @Test
  void unaryTransformHasOnlyReferenceArgument() {
    UnboundTransform<Integer, Integer> unbound =
        new UnboundTransform<>(Expressions.ref(2), Transforms.year());
    BoundTransform<Integer, Integer> bound = unbound.bind(SCHEMA, true, IcebergFunctions.INSTANCE);

    assertThat(unbound.arguments())
        .singleElement()
        .isInstanceOfSatisfying(IdReference.class, ref -> assertThat(ref.fieldId()).isEqualTo(2));
    assertThat(bound.arguments()).containsExactly(bound.ref());
  }
}
