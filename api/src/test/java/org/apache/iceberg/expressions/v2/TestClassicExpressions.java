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
import static org.apache.iceberg.expressions.v2.Expressions.day;
import static org.apache.iceberg.expressions.v2.Expressions.equal;
import static org.apache.iceberg.expressions.v2.Expressions.greaterThan;
import static org.apache.iceberg.expressions.v2.Expressions.greaterThanOrEqual;
import static org.apache.iceberg.expressions.v2.Expressions.hour;
import static org.apache.iceberg.expressions.v2.Expressions.identity;
import static org.apache.iceberg.expressions.v2.Expressions.ifElse;
import static org.apache.iceberg.expressions.v2.Expressions.isNaN;
import static org.apache.iceberg.expressions.v2.Expressions.isNull;
import static org.apache.iceberg.expressions.v2.Expressions.lessThan;
import static org.apache.iceberg.expressions.v2.Expressions.lessThanOrEqual;
import static org.apache.iceberg.expressions.v2.Expressions.month;
import static org.apache.iceberg.expressions.v2.Expressions.not;
import static org.apache.iceberg.expressions.v2.Expressions.notEqual;
import static org.apache.iceberg.expressions.v2.Expressions.notNaN;
import static org.apache.iceberg.expressions.v2.Expressions.notNull;
import static org.apache.iceberg.expressions.v2.Expressions.notStartsWith;
import static org.apache.iceberg.expressions.v2.Expressions.or;
import static org.apache.iceberg.expressions.v2.Expressions.predicate;
import static org.apache.iceberg.expressions.v2.Expressions.ref;
import static org.apache.iceberg.expressions.v2.Expressions.startsWith;
import static org.apache.iceberg.expressions.v2.Expressions.truncate;
import static org.apache.iceberg.expressions.v2.Expressions.year;
import static org.apache.iceberg.types.Types.NestedField.optional;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.function.Function;
import java.util.stream.Stream;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.TestHelpers.Row;
import org.apache.iceberg.TestHelpers.TestDataFile;
import org.apache.iceberg.TestHelpers.TestFieldSummary;
import org.apache.iceberg.TestHelpers.TestManifestFile;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.expressions.Evaluator;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.ExpressionUtil;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.expressions.InclusiveMetricsEvaluator;
import org.apache.iceberg.expressions.ManifestEvaluator;
import org.apache.iceberg.expressions.StrictMetricsEvaluator;
import org.apache.iceberg.expressions.UnboundTerm;
import org.apache.iceberg.expressions.v2.Expression.Operation;
import org.apache.iceberg.transforms.Transforms;
import org.apache.iceberg.types.Conversions;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.DateTimeUtil;
import org.apache.iceberg.util.NaNUtil;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

class TestClassicExpressions {
  private static final Schema SCHEMA =
      new Schema(
          optional(1, "id", Types.LongType.get()),
          optional(2, "data", Types.StringType.get()),
          optional(3, "ts", Types.TimestampType.withoutZone()),
          optional(4, "d", Types.DateType.get()),
          optional(5, "f", Types.FloatType.get()),
          optional(6, "x", Types.DoubleType.get()),
          optional(7, "ts_ns", Types.TimestampNanoType.withoutZone()),
          optional(8, "tstz_ns", Types.TimestampNanoType.withZone()),
          optional(9, "u", Types.UUIDType.get()));
  private static final Types.StructType STRUCT = SCHEMA.asStruct();
  private static final Binder BINDER = Binder.of(STRUCT);
  private static final long NANOS = 1_700_000_000_123_456_789L;

  private static Stream<Arguments> semantics() {
    return Stream.of(
            cases("id", Literal.of(5L), Literal.of(6L), null, 4L, 5L, 6L),
            cases(
                "x",
                Literal.of(0.0d),
                Literal.of(5.0d),
                null,
                Double.NaN,
                -0.0d,
                0.0d,
                -1.0d,
                5.0d),
            cases(
                "f",
                Literal.of(-0.0f),
                Literal.of(5.0f),
                null,
                Float.NaN,
                -0.0f,
                0.0f,
                -1.0f,
                5.0f),
            cases("data", Literal.of("ab"), Literal.of("b"), null, "a", "ab", "abc", "b"),
            cases(
                "d",
                Literal.of(Types.DateType.get(), 19358),
                Literal.of(Types.DateType.get(), 19359),
                null,
                19357,
                19358,
                19359),
            cases(
                "ts_ns",
                Literal.of(Types.TimestampNanoType.withoutZone(), NANOS),
                Literal.of(Types.TimestampNanoType.withoutZone(), NANOS + 1),
                null,
                NANOS - 1,
                NANOS,
                NANOS + 1),
            cases(
                "tstz_ns",
                Literal.of(Types.TimestampNanoType.withZone(), NANOS),
                Literal.of(Types.TimestampNanoType.withZone(), NANOS + 1),
                null,
                NANOS - 1,
                NANOS,
                NANOS + 1),
            withValues(Stream.of(isNaN(ref("x")), notNaN(ref("x"))), "x", null, Double.NaN, 0.0d),
            withValues(Stream.of(isNaN(ref("f")), notNaN(ref("f"))), "f", null, Float.NaN, 0.0f),
            withValues(
                Stream.of(
                    startsWith(ref("data"), Literal.of("ab")),
                    notStartsWith(ref("data"), Literal.of("ab"))),
                "data",
                null,
                "a",
                "ab",
                "abc"))
        .flatMap(Function.identity());
  }

  private static Stream<Arguments> cases(
      String column, Literal<?> literal, Literal<?> other, Object... values) {
    NamedReference reference = ref(column);
    return withValues(
        Stream.of(
            equal(reference, literal),
            notEqual(reference, literal),
            lessThan(reference, literal),
            lessThanOrEqual(reference, literal),
            greaterThan(reference, literal),
            greaterThanOrEqual(reference, literal),
            lessThan(literal, reference),
            set(Operation.IN, reference, literal, other),
            set(Operation.NOT_IN, reference, literal, other),
            isNull(reference),
            notNull(reference)),
        column,
        values);
  }

  private static Stream<Arguments> withValues(
      Stream<UnboundPredicate> predicates, String column, Object... values) {
    return predicates
        .flatMap(predicate -> Stream.of(predicate, not(predicate)))
        .flatMap(
            predicate ->
                Arrays.stream(values).map(value -> Arguments.of(predicate, column, value)));
  }

  @ParameterizedTest(name = "{0} on {2}")
  @MethodSource("semantics")
  void rowEvaluatorAgrees(UnboundPredicate predicate, String column, Object value) {
    BoundPredicate bound = BINDER.bind(predicate);
    StructLike row = row(column, value);
    Evaluator evaluator = new Evaluator(STRUCT, ClassicExpressions.toClassic(bound));

    assertThat(evaluator.eval(row)).isEqualTo(bound.test(row));
  }

  @ParameterizedTest(name = "{0} on {2}")
  @MethodSource("semantics")
  void inclusiveMetricsKeepMatchingFiles(UnboundPredicate predicate, String column, Object value) {
    BoundPredicate bound = BINDER.bind(predicate);
    InclusiveMetricsEvaluator evaluator =
        new InclusiveMetricsEvaluator(SCHEMA, ClassicExpressions.toClassic(bound));

    if (bound.test(row(column, value))) {
      assertThat(evaluator.eval(file(column, value))).isTrue();
    }
  }

  @ParameterizedTest(name = "{0} on {2}")
  @MethodSource("semantics")
  void strictMetricsRejectNonMatchingFiles(
      UnboundPredicate predicate, String column, Object value) {
    BoundPredicate bound = BINDER.bind(predicate);
    StrictMetricsEvaluator evaluator =
        new StrictMetricsEvaluator(SCHEMA, ClassicExpressions.toClassic(bound));

    if (!bound.test(row(column, value))) {
      assertThat(evaluator.eval(file(column, value))).isFalse();
    }
  }

  @ParameterizedTest(name = "{0} on {2}")
  @MethodSource("semantics")
  void manifestEvaluatorKeepsMatchingManifests(
      UnboundPredicate predicate, String column, Object value) {
    BoundPredicate bound = BINDER.bind(predicate);
    PartitionSpec spec = PartitionSpec.builderFor(SCHEMA).identity(column).build();
    ManifestEvaluator evaluator =
        ManifestEvaluator.forRowFilter(ClassicExpressions.toClassic(bound), spec, true);

    if (bound.test(row(column, value))) {
      assertThat(evaluator.eval(manifest(column, value))).isTrue();
    }
  }

  private static Stream<Arguments> toClassicForms() {
    return Stream.of(
        Arguments.of(equal(Literal.of(5L), ref("id")), Expressions.equal("id", 5L)),
        Arguments.of(notEqual(Literal.of(5L), ref("id")), Expressions.notEqual("id", 5L)),
        Arguments.of(
            equal(ref("ts_ns"), Literal.of(Types.TimestampNanoType.withoutZone(), NANOS)),
            Expressions.equal("ts_ns", DateTimeUtil.nanosToIsoTimestamp(NANOS))),
        Arguments.of(
            equal(ref("tstz_ns"), Literal.of(Types.TimestampNanoType.withZone(), NANOS)),
            Expressions.equal("tstz_ns", DateTimeUtil.nanosToIsoTimestamptz(NANOS))));
  }

  @ParameterizedTest
  @MethodSource("toClassicForms")
  void toClassic(UnboundPredicate predicate, Expression expected) {
    assertThat(
            ExpressionUtil.equivalent(
                ClassicExpressions.toClassic(BINDER.bind(predicate)), expected, STRUCT, true))
        .isTrue();
  }

  @Test
  void toClassicRejectsForeignBoundPredicate() {
    BoundPredicate foreign =
        new BoundPredicate() {
          @Override
          public boolean test(StructLike row) {
            return true;
          }

          @Override
          public BoundPredicate negate() {
            return this;
          }

          @Override
          public Operation op() {
            return Operation.IS_NULL;
          }

          @Override
          public String toString() {
            return "foreign";
          }
        };

    assertThatThrownBy(() -> ClassicExpressions.toClassic(foreign))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Cannot convert to classic expression: foreign");
  }

  @Test
  void fromClassicBoundNullTestOnStruct() {
    Types.StructType struct =
        Types.StructType.of(
            Types.NestedField.optional(
                20,
                "st",
                Types.StructType.of(Types.NestedField.optional(21, "a", Types.IntegerType.get()))));

    assertThat(
            ClassicExpressions.fromClassic(
                org.apache.iceberg.expressions.Binder.bind(struct, Expressions.isNull("st"), true)))
        .isEqualTo(isNull(ref(20)));
  }

  @Test
  void toClassicUsesSchemaNameAfterCaseInsensitiveBind() {
    Binder binder = Binder.builder(STRUCT).caseSensitive(false).build();

    assertThat(ClassicExpressions.toClassic(binder.bind(equal(ref("ID"), Literal.of(5L)))))
        .hasToString(Expressions.equal("id", 5L).toString());
  }

  private static Stream<Arguments> fromClassicPredicates() {
    return Stream.of(
        Arguments.of(Expressions.alwaysTrue(), alwaysTrue()),
        Arguments.of(Expressions.alwaysFalse(), alwaysFalse()),
        Arguments.of(Expressions.isNull("f"), isNull(ref("f"))),
        Arguments.of(Expressions.notNull("f"), notNull(ref("f"))),
        Arguments.of(Expressions.isNaN("f"), isNaN(ref("f"))),
        Arguments.of(Expressions.notNaN("f"), notNaN(ref("f"))),
        Arguments.of(Expressions.lessThan("id", 5L), lessThan(ref("id"), Literal.of(5L))),
        Arguments.of(
            Expressions.lessThanOrEqual("id", 5L), lessThanOrEqual(ref("id"), Literal.of(5L))),
        Arguments.of(Expressions.greaterThan("id", 5L), greaterThan(ref("id"), Literal.of(5L))),
        Arguments.of(
            Expressions.greaterThanOrEqual("id", 5L),
            greaterThanOrEqual(ref("id"), Literal.of(5L))),
        Arguments.of(Expressions.equal("id", 5L), equal(ref("id"), Literal.of(5L))),
        Arguments.of(Expressions.notEqual("id", 5L), notEqual(ref("id"), Literal.of(5L))),
        Arguments.of(
            Expressions.equal("b", new byte[] {1, 2}),
            equal(ref("b"), Literal.of(ByteBuffer.wrap(new byte[] {1, 2})))),
        Arguments.of(
            Expressions.startsWith("data", "abc"), startsWith(ref("data"), Literal.of("abc"))),
        Arguments.of(
            Expressions.notStartsWith("data", "abc"),
            notStartsWith(ref("data"), Literal.of("abc"))),
        Arguments.of(
            Expressions.in("id", 1L, 2L),
            set(Operation.IN, ref("id"), Literal.of(1L), Literal.of(2L))),
        Arguments.of(
            Expressions.notIn("id", 1L, 2L),
            set(Operation.NOT_IN, ref("id"), Literal.of(1L), Literal.of(2L))),
        Arguments.of(
            Expressions.not(
                Expressions.or(
                    Expressions.isNull("id"),
                    Expressions.and(Expressions.equal("id", 1L), Expressions.notNull("data")))),
            not(
                or(
                    isNull(ref("id")),
                    and(equal(ref("id"), Literal.of(1L)), notNull(ref("data")))))));
  }

  @ParameterizedTest
  @MethodSource("fromClassicPredicates")
  void fromClassic(Expression classic, UnboundPredicate expected) {
    assertThat(ClassicExpressions.fromClassic(classic)).isEqualTo(expected);
  }

  private static Stream<Arguments> transforms() {
    return Stream.of(
        Arguments.of(Expressions.bucket("id", 16), bucket(16, ref("id"))),
        Arguments.of(Expressions.truncate("data", 4), truncate(4, ref("data"))),
        Arguments.of(Expressions.year("ts"), year(ref("ts"))),
        Arguments.of(Expressions.month("ts"), month(ref("ts"))),
        Arguments.of(Expressions.day("ts"), day(ref("ts"))),
        Arguments.of(Expressions.hour("ts"), hour(ref("ts"))),
        Arguments.of(Expressions.transform("id", Transforms.identity()), identity(ref("id"))));
  }

  @ParameterizedTest
  @MethodSource("transforms")
  void fromClassicTransform(UnboundTerm<?> term, UnboundApply expected) {
    assertThat(ClassicExpressions.fromClassic(Expressions.isNull(term)))
        .isEqualTo(isNull(expected));
  }

  private static Stream<Arguments> fromClassicBound() {
    return Stream.of(
        Arguments.of(
            Expressions.equal("d", "2023-01-01"),
            equal(
                ref(4),
                Literal.of(Types.DateType.get(), DateTimeUtil.isoDateToDays("2023-01-01")))),
        Arguments.of(
            Expressions.equal("ts_ns", DateTimeUtil.nanosToIsoTimestamp(NANOS)),
            equal(ref(7), Literal.of(Types.TimestampNanoType.withoutZone(), NANOS))),
        Arguments.of(
            Expressions.greaterThanOrEqual("ts", 1000L),
            greaterThanOrEqual(ref(3), Literal.of(Types.TimestampType.withoutZone(), 1000L))),
        Arguments.of(
            Expressions.equal("d", 19358), equal(ref(4), Literal.of(Types.DateType.get(), 19358))),
        Arguments.of(
            Expressions.equal(Expressions.day("ts"), 19358),
            equal(day(ref(3)), Literal.of(Types.DateType.get(), 19358))),
        Arguments.of(Expressions.isNull("data"), isNull(ref(2))),
        Arguments.of(
            Expressions.equal(Expressions.bucket("id", 16), 3),
            equal(bucket(16, ref(1)), Literal.of(3))));
  }

  @ParameterizedTest
  @MethodSource("fromClassicBound")
  void fromClassicBound(
      org.apache.iceberg.expressions.UnboundPredicate<?> classic, UnboundPredicate expected) {
    assertThat(ClassicExpressions.fromClassic(classic.bind(STRUCT, true))).isEqualTo(expected);
  }

  private static Stream<Arguments> unboundNumericTemporalLiterals() {
    return Stream.of(
        Arguments.of(
            Expressions.greaterThanOrEqual("ts", 1000L),
            "Cannot bind ref(name=\"ts\") >= 1000: "
                + "cannot align timestamp and long (use an ISO-8601 string for timestamp values)"),
        Arguments.of(
            Expressions.equal("d", 19358),
            "Cannot bind ref(name=\"d\") = 19358: "
                + "cannot align date and int (use an ISO-8601 string for date values)"));
  }

  @ParameterizedTest
  @MethodSource("unboundNumericTemporalLiterals")
  void fromClassicUnboundNumericTemporalLiteralFailsToBind(Expression classic, String message) {
    UnboundPredicate converted = ClassicExpressions.fromClassic(classic);

    assertThatThrownBy(() -> BINDER.bind(converted))
        .isInstanceOf(ValidationException.class)
        .hasMessage(message);
  }

  @Test
  void fromClassicBoundSet() {
    SetPredicate<?> result =
        (SetPredicate<?>)
            ClassicExpressions.fromClassic(Expressions.in("id", 1L, 2L).bind(STRUCT, true));

    assertThat(result.op()).isEqualTo(Operation.IN);
    assertThat(result.child()).isEqualTo(ref(1));
    assertThat(result.values()).containsExactlyInAnyOrder(Literal.of(1L), Literal.of(2L));
  }

  private static Stream<Arguments> roundTrips() {
    return Stream.of(
        Arguments.of(Expressions.alwaysTrue(), Expressions.alwaysTrue()),
        Arguments.of(Expressions.isNull("id"), Expressions.isNull("id")),
        Arguments.of(Expressions.notNaN("f"), Expressions.notNaN("f")),
        Arguments.of(
            Expressions.lessThan("id", 10L),
            Expressions.and(Expressions.lessThan("id", 10L), Expressions.notNull("id"))),
        Arguments.of(
            Expressions.lessThan("f", 1.5f),
            Expressions.and(
                Expressions.lessThan("f", 1.5f),
                Expressions.notNull("f"),
                Expressions.notNaN("f"))),
        Arguments.of(Expressions.equal("x", 0.0d), Expressions.in("x", 0.0d, -0.0d)),
        Arguments.of(Expressions.startsWith("data", "ab"), Expressions.startsWith("data", "ab")),
        Arguments.of(Expressions.in("id", 1L, 2L, 3L), Expressions.in("id", 1L, 2L, 3L)),
        Arguments.of(Expressions.notIn("data", "a", "b"), Expressions.notIn("data", "a", "b")),
        Arguments.of(
            Expressions.equal("ts_ns", DateTimeUtil.nanosToIsoTimestamp(NANOS)),
            Expressions.equal("ts_ns", DateTimeUtil.nanosToIsoTimestamp(NANOS))),
        Arguments.of(
            Expressions.equal(Expressions.bucket("id", 16), 3),
            Expressions.equal(Expressions.bucket("id", 16), 3)),
        Arguments.of(
            Expressions.equal(Expressions.truncate("data", 4), "abcd"),
            Expressions.equal(Expressions.truncate("data", 4), "abcd")),
        Arguments.of(
            Expressions.greaterThan(Expressions.year("ts"), 20),
            Expressions.and(
                Expressions.greaterThan(Expressions.year("ts"), 20),
                Expressions.notNull(Expressions.year("ts")))),
        Arguments.of(
            Expressions.notEqual(Expressions.transform("id", Transforms.identity()), 4L),
            Expressions.notEqual(Expressions.transform("id", Transforms.identity()), 4L)),
        Arguments.of(
            Expressions.and(
                Expressions.equal("id", 1L),
                Expressions.or(
                    Expressions.isNull("data"), Expressions.not(Expressions.in("id", 5L, 6L)))),
            Expressions.and(
                Expressions.equal("id", 1L),
                Expressions.or(
                    Expressions.isNull("data"), Expressions.not(Expressions.in("id", 5L, 6L))))));
  }

  @ParameterizedTest
  @MethodSource("roundTrips")
  void roundTrip(Expression expr, Expression expected) {
    Expression result =
        ClassicExpressions.toClassic(BINDER.bind(ClassicExpressions.fromClassic(expr)));

    assertThat(ExpressionUtil.equivalent(expected, result, STRUCT, true))
        .as("Round trip of %s should be equivalent to %s: %s", expr, expected, result)
        .isTrue();
  }

  private static Stream<Arguments> unsupported() {
    BoundPredicate twoReferences = BINDER.bind(equal(ref("id"), ref("id")));
    BoundPredicate twoLiterals = BINDER.bind(equal(Literal.of(1L), Literal.of(2L)));
    BoundPredicate literalPrefix = BINDER.bind(startsWith(Literal.of("a"), ref("data")));
    BoundPredicate inexact = BINDER.bind(equal(ref("f"), Literal.of(0.1d)));
    BoundPredicate uuidOrder =
        BINDER.bind(
            lessThan(
                ref("u"), Literal.of(UUID.fromString("80000000-0000-0000-0000-000000000000"))));
    BoundPredicate ifElseTerm =
        BINDER.bind(equal(ifElse(isNull(ref("id")), Literal.of(1), Literal.of(2)), Literal.of(1)));
    return Stream.of(
        Arguments.of(
            twoReferences,
            "Cannot convert to classic expression, exactly one side must be a literal: "
                + twoReferences),
        Arguments.of(
            twoLiterals,
            "Cannot convert to classic expression, exactly one side must be a literal: "
                + twoLiterals),
        Arguments.of(
            literalPrefix,
            "Cannot convert to classic expression, literal must be on the right: " + literalPrefix),
        Arguments.of(
            inexact,
            "Cannot convert to classic expression, "
                + Literal.of(0.1d)
                + " is not exactly representable as float: "
                + inexact),
        Arguments.of(
            uuidOrder,
            "Cannot convert to classic expression, classic UUID order is signed: " + uuidOrder),
        Arguments.of(
            ifElseTerm, "Cannot convert to classic term: " + ((Comparison<?>) ifElseTerm).left()),
        Arguments.of(
            ifElseTerm.negate(),
            "Cannot convert to classic term: " + ((Comparison<?>) ifElseTerm).left()));
  }

  @ParameterizedTest
  @MethodSource("unsupported")
  void toClassicUnsupported(BoundPredicate predicate, String message) {
    assertThatThrownBy(() -> ClassicExpressions.toClassic(predicate))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage(message);
  }

  @Test
  void fromClassicVoidTransformUnsupported() {
    UnboundTerm<?> term = Expressions.transform("id", Transforms.alwaysNull());

    assertThatThrownBy(() -> ClassicExpressions.fromClassic(Expressions.isNull(term)))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Cannot convert from classic term: %s", term);
  }

  @Test
  void fromClassicExtractUnsupported() {
    UnboundTerm<Long> term = Expressions.extract("v", "$.a", "long");

    assertThatThrownBy(() -> ClassicExpressions.fromClassic(Expressions.equal(term, 5L)))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Cannot convert from classic term: %s", term);
  }

  @Test
  void fromClassicNanosLiteralUnsupported() {
    Expression expr =
        Expressions.equal(
            "ts_ns",
            org.apache.iceberg.expressions.Literal.of(DateTimeUtil.nanosToIsoTimestamp(NANOS))
                .to(Types.TimestampNanoType.withoutZone()));

    assertThatThrownBy(() -> ClassicExpressions.fromClassic(expr))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage(
            "Cannot convert from classic expression, literal value does not determine its type: %s",
            expr);
  }

  private static Stream<org.apache.iceberg.expressions.UnboundAggregate<?>> aggregates() {
    return Stream.of(
        Expressions.countStar(),
        Expressions.count("id"),
        Expressions.countNull("id"),
        Expressions.max("id"),
        Expressions.min("data"));
  }

  @ParameterizedTest
  @MethodSource("aggregates")
  void aggregateRoundTrip(org.apache.iceberg.expressions.UnboundAggregate<?> aggregate) {
    assertThat(ClassicExpressions.toClassic(ClassicExpressions.fromClassic(aggregate)))
        .hasToString(aggregate.toString());
  }

  @Test
  void toClassicAggregateRequiresReference() {
    UnboundAggregate aggregate = Aggregates.max(day(ref("ts")));

    assertThatThrownBy(() -> ClassicExpressions.toClassic(aggregate))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Cannot convert to classic aggregate: %s", aggregate);
  }

  private static UnboundPredicate set(
      Operation op, UnboundValueExpression child, Literal<?>... values) {
    return predicate(op, child, Arrays.asList(values));
  }

  private static StructLike row(String column, Object value) {
    Object[] values = new Object[SCHEMA.columns().size()];
    values[SCHEMA.columns().indexOf(SCHEMA.findField(column))] = value;
    return Row.of(values);
  }

  private static TestDataFile file(String column, Object value) {
    Types.NestedField field = SCHEMA.findField(column);
    int id = field.fieldId();
    Map<Integer, ByteBuffer> bounds =
        value == null || NaNUtil.isNaN(value)
            ? Map.of()
            : Map.of(id, Conversions.toByteBuffer(field.type(), value));
    return new TestDataFile(
        "file.parquet",
        Row.of(),
        1,
        Map.of(id, 1L),
        Map.of(id, value == null ? 1L : 0L),
        Map.of(id, NaNUtil.isNaN(value) ? 1L : 0L),
        bounds,
        bounds);
  }

  private static ManifestFile manifest(String column, Object value) {
    Type type = SCHEMA.findType(column);
    ByteBuffer bound =
        value == null || NaNUtil.isNaN(value) ? null : Conversions.toByteBuffer(type, value);
    ManifestFile.PartitionFieldSummary summary =
        new TestFieldSummary(value == null, NaNUtil.isNaN(value), bound, bound);
    return new TestManifestFile("manifest.avro", 1024, 0, 1L, 1, 0, 0, List.of(summary), null);
  }
}
