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

import static org.apache.iceberg.expressions.v2.Expressions.apply;
import static org.apache.iceberg.expressions.v2.Expressions.bucket;
import static org.apache.iceberg.expressions.v2.Expressions.day;
import static org.apache.iceberg.expressions.v2.Expressions.equal;
import static org.apache.iceberg.expressions.v2.Expressions.hour;
import static org.apache.iceberg.expressions.v2.Expressions.identity;
import static org.apache.iceberg.expressions.v2.Expressions.ifElse;
import static org.apache.iceberg.expressions.v2.Expressions.lit;
import static org.apache.iceberg.expressions.v2.Expressions.month;
import static org.apache.iceberg.expressions.v2.Expressions.ref;
import static org.apache.iceberg.expressions.v2.Expressions.transform;
import static org.apache.iceberg.expressions.v2.Expressions.truncate;
import static org.apache.iceberg.expressions.v2.Expressions.year;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.time.LocalDate;
import java.util.List;
import java.util.Locale;
import java.util.function.BiFunction;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.TestHelpers;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.transforms.Transforms;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.DateTimeUtil;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

class TestFunctionBinding {
  private static final Types.StructType STRUCT =
      Types.StructType.of(
          Types.NestedField.required(1, "x", Types.IntegerType.get()),
          Types.NestedField.optional(2, "s", Types.StringType.get()),
          Types.NestedField.optional(3, "d", Types.DateType.get()),
          Types.NestedField.optional(4, "ts", Types.TimestampType.withoutZone()),
          Types.NestedField.optional(5, "l", Types.LongType.get()),
          Types.NestedField.optional(6, "b", Types.BooleanType.get()),
          Types.NestedField.optional(7, "f", Types.FloatType.get()),
          Types.NestedField.optional(8, "db", Types.DoubleType.get()),
          Types.NestedField.optional(9, "d2", Types.DecimalType.of(9, 2)),
          Types.NestedField.optional(10, "d4", Types.DecimalType.of(9, 4)),
          Types.NestedField.optional(11, "d18", Types.DecimalType.of(18, 2)));

  private static final Binder BINDER = Binder.of(STRUCT);

  private static final long TIMESTAMP_MICROS =
      DateTimeUtil.isoTimestampToMicros("2021-01-15T12:34:56");
  private static final int DATE_DAYS = (int) LocalDate.of(2021, 1, 15).toEpochDay();
  private static final UnboundPredicate B_IS_TRUE = equal(ref("b"), true);

  private static TestHelpers.Row row(Object... values) {
    Object[] padded = new Object[11];
    System.arraycopy(values, 0, padded, 0, values.length);
    return TestHelpers.Row.of(padded);
  }

  private static TestHelpers.Row rowWithB(boolean condition, Object... values) {
    TestHelpers.Row row = row(values);
    row.set(5, condition);
    return row;
  }

  private static <T> BoundFunction<T> function(
      Type resultType, BiFunction<List<BoundExpression>, StructLike, T> eval) {
    return new BoundFunction<>() {
      @Override
      public Type resultType() {
        return resultType;
      }

      @Override
      public boolean isDeterministic() {
        return true;
      }

      @Override
      public T eval(List<BoundExpression> arguments, StructLike row) {
        return eval.apply(arguments, row);
      }
    };
  }

  private static Binder binderWith(String catalog, String name, BoundFunction<?> function) {
    FunctionResolver resolver =
        (ref, arguments) ->
            catalog.equals(ref.catalog()) && name.equals(ref.name()) ? function : null;
    return Binder.builder(STRUCT).functions(resolver).build();
  }

  @Test
  void identityMatchesTransforms() {
    BoundApply<?> bound = identity(ref("s")).bind(BINDER);
    assertThat(bound.type()).isEqualTo(Types.StringType.get());
    assertThat(bound.eval(row(null, "abc")))
        .isEqualTo(Transforms.identity().bind(Types.StringType.get()).apply("abc"));
  }

  @Test
  void yearMatchesTransforms() {
    BoundApply<?> bound = year(ref("d")).bind(BINDER);
    assertThat(bound.type()).isEqualTo(Types.IntegerType.get());
    assertThat(bound.eval(row(null, null, DATE_DAYS)))
        .isEqualTo(Transforms.year().bind(Types.DateType.get()).apply(DATE_DAYS));
  }

  @Test
  void yearMatchesSpecExample() {
    int days = (int) LocalDate.of(2018, 5, 13).toEpochDay();
    assertThat(year(ref("d")).bind(BINDER).eval(row(null, null, days))).isEqualTo(48);
  }

  @Test
  void monthMatchesTransforms() {
    BoundApply<?> bound = month(ref("d")).bind(BINDER);
    assertThat(bound.type()).isEqualTo(Types.IntegerType.get());
    assertThat(bound.eval(row(null, null, DATE_DAYS)))
        .isEqualTo(Transforms.month().bind(Types.DateType.get()).apply(DATE_DAYS));
  }

  @Test
  void dayProducesDate() {
    BoundApply<?> bound = day(ref("d")).bind(BINDER);
    assertThat(bound.type()).isEqualTo(Types.DateType.get());
    assertThat(bound.eval(row(null, null, DATE_DAYS)))
        .isEqualTo(Transforms.day().bind(Types.DateType.get()).apply(DATE_DAYS));
  }

  @Test
  void hourMatchesTransforms() {
    BoundApply<?> bound = hour(ref("ts")).bind(BINDER);
    assertThat(bound.type()).isEqualTo(Types.IntegerType.get());
    assertThat(bound.eval(row(null, null, null, TIMESTAMP_MICROS)))
        .isEqualTo(
            Transforms.hour().bind(Types.TimestampType.withoutZone()).apply(TIMESTAMP_MICROS));
  }

  @Test
  void bucketMatchesTransforms() {
    BoundApply<?> bound = bucket(16, ref("s")).bind(BINDER);
    assertThat(bound.type()).isEqualTo(Types.IntegerType.get());
    assertThat(bound.eval(row(null, "abc")))
        .isEqualTo(Transforms.bucket(16).bind(Types.StringType.get()).apply("abc"));
  }

  @Test
  void truncateMatchesTransforms() {
    BoundApply<?> bound = truncate(4, ref("s")).bind(BINDER);
    assertThat(bound.type()).isEqualTo(Types.StringType.get());
    assertThat(bound.eval(row(null, "abcdefg")))
        .isEqualTo(Transforms.truncate(4).bind(Types.StringType.get()).apply("abcdefg"));
  }

  @Test
  void transformsProduceNullForNullInput() {
    assertThat(bucket(16, ref("s")).bind(BINDER).eval(row())).isNull();
    assertThat(year(ref("d")).bind(BINDER).eval(row())).isNull();
  }

  static Object[][] transformStrings() {
    return new Object[][] {
      {"identity", identity(ref("s"))},
      {"year", year(ref("s"))},
      {"month", month(ref("s"))},
      {"Day", day(ref("s"))},
      {"hour", hour(ref("s"))},
      {"bucket[16]", bucket(16, ref("s"))},
      {"TRUNCATE[4]", truncate(4, ref("s"))}
    };
  }

  @ParameterizedTest
  @MethodSource("transformStrings")
  void transformStringMapsToApply(String transformName, UnboundApply expected) {
    assertThat(transform(transformName, ref("s"))).isEqualTo(expected);
  }

  static Object[][] invalidTransformStrings() {
    return new Object[][] {
      {"void", "Void transform is not supported: void"},
      {"unknown", "Unknown transform: unknown"},
      {"bucket", "Unknown transform: bucket"},
      {"bucket[99999999999]", "Invalid transform width: bucket[99999999999]"}
    };
  }

  @ParameterizedTest
  @MethodSource("invalidTransformStrings")
  void invalidTransformStringFails(String transformName, String message) {
    assertThatThrownBy(() -> transform(transformName, ref("s")))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage(message);
  }

  static Object[][] unsupportedSourceTypes() {
    return new Object[][] {
      {year(ref("x")), "Invalid argument for iceberg_functions.year: unsupported source type int"},
      {hour(ref("d")), "Invalid argument for iceberg_functions.hour: unsupported source type date"},
      {
        bucket(16, ref("b")),
        "Invalid argument for iceberg_functions.bucket: unsupported source type boolean"
      },
      {
        truncate(4, ref("b")),
        "Invalid argument for iceberg_functions.truncate: unsupported source type boolean"
      },
      {
        apply(FunctionReference.iceberg("year"), B_IS_TRUE),
        "Invalid argument for iceberg_functions.year: unsupported source type boolean"
      }
    };
  }

  @ParameterizedTest
  @MethodSource("unsupportedSourceTypes")
  void transformSourceTypeIsEnforced(UnboundApply transform, String message) {
    assertThatThrownBy(() -> transform.bind(BINDER))
        .isInstanceOf(ValidationException.class)
        .hasMessage(message);
  }

  static Object[][] invalidParameters() {
    FunctionReference bucket = FunctionReference.iceberg("bucket");
    return new Object[][] {
      {
        bucket(0, ref("s")),
        "Invalid parameter for iceberg_functions.bucket: must be positive, got 0"
      },
      {
        truncate(0, ref("s")),
        "Invalid parameter for iceberg_functions.truncate: must be positive, got 0"
      },
      {
        apply(bucket, lit(-1), ref("s")),
        "Invalid parameter for iceberg_functions.bucket: must be positive, got -1"
      },
      {
        apply(bucket, ref("x"), ref("s")),
        "Invalid parameter for iceberg_functions.bucket: expected an int literal, got ref(id=1)"
      },
      {
        apply(bucket, lit(16.5), ref("s")),
        "Invalid parameter for iceberg_functions.bucket: expected an int literal, got 16.5"
      },
      {
        apply(bucket, lit(3000000000L), ref("s")),
        "Invalid parameter for iceberg_functions.bucket: expected an int literal, got 3000000000"
      }
    };
  }

  @ParameterizedTest
  @MethodSource("invalidParameters")
  void transformParameterMustBePositiveIntLiteral(UnboundApply transform, String message) {
    assertThatThrownBy(() -> transform.bind(BINDER))
        .isInstanceOf(ValidationException.class)
        .hasMessage(message);
  }

  static Object[][] exactIntParameters() {
    return new Object[][] {{lit(16L)}, {lit(16.0)}, {lit(new BigDecimal("16"))}};
  }

  @ParameterizedTest
  @MethodSource("exactIntParameters")
  void transformParameterAcceptsExactIntConversions(Literal<?> parameter) {
    BoundApply<?> bound =
        apply(FunctionReference.iceberg("bucket"), parameter, ref("s")).bind(BINDER);
    assertThat(bound.eval(row(null, "abc")))
        .isEqualTo(Transforms.bucket(16).bind(Types.StringType.get()).apply("abc"));
  }

  @Test
  void ifElseSelectsBranch() {
    BoundApply<?> bound = ifElse(B_IS_TRUE, lit("yes"), lit("no")).bind(BINDER);
    assertThat(bound.type()).isEqualTo(Types.StringType.get());
    assertThat(bound.eval(rowWithB(true))).isEqualTo("yes");
    assertThat(bound.eval(rowWithB(false))).isEqualTo("no");
  }

  @Test
  void ifElseConvertsLiteralBranchToOtherBranchType() {
    BoundApply<?> bound = ifElse(B_IS_TRUE, lit(1), ref("l")).bind(BINDER);
    assertThat(bound.type()).isEqualTo(Types.LongType.get());
    assertThat(bound.eval(rowWithB(true, null, null, null, null, 42L))).isEqualTo(1L);
    assertThat(bound.eval(rowWithB(false, null, null, null, null, 42L))).isEqualTo(42L);
  }

  @Test
  void ifElsePromotesIntBranchToLong() {
    BoundApply<?> bound = ifElse(B_IS_TRUE, ref("x"), ref("l")).bind(BINDER);
    assertThat(bound.type()).isEqualTo(Types.LongType.get());
    assertThat(bound.eval(rowWithB(true, 5, null, null, null, 42L))).isEqualTo(5L);
    assertThat(bound.eval(rowWithB(false, 5, null, null, null, 42L))).isEqualTo(42L);
  }

  @Test
  void ifElsePromotesFloatBranchToDouble() {
    BoundApply<?> bound = ifElse(B_IS_TRUE, ref("f"), ref("db")).bind(BINDER);
    assertThat(bound.type()).isEqualTo(Types.DoubleType.get());
    Object[] values = {null, null, null, null, null, null, 1.5F, 2.5D};
    assertThat(bound.eval(rowWithB(true, values))).isEqualTo(1.5D);
    assertThat(bound.eval(rowWithB(false, values))).isEqualTo(2.5D);
  }

  @Test
  void ifElseWidensDecimalPrecision() {
    BoundApply<?> bound = ifElse(B_IS_TRUE, ref("d2"), ref("d18")).bind(BINDER);
    assertThat(bound.type()).isEqualTo(Types.DecimalType.of(18, 2));
    Object[] values = {null, null, null, null, null, null, null, null, new BigDecimal("1.25")};
    assertThat(bound.eval(rowWithB(true, values))).isEqualTo(new BigDecimal("1.25"));
  }

  static Object[][] misalignedBranches() {
    return new Object[][] {
      {lit("a"), lit(1), "string and int"},
      {ref("d2"), ref("d4"), "decimal(9, 2) and decimal(9, 4)"},
      {ref("x"), ref("d2"), "int and decimal(9, 2)"},
      {ref("l"), ref("d2"), "long and decimal(9, 2)"},
      {ref("d"), lit(34), "date and int (use an ISO-8601 string for date values)"}
    };
  }

  @ParameterizedTest
  @MethodSource("misalignedBranches")
  void ifElseBranchTypesMustAlign(
      UnboundValueExpression whenTrue, UnboundValueExpression whenFalse, String types) {
    assertThatThrownBy(() -> ifElse(B_IS_TRUE, whenTrue, whenFalse).bind(BINDER))
        .isInstanceOf(ValidationException.class)
        .hasMessage("Invalid branches for iceberg_functions.if_else: cannot align %s", types);
  }

  @Test
  void ifElseEvaluatesOnlyTheSelectedBranch() {
    Binder binder =
        binderWith(
            "test",
            "throwing",
            function(
                Types.StringType.get(),
                (arguments, row) -> {
                  throw new UnsupportedOperationException("Branch must not be evaluated");
                }));

    UnboundValueExpression throwingBranch =
        apply(FunctionReference.of("test", List.of("throwing")));
    BoundApply<?> bound = ifElse(B_IS_TRUE, lit("yes"), throwingBranch).bind(binder);
    assertThat(bound.eval(rowWithB(true))).isEqualTo("yes");
    assertThatThrownBy(() -> bound.eval(rowWithB(false)))
        .isInstanceOf(UnsupportedOperationException.class)
        .hasMessage("Branch must not be evaluated");
  }

  static Object[][] byteLiteralBranches() {
    Literal<ByteBuffer> binary = Literal.of(ByteBuffer.wrap(new byte[] {1, 2, 3}));
    Literal<ByteBuffer> fixed =
        Literal.of(Types.FixedType.ofLength(3), ByteBuffer.wrap(new byte[] {4, 5, 6}));
    return new Object[][] {
      {binary, binary, true},
      {binary, binary, false},
      {fixed, fixed, true},
      {fixed, fixed, false},
      // the fixed branch is converted to binary when bound
      {binary, fixed, false}
    };
  }

  @ParameterizedTest
  @MethodSource("byteLiteralBranches")
  void ifElseLiteralBranchReturnsFreshBuffer(
      Literal<ByteBuffer> whenTrue, Literal<ByteBuffer> whenFalse, boolean condition) {
    BoundApply<?> bound = ifElse(B_IS_TRUE, whenTrue, whenFalse).bind(BINDER);
    ByteBuffer expected = (condition ? whenTrue : whenFalse).value();

    ByteBuffer first = (ByteBuffer) bound.eval(rowWithB(condition));
    assertThat(first).isEqualTo(expected);
    first.get(new byte[first.remaining()]);

    assertThat(bound.eval(rowWithB(condition))).isEqualTo(expected);
  }

  @Test
  void ifElseConditionMustBePredicate() {
    assertThatThrownBy(
            () ->
                apply(FunctionReference.iceberg("if_else"), ref("b"), lit(1), lit(2)).bind(BINDER))
        .isInstanceOf(ValidationException.class)
        .hasMessage(
            "Invalid condition for iceberg_functions.if_else: expected a predicate, got ref(id=6)");
  }

  @Test
  void ifElseArgumentCountMustMatch() {
    assertThatThrownBy(
            () -> apply(FunctionReference.iceberg("if_else"), B_IS_TRUE, lit(1)).bind(BINDER))
        .isInstanceOf(ValidationException.class)
        .hasMessage("Invalid arguments for iceberg_functions.if_else: expected 3 arguments, got 2");
  }

  @ParameterizedTest
  @ValueSource(strings = {"nope", "extract"})
  void unknownBuiltinFunctionFails(String name) {
    assertThatThrownBy(() -> apply(FunctionReference.iceberg(name)).bind(BINDER))
        .isInstanceOf(ValidationException.class)
        .hasMessage("Unknown function: iceberg_functions.%s", name);
  }

  @Test
  void icebergFunctionNamesAreCaseInsensitive() {
    BoundApply<?> bound =
        apply(FunctionReference.of("ICEBERG_FUNCTIONS", List.of("Bucket")), lit(16), ref("s"))
            .bind(BINDER);
    assertThat(bound.eval(row(null, "abc")))
        .isEqualTo(Transforms.bucket(16).bind(Types.StringType.get()).apply("abc"));
  }

  @Test
  void multipartReservedCatalogFails() {
    assertThatThrownBy(
            () ->
                apply(
                        FunctionReference.of("iceberg_functions", List.of("ns", "bucket")),
                        lit(16),
                        ref("s"))
                    .bind(BINDER))
        .isInstanceOf(ValidationException.class)
        .hasMessage(
            "Invalid function reference iceberg_functions.ns.bucket: expected a single-part function name");
  }

  @Test
  void bareNameDoesNotResolveToBuiltin() {
    assertThatThrownBy(
            () -> apply(FunctionReference.of(List.of("bucket")), lit(16), ref("s")).bind(BINDER))
        .isInstanceOf(ValidationException.class)
        .hasMessage("Cannot resolve function: bucket(int, string)");
  }

  @Test
  void unknownCatalogFailsWithoutResolver() {
    assertThatThrownBy(
            () -> apply(FunctionReference.of("my_catalog", List.of("func")), ref("s")).bind(BINDER))
        .isInstanceOf(ValidationException.class)
        .hasMessage("Cannot resolve function: my_catalog.func(string)");
  }

  @Test
  void resolverCanResolveNonReservedFunctions() {
    Binder binder =
        binderWith(
            "my_catalog",
            "length",
            function(
                Types.IntegerType.get(),
                (arguments, row) -> {
                  Object value = arguments.get(0).eval(row);
                  return value == null ? null : value.toString().length();
                }));

    BoundApply<?> bound =
        apply(FunctionReference.of("my_catalog", List.of("length")), ref("s")).bind(binder);
    assertThat(bound.type()).isEqualTo(Types.IntegerType.get());
    assertThat(bound.eval(row(null, "abcd"))).isEqualTo(4);
    assertThat(bound.eval(row())).isNull();
  }

  @Test
  void resolverReturningNullFails() {
    Binder binder = Binder.builder(STRUCT).functions((function, arguments) -> null).build();
    assertThatThrownBy(
            () -> apply(FunctionReference.of("my_catalog", List.of("func")), ref("s")).bind(binder))
        .isInstanceOf(ValidationException.class)
        .hasMessage("Cannot resolve function: my_catalog.func(string)");
  }

  @Test
  void icebergFunctionsCannotBeOverridden() {
    Binder binder =
        binderWith(
            FunctionReference.ICEBERG_FUNCTIONS,
            "bucket",
            function(Types.IntegerType.get(), (arguments, row) -> -1));

    BoundApply<?> bound = bucket(16, ref("s")).bind(binder);
    assertThat(bound.eval(row(null, "abc")))
        .isEqualTo(Transforms.bucket(16).bind(Types.StringType.get()).apply("abc"));
  }

  @Test
  void sqlFunctionsResolveThroughResolver() {
    Binder binder =
        binderWith(
            FunctionReference.SQL_FUNCTIONS,
            "upper",
            function(
                Types.StringType.get(),
                (arguments, row) ->
                    arguments.get(0).eval(row).toString().toUpperCase(Locale.ROOT)));

    BoundApply<?> bound =
        apply(FunctionReference.of(FunctionReference.SQL_FUNCTIONS, List.of("upper")), ref("s"))
            .bind(binder);
    assertThat(bound.eval(row(null, "abc"))).isEqualTo("ABC");
  }

  @Test
  void zeroArgumentApplyBindsAndEvaluates() {
    Binder binder =
        binderWith("test", "answer", function(Types.IntegerType.get(), (arguments, row) -> 42));
    BoundApply<?> bound = apply(FunctionReference.of("test", List.of("answer"))).bind(binder);
    assertThat(bound.eval(row())).isEqualTo(42);
  }

  @Test
  void functionsWorkInsidePredicates() {
    int bucketOfAbc = Transforms.bucket(16).bind(Types.StringType.get()).apply("abc");
    BoundPredicate matching = BINDER.bind(equal(bucket(16, ref("s")), bucketOfAbc));
    BoundPredicate notMatching = BINDER.bind(equal(bucket(16, ref("s")), (bucketOfAbc + 1) % 16));
    assertThat(matching.test(row(null, "abc"))).isTrue();
    assertThat(notMatching.test(row(null, "abc"))).isFalse();
  }
}
