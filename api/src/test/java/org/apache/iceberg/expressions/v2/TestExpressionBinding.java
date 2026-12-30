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

import static org.apache.iceberg.expressions.v2.Expressions.day;
import static org.apache.iceberg.expressions.v2.Expressions.equal;
import static org.apache.iceberg.expressions.v2.Expressions.greaterThan;
import static org.apache.iceberg.expressions.v2.Expressions.in;
import static org.apache.iceberg.expressions.v2.Expressions.isNaN;
import static org.apache.iceberg.expressions.v2.Expressions.isNull;
import static org.apache.iceberg.expressions.v2.Expressions.lessThan;
import static org.apache.iceberg.expressions.v2.Expressions.notIn;
import static org.apache.iceberg.expressions.v2.Expressions.ref;
import static org.apache.iceberg.expressions.v2.Expressions.startsWith;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.math.BigDecimal;
import java.util.List;
import java.util.stream.Stream;
import org.apache.iceberg.TestHelpers;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.expressions.v2.Expression.Operation;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;

class TestExpressionBinding {
  private static final Types.StructType STRUCT =
      Types.StructType.of(
          Types.NestedField.required(1, "x", Types.IntegerType.get()),
          Types.NestedField.required(2, "y", Types.DoubleType.get()),
          Types.NestedField.optional(3, "z", Types.IntegerType.get()),
          Types.NestedField.optional(4, "s", Types.StringType.get()),
          Types.NestedField.optional(5, "d", Types.DecimalType.of(10, 2)),
          Types.NestedField.required(
              6,
              "loc",
              Types.StructType.of(Types.NestedField.required(7, "lat", Types.DoubleType.get()))),
          Types.NestedField.optional(8, "m", Types.ListType.ofOptional(9, Types.IntegerType.get())),
          Types.NestedField.optional(
              10,
              "mp",
              Types.MapType.ofOptional(11, 12, Types.StringType.get(), Types.IntegerType.get())),
          Types.NestedField.optional(13, "l", Types.LongType.get()),
          Types.NestedField.optional(14, "dt", Types.DateType.get()));

  private static final Binder BINDER = Binder.of(STRUCT);

  private static TestHelpers.Row row(Object... values) {
    Object[] padded = new Object[10];
    System.arraycopy(values, 0, padded, 0, values.length);
    return TestHelpers.Row.of(padded);
  }

  @Test
  void bindByName() {
    BoundPredicate bound = BINDER.bind(equal(ref("x"), 5));
    assertThat(bound).isInstanceOf(BoundComparison.class);
    BoundReference<?> left = (BoundReference<?>) ((Comparison<?>) bound).left();
    assertThat(left.id()).isEqualTo(1);
    assertThat(left.name()).isEqualTo("x");
    assertThat(left.type()).isEqualTo(Types.IntegerType.get());
    assertThat(left.field()).isEqualTo(STRUCT.field("x"));
  }

  @Test
  void bindByNameCaseInsensitive() {
    Binder binder = Binder.builder(STRUCT).caseSensitive(false).build();
    BoundPredicate bound = binder.bind(equal(ref("X"), 5));
    BoundReference<?> left = (BoundReference<?>) ((Comparison<?>) bound).left();
    assertThat(left.id()).isEqualTo(1);
    assertThat(binder.isCaseSensitive()).isFalse();
  }

  @ParameterizedTest
  @CsvSource({"X, x", "LOC.LAT, loc.lat"})
  void caseInsensitiveBindingUsesSchemaName(String name, String schemaName) {
    Binder binder = Binder.builder(STRUCT).caseSensitive(false).build();
    BoundReference<?> bound = (BoundReference<?>) binder.bind(ref(name));
    assertThat(bound.name()).isEqualTo(schemaName);
  }

  @Test
  void bindByNameCaseSensitiveMismatchFails() {
    assertThatThrownBy(() -> BINDER.bind(equal(ref("X"), 5)))
        .isInstanceOf(ValidationException.class)
        .hasMessage("Cannot find field 'X' in struct: %s", STRUCT);
  }

  @Test
  void bindById() {
    BoundPredicate bound = BINDER.bind(equal(ref(1), 5));
    BoundReference<?> left = (BoundReference<?>) ((Comparison<?>) bound).left();
    assertThat(left.id()).isEqualTo(1);
    assertThat(left.name()).isEqualTo("x");
    assertThat(left.type()).isEqualTo(Types.IntegerType.get());
  }

  @Test
  void bindNestedName() {
    BoundPredicate bound = BINDER.bind(equal(ref("loc.lat"), 1.5));
    BoundReference<?> left = (BoundReference<?>) ((Comparison<?>) bound).left();
    assertThat(left.id()).isEqualTo(7);
    assertThat(left.name()).isEqualTo("loc.lat");
    assertThat(bound.test(row(null, null, null, null, null, TestHelpers.Row.of(1.5)))).isTrue();
    assertThat(bound.test(row(null, null, null, null, null, TestHelpers.Row.of(2.5)))).isFalse();
  }

  static Object[][] fieldsInsideCollections() {
    return new Object[][] {
      {ref("m.element"), "m.element"}, {ref("mp.value"), "mp.value"}, {ref(9), "m.element"}
    };
  }

  @ParameterizedTest
  @MethodSource("fieldsInsideCollections")
  void bindFieldInsideCollectionFails(UnboundValueExpression reference, String name) {
    assertThatThrownBy(() -> BINDER.bind(isNull(reference)))
        .isInstanceOf(ValidationException.class)
        .hasMessage(
            "Cannot bind reference '%s': fields inside lists and maps cannot be accessed", name);
  }

  @Test
  void bindStringWithExcessPrecisionFails() {
    Binder binder =
        Binder.of(
            Types.StructType.of(
                Types.NestedField.optional(1, "ts", Types.TimestampType.withoutZone())));

    assertThatThrownBy(() -> binder.bind(equal(ref("ts"), "1970-01-01T00:00:00.0000001")))
        .isInstanceOf(ValidationException.class)
        .hasMessage(
            "Cannot bind ref(name=\"ts\") = \"1970-01-01T00:00:00.0000001\": "
                + "cannot align timestamp and string");
  }

  static Stream<Arguments> numbersOnTemporalColumns() {
    return Stream.of(
            Types.DateType.get(),
            Types.TimeType.get(),
            Types.TimestampType.withoutZone(),
            Types.TimestampType.withZone(),
            Types.TimestampNanoType.withoutZone(),
            Types.TimestampNanoType.withZone())
        .flatMap(
            type ->
                Stream.of(
                    Arguments.of(type, equal(ref("t"), 34), Types.IntegerType.get()),
                    Arguments.of(type, equal(ref("t"), 34L), Types.LongType.get()),
                    Arguments.of(type, in(ref("t"), 34L), Types.LongType.get())));
  }

  @ParameterizedTest
  @MethodSource("numbersOnTemporalColumns")
  void numberOnTemporalColumnFails(Type type, UnboundPredicate predicate, Type numberType) {
    Binder binder = Binder.of(Types.StructType.of(Types.NestedField.optional(1, "t", type)));
    assertThatThrownBy(() -> binder.bind(predicate))
        .isInstanceOf(ValidationException.class)
        .hasMessage(
            "Cannot bind %s: cannot align %s and %s (use an ISO-8601 string for %s values)",
            predicate, type, numberType, type);
  }

  @Test
  void numberComparedWithDayFails() {
    Binder binder =
        Binder.of(
            Types.StructType.of(
                Types.NestedField.optional(1, "ts", Types.TimestampType.withoutZone())));
    UnboundPredicate predicate = equal(day(ref("ts")), 19358);

    assertThatThrownBy(() -> binder.bind(predicate))
        .isInstanceOf(ValidationException.class)
        .hasMessage(
            "Cannot bind %s: cannot align date and int (use an ISO-8601 string for date values)",
            predicate);
  }

  @Test
  void missingFieldFails() {
    assertThatThrownBy(() -> BINDER.bind(equal(ref("nope"), 5)))
        .isInstanceOf(ValidationException.class)
        .hasMessage("Cannot find field 'nope' in struct: %s", STRUCT);
  }

  @Test
  void missingIdFails() {
    assertThatThrownBy(() -> BINDER.bind(equal(ref(100), 5)))
        .isInstanceOf(ValidationException.class)
        .hasMessage("Cannot find field with ID 100 in struct: %s", STRUCT);
  }

  @Test
  void isNaNOnIntFails() {
    assertThatThrownBy(() -> BINDER.bind(isNaN(ref("x"))))
        .isInstanceOf(ValidationException.class)
        .hasMessage(
            "Cannot bind is_nan(ref(name=\"x\")): NaN tests require float or double, got int");
  }

  @Test
  void isNaNOnDoubleBinds() {
    BoundPredicate bound = BINDER.bind(isNaN(ref("y")));
    assertThat(bound.op()).isEqualTo(Operation.IS_NAN);
    assertThat(bound.test(row(1, 1.0))).isFalse();
    assertThat(bound.test(row(1, Double.NaN))).isTrue();
  }

  @Test
  void integralLiteralAlignsToInt() {
    BoundPredicate bound = BINDER.bind(equal(ref("x"), 5.0));
    Literal<?> right = (Literal<?>) ((BoundComparison) bound).right();
    assertThat(right).isEqualTo(Literal.of(5));
    assertThat(bound.test(row(5))).isTrue();
    assertThat(bound.test(row(6))).isFalse();
  }

  @Test
  void fractionalLiteralComparesAsDouble() {
    BoundPredicate bound = BINDER.bind(greaterThan(ref("x"), 5.5));
    assertThat(bound.test(row(6))).isTrue();
    assertThat(bound.test(row(5))).isFalse();

    BoundPredicate less = BINDER.bind(lessThan(ref("x"), 5.5));
    assertThat(less.test(row(5))).isTrue();
    assertThat(less.test(row(6))).isFalse();
  }

  @Test
  void longColumnWithFractionalLiteralFails() {
    assertThatThrownBy(() -> BINDER.bind(equal(ref("l"), 1.5)))
        .isInstanceOf(ValidationException.class)
        .hasMessage("Cannot bind ref(name=\"l\") = 1.5: cannot align long and double");
  }

  @Test
  void longColumnWithIntegralLiteralAlignsToLong() {
    BoundPredicate bound = BINDER.bind(equal(ref("l"), 5.0));
    Literal<?> right = (Literal<?>) ((BoundComparison) bound).right();
    assertThat(right).isEqualTo(Literal.of(5L));
  }

  @Test
  void decimalScaleMixComparesExactly() {
    BoundPredicate bound = BINDER.bind(equal(ref("d"), Literal.of(new BigDecimal("1.2"))));
    Literal<?> right = (Literal<?>) ((BoundComparison) bound).right();
    assertThat(right).isEqualTo(Literal.of(Types.DecimalType.of(10, 2), new BigDecimal("1.20")));
    assertThat(bound.test(row(null, null, null, null, new BigDecimal("1.20")))).isTrue();
    assertThat(bound.test(row(null, null, null, null, new BigDecimal("1.23")))).isFalse();
  }

  @Test
  void intColumnWithDecimalLiteralComparesExactly() {
    BoundPredicate bound = BINDER.bind(equal(ref("x"), new BigDecimal("5.00")));
    assertThat(bound.test(row(5))).isTrue();
    assertThat(bound.test(row(6))).isFalse();
  }

  static Object[][] unparseableStrings() {
    return new Object[][] {
      {
        equal(ref("dt"), "bogus"),
        "Cannot bind ref(name=\"dt\") = \"bogus\": cannot align date and string"
      },
      {
        in(ref("dt"), "bogus"),
        "Cannot bind ref(name=\"dt\") in (\"bogus\"): cannot align date and string"
      }
    };
  }

  @ParameterizedTest
  @MethodSource("unparseableStrings")
  void unparseableStringLiteralFailsValidation(UnboundPredicate predicate, String message) {
    assertThatThrownBy(() -> BINDER.bind(predicate))
        .isInstanceOf(ValidationException.class)
        .hasMessage(message);
  }

  static Object[][] nonStringStartsWith() {
    return new Object[][] {
      {
        startsWith(ref("x"), "a"),
        "Cannot bind ref(name=\"x\") starts with \"a\": starts with requires strings, got int and string"
      },
      {
        Expressions.predicate(Operation.STARTS_WITH, ref("s"), Literal.of(5)),
        "Cannot bind ref(name=\"s\") starts with 5: starts with requires strings, got string and int"
      }
    };
  }

  @ParameterizedTest
  @MethodSource("nonStringStartsWith")
  void startsWithOnNonStringFails(UnboundPredicate predicate, String message) {
    assertThatThrownBy(() -> BINDER.bind(predicate))
        .isInstanceOf(ValidationException.class)
        .hasMessage(message);
  }

  static Object[][] nonPrimitiveTypes() {
    return new Object[][] {
      {Types.StructType.of(Types.NestedField.optional(2, "a", Types.IntegerType.get()))},
      {Types.ListType.ofOptional(2, Types.IntegerType.get())},
      {Types.MapType.ofOptional(2, 3, Types.StringType.get(), Types.IntegerType.get())},
      {Types.VariantType.get()}
    };
  }

  @ParameterizedTest
  @MethodSource("nonPrimitiveTypes")
  void comparisonOfNonPrimitiveValuesFails(Type type) {
    Binder binder = Binder.of(Types.StructType.of(Types.NestedField.optional(1, "c", type)));
    assertThatThrownBy(() -> binder.bind(equal(ref("c"), ref("c"))))
        .isInstanceOf(ValidationException.class)
        .hasMessage(
            "Cannot bind ref(name=\"c\") = ref(name=\"c\"): comparisons require primitive values, got %s and %s",
            type, type);
  }

  static Object[][] unorderableTypes() {
    return new Object[][] {
      {Types.GeometryType.crs84()}, {Types.GeographyType.crs84()}, {Types.UnknownType.get()}
    };
  }

  @ParameterizedTest
  @MethodSource("unorderableTypes")
  void comparisonOfUnorderableValuesFails(Type type) {
    Binder binder = Binder.of(Types.StructType.of(Types.NestedField.optional(1, "c", type)));
    assertThatThrownBy(() -> binder.bind(equal(ref("c"), ref("c"))))
        .isInstanceOf(ValidationException.class)
        .hasMessage(
            "Cannot bind ref(name=\"c\") = ref(name=\"c\"): cannot compare %s values", type);
  }

  @Test
  void inWithLiteralsOutsideChildTypeMatchesLikeEqual() {
    BoundPredicate bound = BINDER.bind(in(ref("x"), 5, 3000000000L, 2.5));
    assertThat(bound.test(row(5))).isTrue();
    assertThat(bound.test(row(6))).isFalse();
    assertThat(bound.test(row(Integer.MAX_VALUE))).isFalse();
  }

  @Test
  void notInWithLiteralOutsideChildTypeMatchesLikeNotEqual() {
    BoundPredicate bound = BINDER.bind(notIn(ref("x"), 3000000000L));
    assertThat(bound.test(row(5))).isTrue();
    assertThat(bound.test(row((Object) null))).isTrue();
  }

  private static Literal<BigDecimal> decimal(int precision, int scale, String value) {
    return Literal.of(Types.DecimalType.of(precision, scale), new BigDecimal(value));
  }

  static Object[][] setsAlignedToOneType() {
    return new Object[][] {
      {in(ref("x"), 1, 2.5), Types.DoubleType.get(), List.of(Literal.of(1.0), Literal.of(2.5))},
      {
        in(ref("x"), 1, 3000000000L),
        Types.LongType.get(),
        List.of(Literal.of(1L), Literal.of(3000000000L))
      },
      {
        in(ref("l"), 1, 3000000000L),
        Types.LongType.get(),
        List.of(Literal.of(1L), Literal.of(3000000000L))
      },
      {
        in(ref("x"), 1, Literal.of(Types.LongType.get(), 2L)),
        Types.IntegerType.get(),
        List.of(Literal.of(1), Literal.of(2))
      },
      {
        in(ref("x"), 5, 3000000000L, 2.5),
        Types.DoubleType.get(),
        List.of(Literal.of(5.0), Literal.of(3000000000.0), Literal.of(2.5))
      },
      {
        in(ref("x"), 3000000000L, 4.0E9),
        Types.LongType.get(),
        List.of(Literal.of(3000000000L), Literal.of(4000000000L))
      },
      {
        in(ref("x"), 4.0E9, 3000000000L),
        Types.LongType.get(),
        List.of(Literal.of(4000000000L), Literal.of(3000000000L))
      },
      {
        in(ref("d"), 123456789),
        Types.DecimalType.of(11, 2),
        List.of(decimal(11, 2, "123456789.00"))
      },
      {
        in(ref("d"), 5, 123456789),
        Types.DecimalType.of(11, 2),
        List.of(decimal(11, 2, "5.00"), decimal(11, 2, "123456789.00"))
      },
      {
        in(ref("d"), new BigDecimal("12345678901.00")),
        Types.DecimalType.of(13, 2),
        List.of(decimal(13, 2, "12345678901.00"))
      },
      {
        in(ref("d"), new BigDecimal("1.00"), new BigDecimal("123456789012.34")),
        Types.DecimalType.of(14, 2),
        List.of(decimal(14, 2, "1.00"), decimal(14, 2, "123456789012.34"))
      },
      {
        in(ref("x"), 100, new BigDecimal("2.5")),
        Types.DecimalType.of(11, 1),
        List.of(decimal(11, 1, "100.0"), decimal(11, 1, "2.5"))
      },
      {
        in(ref("x"), new BigDecimal("12.5"), new BigDecimal("2.25")),
        Types.DecimalType.of(12, 2),
        List.of(decimal(12, 2, "12.50"), decimal(12, 2, "2.25"))
      },
      {
        in(ref("l"), 1, new BigDecimal("2.5")),
        Types.DecimalType.of(20, 1),
        List.of(decimal(20, 1, "1.0"), decimal(20, 1, "2.5"))
      }
    };
  }

  @ParameterizedTest
  @MethodSource("setsAlignedToOneType")
  void setConstantsAlignToOneType(
      UnboundPredicate predicate, Type.PrimitiveType expectedType, List<Literal<?>> expected) {
    SetPredicate<?> bound = (SetPredicate<?>) BINDER.bind(predicate);
    assertThat(bound.values()).extracting(Literal::type).containsOnly(expectedType);
    assertThat(bound.values()).containsExactlyElementsOf(expected);
  }

  static Object[][] comparisonsAndSingleConstantSets() {
    return new Object[][] {
      {
        equal(ref("d"), 123456789),
        in(ref("d"), 123456789),
        row(null, null, null, null, new BigDecimal("5.00"))
      },
      {equal(ref("d"), 123456789), in(ref("d"), 123456789), row()},
      {equal(ref("x"), new BigDecimal("2.5")), in(ref("x"), new BigDecimal("2.5")), row(2)},
      {equal(ref("x"), new BigDecimal("2.5")), in(ref("x"), new BigDecimal("2.5")), row()}
    };
  }

  @ParameterizedTest(name = "{index}: {0} and {1}")
  @MethodSource("comparisonsAndSingleConstantSets")
  void singleConstantSetMatchesEquality(
      UnboundPredicate comparison, UnboundPredicate set, TestHelpers.Row row) {
    BoundPredicate boundComparison = BINDER.bind(comparison);
    BoundPredicate boundSet = BINDER.bind(set);
    assertThat(boundSet.test(row)).isEqualTo(boundComparison.test(row));
    assertThat(boundSet.negate().test(row)).isEqualTo(boundComparison.negate().test(row));
  }

  static Object[][] setsThatCannotAlign() {
    return new Object[][] {
      {
        in(ref("x"), 1, "a"),
        "Cannot bind ref(name=\"x\") in (1, \"a\"): cannot align int and string"
      },
      {
        in(ref("x"), 1, true),
        "Cannot bind ref(name=\"x\") in (1, true): cannot align int and boolean"
      },
      {
        in(ref("dt"), "2024-01-01", 5),
        "Cannot bind ref(name=\"dt\") in (\"2024-01-01\", 5): "
            + "cannot align date and int (use an ISO-8601 string for date values)"
      },
      {
        in(ref("l"), 1, 2.5),
        "Cannot bind ref(name=\"l\") in (1, 2.5): cannot align long and double"
      },
      {
        in(ref("x"), 9007199254740993L, 2.5),
        "Cannot bind ref(name=\"x\") in (9007199254740993, 2.5): "
            + "constants 9007199254740993 (long) and 2.5 (double) have no common type with int"
      },
      {
        notIn(ref("x"), 9007199254740993L, 2.5),
        "Cannot bind ref(name=\"x\") not_in (9007199254740993, 2.5): "
            + "constants 9007199254740993 (long) and 2.5 (double) have no common type with int"
      },
      {
        in(ref("d"), new BigDecimal("1.234")),
        "Cannot bind ref(name=\"d\") in (1.234): cannot align decimal(10, 2) and decimal(4, 3)"
      }
    };
  }

  @ParameterizedTest
  @MethodSource("setsThatCannotAlign")
  void setConstantsThatCannotAlignFail(UnboundPredicate predicate, String message) {
    assertThatThrownBy(() -> BINDER.bind(predicate))
        .isInstanceOf(ValidationException.class)
        .hasMessage(message);
  }

  @Test
  void bindingNeverRewritesStructure() {
    // IS NULL on a required field stays a test instead of being rewritten to a constant
    BoundPredicate bound = BINDER.bind(isNull(ref("x")));
    assertThat(bound.op()).isEqualTo(Operation.IS_NULL);
    assertThat(bound.test(row(5))).isFalse();
    assertThat(bound.test(row((Object) null))).isTrue();
  }

  @Test
  void bindValueExpression() {
    BoundValueExpression<?> bound = BINDER.bind(ref("x"));
    assertThat(bound).isInstanceOf(BoundReference.class);
    assertThat(bound.type()).isEqualTo(Types.IntegerType.get());
    assertThat(bound.eval(row(42))).isEqualTo(42);
  }

  @Test
  void boundPredicateEvalReturnsBoolean() {
    BoundPredicate bound = BINDER.bind(equal(ref("x"), 5));
    assertThat(bound.eval(row(5))).isEqualTo(Boolean.TRUE);
    assertThat(bound.eval(row(6))).isEqualTo(Boolean.FALSE);
  }

  @Test
  void binderAccessors() {
    assertThat(BINDER.struct()).isSameAs(STRUCT);
    assertThat(BINDER.isCaseSensitive()).isTrue();
  }

  @Test
  void caseSensitiveAndInsensitiveBindersProduceEqualExpressions() {
    Binder caseSensitive = Binder.builder(STRUCT).caseSensitive(true).build();
    Binder caseInsensitive = Binder.builder(STRUCT).caseSensitive(false).build();
    assertThat(caseSensitive.bind(equal(ref("x"), 5)))
        .isEqualTo(caseInsensitive.bind(equal(ref("x"), 5)));
  }
}
