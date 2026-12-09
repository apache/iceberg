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
import org.apache.iceberg.TestHelpers;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.expressions.v2.Expression.Operation;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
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

  @Test
  void inLiteralThatCannotAlignFails() {
    assertThatThrownBy(() -> BINDER.bind(in(ref("x"), 1, "a")))
        .isInstanceOf(ValidationException.class)
        .hasMessage("Cannot bind ref(name=\"x\") in (1, \"a\"): cannot align int and string");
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
