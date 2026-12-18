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
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.nio.ByteBuffer;
import java.time.LocalDate;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;
import java.util.stream.IntStream;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.expressions.Expression.Operation;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.DateTimeUtil;
import org.apache.iceberg.variants.Variant;
import org.apache.iceberg.variants.VariantArray;
import org.apache.iceberg.variants.VariantMetadata;
import org.apache.iceberg.variants.VariantObject;
import org.apache.iceberg.variants.VariantPrimitive;
import org.apache.iceberg.variants.VariantTestUtil;
import org.apache.iceberg.variants.VariantValue;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.FieldSource;
import org.junit.jupiter.params.provider.ValueSource;

public class TestExpressionUtil {
  private static final Schema SCHEMA =
      new Schema(
          Types.NestedField.required(1, "id", Types.LongType.get()),
          Types.NestedField.required(2, "val", Types.IntegerType.get()),
          Types.NestedField.required(3, "val2", Types.IntegerType.get()),
          Types.NestedField.required(4, "ts", Types.TimestampType.withoutZone()),
          Types.NestedField.required(5, "tsns", Types.TimestampNanoType.withoutZone()),
          Types.NestedField.required(6, "date", Types.DateType.get()),
          Types.NestedField.required(7, "time", Types.DateType.get()),
          Types.NestedField.optional(8, "data", Types.StringType.get()),
          Types.NestedField.optional(9, "measurement", Types.DoubleType.get()),
          Types.NestedField.optional(10, "test", Types.IntegerType.get()),
          Types.NestedField.required(11, "var", Types.VariantType.get()));

  private static final Types.StructType STRUCT = SCHEMA.asStruct();

  private static final Types.StructType FLOAT_TEST =
      Types.StructType.of(Types.NestedField.optional(1, "test", Types.FloatType.get()));

  private static final List<Expression> UNARY_PREDICATES =
      List.of(
          Expressions.isNull("test"),
          Expressions.notNull("test"),
          Expressions.isNaN("test"),
          Expressions.notNaN("test"));

  private static final List<Expression> EXPRESSIONS =
      List.of(
          Expressions.isNull("data"),
          Expressions.notNull("data"),
          Expressions.isNaN("measurement"),
          Expressions.notNaN("measurement"),
          Expressions.lessThan("id", 5),
          Expressions.lessThanOrEqual("id", 5),
          Expressions.greaterThan("id", 5),
          Expressions.greaterThanOrEqual("id", 5),
          Expressions.equal("id", 5),
          Expressions.notEqual("id", 5),
          Expressions.in("id", 5, 6),
          Expressions.notIn("id", 5, 6),
          Expressions.startsWith("data", "aaa"),
          Expressions.notStartsWith("data", "aaa"),
          Expressions.alwaysTrue(),
          Expressions.alwaysFalse(),
          Expressions.and(Expressions.lessThan("id", 5), Expressions.notNull("data")),
          Expressions.or(Expressions.lessThan("id", 5), Expressions.notNull("data")));

  private static final List<UnboundTerm<?>> TERMS =
      List.of(
          Expressions.ref("id"),
          Expressions.truncate("id", 2),
          Expressions.bucket("id", 16),
          Expressions.year("ts"),
          Expressions.month("ts"),
          Expressions.day("ts"),
          Expressions.hour("ts"));

  /** Schema with struct, list, and map columns for {@link #testExtractByIdInclusiveNestedTypes}. */
  private static final Schema NESTED_EXTRACT_SCHEMA =
      new Schema(
          Types.NestedField.required(1, "top_id", Types.LongType.get()),
          Types.NestedField.optional(
              2,
              "st",
              Types.StructType.of(
                  Types.NestedField.required(3, "inner_i", Types.IntegerType.get()))),
          Types.NestedField.optional(
              4, "arr", Types.ListType.ofRequired(5, Types.IntegerType.get())),
          Types.NestedField.optional(
              6,
              "mp",
              Types.MapType.ofRequired(7, 8, Types.StringType.get(), Types.IntegerType.get())));

  private static final Types.StructType NESTED_EXTRACT_STRUCT = NESTED_EXTRACT_SCHEMA.asStruct();

  @ParameterizedTest
  @FieldSource("UNARY_PREDICATES")
  public void unchangedUnaryPredicates(Expression unary) {
    assertEquals(unary, ExpressionUtil.sanitize(unary));
    assertEquals(unary, ExpressionUtil.sanitize(FLOAT_TEST, unary, true));
  }

  @Test
  public void testSanitizeIn() {
    assertEquals(
        Expressions.in("test", "(2-digit-int)", "(3-digit-int)"),
        ExpressionUtil.sanitize(Expressions.in("test", 34, 345)));

    assertEquals(
        Expressions.in("test", "(2-digit-int)", "(3-digit-int)"),
        ExpressionUtil.sanitize(STRUCT, Expressions.in("test", 34, 345), true));

    assertThat(ExpressionUtil.toSanitizedString(Expressions.in("test", 34, 345)))
        .as("Sanitized string should be identical except for descriptive literal")
        .isEqualTo("test IN ((2-digit-int), (3-digit-int))");

    assertThat(ExpressionUtil.toSanitizedString(STRUCT, Expressions.in("test", 34, 345), true))
        .as("Sanitized string should be identical except for descriptive literal")
        .isEqualTo("test IN ((2-digit-int), (3-digit-int))");
  }

  @Test
  public void testSanitizeLongIn() {
    Object[] tooLongRange =
        IntStream.range(95, 95 + ExpressionUtil.LONG_IN_PREDICATE_ABBREVIATION_THRESHOLD)
            .boxed()
            .toArray();
    Object[] almostTooLongRange = Arrays.copyOf(tooLongRange, tooLongRange.length - 1);

    assertThat(ExpressionUtil.toSanitizedString(Expressions.in("test", almostTooLongRange)))
        .as("Sanitized string should be abbreviated")
        .isEqualTo(
            "test IN ((2-digit-int), (2-digit-int), (2-digit-int), (2-digit-int), (2-digit-int), (3-digit-int), (3-digit-int), (3-digit-int), (3-digit-int))");

    assertThat(ExpressionUtil.toSanitizedString(Expressions.in("test", tooLongRange)))
        .as("Sanitized string should be abbreviated")
        .isEqualTo("test IN ((2-digit-int), (3-digit-int), ... (8 values hidden, 10 in total))");

    Object[] tooLongStringsList =
        IntStream.range(0, ExpressionUtil.LONG_IN_PREDICATE_ABBREVIATION_THRESHOLD + 5)
            .mapToObj(i -> "string_" + i)
            .toArray();

    assertThat(ExpressionUtil.toSanitizedString(Expressions.in("test", tooLongStringsList)))
        .as("Sanitized string should be abbreviated")
        .isEqualTo(
            "test IN ((hash-14128790), (hash-1056a62b), (hash-22fd6340), (hash-3f9d20e4), (hash-136200f0), (hash-25fc9033), (hash-681d31e2), (hash-6c1796d4), (hash-382d143e), (hash-272f4e5b), ... (5 values hidden, 15 in total))");

    // The sanitization resulting in an expression tree does not abbreviate
    List<String> expectedValues = Lists.newArrayList();
    expectedValues.addAll(Collections.nCopies(5, "(2-digit-int)"));
    expectedValues.addAll(Collections.nCopies(5, "(3-digit-int)"));
    assertEquals(
        Expressions.in("test", expectedValues),
        ExpressionUtil.sanitize(Expressions.in("test", tooLongRange)));
  }

  @Test
  public void zeroAndNegativeNumberHandling() {
    assertThat(
            ExpressionUtil.toSanitizedString(
                Expressions.in(
                    "test",
                    0,
                    -1,
                    -100,
                    Integer.MIN_VALUE,
                    Integer.MAX_VALUE,
                    -1234567891234.4d,
                    Float.MAX_VALUE,
                    Double.MAX_VALUE)))
        .isEqualTo(
            "test IN ((1-digit-int), (1-digit-int), (3-digit-int), (10-digit-int), (10-digit-int), (13-digit-float), (39-digit-float), (309-digit-float))");
  }

  @Test
  public void testSanitizeNotIn() {
    assertEquals(
        Expressions.notIn("test", "(2-digit-int)", "(3-digit-int)"),
        ExpressionUtil.sanitize(Expressions.notIn("test", 34, 345)));

    assertThat(ExpressionUtil.toSanitizedString(Expressions.notIn("test", 34, 345)))
        .as("Sanitized string should be identical except for descriptive literal")
        .isEqualTo("test NOT IN ((2-digit-int), (3-digit-int))");

    assertThat(ExpressionUtil.toSanitizedString(STRUCT, Expressions.notIn("test", 34, 345), true))
        .as("Sanitized string should be identical except for descriptive literal")
        .isEqualTo("test NOT IN ((2-digit-int), (3-digit-int))");
  }

  @Test
  public void testSanitizeBoundIn() {
    Expression in = Binder.bind(STRUCT, Expressions.in("id", 1L, 2L), true);
    assertEquals(
        Expressions.in("id", "(1-digit-int)", "(1-digit-int)"), ExpressionUtil.sanitize(in));
    assertThat(ExpressionUtil.toSanitizedString(in))
        .isEqualTo("id IN ((1-digit-int), (1-digit-int))");

    Expression notIn = Binder.bind(STRUCT, Expressions.notIn("id", 1L, 2L), true);
    assertEquals(
        Expressions.notIn("id", "(1-digit-int)", "(1-digit-int)"), ExpressionUtil.sanitize(notIn));
    assertThat(ExpressionUtil.toSanitizedString(notIn))
        .isEqualTo("id NOT IN ((1-digit-int), (1-digit-int))");
  }

  @Test
  public void testSanitizeInWithStructUsesColumnType() {
    // timestamp values passed as micros are only recognized as timestamps after binding
    long ninetyMinutesAgo =
        DateTimeUtil.microsFromTimestamptz(OffsetDateTime.now().minusMinutes(90));
    long ninetyOneMinutesAgo =
        DateTimeUtil.microsFromTimestamptz(OffsetDateTime.now().minusMinutes(91));
    Expression in = Expressions.in("ts", ninetyMinutesAgo, ninetyOneMinutesAgo);

    assertEquals(
        Expressions.in("ts", "(timestamp-1-hours-ago)", "(timestamp-1-hours-ago)"),
        ExpressionUtil.sanitize(STRUCT, in, true));
    assertThat(ExpressionUtil.toSanitizedString(STRUCT, in, true))
        .isEqualTo("ts IN ((timestamp-1-hours-ago), (timestamp-1-hours-ago))");

    Expression filter =
        Expressions.and(
            Expressions.greaterThan("ts", ninetyMinutesAgo), Expressions.in("id", 1L, 2L));
    assertThat(ExpressionUtil.toSanitizedString(STRUCT, filter, true))
        .isEqualTo("(ts > (timestamp-1-hours-ago) AND id IN ((1-digit-int), (1-digit-int)))");
  }

  @Test
  public void testSanitizeBoundTimestampNanoIn() {
    String ninetyMinutesAgo =
        OffsetDateTime.now()
            .minusMinutes(90)
            .atZoneSameInstant(ZoneOffset.UTC)
            .toLocalDateTime()
            .toString();
    String ninetyOneMinutesAgo =
        OffsetDateTime.now()
            .minusMinutes(91)
            .atZoneSameInstant(ZoneOffset.UTC)
            .toLocalDateTime()
            .toString();
    Expression in =
        Binder.bind(STRUCT, Expressions.in("tsns", ninetyMinutesAgo, ninetyOneMinutesAgo), true);

    assertEquals(
        Expressions.in("tsns", "(timestamp-1-hours-ago)", "(timestamp-1-hours-ago)"),
        ExpressionUtil.sanitize(in));
    assertThat(ExpressionUtil.toSanitizedString(in))
        .isEqualTo("tsns IN ((timestamp-1-hours-ago), (timestamp-1-hours-ago))");
  }

  @Test
  public void testSanitizeBoundDateIn() {
    LocalDate currentDate = LocalDate.now(ZoneOffset.UTC);
    String lastWeek = currentDate.minusWeeks(1).toString();
    String twoWeeksAgo = currentDate.minusWeeks(2).toString();
    Expression in = Binder.bind(STRUCT, Expressions.in("date", lastWeek, twoWeeksAgo), true);

    assertThat(ExpressionUtil.toSanitizedString(in))
        .isIn(
            "date IN ((date-7-days-ago), (date-14-days-ago))",
            "date IN ((date-14-days-ago), (date-7-days-ago))");
  }

  @Test
  public void testSanitizeLongNotIn() {
    Object[] tooLongRange =
        IntStream.range(95, 95 + ExpressionUtil.LONG_IN_PREDICATE_ABBREVIATION_THRESHOLD)
            .boxed()
            .toArray();
    Object[] almostTooLongRange = Arrays.copyOf(tooLongRange, tooLongRange.length - 1);

    assertThat(ExpressionUtil.toSanitizedString(Expressions.notIn("test", almostTooLongRange)))
        .as("Sanitized string should be abbreviated")
        .isEqualTo(
            "test NOT IN ((2-digit-int), (2-digit-int), (2-digit-int), (2-digit-int), (2-digit-int), (3-digit-int), (3-digit-int), (3-digit-int), (3-digit-int))");

    assertThat(ExpressionUtil.toSanitizedString(Expressions.notIn("test", tooLongRange)))
        .as("Sanitized string should be abbreviated")
        .isEqualTo(
            "test NOT IN ((2-digit-int), (3-digit-int), ... (8 values hidden, 10 in total))");

    // The sanitization resulting in an expression tree does not abbreviate
    List<String> expectedValues = Lists.newArrayList();
    expectedValues.addAll(Collections.nCopies(5, "(2-digit-int)"));
    expectedValues.addAll(Collections.nCopies(5, "(3-digit-int)"));
    assertEquals(
        Expressions.notIn("test", expectedValues),
        ExpressionUtil.sanitize(Expressions.notIn("test", tooLongRange)));
  }

  @Test
  public void testSanitizeLessThan() {
    assertEquals(
        Expressions.lessThan("test", "(2-digit-int)"),
        ExpressionUtil.sanitize(Expressions.lessThan("test", 34)));

    assertEquals(
        Expressions.lessThan("test", "(2-digit-int)"),
        ExpressionUtil.sanitize(STRUCT, Expressions.lessThan("test", 34), true));

    assertThat(ExpressionUtil.toSanitizedString(Expressions.lessThan("test", 34)))
        .as("Sanitized string should be identical except for descriptive literal")
        .isEqualTo("test < (2-digit-int)");

    assertThat(ExpressionUtil.toSanitizedString(STRUCT, Expressions.lessThan("test", 34), true))
        .as("Sanitized string should be identical except for descriptive literal")
        .isEqualTo("test < (2-digit-int)");
  }

  @Test
  public void testSanitizeLessThanOrEqual() {
    assertEquals(
        Expressions.lessThanOrEqual("test", "(2-digit-int)"),
        ExpressionUtil.sanitize(Expressions.lessThanOrEqual("test", 34)));

    assertEquals(
        Expressions.lessThanOrEqual("test", "(2-digit-int)"),
        ExpressionUtil.sanitize(STRUCT, Expressions.lessThanOrEqual("test", 34), true));

    assertThat(ExpressionUtil.toSanitizedString(Expressions.lessThanOrEqual("test", 34)))
        .as("Sanitized string should be identical except for descriptive literal")
        .isEqualTo("test <= (2-digit-int)");

    assertThat(
            ExpressionUtil.toSanitizedString(STRUCT, Expressions.lessThanOrEqual("test", 34), true))
        .as("Sanitized string should be identical except for descriptive literal")
        .isEqualTo("test <= (2-digit-int)");
  }

  @Test
  public void testSanitizeGreaterThan() {
    assertEquals(
        Expressions.greaterThan("test", "(2-digit-int)"),
        ExpressionUtil.sanitize(Expressions.greaterThan("test", 34)));

    assertEquals(
        Expressions.greaterThan("test", "(2-digit-int)"),
        ExpressionUtil.sanitize(STRUCT, Expressions.greaterThan("test", 34), true));

    assertThat(ExpressionUtil.toSanitizedString(Expressions.greaterThan("test", 34)))
        .as("Sanitized string should be identical except for descriptive literal")
        .isEqualTo("test > (2-digit-int)");

    assertThat(ExpressionUtil.toSanitizedString(STRUCT, Expressions.greaterThan("test", 34), true))
        .as("Sanitized string should be identical except for descriptive literal")
        .isEqualTo("test > (2-digit-int)");
  }

  @Test
  public void testSanitizeGreaterThanOrEqual() {
    assertEquals(
        Expressions.greaterThanOrEqual("test", "(2-digit-int)"),
        ExpressionUtil.sanitize(Expressions.greaterThanOrEqual("test", 34)));

    assertEquals(
        Expressions.greaterThanOrEqual("test", "(2-digit-int)"),
        ExpressionUtil.sanitize(STRUCT, Expressions.greaterThanOrEqual("test", 34), true));

    assertThat(ExpressionUtil.toSanitizedString(Expressions.greaterThanOrEqual("test", 34)))
        .as("Sanitized string should be identical except for descriptive literal")
        .isEqualTo("test >= (2-digit-int)");

    assertThat(
            ExpressionUtil.toSanitizedString(
                STRUCT, Expressions.greaterThanOrEqual("test", 34), true))
        .as("Sanitized string should be identical except for descriptive literal")
        .isEqualTo("test >= (2-digit-int)");
  }

  @Test
  public void testSanitizeEqual() {
    assertEquals(
        Expressions.equal("test", "(2-digit-int)"),
        ExpressionUtil.sanitize(Expressions.equal("test", 34)));

    assertEquals(
        Expressions.equal("test", "(2-digit-int)"),
        ExpressionUtil.sanitize(STRUCT, Expressions.equal("test", 34), true));

    assertThat(ExpressionUtil.toSanitizedString(Expressions.equal("test", 34)))
        .as("Sanitized string should be identical except for descriptive literal")
        .isEqualTo("test = (2-digit-int)");

    assertThat(ExpressionUtil.toSanitizedString(STRUCT, Expressions.equal("test", 34), true))
        .as("Sanitized string should be identical except for descriptive literal")
        .isEqualTo("test = (2-digit-int)");
  }

  @Test
  public void testSanitizeNotEqual() {
    assertEquals(
        Expressions.notEqual("test", "(2-digit-int)"),
        ExpressionUtil.sanitize(Expressions.notEqual("test", 34)));

    assertEquals(
        Expressions.notEqual("test", "(2-digit-int)"),
        ExpressionUtil.sanitize(STRUCT, Expressions.notEqual("test", 34), true));

    assertThat(ExpressionUtil.toSanitizedString(Expressions.notEqual("test", 34)))
        .as("Sanitized string should be identical except for descriptive literal")
        .isEqualTo("test != (2-digit-int)");

    assertThat(ExpressionUtil.toSanitizedString(STRUCT, Expressions.notEqual("test", 34), true))
        .as("Sanitized string should be identical except for descriptive literal")
        .isEqualTo("test != (2-digit-int)");
  }

  @Test
  public void testSanitizeStartsWith() {
    assertEquals(
        Expressions.startsWith("test", "(hash-34d05fb7)"),
        ExpressionUtil.sanitize(Expressions.startsWith("test", "aaa")));

    assertEquals(
        Expressions.startsWith("data", "(hash-34d05fb7)"),
        ExpressionUtil.sanitize(STRUCT, Expressions.startsWith("data", "aaa"), true));

    assertThat(ExpressionUtil.toSanitizedString(Expressions.startsWith("test", "aaa")))
        .as("Sanitized string should be identical except for descriptive literal")
        .isEqualTo("test STARTS WITH (hash-34d05fb7)");

    assertThat(
            ExpressionUtil.toSanitizedString(STRUCT, Expressions.startsWith("data", "aaa"), true))
        .as("Sanitized string should be identical except for descriptive literal")
        .isEqualTo("data STARTS WITH (hash-34d05fb7)");
  }

  @Test
  public void testSanitizeNotStartsWith() {
    assertEquals(
        Expressions.notStartsWith("test", "(hash-34d05fb7)"),
        ExpressionUtil.sanitize(Expressions.notStartsWith("test", "aaa")));

    assertEquals(
        Expressions.notStartsWith("data", "(hash-34d05fb7)"),
        ExpressionUtil.sanitize(STRUCT, Expressions.notStartsWith("data", "aaa"), true));

    assertThat(ExpressionUtil.toSanitizedString(Expressions.notStartsWith("test", "aaa")))
        .as("Sanitized string should be identical except for descriptive literal")
        .isEqualTo("test NOT STARTS WITH (hash-34d05fb7)");

    assertThat(
            ExpressionUtil.toSanitizedString(
                STRUCT, Expressions.notStartsWith("data", "aaa"), true))
        .as("Sanitized string should be identical except for descriptive literal")
        .isEqualTo("data NOT STARTS WITH (hash-34d05fb7)");
  }

  @Test
  public void testSanitizeTransformedTerm() {
    assertEquals(
        Expressions.equal(Expressions.truncate("test", 2), "(2-digit-int)"),
        ExpressionUtil.sanitize(Expressions.equal(Expressions.truncate("test", 2), 34)));

    assertEquals(
        Expressions.equal(Expressions.truncate("test", 2), "(2-digit-int)"),
        ExpressionUtil.sanitize(
            STRUCT, Expressions.equal(Expressions.truncate("test", 2), 34), true));

    assertThat(
            ExpressionUtil.toSanitizedString(
                Expressions.equal(Expressions.truncate("test", 2), 34)))
        .as("Sanitized string should be identical except for descriptive literal")
        .isEqualTo("truncate[2](test) = (2-digit-int)");

    assertThat(
            ExpressionUtil.toSanitizedString(
                STRUCT, Expressions.equal(Expressions.truncate("test", 2), 34), true))
        .as("Sanitized string should be identical except for descriptive literal")
        .isEqualTo("truncate[2](test) = (2-digit-int)");
  }

  @Test
  void sanitizeIdReference() {
    Expression expr = Expressions.predicate(Operation.EQ, Expressions.ref(2), Expressions.lit(5));

    assertThat(ExpressionUtil.sanitize(expr)).hasToString("ref(id=2) == \"(1-digit-int)\"");
    assertThat(ExpressionUtil.sanitize(STRUCT, expr, true))
        .hasToString("ref(name=\"val\") == \"(1-digit-int)\"");
    assertThat(ExpressionUtil.toSanitizedString(expr)).isEqualTo("ref(id=2) = (1-digit-int)");
    assertThat(ExpressionUtil.toSanitizedString(STRUCT, expr, true))
        .isEqualTo("val = (1-digit-int)");
  }

  @Test
  void sanitizeTransformOfIdReference() {
    Expression expr =
        Expressions.predicate(
            Operation.EQ,
            Expressions.apply(Expressions.function("iceberg_functions", "day"), Expressions.ref(6)),
            Expressions.lit(5));

    assertThat(ExpressionUtil.sanitize(expr)).hasToString("day(ref(id=6)) == \"(1-digit-int)\"");
    assertThat(ExpressionUtil.sanitize(STRUCT, expr, true))
        .hasToString("day(ref(name=\"date\")) == \"(date)\"");
    assertThat(ExpressionUtil.toSanitizedString(expr)).isEqualTo("day(ref(id=6)) = (1-digit-int)");
    assertThat(ExpressionUtil.toSanitizedString(STRUCT, expr, true))
        .isEqualTo("day(date) = (date)");
  }

  @Test
  void sanitizeTransformOfIdReferenceThatCannotBind() {
    Expression expr =
        Expressions.predicate(
            Operation.EQ,
            Expressions.apply(Expressions.function("iceberg_functions", "day"), Expressions.ref(3)),
            Expressions.lit(5));

    assertThat(ExpressionUtil.toSanitizedString(expr)).isEqualTo("day(ref(id=3)) = (1-digit-int)");
    assertThat(ExpressionUtil.toSanitizedString(STRUCT, expr, true))
        .isEqualTo("day(ref(id=3)) = (1-digit-int)");
  }

  @Test
  void sanitizeComparisonOfTransformAndIdReference() {
    Expression expr =
        Expressions.predicate(
            Operation.LT,
            Expressions.apply(
                Expressions.function("iceberg_functions", "bucket"),
                Expressions.lit(16),
                Expressions.ref(1)),
            Expressions.ref(2));

    assertThat(ExpressionUtil.sanitize(expr)).hasToString("bucket[16](ref(id=1)) < ref(id=2)");
    assertThat(ExpressionUtil.sanitize(STRUCT, expr, true))
        .hasToString("bucket[16](ref(name=\"id\")) < ref(name=\"val\")");
    assertThat(ExpressionUtil.toSanitizedString(expr))
        .isEqualTo("bucket[16](ref(id=1)) < ref(id=2)");
    assertThat(ExpressionUtil.toSanitizedString(STRUCT, expr, true))
        .isEqualTo("bucket[16](id) < val");
  }

  @Test
  void sanitizeComparisonOfReferences() {
    Expression expr =
        Expressions.predicate(Operation.LT, Expressions.ref("id"), Expressions.ref("val"));

    assertThat(ExpressionUtil.sanitize(expr))
        .isInstanceOf(UnboundComparison.class)
        .hasToString("ref(name=\"id\") < ref(name=\"val\")");
    assertThat(ExpressionUtil.sanitize(STRUCT, expr, true))
        .isInstanceOf(UnboundComparison.class)
        .hasToString("ref(name=\"id\") < ref(name=\"val\")");
    assertThat(ExpressionUtil.toSanitizedString(expr)).isEqualTo("id < val");
    assertThat(ExpressionUtil.toSanitizedString(STRUCT, expr, true)).isEqualTo("id < val");
  }

  @Test
  void sanitizeComparisonOfIdReferences() {
    Expression expr = Expressions.predicate(Operation.LT, Expressions.ref(2), Expressions.ref(3));

    assertThat(ExpressionUtil.sanitize(expr)).hasToString("ref(id=2) < ref(id=3)");
    assertThat(ExpressionUtil.sanitize(STRUCT, expr, true))
        .hasToString("ref(name=\"val\") < ref(name=\"val2\")");
    assertThat(ExpressionUtil.toSanitizedString(expr)).isEqualTo("ref(id=2) < ref(id=3)");
    assertThat(ExpressionUtil.toSanitizedString(STRUCT, expr, true)).isEqualTo("val < val2");
  }

  @Test
  void sanitizeComparisonOfLiterals() {
    Expression expr = Expressions.predicate(Operation.LT, Expressions.lit(1), Expressions.lit(34));

    assertThat(ExpressionUtil.sanitize(expr)).hasToString("\"(1-digit-int)\" < \"(2-digit-int)\"");
    assertThat(ExpressionUtil.sanitize(STRUCT, expr, true))
        .hasToString("\"(1-digit-int)\" < \"(2-digit-int)\"");
    assertThat(ExpressionUtil.toSanitizedString(expr)).isEqualTo("(1-digit-int) < (2-digit-int)");
    assertThat(ExpressionUtil.toSanitizedString(STRUCT, expr, true))
        .isEqualTo("(1-digit-int) < (2-digit-int)");
  }

  @Test
  void sanitizeFunctionCallArguments() {
    Expression expr =
        Expressions.predicate(
            Operation.EQ,
            Expressions.apply(
                Expressions.function("iceberg_functions", "if_else"),
                Expressions.lessThan("val", 5),
                Expressions.ref("val2"),
                Expressions.lit(34)),
            Expressions.lit(7));

    assertThat(ExpressionUtil.sanitize(expr))
        .hasToString(
            "iceberg_functions.if_else(ref(name=\"val\") < \"(1-digit-int)\", "
                + "ref(name=\"val2\"), \"(2-digit-int)\") == \"(1-digit-int)\"");
    assertThat(ExpressionUtil.sanitize(STRUCT, expr, true))
        .hasToString(
            "iceberg_functions.if_else(ref(name=\"val\") < \"(1-digit-int)\", "
                + "ref(name=\"val2\"), \"(2-digit-int)\") == \"(1-digit-int)\"");
    assertThat(ExpressionUtil.toSanitizedString(expr))
        .isEqualTo(
            "iceberg_functions.if_else(val < (1-digit-int), val2, (2-digit-int)) = (1-digit-int)");
    assertThat(ExpressionUtil.toSanitizedString(STRUCT, expr, true))
        .isEqualTo(
            "iceberg_functions.if_else(val < (1-digit-int), val2, (2-digit-int)) = (1-digit-int)");
  }

  @Test
  void sanitizeUnresolvedFunctionCall() {
    Expression expr =
        Expressions.predicate(
            Operation.EQ,
            Expressions.apply(
                Expressions.function("catalog", "ns", "f"),
                Expressions.ref("val"),
                Expressions.lit(5)),
            Expressions.lit(7));

    assertThat(ExpressionUtil.sanitize(expr))
        .hasToString("catalog.ns.f(ref(name=\"val\"), \"(1-digit-int)\") == \"(1-digit-int)\"");
    assertThat(ExpressionUtil.sanitize(STRUCT, expr, true))
        .hasToString("catalog.ns.f(ref(name=\"val\"), \"(1-digit-int)\") == \"(1-digit-int)\"");
    assertThat(ExpressionUtil.toSanitizedString(expr))
        .isEqualTo("catalog.ns.f(val, (1-digit-int)) = (1-digit-int)");
    assertThat(ExpressionUtil.toSanitizedString(STRUCT, expr, true))
        .isEqualTo("catalog.ns.f(val, (1-digit-int)) = (1-digit-int)");
  }

  @Test
  void sanitizeInOverFunctionCall() {
    Expression in =
        Expressions.predicate(
            Operation.IN,
            Expressions.apply(
                Expressions.function("iceberg_functions", "if_else"),
                Expressions.isNull("data"),
                Expressions.ref("val"),
                Expressions.lit(34)),
            List.of(1, 2));

    assertThat(ExpressionUtil.toSanitizedString(in))
        .isEqualTo(
            "iceberg_functions.if_else(data IS NULL, val, (2-digit-int)) "
                + "IN ((1-digit-int), (1-digit-int))");
    assertThat(ExpressionUtil.toSanitizedString(STRUCT, in, true))
        .isEqualTo(
            "iceberg_functions.if_else(data IS NULL, val, (2-digit-int)) "
                + "IN ((1-digit-int), (1-digit-int))");
  }

  @Test
  void sanitizeNotInOverFunctionCall() {
    Expression notIn =
        Expressions.predicate(
            Operation.NOT_IN,
            Expressions.apply(
                Expressions.function("iceberg_functions", "if_else"),
                Expressions.isNull("data"),
                Expressions.ref("val"),
                Expressions.lit(34)),
            List.of(1, 2));

    assertThat(ExpressionUtil.toSanitizedString(notIn))
        .isEqualTo(
            "iceberg_functions.if_else(data IS NULL, val, (2-digit-int)) "
                + "NOT IN ((1-digit-int), (1-digit-int))");
    assertThat(ExpressionUtil.toSanitizedString(STRUCT, notIn, true))
        .isEqualTo(
            "iceberg_functions.if_else(data IS NULL, val, (2-digit-int)) "
                + "NOT IN ((1-digit-int), (1-digit-int))");
  }

  @Test
  public void testSanitizeLong() {
    assertEquals(
        Expressions.equal("test", "(2-digit-int)"),
        ExpressionUtil.sanitize(Expressions.equal("test", 34L)));

    assertEquals(
        Expressions.equal("id", "(2-digit-int)"),
        ExpressionUtil.sanitize(STRUCT, Expressions.equal("id", 34L), true));

    assertThat(ExpressionUtil.toSanitizedString(Expressions.equal("test", 34L)))
        .as("Sanitized string should be identical except for descriptive literal")
        .isEqualTo("test = (2-digit-int)");

    assertThat(ExpressionUtil.toSanitizedString(STRUCT, Expressions.equal("id", 34L), true))
        .as("Sanitized string should be identical except for descriptive literal")
        .isEqualTo("id = (2-digit-int)");
  }

  @Test
  public void testSanitizeFloat() {
    assertEquals(
        Expressions.equal("test", "(2-digit-float)"),
        ExpressionUtil.sanitize(Expressions.equal("test", 34.12F)));

    assertEquals(
        Expressions.equal("test", "(2-digit-float)"),
        ExpressionUtil.sanitize(STRUCT, Expressions.equal("test", 34.12F), true));

    assertThat(ExpressionUtil.toSanitizedString(Expressions.equal("test", 34.12F)))
        .as("Sanitized string should be identical except for descriptive literal")
        .isEqualTo("test = (2-digit-float)");

    assertThat(ExpressionUtil.toSanitizedString(STRUCT, Expressions.equal("test", 34.12F), true))
        .as("Sanitized string should be identical except for descriptive literal")
        .isEqualTo("test = (2-digit-float)");
  }

  @Test
  public void testSanitizeDouble() {
    assertEquals(
        Expressions.equal("test", "(2-digit-float)"),
        ExpressionUtil.sanitize(Expressions.equal("test", 34.12D)));

    assertEquals(
        Expressions.equal("measurement", "(2-digit-float)"),
        ExpressionUtil.sanitize(STRUCT, Expressions.equal("measurement", 34.12D), true));

    assertThat(ExpressionUtil.toSanitizedString(Expressions.equal("test", 34.12D)))
        .as("Sanitized string should be identical except for descriptive literal")
        .isEqualTo("test = (2-digit-float)");

    assertThat(ExpressionUtil.toSanitizedString(Expressions.equal("measurement", 34.12D)))
        .as("Sanitized string should be identical except for descriptive literal")
        .isEqualTo("measurement = (2-digit-float)");
  }

  @Test
  public void testSanitizeDate() {
    assertEquals(
        Expressions.equal("test", "(date)"),
        ExpressionUtil.sanitize(Expressions.equal("test", "2022-04-29")));

    assertEquals(
        Expressions.equal("date", "(date)"),
        ExpressionUtil.sanitize(Expressions.equal("date", "2022-04-29").bind(STRUCT, true)));

    assertEquals(
        Expressions.equal("date", "(date)"),
        ExpressionUtil.sanitize(STRUCT, Expressions.equal("date", "2022-04-29"), true));

    assertThat(ExpressionUtil.toSanitizedString(Expressions.equal("test", "2022-04-29")))
        .as("Sanitized string should be identical except for descriptive literal")
        .isEqualTo("test = (date)");

    assertThat(
            ExpressionUtil.toSanitizedString(STRUCT, Expressions.equal("date", "2022-04-29"), true))
        .as("Sanitized string should be identical except for descriptive literal")
        .isEqualTo("date = (date)");
  }

  @Test
  public void testSanitizeTime() {
    long micros = DateTimeUtil.microsFromTimestamptz(OffsetDateTime.now()) / 1000000;
    String currentTime = DateTimeUtil.microsToIsoTime(micros);

    assertEquals(
        Expressions.equal("test", "(time)"),
        ExpressionUtil.sanitize(Expressions.equal("test", currentTime)));

    assertEquals(
        Expressions.equal("time", "(time)"),
        ExpressionUtil.sanitize(STRUCT, Expressions.equal("time", currentTime), true));

    assertThat(ExpressionUtil.toSanitizedString(Expressions.equal("test", currentTime)))
        .as("Sanitized string should be identical except for descriptive literal")
        .isEqualTo("test = (time)");

    assertThat(
            ExpressionUtil.toSanitizedString(STRUCT, Expressions.equal("time", currentTime), true))
        .as("Sanitized string should be identical except for descriptive literal")
        .isEqualTo("time = (time)");
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "2022-04-29T23:49:51",
        "2022-04-29T23:49:51.123456",
        "2022-04-29T23:49:51-07:00",
        "2022-04-29T23:49:51.123456+01:00",
        "2022-04-29T23:49:51.123456789",
        "2022-04-29T23:49:51.123456789+01:00"
      })
  public void sanitizeTimestamp(String timestamp) {
    assertEquals(
        Expressions.equal("test", "(timestamp)"),
        ExpressionUtil.sanitize(Expressions.equal("test", timestamp)));

    assertEquals(
        Expressions.equal("ts", "(timestamp)"),
        ExpressionUtil.sanitize(STRUCT, Expressions.equal("ts", timestamp), true));

    assertThat(ExpressionUtil.toSanitizedString(Expressions.equal("test", timestamp)))
        .as("Sanitized string should be identical except for descriptive literal")
        .isEqualTo("test = (timestamp)");

    assertThat(ExpressionUtil.toSanitizedString(STRUCT, Expressions.equal("ts", timestamp), true))
        .as("Sanitized string should be identical except for descriptive literal")
        .isEqualTo("ts = (timestamp)");
  }

  @Test
  public void testSanitizeTimestampAboutNow() {
    // this string is the current UTC time, without a zone offset
    String nowLocal =
        OffsetDateTime.now().atZoneSameInstant(ZoneOffset.UTC).toLocalDateTime().toString();

    assertEquals(
        Expressions.equal("test", "(timestamp-about-now)"),
        ExpressionUtil.sanitize(Expressions.equal("test", nowLocal)));

    assertEquals(
        Expressions.equal("test", "(timestamp-about-now)"),
        ExpressionUtil.sanitize(
            Expressions.predicate(
                Expression.Operation.EQ,
                "test",
                Literal.of(nowLocal).to(Types.TimestampType.withoutZone()))));
    assertEquals(
        Expressions.equal("test", "(timestamp-about-now)"),
        ExpressionUtil.sanitize(
            Expressions.predicate(
                Expression.Operation.EQ,
                "test",
                Literal.of(nowLocal).to(Types.TimestampNanoType.withoutZone()))));

    assertThat(ExpressionUtil.toSanitizedString(Expressions.equal("test", nowLocal)))
        .as("Sanitized string should be identical except for descriptive literal")
        .isEqualTo("test = (timestamp-about-now)");
  }

  @Test
  public void testSanitizeTimestampPast() {
    String ninetyMinutesAgoLocal =
        OffsetDateTime.now()
            .minusMinutes(90)
            .atZoneSameInstant(ZoneOffset.UTC)
            .toLocalDateTime()
            .toString();

    assertEquals(
        Expressions.equal("test", "(timestamp-1-hours-ago)"),
        ExpressionUtil.sanitize(Expressions.equal("test", ninetyMinutesAgoLocal)));

    assertEquals(
        Expressions.equal("test", "(timestamp-1-hours-ago)"),
        ExpressionUtil.sanitize(
            Expressions.predicate(
                Expression.Operation.EQ,
                "test",
                Literal.of(ninetyMinutesAgoLocal).to(Types.TimestampType.withoutZone()))));
    assertEquals(
        Expressions.equal("test", "(timestamp-1-hours-ago)"),
        ExpressionUtil.sanitize(
            Expressions.predicate(
                Expression.Operation.EQ,
                "test",
                Literal.of(ninetyMinutesAgoLocal).to(Types.TimestampNanoType.withoutZone()))));

    assertThat(ExpressionUtil.toSanitizedString(Expressions.equal("test", ninetyMinutesAgoLocal)))
        .as("Sanitized string should be identical except for descriptive literal")
        .isEqualTo("test = (timestamp-1-hours-ago)");
  }

  @Test
  public void testSanitizeTimestampLastWeek() {
    String lastWeekLocal =
        OffsetDateTime.now()
            .minusHours(180)
            .atZoneSameInstant(ZoneOffset.UTC)
            .toLocalDateTime()
            .toString();

    assertEquals(
        Expressions.equal("test", "(timestamp-7-days-ago)"),
        ExpressionUtil.sanitize(Expressions.equal("test", lastWeekLocal)));

    assertEquals(
        Expressions.equal("test", "(timestamp-7-days-ago)"),
        ExpressionUtil.sanitize(
            Expressions.predicate(
                Expression.Operation.EQ,
                "test",
                Literal.of(lastWeekLocal).to(Types.TimestampType.withoutZone()))));
    assertEquals(
        Expressions.equal("test", "(timestamp-7-days-ago)"),
        ExpressionUtil.sanitize(
            Expressions.predicate(
                Expression.Operation.EQ,
                "test",
                Literal.of(lastWeekLocal).to(Types.TimestampNanoType.withoutZone()))));

    assertThat(ExpressionUtil.toSanitizedString(Expressions.equal("test", lastWeekLocal)))
        .as("Sanitized string should be identical except for descriptive literal")
        .isEqualTo("test = (timestamp-7-days-ago)");
  }

  @Test
  public void testSanitizeTimestampFuture() {
    String ninetyMinutesFromNowLocal =
        OffsetDateTime.now()
            .plusMinutes(90)
            .atZoneSameInstant(ZoneOffset.UTC)
            .toLocalDateTime()
            .toString();

    assertEquals(
        Expressions.equal("test", "(timestamp-1-hours-from-now)"),
        ExpressionUtil.sanitize(Expressions.equal("test", ninetyMinutesFromNowLocal)));

    assertEquals(
        Expressions.equal("test", "(timestamp-1-hours-from-now)"),
        ExpressionUtil.sanitize(
            Expressions.predicate(
                Expression.Operation.EQ,
                "test",
                Literal.of(ninetyMinutesFromNowLocal).to(Types.TimestampType.withoutZone()))));
    assertEquals(
        Expressions.equal("test", "(timestamp-1-hours-from-now)"),
        ExpressionUtil.sanitize(
            Expressions.predicate(
                Expression.Operation.EQ,
                "test",
                Literal.of(ninetyMinutesFromNowLocal).to(Types.TimestampNanoType.withoutZone()))));

    assertThat(
            ExpressionUtil.toSanitizedString(Expressions.equal("test", ninetyMinutesFromNowLocal)))
        .as("Sanitized string should be identical except for descriptive literal")
        .isEqualTo("test = (timestamp-1-hours-from-now)");
  }

  @Test
  public void testSanitizeTimestamptzAboutNow() {
    // this string is the current time with the local zone offset
    String nowUtc = OffsetDateTime.now().toString();

    assertEquals(
        Expressions.equal("test", "(timestamp-about-now)"),
        ExpressionUtil.sanitize(Expressions.equal("test", nowUtc)));

    assertEquals(
        Expressions.equal("test", "(timestamp-about-now)"),
        ExpressionUtil.sanitize(
            Expressions.predicate(
                Expression.Operation.EQ,
                "test",
                Literal.of(nowUtc).to(Types.TimestampType.withZone()))));
    assertEquals(
        Expressions.equal("test", "(timestamp-about-now)"),
        ExpressionUtil.sanitize(
            Expressions.predicate(
                Expression.Operation.EQ,
                "test",
                Literal.of(nowUtc).to(Types.TimestampNanoType.withZone()))));

    assertThat(ExpressionUtil.toSanitizedString(Expressions.equal("test", nowUtc)))
        .as("Sanitized string should be identical except for descriptive literal")
        .isEqualTo("test = (timestamp-about-now)");
  }

  @Test
  public void testSanitizeTimestamptzPast() {
    String ninetyMinutesAgoUtc = OffsetDateTime.now().minusMinutes(90).toString();

    assertEquals(
        Expressions.equal("test", "(timestamp-1-hours-ago)"),
        ExpressionUtil.sanitize(Expressions.equal("test", ninetyMinutesAgoUtc)));

    assertEquals(
        Expressions.equal("test", "(timestamp-1-hours-ago)"),
        ExpressionUtil.sanitize(
            Expressions.predicate(
                Expression.Operation.EQ,
                "test",
                Literal.of(ninetyMinutesAgoUtc).to(Types.TimestampType.withZone()))));
    assertEquals(
        Expressions.equal("test", "(timestamp-1-hours-ago)"),
        ExpressionUtil.sanitize(
            Expressions.predicate(
                Expression.Operation.EQ,
                "test",
                Literal.of(ninetyMinutesAgoUtc).to(Types.TimestampNanoType.withZone()))));

    assertThat(ExpressionUtil.toSanitizedString(Expressions.equal("test", ninetyMinutesAgoUtc)))
        .as("Sanitized string should be identical except for descriptive literal")
        .isEqualTo("test = (timestamp-1-hours-ago)");
  }

  @Test
  public void testSanitizeTimestamptzLastWeek() {
    String lastWeekUtc = OffsetDateTime.now().minusHours(180).toString();

    assertEquals(
        Expressions.equal("test", "(timestamp-7-days-ago)"),
        ExpressionUtil.sanitize(Expressions.equal("test", lastWeekUtc)));

    assertEquals(
        Expressions.equal("test", "(timestamp-7-days-ago)"),
        ExpressionUtil.sanitize(
            Expressions.predicate(
                Expression.Operation.EQ,
                "test",
                Literal.of(lastWeekUtc).to(Types.TimestampType.withZone()))));
    assertEquals(
        Expressions.equal("test", "(timestamp-7-days-ago)"),
        ExpressionUtil.sanitize(
            Expressions.predicate(
                Expression.Operation.EQ,
                "test",
                Literal.of(lastWeekUtc).to(Types.TimestampNanoType.withZone()))));

    assertThat(ExpressionUtil.toSanitizedString(Expressions.equal("test", lastWeekUtc)))
        .as("Sanitized string should be identical except for descriptive literal")
        .isEqualTo("test = (timestamp-7-days-ago)");
  }

  @Test
  public void testSanitizeTimestamptzFuture() {
    String ninetyMinutesFromNowUtc = OffsetDateTime.now().plusMinutes(90).toString();

    assertEquals(
        Expressions.equal("test", "(timestamp-1-hours-from-now)"),
        ExpressionUtil.sanitize(Expressions.equal("test", ninetyMinutesFromNowUtc)));

    assertEquals(
        Expressions.equal("test", "(timestamp-1-hours-from-now)"),
        ExpressionUtil.sanitize(
            Expressions.predicate(
                Expression.Operation.EQ,
                "test",
                Literal.of(ninetyMinutesFromNowUtc).to(Types.TimestampType.withZone()))));
    assertEquals(
        Expressions.equal("test", "(timestamp-1-hours-from-now)"),
        ExpressionUtil.sanitize(
            Expressions.predicate(
                Expression.Operation.EQ,
                "test",
                Literal.of(ninetyMinutesFromNowUtc).to(Types.TimestampNanoType.withZone()))));

    assertThat(ExpressionUtil.toSanitizedString(Expressions.equal("test", ninetyMinutesFromNowUtc)))
        .as("Sanitized string should be identical except for descriptive literal")
        .isEqualTo("test = (timestamp-1-hours-from-now)");
  }

  @Test
  public void testSanitizeDateToday() {
    String today = LocalDate.now(ZoneOffset.UTC).toString();

    assertEquals(
        Expressions.equal("test", "(date-today)"),
        ExpressionUtil.sanitize(Expressions.equal("test", today)));

    assertEquals(
        Expressions.equal("test", "(date-today)"),
        ExpressionUtil.sanitize(
            Expressions.predicate(
                Expression.Operation.EQ, "test", Literal.of(today).to(Types.DateType.get()))));

    assertThat(ExpressionUtil.toSanitizedString(Expressions.equal("test", today)))
        .as("Sanitized string should be identical except for descriptive literal")
        .isEqualTo("test = (date-today)");
  }

  @Test
  public void testSanitizeDateLastWeek() {
    String lastWeek = LocalDate.now(ZoneOffset.UTC).minusWeeks(1).toString();

    assertEquals(
        Expressions.equal("test", "(date-7-days-ago)"),
        ExpressionUtil.sanitize(Expressions.equal("test", lastWeek)));

    assertEquals(
        Expressions.equal("test", "(date-7-days-ago)"),
        ExpressionUtil.sanitize(
            Expressions.predicate(
                Expression.Operation.EQ, "test", Literal.of(lastWeek).to(Types.DateType.get()))));

    assertThat(ExpressionUtil.toSanitizedString(Expressions.equal("test", lastWeek)))
        .as("Sanitized string should be identical except for descriptive literal")
        .isEqualTo("test = (date-7-days-ago)");
  }

  @Test
  public void testSanitizeDateNextWeek() {
    String nextWeek = LocalDate.now(ZoneOffset.UTC).plusWeeks(1).toString();

    assertEquals(
        Expressions.equal("test", "(date-7-days-from-now)"),
        ExpressionUtil.sanitize(Expressions.equal("test", nextWeek)));

    assertEquals(
        Expressions.equal("test", "(date-7-days-from-now)"),
        ExpressionUtil.sanitize(
            Expressions.predicate(
                Expression.Operation.EQ, "test", Literal.of(nextWeek).to(Types.DateType.get()))));

    assertThat(ExpressionUtil.toSanitizedString(Expressions.equal("test", nextWeek)))
        .as("Sanitized string should be identical except for descriptive literal")
        .isEqualTo("test = (date-7-days-from-now)");
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "2022-20-29",
        "2022-04-29T40:49:51.123456",
        "2022-04-29T23:70:51-07:00",
        "2022-04-29T23:49:51.123456+100:00"
      })
  public void sanitizeStringFallback(String filter) {
    Pattern filterPattern = Pattern.compile("^test = \\(hash-[0-9a-fA-F]{8}\\)$");
    String sanitizedFilter = ExpressionUtil.toSanitizedString(Expressions.equal("test", filter));
    assertThat(filterPattern.matcher(sanitizedFilter)).matches();
  }

  @Test
  public void testExtractByIdInclusive() {
    Expression alwaysTrue = Expressions.alwaysTrue();
    Expression idEq = Expressions.equal("id", 5L);
    Expression valEq = Expressions.equal("val", 5);

    assertThat(
            ExpressionUtil.equivalent(
                alwaysTrue,
                ExpressionUtil.extractByIdInclusive(
                    Expressions.and(idEq, valEq), SCHEMA, true, new int[0]),
                STRUCT,
                true))
        .isTrue();

    assertThat(
            ExpressionUtil.equivalent(
                alwaysTrue,
                ExpressionUtil.extractByIdInclusive(
                    Expressions.and(idEq, valEq), SCHEMA, true, (int[]) null),
                STRUCT,
                true))
        .isTrue();

    assertThat(
            ExpressionUtil.equivalent(
                idEq, ExpressionUtil.extractByIdInclusive(idEq, SCHEMA, true, 1), STRUCT, true))
        .isTrue();

    assertThat(
            ExpressionUtil.equivalent(
                alwaysTrue,
                ExpressionUtil.extractByIdInclusive(valEq, SCHEMA, true, 1),
                STRUCT,
                true))
        .isTrue();

    assertThat(
            ExpressionUtil.equivalent(
                idEq,
                ExpressionUtil.extractByIdInclusive(Expressions.and(idEq, valEq), SCHEMA, true, 1),
                STRUCT,
                true))
        .isTrue();

    Expression orBothId = Expressions.or(Expressions.equal("id", 1L), Expressions.equal("id", 2L));
    assertThat(
            ExpressionUtil.equivalent(
                orBothId,
                ExpressionUtil.extractByIdInclusive(orBothId, SCHEMA, true, 1),
                STRUCT,
                true))
        .isTrue();
  }

  @Test
  public void testExtractByIdInclusiveNestedTypes() {
    Expression alwaysTrue = Expressions.alwaysTrue();
    Expression structPred = Expressions.equal("st.inner_i", 1);
    Expression listPred = Expressions.equal("arr.element", 42);
    Expression mapKeyPred = Expressions.equal("mp.key", "k");
    Expression mapValuePred = Expressions.equal("mp.value", 7);
    Expression topPred = Expressions.equal("top_id", 9L);

    assertThat(
            ExpressionUtil.equivalent(
                structPred,
                ExpressionUtil.extractByIdInclusive(structPred, NESTED_EXTRACT_SCHEMA, true, 3),
                NESTED_EXTRACT_STRUCT,
                true))
        .isTrue();
    assertThat(
            ExpressionUtil.equivalent(
                alwaysTrue,
                ExpressionUtil.extractByIdInclusive(structPred, NESTED_EXTRACT_SCHEMA, true, 1),
                NESTED_EXTRACT_STRUCT,
                true))
        .isTrue();

    assertThat(
            ExpressionUtil.equivalent(
                listPred,
                ExpressionUtil.extractByIdInclusive(listPred, NESTED_EXTRACT_SCHEMA, true, 5),
                NESTED_EXTRACT_STRUCT,
                true))
        .isTrue();
    assertThat(
            ExpressionUtil.equivalent(
                alwaysTrue,
                ExpressionUtil.extractByIdInclusive(listPred, NESTED_EXTRACT_SCHEMA, true, 1),
                NESTED_EXTRACT_STRUCT,
                true))
        .isTrue();

    assertThat(
            ExpressionUtil.equivalent(
                mapKeyPred,
                ExpressionUtil.extractByIdInclusive(mapKeyPred, NESTED_EXTRACT_SCHEMA, true, 7),
                NESTED_EXTRACT_STRUCT,
                true))
        .isTrue();
    assertThat(
            ExpressionUtil.equivalent(
                mapValuePred,
                ExpressionUtil.extractByIdInclusive(mapValuePred, NESTED_EXTRACT_SCHEMA, true, 8),
                NESTED_EXTRACT_STRUCT,
                true))
        .isTrue();
    assertThat(
            ExpressionUtil.equivalent(
                alwaysTrue,
                ExpressionUtil.extractByIdInclusive(mapKeyPred, NESTED_EXTRACT_SCHEMA, true, 8),
                NESTED_EXTRACT_STRUCT,
                true))
        .isTrue();

    Expression mixed = Expressions.and(structPred, Expressions.and(listPred, topPred));
    assertThat(
            ExpressionUtil.equivalent(
                structPred,
                ExpressionUtil.extractByIdInclusive(mixed, NESTED_EXTRACT_SCHEMA, true, 3),
                NESTED_EXTRACT_STRUCT,
                true))
        .isTrue();
    assertThat(
            ExpressionUtil.equivalent(
                listPred,
                ExpressionUtil.extractByIdInclusive(mixed, NESTED_EXTRACT_SCHEMA, true, 5),
                NESTED_EXTRACT_STRUCT,
                true))
        .isTrue();
    assertThat(
            ExpressionUtil.equivalent(
                topPred,
                ExpressionUtil.extractByIdInclusive(mixed, NESTED_EXTRACT_SCHEMA, true, 1),
                NESTED_EXTRACT_STRUCT,
                true))
        .isTrue();
  }

  @ParameterizedTest
  @FieldSource("EXPRESSIONS")
  public void identicalExpressionIsEquivalent(Expression expr) {
    assertThat(ExpressionUtil.equivalent(expr, expr, STRUCT, true))
        .as("Should accept identical expression: " + expr)
        .isTrue();

    assertThat(EXPRESSIONS)
        .filteredOn(other -> other != expr)
        .noneMatch(other -> ExpressionUtil.equivalent(expr, other, STRUCT, true));
  }

  @ParameterizedTest
  @FieldSource("TERMS")
  public void identicalTermIsEquivalent(UnboundTerm<?> term) {
    BoundTerm<?> bound = term.bind(STRUCT, true);
    assertThat(bound.isEquivalentTo(bound))
        .as("Should accept identical expression: " + term)
        .isTrue();

    assertThat(TERMS)
        .filteredOn(other -> other != term)
        .noneMatch(other -> bound.isEquivalentTo(other.bind(STRUCT, true)));
  }

  @Test
  public void testRefEquivalence() {
    assertThat(
            Expressions.ref("val")
                .bind(STRUCT, true)
                .isEquivalentTo(Expressions.ref("val2").bind(STRUCT, true)))
        .as("Should not find different refs equivalent")
        .isFalse();
  }

  @Test
  public void testInEquivalence() {
    assertThat(
            ExpressionUtil.equivalent(
                Expressions.in("id", 1, 2, 1), Expressions.in("id", 2, 1, 2), STRUCT, true))
        .as("Should ignore duplicate longs (in)")
        .isTrue();
    assertThat(
            ExpressionUtil.equivalent(
                Expressions.notIn("id", 1, 2, 1), Expressions.notIn("id", 2, 1, 2), STRUCT, true))
        .as("Should ignore duplicate longs (notIn)")
        .isTrue();

    assertThat(
            ExpressionUtil.equivalent(
                Expressions.in("data", "a", "b", "a"),
                Expressions.in("data", "b", "a"),
                STRUCT,
                true))
        .as("Should ignore duplicate strings (in)")
        .isTrue();
    assertThat(
            ExpressionUtil.equivalent(
                Expressions.notIn("data", "b", "b"), Expressions.notIn("data", "b"), STRUCT, true))
        .as("Should ignore duplicate strings (notIn)")
        .isTrue();

    assertThat(
            ExpressionUtil.equivalent(
                Expressions.in("data", "a"), Expressions.equal("data", "a"), STRUCT, true))
        .as("Should detect equivalence with equal (in, string)")
        .isTrue();
    assertThat(
            ExpressionUtil.equivalent(
                Expressions.notIn("id", 1), Expressions.notEqual("id", 1), STRUCT, true))
        .as("Should detect equivalence with notEqual (notIn, long)")
        .isTrue();

    assertThat(
            ExpressionUtil.equivalent(
                Expressions.in("id", 1, 2, 3), Expressions.in("id", 1, 2), STRUCT, true))
        .as("Should detect different sets (in, long)")
        .isFalse();
    assertThat(
            ExpressionUtil.equivalent(
                Expressions.notIn("data", "a", "b"), Expressions.notIn("data", "a"), STRUCT, true))
        .as("Should detect different sets (notIn, string)")
        .isFalse();
  }

  @ParameterizedTest
  @ValueSource(strings = {"id", "val", "ts", "date", "time"})
  public void inequalityEquivalence(String col) {
    assertThat(
            ExpressionUtil.equivalent(
                Expressions.lessThan(col, 34L),
                Expressions.lessThanOrEqual(col, 33L),
                STRUCT,
                true))
        .as("Should detect < to <= equivalence: " + col)
        .isTrue();
    assertThat(
            ExpressionUtil.equivalent(
                Expressions.lessThanOrEqual(col, 34L),
                Expressions.lessThan(col, 35L),
                STRUCT,
                true))
        .as("Should detect <= to < equivalence: " + col)
        .isTrue();
    assertThat(
            ExpressionUtil.equivalent(
                Expressions.greaterThan(col, 34L),
                Expressions.greaterThanOrEqual(col, 35L),
                STRUCT,
                true))
        .as("Should detect > to >= equivalence: " + col)
        .isTrue();
    assertThat(
            ExpressionUtil.equivalent(
                Expressions.greaterThanOrEqual(col, 34L),
                Expressions.greaterThan(col, 33L),
                STRUCT,
                true))
        .as("Should detect >= to > equivalence: " + col)
        .isTrue();
  }

  @Test
  public void inequalityEquivalenceRequiresSameColumnAndType() {
    assertThat(
            ExpressionUtil.equivalent(
                Expressions.lessThan("val", 34L),
                Expressions.lessThanOrEqual("val2", 33L),
                STRUCT,
                true))
        .as("Should not detect equivalence for different columns")
        .isFalse();
    assertThat(
            ExpressionUtil.equivalent(
                Expressions.lessThan("val", 34L),
                Expressions.lessThanOrEqual("id", 33L),
                STRUCT,
                true))
        .as("Should not detect equivalence for different types")
        .isFalse();
  }

  @Test
  public void testAndEquivalence() {
    assertThat(
            ExpressionUtil.equivalent(
                Expressions.and(
                    Expressions.lessThan("id", 34), Expressions.greaterThanOrEqual("id", 20)),
                Expressions.and(
                    Expressions.greaterThan("id", 19L), Expressions.lessThanOrEqual("id", 33L)),
                STRUCT,
                true))
        .as("Should detect and equivalence in any order")
        .isTrue();
  }

  @Test
  public void testOrEquivalence() {
    assertThat(
            ExpressionUtil.equivalent(
                Expressions.or(
                    Expressions.lessThan("id", 20), Expressions.greaterThanOrEqual("id", 34)),
                Expressions.or(
                    Expressions.greaterThan("id", 33L), Expressions.lessThanOrEqual("id", 19L)),
                STRUCT,
                true))
        .as("Should detect or equivalence in any order")
        .isTrue();
  }

  @Test
  public void testNotEquivalence() {
    assertThat(
            ExpressionUtil.equivalent(
                Expressions.not(
                    Expressions.or(
                        Expressions.in("data", "a"), Expressions.greaterThanOrEqual("id", 34))),
                Expressions.and(Expressions.lessThan("id", 34L), Expressions.notEqual("data", "a")),
                STRUCT,
                true))
        .as("Should detect not equivalence by rewriting")
        .isTrue();
  }

  @Test
  public void testSelectsPartitions() {
    assertThat(
            ExpressionUtil.selectsPartitions(
                Expressions.lessThan("ts", "2021-03-09T10:00:00.000000"),
                PartitionSpec.builderFor(SCHEMA).hour("ts").build(),
                true))
        .as("Should select partitions, on boundary")
        .isTrue();

    assertThat(
            ExpressionUtil.selectsPartitions(
                Expressions.lessThanOrEqual("ts", "2021-03-09T10:00:00.000000"),
                PartitionSpec.builderFor(SCHEMA).hour("ts").build(),
                true))
        .as("Should not select partitions, 1 ms off boundary")
        .isFalse();

    assertThat(
            ExpressionUtil.selectsPartitions(
                Expressions.lessThan("ts", "2021-03-09T10:00:00.000000"),
                PartitionSpec.builderFor(SCHEMA).day("ts").build(),
                true))
        .as("Should not select partitions, on hour not day boundary")
        .isFalse();
  }

  @Test
  public void testSelectsPartitionsWithUnpartitionedTable() {
    Table table = mock(Table.class);
    Map<Integer, PartitionSpec> specs =
        ImmutableMap.of(
            0,
            PartitionSpec.unpartitioned(),
            1,
            PartitionSpec.builderFor(SCHEMA).identity("val").build());
    when(table.specs()).thenReturn(specs);

    assertThat(ExpressionUtil.selectsPartitions(Expressions.lessThan("id", 1L), table, true))
        .as("Should return false for unpartitioned table (no partition boundaries to select)")
        .isFalse();
  }

  @Test
  public void testSanitizeVariantArray() {
    Expression bound =
        Binder.bind(
            STRUCT,
            Expressions.equal(
                "var", Variant.of(VariantMetadata.empty(), createArrayWithNestedTypes())));
    assertEquals(
        Expressions.equal(
            "var",
            "[(hash-2024a117), {(hash-a): (2-digit-INT8)}, [(2-digit-INT8), (timestamp), (date)]]"),
        ExpressionUtil.sanitize(bound));
  }

  @Test
  public void testSanitizeVariantPrimitive() {
    Expression int8Bound =
        Binder.bind(
            STRUCT,
            Expressions.equal(
                "var",
                Variant.of(
                    VariantMetadata.empty(),
                    VariantTestUtil.createSerializedPrimitive(3, new byte[] {(byte) 32}))));
    assertEquals(Expressions.equal("var", "(2-digit-INT8)"), ExpressionUtil.sanitize(int8Bound));
    Expression int16Bound =
        Binder.bind(
            STRUCT,
            Expressions.equal(
                "var",
                Variant.of(
                    VariantMetadata.empty(),
                    VariantTestUtil.createSerializedPrimitive(4, new byte[] {(byte) 0xD2, 0x04}))));
    assertEquals(Expressions.equal("var", "(4-digit-INT16)"), ExpressionUtil.sanitize(int16Bound));
    Expression doubleBound =
        Binder.bind(
            STRUCT,
            Expressions.equal(
                "var",
                Variant.of(
                    VariantMetadata.empty(),
                    VariantTestUtil.createSerializedPrimitive(
                        7,
                        new byte[] {
                          (byte) 0xB1, 0x1C, 0x6C, (byte) 0xB1, (byte) 0xF4, 0x10, 0x22, 0x11
                        }))));
    assertEquals(
        Expressions.equal("var", "(-224-digit-DOUBLE)"), ExpressionUtil.sanitize(doubleBound));

    Expression timestamp =
        Binder.bind(
            STRUCT,
            Expressions.equal(
                "var",
                Variant.of(
                    VariantMetadata.empty(),
                    VariantTestUtil.createSerializedPrimitive(
                        12,
                        new byte[] {
                          0x18, (byte) 0xD3, (byte) 0xB1, (byte) 0xD6, 0x07, 0x57, 0x05, 0x00
                        }))));
    assertEquals(Expressions.equal("var", "(timestamp)"), ExpressionUtil.sanitize(timestamp));
  }

  @Test
  public void testSanitizeVariantObject() {
    Map<String, VariantValue> data = new HashMap<String, VariantValue>();
    data.put("event_id_8", VariantTestUtil.createSerializedPrimitive(3, new byte[] {(byte) 32}));
    data.put(
        "event_id_16",
        VariantTestUtil.createSerializedPrimitive(4, new byte[] {(byte) 0xD2, 0x04}));
    data.put(
        "event_id_32",
        VariantTestUtil.createSerializedPrimitive(
            5, new byte[] {(byte) 0xD2, 0x02, (byte) 0x96, 0x49}));
    data.put(
        "event_id_64",
        VariantTestUtil.createSerializedPrimitive(
            6, new byte[] {(byte) 0xB1, 0x1C, 0x6C, (byte) 0xB1, (byte) 0xF4, 0x10, 0x22, 0x11}));
    data.put("event_name", VariantTestUtil.createString("test"));
    data.put(
        "event_float",
        VariantTestUtil.createSerializedPrimitive(
            14, new byte[] {(byte) 0xD2, 0x02, (byte) 0x96, 0x49}));
    data.put(
        "event_double",
        VariantTestUtil.createSerializedPrimitive(
            7, new byte[] {(byte) 0xB1, 0x1C, 0x6C, (byte) 0xB1, (byte) 0xF4, 0x10, 0x22, 0x11}));
    byte[] empty = new byte[0];
    data.put("event_bool_t", VariantTestUtil.createSerializedPrimitive(1, empty));
    data.put("event_bool_f", VariantTestUtil.createSerializedPrimitive(2, empty));
    data.put(
        "event_id_dec4",
        VariantTestUtil.createSerializedPrimitive(
            8, new byte[] {0x04, (byte) 0xD2, 0x02, (byte) 0x96, 0x49}));
    data.put(
        "event_id_dec8", // scale=9
        VariantTestUtil.createSerializedPrimitive(
            9,
            new byte[] {
              0x09, (byte) 0xB1, 0x1C, 0x6C, (byte) 0xB1, (byte) 0xF4, 0x10, 0x22, 0x11
            }));
    data.put(
        "event_id_dec16", // scale=9
        VariantTestUtil.createSerializedPrimitive(
            10,
            new byte[] {
              0x09,
              0x15,
              0x71,
              0x34,
              (byte) 0xB0,
              (byte) 0xB8,
              (byte) 0x87,
              0x10,
              (byte) 0x89,
              0x00,
              0x00,
              0x00,
              0x00,
              0x00,
              0x00,
              0x00,
              0x00
            }));
    data.put(
        "event_date",
        VariantTestUtil.createSerializedPrimitive(11, new byte[] {(byte) 0xF4, 0x43, 0x00, 0x00}));
    data.put("event_timestamp_tz", createTimestamp(12));
    data.put("event_timestamp_ntz", createTimestamp(13));
    data.put(
        "event_time",
        VariantTestUtil.createSerializedPrimitive(
            17,
            new byte[] {
              (byte) 0x80,
              (byte) 0xa8,
              (byte) 0x4b,
              (byte) 0xb7,
              (byte) 0x02,
              (byte) 0x00,
              (byte) 0x00,
              0x00
            }));
    data.put("event_timestamp_tz_nanos", createTimestampNanos(18));
    data.put("event_timestamp_ntz_nanos", createTimestampNanos(19));
    data.put(
        "event_uuid",
        VariantTestUtil.createSerializedPrimitive(
            20,
            new byte[] {
              (byte) 0xf2,
              0x4f,
              (byte) 0x9b,
              0x64,
              (byte) 0x81,
              (byte) 0xfa,
              0x49,
              (byte) 0xd1,
              (byte) 0xb7,
              0x4e,
              (byte) 0x8c,
              0x09,
              (byte) 0xa6,
              (byte) 0xe3,
              0x1c,
              0x56
            }));
    data.put(
        "event_binary",
        VariantTestUtil.createSerializedPrimitive(
            15, new byte[] {0x05, 0x00, 0x00, 0x00, 'a', 'b', 'c', 'd', 'e'}));

    data.put("event_array", createArrayWithNestedTypes());
    Variant value = VariantTestUtil.variant(data);
    Expression bound = Binder.bind(STRUCT, Expressions.equal("var", value));
    assertEquals(
        Expressions.equal(
            "var",
            "{(hash-event_array): "
                + "[(hash-2024a117), {(hash-event_array): (2-digit-INT8)}, [(2-digit-INT8), (timestamp), (date)]], (hash-event_binary): (hash-04584bd6), "
                + "(hash-event_bool_f): (hash-3682a0b4), "
                + "(hash-event_bool_t): (hash-451a5465), "
                + "(hash-event_date): (date), "
                + "(hash-event_double): (-224-digit-DOUBLE), "
                + "(hash-event_float): (7-digit-FLOAT), "
                + "(hash-event_id_16): (4-digit-INT16), "
                + "(hash-event_id_32): (10-digit-INT32), "
                + "(hash-event_id_64): (19-digit-INT64), "
                + "(hash-event_id_8): (2-digit-INT8), "
                + "(hash-event_id_dec16): (10-digit-DECIMAL16), "
                + "(hash-event_id_dec4): (6-digit-DECIMAL4), "
                + "(hash-event_id_dec8): (10-digit-DECIMAL8), "
                + "(hash-event_name): (hash-79b17dd6), "
                + "(hash-event_time): (time), "
                + "(hash-event_timestamp_ntz): (timestamp), "
                + "(hash-event_timestamp_ntz_nanos): (timestamp), "
                + "(hash-event_timestamp_tz): (timestamp), "
                + "(hash-event_timestamp_tz_nanos): (timestamp), "
                + "(hash-event_uuid): (hash-54e07fa7)}"),
        ExpressionUtil.sanitize(bound));
  }

  private static VariantPrimitive<?> createTimestampNanos(int primitiveHeader) {
    return VariantTestUtil.createSerializedPrimitive(
        primitiveHeader,
        new byte[] {
          0x15, (byte) 0x8f, (byte) 0x35, (byte) 0x77, (byte) 0x9e, (byte) 0xf6, (byte) 0xdb, 0x14
        });
  }

  private static VariantPrimitive<?> createTimestamp(int primitiveHeader) {
    return VariantTestUtil.createSerializedPrimitive(
        primitiveHeader,
        new byte[] {0x18, (byte) 0xD3, (byte) 0xB1, (byte) 0xD6, 0x07, 0x57, 0x05, 0x00});
  }

  private static VariantArray createArrayWithNestedTypes() {
    ByteBuffer nestedArrayBuffer =
        VariantTestUtil.createArray(
            VariantTestUtil.createSerializedPrimitive(3, new byte[] {(byte) 32}),
            VariantTestUtil.createSerializedPrimitive(
                12,
                new byte[] {0x18, (byte) 0xD3, (byte) 0xB1, (byte) 0xD6, 0x07, 0x57, 0x05, 0x00}),
            VariantTestUtil.createSerializedPrimitive(
                11, new byte[] {(byte) 0xF4, 0x43, 0x00, 0x00}));
    VariantArray nestedArray =
        (VariantArray) VariantValue.from(VariantMetadata.empty(), nestedArrayBuffer);

    Map<String, VariantValue> innerData =
        ImmutableMap.of("a", VariantTestUtil.createSerializedPrimitive(3, new byte[] {(byte) 40}));
    ByteBuffer meta = VariantTestUtil.createMetadata(innerData.keySet(), true);
    ByteBuffer nestedBBObject = VariantTestUtil.createObject(meta, innerData);

    VariantMetadata metadata = VariantMetadata.from(meta);
    VariantObject nestedObject = (VariantObject) VariantValue.from(metadata, nestedBBObject);

    ByteBuffer variantBB =
        VariantTestUtil.createArray(
            VariantTestUtil.createString("iceberg"), nestedObject, nestedArray);
    return (VariantArray) VariantValue.from(metadata, variantBB);
  }

  private void assertEquals(Expression expected, Expression actual) {
    assertThat(expected).isInstanceOf(UnboundPredicate.class);
    assertEquals((UnboundPredicate<?>) expected, (UnboundPredicate<?>) actual);
  }

  private void assertEquals(UnboundPredicate<?> expected, UnboundPredicate<?> actual) {
    assertThat(actual.op()).isEqualTo(expected.op());
    assertEquals(expected.term(), actual.term());
    assertThat(actual.literals()).isEqualTo(expected.literals());
  }

  private void assertEquals(UnboundTerm<?> expected, UnboundTerm<?> actual) {
    assertThat(expected)
        .as("Unknown expected term: " + expected)
        .isOfAnyClassIn(NamedReference.class, UnboundTransform.class);

    if (expected instanceof NamedReference) {
      assertThat(actual).as("Should be a NamedReference").isInstanceOf(NamedReference.class);
      assertEquals((NamedReference<?>) expected, (NamedReference<?>) actual);
    } else if (expected instanceof UnboundTransform) {
      assertThat(actual).as("Should be an UnboundTransform").isInstanceOf(UnboundTransform.class);
      assertEquals((UnboundTransform<?, ?>) expected, (UnboundTransform<?, ?>) actual);
    }
  }

  private void assertEquals(NamedReference<?> expected, NamedReference<?> actual) {
    assertThat(actual.name()).as("Should reference the same field name").isEqualTo(expected.name());
  }

  private void assertEquals(UnboundTransform<?, ?> expected, UnboundTransform<?, ?> actual) {
    assertThat(actual.transform())
        .as("Should apply the same transform")
        .hasToString(expected.transform().toString());
    assertEquals(expected.ref(), actual.ref());
  }
}
