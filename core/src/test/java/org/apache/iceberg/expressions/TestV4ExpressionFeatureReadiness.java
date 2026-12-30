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

import java.time.LocalDateTime;
import java.util.stream.Stream;
import org.apache.iceberg.Schema;
import org.apache.iceberg.TestHelpers.Row;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.DateTimeUtil;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

class TestV4ExpressionFeatureReadiness {
  private static final Schema CONSTRAINT_SCHEMA =
      new Schema(
          Types.NestedField.optional(1, "start", Types.IntegerType.get()),
          Types.NestedField.optional(2, "end", Types.IntegerType.get()),
          Types.NestedField.optional(3, "customer", Types.LongType.get()));
  private static final Schema STATS_SCHEMA =
      new Schema(
          Types.NestedField.optional(1, "id", Types.IntegerType.get()),
          Types.NestedField.optional(2, "ts", Types.TimestampType.withoutZone()),
          Types.NestedField.optional(3, "label", Types.StringType.get()));
  private static final String REF_1 = "{\"type\":\"reference\",\"id\":1}";
  private static final String REF_2 = "{\"type\":\"reference\",\"id\":2}";
  private static final String REF_3 = "{\"type\":\"reference\",\"id\":3}";
  private static final String IF_ELSE_INT =
      "{\"type\":\"apply\",\"function\":{\"catalog\":\"iceberg_functions\","
          + "\"identifier\":[\"if_else\"]},\"arguments\":[true,"
          + "{\"type\":\"literal\",\"value\":10,\"data-type\":\"int\"},"
          + "{\"type\":\"literal\",\"value\":20,\"data-type\":\"int\"}]}";
  private static final String IF_ELSE_STRING =
      "{\"type\":\"apply\",\"function\":{\"catalog\":\"iceberg_functions\","
          + "\"identifier\":[\"if_else\"]},\"arguments\":[true,\"yes\",\"no\"]}";
  private static final String BUCKET_1 = bucket(REF_1);
  private static final String BUCKET_3 = bucket(REF_3);
  private static final String BUCKET_CONSTRAINT =
      "{\"type\":\"eq\",\"left\":" + BUCKET_3 + ",\"right\":3}";
  private static final String DAY_2 = day(REF_2);

  private static String bucket(String reference) {
    return "{\"type\":\"apply\",\"function\":{\"catalog\":\"iceberg_functions\","
        + "\"identifier\":[\"bucket\"]},\"arguments\":[16,"
        + reference
        + "]}";
  }

  private static String day(String reference) {
    return "{\"type\":\"apply\",\"function\":{\"catalog\":\"iceberg_functions\","
        + "\"identifier\":[\"day\"]},\"arguments\":["
        + reference
        + "]}";
  }

  private static BoundValueExpression<?> bindValue(ValueExpression value, Schema schema) {
    return ((UnboundValueExpression<?, ?>) value).bind(schema, true, IcebergFunctions.INSTANCE);
  }

  @Test
  void writeDefaultEvaluatesWithoutRow() {
    ValueExpression expression = ExpressionParser.parseValueExpr(IF_ELSE_INT);
    assertThat(new ExpressionEvaluator(CONSTRAINT_SCHEMA, expression, true).evaluate(null))
        .isEqualTo(10);
  }

  @ParameterizedTest
  @MethodSource("writeDefaultTypes")
  void writeDefaultBindsToResultType(String json, Type expectedType) {
    ValueExpression expression = ExpressionParser.parseValueExpr(json);
    assertThat(bindValue(expression, CONSTRAINT_SCHEMA).type()).isEqualTo(expectedType);
  }

  private static Stream<Arguments> writeDefaultTypes() {
    return Stream.of(
        Arguments.of(IF_ELSE_INT, Types.IntegerType.get()),
        Arguments.of(IF_ELSE_STRING, Types.StringType.get()));
  }

  @Test
  void constraintExplicitNullAlternativePassesNull() {
    String json =
        "{\"type\":\"or\",\"left\":{\"type\":\"lt\",\"left\":"
            + REF_1
            + ",\"right\":10},\"right\":{\"type\":\"is-null\",\"child\":"
            + REF_1
            + "}}";
    BooleanExpression expression = ExpressionParser.parseBooleanExpr(json);
    assertThat(
            new ExpressionEvaluator(CONSTRAINT_SCHEMA, expression, true).test(Row.of(null, 2, 0L)))
        .isTrue();
  }

  @Test
  void constraintEvaluatesBucketFunction() {
    // the spec's hash examples: bucket[16] of 34L is 3, and bucket[16] of 1L is 4
    BooleanExpression expression = ExpressionParser.parseBooleanExpr(BUCKET_CONSTRAINT);
    ExpressionEvaluator evaluator = new ExpressionEvaluator(CONSTRAINT_SCHEMA, expression, true);
    assertThat(evaluator.test(Row.of(1, 2, 34L))).isTrue();
    assertThat(evaluator.test(Row.of(1, 2, 1L))).isFalse();
    assertThat(evaluator.test(Row.of(1, 2, null))).isFalse();
  }

  @ParameterizedTest
  @MethodSource("statsTypes")
  void statsExpressionBindsToResultType(String json, Type expectedType) {
    ValueExpression expression = ExpressionParser.parseValueExpr(json);
    assertThat(bindValue(expression, STATS_SCHEMA).type()).isEqualTo(expectedType);
  }

  private static Stream<Arguments> statsTypes() {
    return Stream.of(
        Arguments.of(BUCKET_1, Types.IntegerType.get()), Arguments.of(DAY_2, Types.DateType.get()));
  }

  @ParameterizedTest
  @MethodSource("statsEvaluations")
  void statsExpressionEvaluatesPerRow(String json, Row row, Object expected) {
    ValueExpression expression = ExpressionParser.parseValueExpr(json);
    assertThat(new ExpressionEvaluator(STATS_SCHEMA, expression, true).evaluate(row))
        .isEqualTo(expected);
  }

  private static Stream<Arguments> statsEvaluations() {
    LocalDateTime timestamp = LocalDateTime.of(2024, 1, 3, 12, 30);
    return Stream.of(
        Arguments.of(BUCKET_1, Row.of(34, DateTimeUtil.microsFromTimestamp(timestamp), "label"), 3),
        Arguments.of(
            DAY_2,
            Row.of(123, DateTimeUtil.microsFromTimestamp(timestamp), "label"),
            DateTimeUtil.daysFromDate(timestamp.toLocalDate())));
  }

  @ParameterizedTest
  @MethodSource("nullInputExpressions")
  void statsExpressionEvaluatesNullInputToNull(String json) {
    ValueExpression expression = ExpressionParser.parseValueExpr(json);
    assertThat(
            new ExpressionEvaluator(STATS_SCHEMA, expression, true)
                .evaluate(Row.of(null, null, null)))
        .isNull();
  }

  private static Stream<String> nullInputExpressions() {
    return Stream.of(BUCKET_1, DAY_2);
  }

  @ParameterizedTest
  @MethodSource("invalidStatsExpressions")
  void statsBindingFailuresAreValidationExceptions(String json, String message) {
    ValueExpression expression = ExpressionParser.parseValueExpr(json);
    assertThatThrownBy(() -> bindValue(expression, STATS_SCHEMA))
        .isInstanceOf(ValidationException.class)
        .hasMessage(message);
  }

  private static Stream<Arguments> invalidStatsExpressions() {
    String missing = "{\"type\":\"reference\",\"id\":99}";
    String unresolved =
        "{\"type\":\"apply\",\"function\":{\"catalog\":\"catalog\",\"identifier\":[\"f\"]},"
            + "\"arguments\":["
            + REF_1
            + "]}";
    return Stream.of(
        Arguments.of(
            bucket(missing), "Cannot find field with ID 99 in struct: " + STATS_SCHEMA.asStruct()),
        Arguments.of(day(REF_3), "Cannot bind: day cannot transform string values from 'label'"),
        Arguments.of(unresolved, "Cannot resolve function: catalog.f"));
  }
}
