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

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import java.math.BigDecimal;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SingleValueParser;
import org.apache.iceberg.TestHelpers.Row;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.transforms.Transforms;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.JsonUtil;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

class TestExpressionParserSpec {
  private static final Schema SCHEMA =
      new Schema(
          Types.NestedField.optional(1, "x", Types.IntegerType.get()),
          Types.NestedField.optional(2, "y", Types.IntegerType.get()),
          Types.NestedField.optional(3, "d", Types.DateType.get()));
  private static final String X = "{\"type\":\"reference\",\"name\":\"x\"}";
  private static final String Y = "{\"type\":\"reference\",\"name\":\"y\"}";
  private static final String INT_4 = "{\"type\":\"literal\",\"value\":4,\"data-type\":\"int\"}";

  private static Stream<Arguments> predicates() {
    FunctionReference custom = Expressions.function("catalog", "ns", "f");
    return Stream.of(
        Arguments.of(Expressions.alwaysTrue(), "true"),
        Arguments.of(Expressions.alwaysFalse(), "false"),
        Arguments.of(
            Expressions.not(Expressions.isNull("x")),
            "{\"type\":\"not\",\"child\":{\"type\":\"is-null\",\"child\":" + X + "}}"),
        Arguments.of(
            Expressions.and(Expressions.isNull("x"), Expressions.notNull("y")),
            "{\"type\":\"and\",\"left\":{\"type\":\"is-null\",\"child\":"
                + X
                + "},\"right\":{\"type\":\"not-null\",\"child\":"
                + Y
                + "}}"),
        Arguments.of(
            Expressions.or(Expressions.isNaN("x"), Expressions.notNaN("y")),
            "{\"type\":\"or\",\"left\":{\"type\":\"is-nan\",\"child\":"
                + X
                + "},\"right\":{\"type\":\"not-nan\",\"child\":"
                + Y
                + "}}"),
        Arguments.of(
            Expressions.equal("x", 7),
            "{\"type\":\"eq\",\"left\":"
                + X
                + ",\"right\":{\"type\":\"literal\",\"value\":7,\"data-type\":\"int\"}}"),
        Arguments.of(
            Expressions.equal("x", 7L), "{\"type\":\"eq\",\"left\":" + X + ",\"right\":7}"),
        Arguments.of(
            Expressions.in("x", 1, 2),
            "{\"type\":\"in\",\"child\":"
                + X
                + ",\"values\":{\"type\":\"literals\",\"values\":[1,2],\"data-type\":\"int\"}}"),
        Arguments.of(
            Expressions.predicate(
                Expression.Operation.LT_EQ, Expressions.ref(1), Expressions.ref(2)),
            "{\"type\":\"lt-eq\",\"left\":{\"type\":\"reference\",\"id\":1},"
                + "\"right\":{\"type\":\"reference\",\"id\":2}}"),
        Arguments.of(
            Expressions.predicate(
                Expression.Operation.EQ,
                Expressions.apply(custom, Expressions.greaterThan("x", 3), Expressions.ref(2)),
                Expressions.lit(4L)),
            "{\"type\":\"eq\",\"left\":{\"type\":\"apply\",\"function\":"
                + "{\"catalog\":\"catalog\",\"identifier\":[\"ns\",\"f\"]},\"arguments\":["
                + "{\"type\":\"gt\",\"left\":"
                + X
                + ",\"right\":{\"type\":\"literal\",\"value\":3,\"data-type\":\"int\"}},"
                + "{\"type\":\"reference\",\"id\":2}]},\"right\":4}"),
        Arguments.of(
            Expressions.equal(Expressions.bucket("x", 16), 4),
            "{\"type\":\"eq\",\"left\":"
                + transform("bucket", 16, X)
                + ",\"right\":"
                + INT_4
                + "}"),
        Arguments.of(
            Expressions.equal(Expressions.truncate("x", 4), 4),
            "{\"type\":\"eq\",\"left\":"
                + transform("truncate", 4, X)
                + ",\"right\":"
                + INT_4
                + "}"),
        Arguments.of(
            Expressions.predicate(
                Expression.Operation.EQ,
                Expressions.apply(
                    Expressions.function("iceberg_functions", "bucket"),
                    Expressions.lit(16),
                    Expressions.ref(1)),
                Expressions.lit(4)),
            "{\"type\":\"eq\",\"left\":"
                + transform("bucket", 16, "{\"type\":\"reference\",\"id\":1}")
                + ",\"right\":"
                + INT_4
                + "}"),
        Arguments.of(
            Expressions.predicate(
                Expression.Operation.EQ,
                Expressions.apply(
                    Expressions.function("iceberg_functions", "truncate"),
                    Expressions.lit(4),
                    Expressions.ref(1)),
                Expressions.lit(4)),
            "{\"type\":\"eq\",\"left\":"
                + transform("truncate", 4, "{\"type\":\"reference\",\"id\":1}")
                + ",\"right\":"
                + INT_4
                + "}"));
  }

  private static String transform(String name, int width, String source) {
    return "{\"type\":\"apply\",\"function\":{\"catalog\":\"iceberg_functions\",\"identifier\":[\""
        + name
        + "\"]},\"arguments\":[{\"type\":\"literal\",\"value\":"
        + width
        + ",\"data-type\":\"int\"},"
        + source
        + "]}";
  }

  @ParameterizedTest
  @MethodSource("predicates")
  void writesSpecJson(Expression expression, String json) {
    assertThat(ExpressionParser.toSpecJson(expression)).isEqualTo(json);
  }

  @ParameterizedTest
  @MethodSource("predicates")
  void readsSpecJson(Expression expression, String json) {
    BooleanExpression parsed = ExpressionParser.parseBooleanExpr(json);
    assertThat(ExpressionParser.toSpecJson(parsed)).isEqualTo(json);
    assertThat(literalTypes(parsed)).isEqualTo(literalTypes(expression));
  }

  private static List<Type> literalTypes(Expression expression) {
    List<Type> types = Lists.newArrayList();
    addLiteralTypes(expression, types);
    return types;
  }

  private static void addLiteralTypes(Expression expression, List<Type> types) {
    if (expression instanceof Literal<?> literal) {
      types.add(literal.type());
    } else if (expression instanceof UnboundPredicate<?> predicate) {
      addLiteralTypes(predicate.child(), types);
      if (predicate.literals() != null) {
        predicate.literals().forEach(literal -> types.add(literal.type()));
      }
    } else if (expression instanceof UnboundComparison comparison) {
      addLiteralTypes(comparison.left(), types);
      addLiteralTypes(comparison.right(), types);
    } else if (expression instanceof Apply apply) {
      apply.arguments().forEach(argument -> addLiteralTypes(argument, types));
    } else if (expression instanceof And and) {
      addLiteralTypes(and.left(), types);
      addLiteralTypes(and.right(), types);
    } else if (expression instanceof Or or) {
      addLiteralTypes(or.left(), types);
      addLiteralTypes(or.right(), types);
    } else if (expression instanceof Not not) {
      addLiteralTypes(not.child(), types);
    }
  }

  @Test
  void ifElseKeepsIntBranchTypes() {
    ValueExpression call =
        Expressions.apply(
            Expressions.function("iceberg_functions", "if_else"),
            Expressions.alwaysTrue(),
            Expressions.lit(1),
            Expressions.lit(2));
    UnboundValueExpression<?, ?> parsed =
        (UnboundValueExpression<?, ?>)
            ExpressionParser.parseValueExpr(ExpressionParser.toSpecJson(call));
    assertThat(parsed.bind(SCHEMA, true, IcebergFunctions.INSTANCE).type())
        .isEqualTo(Types.IntegerType.get());
  }

  @Test
  void literalOnLeftIsNormalized() {
    BooleanExpression result =
        ExpressionParser.parseBooleanExpr("{\"type\":\"lt\",\"left\":5,\"right\":" + X + "}");
    assertThat(ExpressionParser.toSpecJson(result))
        .isEqualTo("{\"type\":\"gt\",\"left\":" + X + ",\"right\":5}");
  }

  @ParameterizedTest
  @MethodSource("literalTypes")
  void typedLiteralsRetainType(String type, String value) {
    String json = "{\"type\":\"literal\",\"value\":" + value + ",\"data-type\":\"" + type + "\"}";
    Literal<?> literal = (Literal<?>) ExpressionParser.parseValueExpr(json);
    assertThat(literal.type()).isEqualTo(Types.fromTypeName(type));
    Literal<?> parsed =
        (Literal<?>) ExpressionParser.parseValueExpr(ExpressionParser.toSpecJson(literal));
    assertThat(parsed.type()).isEqualTo(literal.type());
    assertThat(parsed.value()).isEqualTo(literal.value());
  }

  @ParameterizedTest
  @MethodSource("literalTypes")
  void stringAndNodeEntryPointsReadIdentically(String type, String value) {
    String json = "{\"type\":\"literal\",\"value\":" + value + ",\"data-type\":\"" + type + "\"}";
    Literal<?> fromString = (Literal<?>) ExpressionParser.parseValueExpr(json);
    Literal<?> fromNode =
        (Literal<?>) ExpressionParser.valueExprFromJson(JsonUtil.parse(json, node -> node));
    assertThat(fromNode.type()).isEqualTo(fromString.type());
    assertThat(fromNode.value()).isEqualTo(fromString.value());
  }

  @Test
  void bigDecimalMapperReadsTypedDoublesTheSame() throws Exception {
    String json =
        "{\"type\":\"literal\",\"value\":5.6843418860808015E-14,\"data-type\":\"double\"}";
    Literal<?> fromNode =
        (Literal<?>) ExpressionParser.valueExprFromJson(JsonUtil.parse(json, node -> node));
    JsonNode bigDecimalNode =
        JsonUtil.mapper()
            .reader()
            .with(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
            .readTree(json);
    Literal<?> fromBigDecimal = (Literal<?>) ExpressionParser.valueExprFromJson(bigDecimalNode);
    assertThat(fromBigDecimal.type()).isEqualTo(fromNode.type());
    assertThat(fromBigDecimal.value()).isEqualTo(fromNode.value());
  }

  @Test
  void typedDecimalNumberValueIsRejected() throws Exception {
    String json = "{\"type\":\"literal\",\"value\":1.20,\"data-type\":\"decimal(9, 2)\"}";
    assertThatThrownBy(() -> ExpressionParser.parseValueExpr(json))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Cannot parse literal as decimal(9, 2): 1.2");
    assertThatThrownBy(() -> ExpressionParser.valueExprFromJson(JsonUtil.parse(json, node -> node)))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Cannot parse literal as decimal(9, 2): 1.2");
    JsonNode bigDecimalNode =
        JsonUtil.mapper()
            .reader()
            .with(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
            .readTree(json);
    assertThatThrownBy(() -> ExpressionParser.valueExprFromJson(bigDecimalNode))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Cannot parse literal as decimal(9, 2): 1.2");
  }

  @Test
  void typedDecimalSetMembersRetainType() {
    String json =
        "{\"type\":\"in\",\"child\":"
            + X
            + ",\"values\":{\"type\":\"literals\","
            + "\"values\":[\"1.20\",\"2.50\"],\"data-type\":\"decimal(9, 2)\"}}";
    UnboundPredicate<?> predicate = (UnboundPredicate<?>) ExpressionParser.parseBooleanExpr(json);
    assertThat(List.<Object>copyOf(predicate.literals()))
        .containsExactly(
            Expressions.lit(new BigDecimal("1.20")), Expressions.lit(new BigDecimal("2.50")));
    assertThat(predicate.literals())
        .allSatisfy(member -> assertThat(member.type()).isEqualTo(Types.DecimalType.of(9, 2)));
  }

  @Test
  void typedDoubleReadsAsParsed() {
    Literal<?> literal =
        (Literal<?>)
            ExpressionParser.parseValueExpr(
                "{\"type\":\"literal\",\"value\":0.10000000000000001,\"data-type\":\"double\"}");
    assertThat(literal.value()).isEqualTo(0.1d);
  }

  private static Stream<Arguments> literalTypes() {
    return Stream.of(
        Arguments.of("boolean", "true"),
        Arguments.of("int", "7"),
        Arguments.of("long", "7"),
        Arguments.of("float", "1.25"),
        Arguments.of("float", "1"),
        Arguments.of("float", "-0.0"),
        Arguments.of("float", "\"NaN\""),
        Arguments.of("float", "\"Infinity\""),
        Arguments.of("double", "1.25"),
        Arguments.of("double", "1"),
        Arguments.of("double", "5.6843418860808015E-14"),
        Arguments.of("double", "\"NaN\""),
        Arguments.of("double", "\"-Infinity\""),
        Arguments.of("string", "\"abc\""),
        Arguments.of("date", "\"2022-08-14\""),
        Arguments.of("time", "\"12:34:56.123456\""),
        Arguments.of("timestamp", "\"2022-08-14T10:00:00.123456\""),
        Arguments.of("timestamptz", "\"2022-08-14T10:00:00.123456+00:00\""),
        Arguments.of("timestamp_ns", "\"2022-08-14T10:00:00.123456789\""),
        Arguments.of("timestamptz_ns", "\"2022-08-14T10:00:00.123456789+00:00\""),
        Arguments.of("uuid", "\"4c82e3e3-020d-4db9-9672-e568f18c5c95\""),
        Arguments.of("fixed[3]", "\"010203\""),
        Arguments.of("binary", "\"010203\""),
        Arguments.of("decimal(9, 2)", "\"1.20\""));
  }

  @Test
  void typedDecimalIsScaledToDataType() {
    Literal<?> literal =
        (Literal<?>)
            ExpressionParser.parseValueExpr(
                "{\"type\":\"literal\",\"value\":\"1.2\",\"data-type\":\"decimal(9, 2)\"}");
    assertThat(literal.value()).isEqualTo(new BigDecimal("1.20"));
  }

  @ParameterizedTest
  @MethodSource("org.apache.iceberg.expressions.TestSpecBinding#exactConversions")
  void typedLiteralConvertsOnlyExactly(Type type, Object literal, Object expected, String error) {
    String value = SingleValueParser.toJson(Literals.from(literal).type(), literal);
    String json = "{\"type\":\"literal\",\"value\":" + value + ",\"data-type\":\"" + type + "\"}";
    if (error == null) {
      assertThat(((Literal<?>) ExpressionParser.parseValueExpr(json)).value()).isEqualTo(expected);
    } else {
      assertThatThrownBy(() -> ExpressionParser.parseValueExpr(json))
          .isInstanceOf(IllegalArgumentException.class)
          .hasMessage("Cannot parse literal as %s: %s", type, value)
          .hasCauseInstanceOf(ValidationException.class);
    }
  }

  @ParameterizedTest
  @MethodSource("inexactTypedLiterals")
  void rejectsInexactTypedValues(String type, String value) {
    String json = "{\"type\":\"literal\",\"value\":" + value + ",\"data-type\":\"" + type + "\"}";
    JsonNode valueNode = JsonUtil.parse(json, node -> node.get("value"));
    assertThatThrownBy(() -> ExpressionParser.parseValueExpr(json))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Cannot parse literal as %s: %s", type, valueNode);
  }

  private static Stream<Arguments> inexactTypedLiterals() {
    return Stream.of(
        Arguments.of("int", "2147483648"),
        Arguments.of("float", "1e300"),
        Arguments.of("date", "\"+999999999-01-01\""),
        Arguments.of("decimal(3, 2)", "\"10.00\""),
        Arguments.of("decimal(9, 2)", "1.20"),
        Arguments.of("long", "1.0"),
        Arguments.of("string", "1"));
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "{\"type\":\"literals\",\"values\":[1,2],\"data-type\":\"int\"}",
        "[{\"type\":\"literal\",\"value\":1,\"data-type\":\"int\"},"
            + "{\"type\":\"literal\",\"value\":2,\"data-type\":\"int\"}]"
      })
  void literalsForms(String values) {
    String json = "{\"type\":\"in\",\"child\":" + X + ",\"values\":" + values + "}";
    UnboundPredicate<?> predicate = (UnboundPredicate<?>) ExpressionParser.parseBooleanExpr(json);
    assertThat(List.<Object>copyOf(predicate.literals()))
        .containsExactly(Expressions.lit(1), Expressions.lit(2));
  }

  @Test
  void bareWidthNormalizesToTransform() {
    ValueExpression expression =
        ExpressionParser.parseValueExpr(
            "{\"type\":\"apply\",\"function\":{\"catalog\":\"iceberg_functions\","
                + "\"identifier\":[\"bucket\"]},\"arguments\":[16,{\"type\":\"reference\",\"id\":1}]}");
    assertThat(expression).isInstanceOf(UnboundTransform.class);
  }

  @ParameterizedTest
  @ValueSource(strings = {"void", "mystery"})
  void transformsOutsideTheSpecCannotBeWritten(String transform) {
    Expression expression =
        Expressions.isNull(Expressions.transform("x", Transforms.fromString(transform)));
    assertThatThrownBy(() -> ExpressionParser.toSpecJson(expression))
        .isInstanceOf(UnsupportedOperationException.class)
        .hasMessage(
            "Cannot serialize transform not defined by the expressions spec: %s", transform);
  }

  @ParameterizedTest
  @MethodSource("constantUnaryTests")
  void foldsUnaryTestsOfConstants(String op, String literal, boolean expected) {
    String json = "{\"type\":\"" + op + "\",\"child\":" + literal + "}";
    assertThat(ExpressionParser.parseBooleanExpr(json))
        .isSameAs(expected ? Expressions.alwaysTrue() : Expressions.alwaysFalse());
  }

  private static Stream<Arguments> constantUnaryTests() {
    return Stream.of(
        Arguments.of("is-null", "1", false),
        Arguments.of("not-null", "1", true),
        Arguments.of("is-nan", "1.0", false),
        Arguments.of("not-nan", "1.0", true),
        Arguments.of(
            "is-nan", "{\"type\":\"literal\",\"value\":\"NaN\",\"data-type\":\"float\"}", true),
        Arguments.of(
            "not-nan", "{\"type\":\"literal\",\"value\":\"NaN\",\"data-type\":\"double\"}", false));
  }

  @ParameterizedTest
  @ValueSource(strings = {"is-nan", "not-nan"})
  void rejectsNanTestsOfNonFloatingConstants(String op) {
    String json = "{\"type\":\"" + op + "\",\"child\":1}";
    assertThatThrownBy(() -> ExpressionParser.parseBooleanExpr(json))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage(
            "Cannot apply %s to literal of type long", op.equals("is-nan") ? "IS_NAN" : "NOT_NAN");
  }

  @ParameterizedTest
  @MethodSource("constantSetTests")
  void readsSetTestsOfConstantsAsEqualities(String json, String expected) {
    assertThat(ExpressionParser.toSpecJson(ExpressionParser.parseBooleanExpr(json)))
        .isEqualTo(expected);
  }

  private static Stream<Arguments> constantSetTests() {
    String equalities =
        "{\"type\":\"or\",\"left\":{\"type\":\"eq\",\"left\":1,\"right\":1},"
            + "\"right\":{\"type\":\"eq\",\"left\":1,\"right\":2}}";
    return Stream.of(
        Arguments.of("{\"type\":\"in\",\"child\":1,\"values\":[1,2]}", equalities),
        Arguments.of(
            "{\"type\":\"not-in\",\"child\":1,\"values\":[1,2]}",
            "{\"type\":\"not\",\"child\":" + equalities + "}"),
        Arguments.of(
            "{\"type\":\"in\",\"child\":1,\"values\":[2]}",
            "{\"type\":\"eq\",\"left\":1,\"right\":2}"),
        Arguments.of("{\"type\":\"in\",\"child\":1,\"values\":[]}", "false"),
        Arguments.of("{\"type\":\"not-in\",\"child\":1,\"values\":[]}", "true"));
  }

  @ParameterizedTest
  @MethodSource("constantSetResults")
  void evaluatesSetTestsOfConstants(String json, boolean expected) {
    BooleanExpression expression = ExpressionParser.parseBooleanExpr(json);
    assertThat(new ExpressionEvaluator(SCHEMA, expression, true).test(Row.of()))
        .isEqualTo(expected);
  }

  private static Stream<Arguments> constantSetResults() {
    String date = "{\"type\":\"literal\",\"value\":\"2022-08-14\",\"data-type\":\"date\"}";
    return Stream.of(
        Arguments.of("{\"type\":\"in\",\"child\":1,\"values\":[1,2]}", true),
        Arguments.of("{\"type\":\"in\",\"child\":3,\"values\":[1,2]}", false),
        Arguments.of("{\"type\":\"not-in\",\"child\":1,\"values\":[1,2]}", false),
        Arguments.of("{\"type\":\"not-in\",\"child\":3,\"values\":[1,2]}", true),
        Arguments.of("{\"type\":\"in\",\"child\":-0.0,\"values\":[0.0]}", true),
        Arguments.of("{\"type\":\"in\",\"child\":" + date + ",\"values\":[\"2022-08-14\"]}", true),
        Arguments.of("{\"type\":\"in\",\"child\":1,\"values\":[2147483648]}", false));
  }

  @ParameterizedTest
  @MethodSource("unconvertibleConstantSets")
  void unconvertibleSetTestOfConstantFailsToBind(String json, String message) {
    BooleanExpression expression = ExpressionParser.parseBooleanExpr(json);
    assertThatThrownBy(() -> new ExpressionEvaluator(SCHEMA, expression, true))
        .isInstanceOf(ValidationException.class)
        .hasMessage(message);
  }

  private static Stream<Arguments> unconvertibleConstantSets() {
    String time = "{\"type\":\"literal\",\"value\":\"12:34:56.123456\",\"data-type\":\"time\"}";
    return Stream.of(
        Arguments.of(
            "{\"type\":\"in\",\"child\":1,\"values\":[\"abc\"]}", "Cannot compare long and string"),
        Arguments.of(
            "{\"type\":\"in\",\"child\":" + time + ",\"values\":[\"12:34:56.123456789\"]}",
            "Cannot convert string literal to time exactly: \"12:34:56.123456789\""));
  }

  @Test
  void constantComparisonBindsEitherOperandOrder() {
    String date = "{\"type\":\"literal\",\"value\":\"2022-08-14\",\"data-type\":\"date\"}";
    BooleanExpression dateFirst =
        ExpressionParser.parseBooleanExpr(
            "{\"type\":\"eq\",\"left\":" + date + ",\"right\":\"2022-08-14\"}");
    BooleanExpression stringFirst =
        ExpressionParser.parseBooleanExpr(
            "{\"type\":\"eq\",\"left\":\"2022-08-14\",\"right\":" + date + "}");
    assertThat(new ExpressionEvaluator(SCHEMA, dateFirst, true).test(Row.of())).isTrue();
    assertThat(new ExpressionEvaluator(SCHEMA, stringFirst, true).test(Row.of())).isTrue();
  }

  @Test
  void constantSetOfTypedValuesBindsEitherOperandOrder() {
    String date = "{\"type\":\"literal\",\"value\":\"2022-08-14\",\"data-type\":\"date\"}";
    BooleanExpression stringChild =
        ExpressionParser.parseBooleanExpr(
            "{\"type\":\"in\",\"child\":\"2022-08-14\",\"values\":[" + date + "]}");
    assertThat(new ExpressionEvaluator(SCHEMA, stringChild, true).test(Row.of())).isTrue();
  }

  @Test
  void largeConstantSetParsesEvaluatesAndRoundTrips() {
    String values =
        IntStream.rangeClosed(1, 5_000)
            .mapToObj(Integer::toString)
            .collect(Collectors.joining(","));
    BooleanExpression expression =
        ExpressionParser.parseBooleanExpr(
            "{\"type\":\"in\",\"child\":1,\"values\":[" + values + "]}");
    assertThat(new ExpressionEvaluator(SCHEMA, expression, true).test(Row.of())).isTrue();
    BooleanExpression reparsed =
        ExpressionParser.parseBooleanExpr(ExpressionParser.toSpecJson(expression));
    assertThat(new ExpressionEvaluator(SCHEMA, reparsed, true).test(Row.of())).isTrue();
  }

  @Test
  void typedDoubleSetMemberReadsAsParsed() {
    String json =
        "{\"type\":\"in\",\"child\":"
            + X
            + ",\"values\":{\"type\":\"literals\","
            + "\"values\":[0.10000000000000001],\"data-type\":\"double\"}}";
    UnboundPredicate<?> predicate = (UnboundPredicate<?>) ExpressionParser.parseBooleanExpr(json);
    assertThat(List.<Object>copyOf(predicate.literals())).containsExactly(Expressions.lit(0.1d));
  }

  @Test
  void nonPrimitiveTypedLiteralIsRejected() {
    String json = "{\"type\":\"literal\",\"value\":1,\"data-type\":\"variant\"}";
    assertThatThrownBy(() -> ExpressionParser.parseValueExpr(json))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Cannot parse non-primitive expression literal of type: variant");
  }

  @Test
  void nullSetMemberIsRejected() {
    String json =
        "{\"type\":\"in\",\"child\":"
            + X
            + ",\"values\":{\"type\":\"literals\","
            + "\"values\":[1,null],\"data-type\":\"int\"}}";
    assertThatThrownBy(() -> ExpressionParser.parseBooleanExpr(json))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Cannot parse null as an expression literal");
  }

  @Test
  void setTestOfNaNConstantIsRejected() {
    String json =
        "{\"type\":\"in\",\"child\":{\"type\":\"literal\",\"value\":\"NaN\",\"data-type\":\"double\"},"
            + "\"values\":[0.0]}";
    assertThatThrownBy(() -> ExpressionParser.parseBooleanExpr(json))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Invalid expression literal: NaN, use isNaN or notNaN instead");
  }

  @Test
  void extractCannotBeWrittenAsSpec() {
    Expression expression = Expressions.isNull(Expressions.extract("v", "$.a", "long"));
    assertThatThrownBy(() -> ExpressionParser.toSpecJson(expression))
        .isInstanceOf(UnsupportedOperationException.class)
        .hasMessage("Cannot serialize extract: it is not defined by the expressions spec");
  }

  @Test
  void boundLiteralIsTypedInSpecJson() {
    Expression bound = Binder.bind(SCHEMA.asStruct(), Expressions.equal("x", 7));
    assertThat(ExpressionParser.toSpecJson(bound))
        .isEqualTo(
            "{\"type\":\"eq\",\"left\":{\"type\":\"reference\",\"id\":1},"
                + "\"right\":{\"type\":\"literal\",\"value\":7,\"data-type\":\"int\"}}");
  }

  @Test
  void mixedLiteralTypesUseArrayOfLiterals() {
    String input =
        "{\"type\":\"in\",\"child\":{\"type\":\"reference\",\"id\":1},\"values\":"
            + "[{\"type\":\"literal\",\"value\":1,\"data-type\":\"int\"},2]}";
    assertThat(ExpressionParser.toSpecJson(ExpressionParser.parseBooleanExpr(input)))
        .isEqualTo(input);
  }

  @Test
  void unboundNegativeScaleDecimalUsesNarrowestType() {
    assertThat(ExpressionParser.toSpecJson(Expressions.lit(new BigDecimal("1E+3"))))
        .isEqualTo("{\"type\":\"literal\",\"value\":\"1000\",\"data-type\":\"decimal(4, 0)\"}");
  }

  @Test
  void bindsReferencesByIDAgainstRenamedAndReorderedSchema() {
    Schema renamed =
        new Schema(
            Types.NestedField.optional(2, "end", Types.IntegerType.get()),
            Types.NestedField.optional(1, "new_start", Types.IntegerType.get()),
            Types.NestedField.optional(3, "customer", Types.LongType.get()));
    BooleanExpression expression =
        ExpressionParser.parseBooleanExpr(
            "{\"type\":\"lt-eq\",\"left\":{\"type\":\"reference\",\"id\":1},"
                + "\"right\":{\"type\":\"reference\",\"id\":2}}");
    ExpressionEvaluator evaluator = new ExpressionEvaluator(renamed, expression, true);
    assertThat(evaluator.test(Row.of(5, 3, 0L))).isTrue();
    assertThat(evaluator.test(Row.of(3, 5, 0L))).isFalse();
  }

  @Test
  void booleanLiteralFunctionArgumentDoesNotBecomePredicate() {
    ValueExpression value =
        Expressions.apply(Expressions.function("catalog", "f"), Expressions.lit(true));
    String json = ExpressionParser.toSpecJson(value);
    assertThat(json)
        .isEqualTo(
            "{\"type\":\"apply\",\"function\":{\"catalog\":\"catalog\",\"identifier\":[\"f\"]},"
                + "\"arguments\":[{\"type\":\"literal\",\"value\":true,\"data-type\":\"boolean\"}]}");
    Apply parsed = (Apply) ExpressionParser.parseValueExpr(json);
    assertThat(parsed.arguments()).containsExactly(Expressions.lit(true));
  }

  @Test
  void setRejectsNanConstant() {
    String json =
        "{\"type\":\"in\",\"child\":{\"type\":\"reference\",\"id\":1},\"values\":"
            + "[{\"type\":\"literal\",\"value\":\"NaN\",\"data-type\":\"double\"}]}";
    assertThatThrownBy(() -> ExpressionParser.parseBooleanExpr(json))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Invalid expression literal: NaN, use isNaN or notNaN instead");
  }

  @Test
  void unknownReferenceCannotBeSerialized() {
    Reference<Object> reference =
        new Reference<>() {
          @Override
          public String toString() {
            return "custom-reference";
          }
        };
    assertThatThrownBy(() -> ExpressionParser.toSpecJson(reference))
        .isInstanceOf(UnsupportedOperationException.class)
        .hasMessage("Cannot serialize unsupported reference: custom-reference");
  }
}
