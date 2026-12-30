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

import static org.apache.iceberg.expressions.v2.Expression.Operation.EQ;
import static org.apache.iceberg.expressions.v2.Expression.Operation.GT;
import static org.apache.iceberg.expressions.v2.Expression.Operation.GT_EQ;
import static org.apache.iceberg.expressions.v2.Expression.Operation.IN;
import static org.apache.iceberg.expressions.v2.Expression.Operation.IS_NAN;
import static org.apache.iceberg.expressions.v2.Expression.Operation.IS_NULL;
import static org.apache.iceberg.expressions.v2.Expression.Operation.LT;
import static org.apache.iceberg.expressions.v2.Expression.Operation.LT_EQ;
import static org.apache.iceberg.expressions.v2.Expression.Operation.NOT_EQ;
import static org.apache.iceberg.expressions.v2.Expression.Operation.NOT_IN;
import static org.apache.iceberg.expressions.v2.Expression.Operation.NOT_NAN;
import static org.apache.iceberg.expressions.v2.Expression.Operation.NOT_NULL;
import static org.apache.iceberg.expressions.v2.Expression.Operation.NOT_STARTS_WITH;
import static org.apache.iceberg.expressions.v2.Expression.Operation.STARTS_WITH;
import static org.apache.iceberg.types.Types.NestedField.required;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.time.LocalDate;
import java.util.List;
import java.util.UUID;
import java.util.stream.Collectors;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.JsonUtil;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.FieldSource;
import org.junit.jupiter.params.provider.ValueSource;

class TestExpressionParser {
  private static final UnboundValueExpression X = Expressions.ref("x");
  private static final UnboundValueExpression Y = Expressions.ref("y");
  private static final String X_JSON = "{\"type\":\"reference\",\"name\":\"x\"}";
  private static final String Y_JSON = "{\"type\":\"reference\",\"name\":\"y\"}";
  private static final UnboundPredicate IS_NULL_X = Expressions.predicate(IS_NULL, X);
  private static final String IS_NULL_JSON = "{\"type\":\"is-null\",\"child\":" + X_JSON + "}";
  private static final FunctionReference IF_ELSE = FunctionReference.iceberg("if_else");
  private static final FunctionReference BUCKET = FunctionReference.iceberg("bucket");
  private static final FunctionReference UPPER =
      FunctionReference.of("sql_functions", List.of("upper"));

  private static final List<Literal<?>> LITERALS =
      List.of(
          Literal.of(true),
          Literal.of(34),
          Literal.of(34L),
          Literal.of(1.5f),
          Literal.of(1.5d),
          Literal.of(Float.MAX_VALUE),
          Literal.of(Double.MAX_VALUE),
          Literal.of(Double.NaN),
          Literal.of(Float.NaN),
          Literal.of(Double.POSITIVE_INFINITY),
          Literal.of(Float.POSITIVE_INFINITY),
          Literal.of(Double.NEGATIVE_INFINITY),
          Literal.of(Float.NEGATIVE_INFINITY),
          Literal.of(-0.0d),
          Literal.of(-0.0f),
          Literal.of(new BigDecimal("12.34")),
          Literal.of(Types.DateType.get(), 19000),
          Literal.of(Types.DateType.get(), Integer.MAX_VALUE),
          Literal.of(Types.DateType.get(), Integer.MIN_VALUE),
          Literal.of(Types.TimeType.get(), 3_600_000_000L),
          Literal.of(Types.TimestampType.withoutZone(), 1_700_000_000_000_000L),
          Literal.of(Types.TimestampType.withZone(), 1_700_000_000_000_000L),
          Literal.of(Types.TimestampNanoType.withoutZone(), 1_700_000_000_000_000_001L),
          Literal.of(Types.TimestampNanoType.withZone(), 1_700_000_000_000_000_001L),
          Literal.of("a string"),
          Literal.of(UUID.fromString("f79c3e09-677c-4bbd-a479-3f349cb785e7")),
          Literal.of(Types.FixedType.ofLength(3), ByteBuffer.wrap(new byte[] {1, 2, 3})),
          Literal.of(ByteBuffer.wrap(new byte[] {4, 5, 6, 7})));

  private static final List<Literal<?>> SET_LITERALS =
      LITERALS.stream()
          .filter(
              literal -> !(literal.value() instanceof Number n && Double.isNaN(n.doubleValue())))
          .collect(Collectors.toList());

  private static final List<Expression> EXPRESSIONS =
      List.of(
          Expressions.alwaysTrue(),
          Expressions.alwaysFalse(),
          Expressions.not(Expressions.predicate(EQ, X, Literal.of(1))),
          Expressions.and(
              Expressions.predicate(LT, X, Literal.of(1)),
              Expressions.predicate(GT_EQ, Y, Literal.of("a"))),
          new UnboundOr(Expressions.alwaysTrue(), IS_NULL_X),
          new UnboundNot(Expressions.alwaysTrue()),
          Expressions.predicate(IS_NULL, X),
          Expressions.predicate(NOT_NULL, X),
          Expressions.predicate(IS_NAN, X),
          Expressions.predicate(NOT_NAN, X),
          Expressions.predicate(EQ, X, Literal.of(1)),
          Expressions.predicate(NOT_EQ, X, Literal.of(1L)),
          Expressions.predicate(LT, X, Literal.of(1.5d)),
          Expressions.predicate(LT_EQ, X, Y),
          Expressions.predicate(GT, Expressions.ref(3), Literal.of(1)),
          Expressions.predicate(GT_EQ, Literal.of(1), X),
          Expressions.predicate(STARTS_WITH, X, Literal.of("pre")),
          Expressions.predicate(NOT_STARTS_WITH, X, Literal.of("pre")),
          Expressions.predicate(EQ, X, Literal.of(true)),
          Expressions.predicate(IN, X, List.of(Literal.of(1), Literal.of(2))),
          Expressions.predicate(NOT_IN, X, List.of(Literal.of(1L), Literal.of(2L))),
          Expressions.predicate(IN, X, List.of(Literal.of("a"), Literal.of(1))),
          Expressions.predicate(IN, X, List.of()),
          Expressions.predicate(EQ, Expressions.apply(BUCKET, Literal.of(16), X), Literal.of(3)),
          Expressions.predicate(
              EQ,
              Expressions.apply(IF_ELSE, Expressions.predicate(IS_NULL, X), Literal.of(1), Y),
              Literal.of(1)),
          Expressions.predicate(EQ, Expressions.apply(UPPER, X), Literal.of("A")),
          Expressions.predicate(
              EQ,
              Expressions.apply(FunctionReference.of(List.of("f", "g")), Literal.of(true), X),
              Literal.of(true)),
          Expressions.predicate(
              IS_NULL, Expressions.apply(IF_ELSE, Expressions.alwaysTrue(), X, Y)),
          Expressions.apply(BUCKET, Literal.of(16), Expressions.ref(7)),
          Expressions.ref(7),
          X);

  @ParameterizedTest
  @FieldSource("EXPRESSIONS")
  void roundTrip(Expression expression) {
    assertThat(ExpressionParser.fromJson(ExpressionParser.toJson(expression)))
        .isEqualTo(expression);
  }

  @ParameterizedTest
  @FieldSource("EXPRESSIONS")
  void roundTripPretty(Expression expression) {
    assertThat(ExpressionParser.fromJson(ExpressionParser.toJson(expression, true)))
        .isEqualTo(expression);
  }

  @ParameterizedTest
  @FieldSource("LITERALS")
  void literalRoundTrip(Literal<?> literal) {
    assertThat(ExpressionParser.valueFromJson(ExpressionParser.toJson(literal))).isEqualTo(literal);
  }

  @ParameterizedTest
  @FieldSource("LITERALS")
  void literalRoundTripAsFunctionArgument(Literal<?> literal) {
    Expression expression = Expressions.apply(IF_ELSE, Expressions.alwaysTrue(), literal, literal);
    assertThat(ExpressionParser.fromJson(ExpressionParser.toJson(expression)))
        .isEqualTo(expression);
  }

  @ParameterizedTest
  @FieldSource("SET_LITERALS")
  void literalSetRoundTrip(Literal<?> literal) {
    Expression expression = Expressions.predicate(IN, X, List.of(literal, literal));
    assertThat(ExpressionParser.predicateFromJson(ExpressionParser.toJson(expression)))
        .isEqualTo(expression);
  }

  @ParameterizedTest
  @FieldSource("EXPRESSIONS")
  void writeToGenerator(Expression expression) {
    String json = JsonUtil.generate(gen -> ExpressionParser.toJson(expression, gen), false);
    assertThat(json).isEqualTo(ExpressionParser.toJson(expression));
  }

  private static final List<Arguments> CANONICAL =
      List.of(
          Arguments.of(Expressions.alwaysTrue(), "true"),
          Arguments.of(
              Expressions.predicate(EQ, X, Literal.of(34)),
              "{\"type\":\"eq\",\"left\":" + X_JSON + ",\"right\":34}"),
          Arguments.of(
              Expressions.predicate(EQ, X, Literal.of(34L)),
              "{\"type\":\"eq\",\"left\":"
                  + X_JSON
                  + ",\"right\":{\"type\":\"literal\",\"value\":34,\"data-type\":\"long\"}}"),
          Arguments.of(
              Expressions.predicate(EQ, X, Literal.of(1.5d)),
              "{\"type\":\"eq\",\"left\":" + X_JSON + ",\"right\":1.5}"),
          Arguments.of(
              Expressions.predicate(EQ, X, Literal.of(1.5f)),
              "{\"type\":\"eq\",\"left\":"
                  + X_JSON
                  + ",\"right\":{\"type\":\"literal\",\"value\":1.5,\"data-type\":\"float\"}}"),
          Arguments.of(
              Expressions.predicate(EQ, X, Literal.of(true)),
              "{\"type\":\"eq\",\"left\":" + X_JSON + ",\"right\":true}"),
          Arguments.of(
              Expressions.predicate(EQ, X, Literal.of("a")),
              "{\"type\":\"eq\",\"left\":" + X_JSON + ",\"right\":\"a\"}"),
          Arguments.of(
              Literal.of(Double.NaN),
              "{\"type\":\"literal\",\"value\":\"NaN\",\"data-type\":\"double\"}"),
          Arguments.of(
              Literal.of(Types.DateType.get(), 19000),
              "{\"type\":\"literal\",\"value\":\"2022-01-08\",\"data-type\":\"date\"}"),
          Arguments.of(
              Literal.of(Types.FixedType.ofLength(2), ByteBuffer.wrap(new byte[] {1, 2})),
              "{\"type\":\"literal\",\"value\":\"0102\",\"data-type\":\"fixed[2]\"}"),
          Arguments.of(Literal.of(true), "{\"type\":\"literal\",\"value\":true}"),
          Arguments.of(Expressions.ref(5), "{\"type\":\"reference\",\"id\":5}"),
          Arguments.of(
              Expressions.apply(BUCKET, Literal.of(16), X),
              "{\"type\":\"apply\",\"function\":{\"catalog\":\"iceberg_functions\","
                  + "\"identifier\":[\"bucket\"]},\"arguments\":[16,"
                  + X_JSON
                  + "]}"),
          Arguments.of(
              Expressions.apply(FunctionReference.of(List.of("a", "b")), X),
              "{\"type\":\"apply\",\"function\":{\"identifier\":[\"a\",\"b\"]},\"arguments\":["
                  + X_JSON
                  + "]}"),
          Arguments.of(
              Expressions.apply(
                  IF_ELSE, Expressions.alwaysFalse(), Literal.of(true), Literal.of(2)),
              "{\"type\":\"apply\",\"function\":{\"catalog\":\"iceberg_functions\","
                  + "\"identifier\":[\"if_else\"]},\"arguments\":[false,"
                  + "{\"type\":\"literal\",\"value\":true},2]}"),
          Arguments.of(
              Expressions.predicate(IN, X, List.of(Literal.of(1), Literal.of(2))),
              "{\"type\":\"in\",\"child\":" + X_JSON + ",\"values\":[1,2]}"),
          Arguments.of(
              Expressions.predicate(NOT_IN, X, List.of(Literal.of(1L), Literal.of(2L))),
              "{\"type\":\"not-in\",\"child\":"
                  + X_JSON
                  + ",\"values\":{\"type\":\"literals\",\"values\":[1,2],\"data-type\":\"long\"}}"),
          Arguments.of(
              Expressions.predicate(IN, X, List.of(Literal.of(1), Literal.of(2L))),
              "{\"type\":\"in\",\"child\":"
                  + X_JSON
                  + ",\"values\":[1,{\"type\":\"literal\",\"value\":2,\"data-type\":\"long\"}]}"),
          Arguments.of(
              Expressions.not(Expressions.predicate(IS_NAN, X)),
              "{\"type\":\"not\",\"child\":{\"type\":\"is-nan\",\"child\":" + X_JSON + "}}"),
          Arguments.of(
              Expressions.and(
                  Expressions.predicate(NOT_NULL, X), Expressions.predicate(IS_NULL, Y)),
              "{\"type\":\"and\",\"left\":{\"type\":\"not-null\",\"child\":"
                  + X_JSON
                  + "},\"right\":{\"type\":\"is-null\",\"child\":"
                  + Y_JSON
                  + "}}"),
          Arguments.of(
              Expressions.predicate(NOT_STARTS_WITH, X, Literal.of("p")),
              "{\"type\":\"not-starts-with\",\"left\":" + X_JSON + ",\"right\":\"p\"}"),
          Arguments.of(
              new UnboundAnd(Expressions.alwaysFalse(), IS_NULL_X),
              "{\"type\":\"and\",\"left\":false,\"right\":" + IS_NULL_JSON + "}"),
          Arguments.of(
              new UnboundAnd(IS_NULL_X, Expressions.alwaysFalse()),
              "{\"type\":\"and\",\"left\":" + IS_NULL_JSON + ",\"right\":false}"),
          Arguments.of(
              new UnboundAnd(Expressions.alwaysTrue(), IS_NULL_X),
              "{\"type\":\"and\",\"left\":true,\"right\":" + IS_NULL_JSON + "}"),
          Arguments.of(
              new UnboundAnd(IS_NULL_X, Expressions.alwaysTrue()),
              "{\"type\":\"and\",\"left\":" + IS_NULL_JSON + ",\"right\":true}"),
          Arguments.of(
              new UnboundOr(Expressions.alwaysTrue(), IS_NULL_X),
              "{\"type\":\"or\",\"left\":true,\"right\":" + IS_NULL_JSON + "}"),
          Arguments.of(
              new UnboundOr(IS_NULL_X, Expressions.alwaysTrue()),
              "{\"type\":\"or\",\"left\":" + IS_NULL_JSON + ",\"right\":true}"),
          Arguments.of(
              new UnboundOr(Expressions.alwaysFalse(), IS_NULL_X),
              "{\"type\":\"or\",\"left\":false,\"right\":" + IS_NULL_JSON + "}"),
          Arguments.of(
              new UnboundOr(IS_NULL_X, Expressions.alwaysFalse()),
              "{\"type\":\"or\",\"left\":" + IS_NULL_JSON + ",\"right\":false}"),
          Arguments.of(
              new UnboundNot(Expressions.alwaysTrue()), "{\"type\":\"not\",\"child\":true}"),
          Arguments.of(
              new UnboundNot(new UnboundNot(IS_NULL_X)),
              "{\"type\":\"not\",\"child\":{\"type\":\"not\",\"child\":" + IS_NULL_JSON + "}}"));

  @ParameterizedTest
  @FieldSource("CANONICAL")
  void canonicalJson(Expression expression, String json) {
    assertThat(ExpressionParser.toJson(expression)).isEqualTo(json);
    assertThat(ExpressionParser.fromJson(json)).isEqualTo(expression);
  }

  private static final List<Arguments> VALUE_FORMS =
      List.of(
          Arguments.of("34", Literal.of(34)),
          Arguments.of("2147483647", Literal.of(Integer.MAX_VALUE)),
          Arguments.of("2147483648", Literal.of(2147483648L)),
          Arguments.of("-2147483649", Literal.of(-2147483649L)),
          Arguments.of("1.5", Literal.of(1.5d)),
          Arguments.of("2.0", Literal.of(2.0d)),
          Arguments.of("\"abc\"", Literal.of("abc")),
          Arguments.of("true", Literal.of(true)),
          Arguments.of("{\"type\":\"literal\",\"value\":34}", Literal.of(34)),
          Arguments.of("{\"type\":\"literal\",\"value\":\"a\"}", Literal.of("a")),
          Arguments.of("{\"type\":\"literal\",\"value\":false}", Literal.of(false)),
          Arguments.of("{\"type\":\"literal\",\"value\":1.5}", Literal.of(1.5d)),
          Arguments.of(
              "{\"type\":\"literal\",\"value\":34,\"data-type\":\"long\"}", Literal.of(34L)),
          Arguments.of("{\"type\":\"literal\",\"value\":34,\"data-type\":\"int\"}", Literal.of(34)),
          Arguments.of(
              "{\"type\":\"literal\",\"value\":1,\"data-type\":\"double\"}", Literal.of(1.0d)),
          Arguments.of(
              "{\"type\":\"literal\",\"value\":\"NaN\",\"data-type\":\"float\"}",
              Literal.of(Float.NaN)),
          Arguments.of(
              "{\"type\":\"literal\",\"value\":\"-Infinity\",\"data-type\":\"float\"}",
              Literal.of(Float.NEGATIVE_INFINITY)),
          Arguments.of(
              "{\"type\":\"literal\",\"value\":1e-50,\"data-type\":\"float\"}", Literal.of(0.0f)),
          Arguments.of(
              "{\"type\":\"literal\",\"value\":1e300,\"data-type\":\"double\"}",
              Literal.of(1e300d)),
          Arguments.of(
              "{\"type\":\"literal\",\"value\":\"12.30\",\"data-type\":\"decimal(9, 2)\"}",
              Literal.of(Types.DecimalType.of(9, 2), new BigDecimal("12.30"))),
          Arguments.of(
              "{\"type\":\"literal\",\"value\":\"2022-01-08\",\"data-type\":\"date\"}",
              Literal.of(Types.DateType.get(), 19000)),
          Arguments.of(
              "{\"type\":\"literal\",\"value\":\"F79C3E09-677C-4BBD-A479-3F349CB785E7\","
                  + "\"data-type\":\"uuid\"}",
              Literal.of(UUID.fromString("f79c3e09-677c-4bbd-a479-3f349cb785e7"))),
          Arguments.of(
              "{\"type\":\"literal\",\"value\":\"10:00:00.123456000\",\"data-type\":\"time\"}",
              Literal.of(Types.TimeType.get(), 36_000_123_456L)),
          Arguments.of("{\"type\":\"reference\",\"name\":\"x\"}", X),
          Arguments.of("{\"type\":\"reference\",\"id\":12}", Expressions.ref(12)),
          Arguments.of("{\"type\":\"reference\",\"term\":\"x\"}", X),
          Arguments.of("{\"type\":\"reference\",\"name\":\"x\",\"id\":null}", X),
          Arguments.of("{\"type\":\"reference\",\"name\":null,\"id\":3}", Expressions.ref(3)),
          Arguments.of("{\"type\":\"REFERENCE\",\"name\":\"x\"}", X),
          Arguments.of(
              "{\"type\":\"apply\",\"function\":\"upper\",\"arguments\":[" + X_JSON + "]}",
              Expressions.apply(FunctionReference.of(List.of("upper")), X)),
          Arguments.of(
              "{\"type\":\"apply\",\"function\":[\"sql_functions\",\"upper\"],\"arguments\":["
                  + X_JSON
                  + "]}",
              Expressions.apply(FunctionReference.of(List.of("sql_functions", "upper")), X)),
          Arguments.of(
              "{\"type\":\"apply\",\"function\":{\"identifier\":[\"upper\"]},\"arguments\":["
                  + X_JSON
                  + "]}",
              Expressions.apply(FunctionReference.of(List.of("upper")), X)),
          Arguments.of(
              "{\"type\":\"apply\",\"function\":{\"catalog\":\"sql_functions\","
                  + "\"identifier\":[\"upper\"]},\"arguments\":["
                  + X_JSON
                  + "]}",
              Expressions.apply(UPPER, X)),
          Arguments.of(
              "{\"type\":\"apply\",\"function\":{\"catalog\":null,\"identifier\":[\"upper\"]},"
                  + "\"arguments\":[\"s\"]}",
              Expressions.apply(FunctionReference.of(List.of("upper")), Literal.of("s"))),
          Arguments.of(
              "{\"type\":\"apply\",\"function\":\"now\",\"arguments\":[]}",
              Expressions.apply(FunctionReference.of(List.of("now")))),
          Arguments.of(
              "{\"type\":\"apply\",\"function\":\"f\",\"arguments\":[{\"type\":\"apply\","
                  + "\"function\":\"g\",\"arguments\":["
                  + X_JSON
                  + ",1.5]}]}",
              Expressions.apply(
                  FunctionReference.of(List.of("f")),
                  Expressions.apply(FunctionReference.of(List.of("g")), X, Literal.of(1.5d)))));

  @ParameterizedTest
  @FieldSource("VALUE_FORMS")
  void valueForms(String json, Expression expected) {
    assertThat(ExpressionParser.valueFromJson(json)).isEqualTo(expected);
  }

  @ParameterizedTest
  @FieldSource("VALUE_FORMS")
  void valueFormsViaGenericEntryPoint(String json, Expression expected) {
    if ("true".equals(json)) {
      assertThat(ExpressionParser.fromJson(json)).isEqualTo(Expressions.alwaysTrue());
    } else {
      assertThat(ExpressionParser.fromJson(json)).isEqualTo(expected);
    }
  }

  private static final List<Arguments> NAN_NODES =
      List.of(
          Arguments.of(JsonNodeFactory.instance.numberNode(Double.NaN), Literal.of(Double.NaN)),
          Arguments.of(nanLiteralNode("double"), Literal.of(Double.NaN)),
          Arguments.of(nanLiteralNode("float"), Literal.of(Float.NaN)));

  private static JsonNode nanLiteralNode(String dataType) {
    return JsonNodeFactory.instance
        .objectNode()
        .put("type", "literal")
        .put("value", Double.NaN)
        .put("data-type", dataType);
  }

  @ParameterizedTest
  @FieldSource("NAN_NODES")
  void nanNumberNodeParsesAsNaN(JsonNode node, Literal<?> expected) {
    assertThat(ExpressionParser.fromJson(node)).isEqualTo(expected);
  }

  private static final List<Arguments> PREDICATE_FORMS =
      List.of(
          Arguments.of("true", Expressions.alwaysTrue()),
          Arguments.of("false", Expressions.alwaysFalse()),
          Arguments.of(
              "{\"type\":\"not\",\"child\":false}", new UnboundNot(Expressions.alwaysFalse())),
          Arguments.of(
              "{\"type\":\"and\",\"left\":true,\"right\":false}",
              new UnboundAnd(Expressions.alwaysTrue(), Expressions.alwaysFalse())),
          Arguments.of(
              "{\"type\":\"or\",\"left\":true,\"right\":false}",
              new UnboundOr(Expressions.alwaysTrue(), Expressions.alwaysFalse())),
          Arguments.of(
              "{\"type\":\"is-null\",\"child\":" + X_JSON + "}", Expressions.predicate(IS_NULL, X)),
          Arguments.of(
              "{\"type\":\"not-null\",\"child\":" + X_JSON + "}",
              Expressions.predicate(NOT_NULL, X)),
          Arguments.of(
              "{\"type\":\"is-nan\",\"child\":" + X_JSON + "}", Expressions.predicate(IS_NAN, X)),
          Arguments.of(
              "{\"type\":\"not-nan\",\"child\":" + X_JSON + "}", Expressions.predicate(NOT_NAN, X)),
          Arguments.of(
              "{\"type\":\"lt\",\"left\":" + X_JSON + ",\"right\":" + Y_JSON + "}",
              Expressions.predicate(LT, X, Y)),
          Arguments.of(
              "{\"type\":\"lt-eq\",\"left\":" + X_JSON + ",\"right\":1}",
              Expressions.predicate(LT_EQ, X, Literal.of(1))),
          Arguments.of(
              "{\"type\":\"gt\",\"left\":1,\"right\":" + X_JSON + "}",
              Expressions.predicate(GT, Literal.of(1), X)),
          Arguments.of(
              "{\"type\":\"gt-eq\",\"left\":" + X_JSON + ",\"right\":1}",
              Expressions.predicate(GT_EQ, X, Literal.of(1))),
          Arguments.of(
              "{\"type\":\"eq\",\"left\":" + X_JSON + ",\"right\":1}",
              Expressions.predicate(EQ, X, Literal.of(1))),
          Arguments.of(
              "{\"type\":\"not-eq\",\"left\":" + X_JSON + ",\"right\":1}",
              Expressions.predicate(NOT_EQ, X, Literal.of(1))),
          Arguments.of(
              "{\"type\":\"starts-with\",\"left\":" + X_JSON + ",\"right\":\"a\"}",
              Expressions.predicate(STARTS_WITH, X, Literal.of("a"))),
          Arguments.of(
              "{\"type\":\"not-starts-with\",\"left\":" + X_JSON + ",\"right\":\"a\"}",
              Expressions.predicate(NOT_STARTS_WITH, X, Literal.of("a"))),
          Arguments.of(
              "{\"type\":\"in\",\"child\":" + X_JSON + ",\"values\":[1,2]}",
              Expressions.predicate(IN, X, List.of(Literal.of(1), Literal.of(2)))),
          Arguments.of(
              "{\"type\":\"in\",\"child\":" + X_JSON + ",\"values\":[]}",
              Expressions.predicate(IN, X, List.of())),
          Arguments.of(
              "{\"type\":\"not-in\",\"child\":"
                  + X_JSON
                  + ",\"values\":[1,{\"type\":\"literal\",\"value\":2,\"data-type\":\"long\"}]}",
              Expressions.predicate(NOT_IN, X, List.of(Literal.of(1), Literal.of(2L)))),
          Arguments.of(
              "{\"type\":\"in\",\"child\":"
                  + X_JSON
                  + ",\"values\":{\"type\":\"literals\",\"values\":[\"2022-01-08\"],"
                  + "\"data-type\":\"date\"}}",
              Expressions.predicate(IN, X, List.of(Literal.of(Types.DateType.get(), 19000)))),
          Arguments.of(
              "{\"type\":\"in\",\"child\":" + X_JSON + ",\"values\":[true,false]}",
              Expressions.predicate(IN, X, List.of(Literal.of(true), Literal.of(false)))),
          Arguments.of(
              "{\"type\":\"eq\",\"left\":"
                  + "{\"type\":\"apply\",\"function\":\"f\",\"arguments\":[true,false]},"
                  + "\"right\":1}",
              Expressions.predicate(
                  EQ,
                  Expressions.apply(
                      FunctionReference.of(List.of("f")),
                      Expressions.alwaysTrue(),
                      Expressions.alwaysFalse()),
                  Literal.of(1))));

  @ParameterizedTest
  @FieldSource("PREDICATE_FORMS")
  void predicateForms(String json, Expression expected) {
    assertThat(ExpressionParser.predicateFromJson(json)).isEqualTo(expected);
    assertThat(ExpressionParser.fromJson(json)).isEqualTo(expected);
  }

  private static final List<Arguments> CONSTANT_OBJECT_FORMS =
      List.of(
          Arguments.of("{\"type\":\"true\"}", Expressions.alwaysTrue()),
          Arguments.of("{\"type\":\"false\"}", Expressions.alwaysFalse()),
          Arguments.of("{\"type\":\"literal\",\"value\":true}", Expressions.alwaysTrue()),
          Arguments.of("{\"type\":\"literal\",\"value\":false}", Expressions.alwaysFalse()));

  @ParameterizedTest
  @FieldSource("CONSTANT_OBJECT_FORMS")
  void constantObjectForms(String json, UnboundPredicate expected) {
    assertThat(ExpressionParser.predicateFromJson(json)).isEqualTo(expected);
  }

  @ParameterizedTest
  @FieldSource("CONSTANT_OBJECT_FORMS")
  void constantObjectFormsInNot(String json, UnboundPredicate expected) {
    assertThat(ExpressionParser.predicateFromJson("{\"type\":\"not\",\"child\":" + json + "}"))
        .isEqualTo(new UnboundNot(expected));
  }

  @ParameterizedTest
  @FieldSource("CONSTANT_OBJECT_FORMS")
  void constantObjectFormsInAnd(String json, UnboundPredicate expected) {
    assertThat(
            ExpressionParser.predicateFromJson(
                "{\"type\":\"and\",\"left\":" + json + ",\"right\":" + IS_NULL_JSON + "}"))
        .isEqualTo(new UnboundAnd(expected, IS_NULL_X));
  }

  private static final String IS_NULL_ID_JSON =
      "{\"type\":\"is-null\",\"child\":{\"type\":\"reference\",\"id\":1}}";

  @ParameterizedTest
  @ValueSource(
      strings = {
        "{\"type\":\"and\",\"left\":false,\"right\":" + IS_NULL_ID_JSON + "}",
        "{\"type\":\"or\",\"left\":true,\"right\":" + IS_NULL_ID_JSON + "}",
        "{\"type\":\"not\",\"child\":true}",
        "{\"type\":\"not\",\"child\":{\"type\":\"not\",\"child\":" + IS_NULL_ID_JSON + "}}"
      })
  void storedFormSurvivesBindAndUnbind(String json) {
    Types.StructType struct = Types.StructType.of(required(1, "x", Types.IntegerType.get()));
    BoundPredicate bound = Binder.of(struct).bind(ExpressionParser.predicateFromJson(json));

    assertThat(ExpressionParser.toJson(ExpressionUtil.unbind(bound))).isEqualTo(json);
  }

  private static final String UNKNOWN_FIELD_JSON =
      "{\"type\":\"eq\",\"left\":{\"type\":\"reference\",\"name\":\"nope\"},\"right\":\"abc\"}";

  @ParameterizedTest
  @ValueSource(
      strings = {
        "{\"type\":\"and\",\"left\":false,\"right\":%s}",
        "{\"type\":\"and\",\"left\":%s,\"right\":false}",
        "{\"type\":\"or\",\"left\":true,\"right\":%s}",
        "{\"type\":\"or\",\"left\":%s,\"right\":true}"
      })
  void bindingValidatesChildBesideConstant(String template) {
    Types.StructType struct = Types.StructType.of(required(1, "x", Types.IntegerType.get()));
    UnboundPredicate predicate =
        ExpressionParser.predicateFromJson(String.format(template, UNKNOWN_FIELD_JSON));

    assertThatThrownBy(() -> Binder.of(struct).bind(predicate))
        .isInstanceOf(ValidationException.class)
        .hasMessage("Cannot find field 'nope' in struct: %s", struct);
  }

  @ParameterizedTest
  @ValueSource(strings = {"IS-NULL", "Is-Null", "is-null"})
  void operationNamesAreCaseInsensitive(String name) {
    assertThat(
            ExpressionParser.predicateFromJson(
                "{\"type\":\"" + name + "\",\"child\":" + X_JSON + "}"))
        .isEqualTo(Expressions.predicate(IS_NULL, X));
  }

  @ParameterizedTest
  @ValueSource(strings = {"LT-EQ", "Lt-Eq", "lt-eq"})
  void comparisonNamesAreCaseInsensitive(String name) {
    assertThat(
            ExpressionParser.predicateFromJson(
                "{\"type\":\"" + name + "\",\"left\":" + X_JSON + ",\"right\":1}"))
        .isEqualTo(Expressions.predicate(LT_EQ, X, Literal.of(1)));
  }

  private static final List<Arguments> DEPRECATED_FORMS =
      List.of(
          Arguments.of("{\"type\":\"is-null\",\"term\":\"x\"}", Expressions.predicate(IS_NULL, X)),
          Arguments.of(
              "{\"type\":\"not-nan\",\"term\":{\"type\":\"reference\",\"term\":\"x\"}}",
              Expressions.predicate(NOT_NAN, X)),
          Arguments.of(
              "{\"type\":\"lt\",\"term\":\"x\",\"value\":5}",
              Expressions.predicate(LT, X, Literal.of(5))),
          Arguments.of(
              "{\"type\":\"eq\",\"term\":\"x\",\"value\":true}",
              Expressions.predicate(EQ, X, Literal.of(true))),
          Arguments.of(
              "{\"type\":\"starts-with\",\"term\":\"x\",\"value\":\"a\"}",
              Expressions.predicate(STARTS_WITH, X, Literal.of("a"))),
          Arguments.of(
              "{\"type\":\"gt-eq\",\"term\":\"x\","
                  + "\"value\":{\"type\":\"literal\",\"value\":5,\"data-type\":\"long\"}}",
              Expressions.predicate(GT_EQ, X, Literal.of(5L))),
          Arguments.of(
              "{\"type\":\"in\",\"term\":\"x\",\"values\":[1,2]}",
              Expressions.predicate(IN, X, List.of(Literal.of(1), Literal.of(2)))),
          Arguments.of(
              "{\"type\":\"not-in\",\"term\":\"x\",\"values\":{\"type\":\"literals\","
                  + "\"values\":[1,2],\"data-type\":\"long\"}}",
              Expressions.predicate(NOT_IN, X, List.of(Literal.of(1L), Literal.of(2L)))),
          Arguments.of(
              "{\"type\":\"eq\",\"term\":{\"type\":\"transform\",\"transform\":\"bucket[16]\","
                  + "\"term\":\"x\"},\"value\":3}",
              Expressions.predicate(
                  EQ, Expressions.apply(BUCKET, Literal.of(16), X), Literal.of(3))),
          Arguments.of(
              "{\"type\":\"eq\",\"term\":{\"type\":\"transform\",\"transform\":\"truncate[4]\","
                  + "\"term\":{\"type\":\"reference\",\"term\":\"x\"}},\"value\":\"abcd\"}",
              Expressions.predicate(
                  EQ,
                  Expressions.apply(FunctionReference.iceberg("truncate"), Literal.of(4), X),
                  Literal.of("abcd"))),
          Arguments.of(
              "{\"type\":\"is-null\",\"term\":{\"type\":\"transform\",\"transform\":\"day\","
                  + "\"term\":\"x\"}}",
              Expressions.predicate(
                  IS_NULL, Expressions.apply(FunctionReference.iceberg("day"), X))),
          Arguments.of(
              "{\"type\":\"in\",\"term\":{\"type\":\"transform\",\"transform\":\"identity\","
                  + "\"term\":\"x\"},\"values\":[1]}",
              Expressions.predicate(
                  IN,
                  Expressions.apply(FunctionReference.iceberg("identity"), X),
                  List.of(Literal.of(1)))));

  @ParameterizedTest
  @FieldSource("DEPRECATED_FORMS")
  void deprecatedForms(String json, Expression expected) {
    assertThat(ExpressionParser.predicateFromJson(json)).isEqualTo(expected);
  }

  @Test
  void voidTransformFails() {
    assertThatThrownBy(
            () ->
                ExpressionParser.predicateFromJson(
                    "{\"type\":\"is-null\",\"term\":{\"type\":\"transform\","
                        + "\"transform\":\"void\",\"term\":\"x\"}}"))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Void transform is not supported: void");
  }

  @Test
  void bareBooleanInFunctionArgumentIsPredicate() {
    Expression parsed =
        ExpressionParser.valueFromJson(
            "{\"type\":\"apply\",\"function\":\"if_else\",\"arguments\":[true,1,2]}");

    assertThat(parsed)
        .isEqualTo(
            Expressions.apply(
                FunctionReference.of(List.of("if_else")),
                Expressions.alwaysTrue(),
                Literal.of(1),
                Literal.of(2)));
  }

  @Test
  void bareBooleanInComparisonIsLiteral() {
    assertThat(
            ExpressionParser.predicateFromJson(
                "{\"type\":\"eq\",\"left\":" + X_JSON + ",\"right\":true}"))
        .isEqualTo(Expressions.predicate(EQ, X, Literal.of(true)));
    assertThat(ExpressionParser.predicateFromJson("{\"type\":\"is-null\",\"child\":true}"))
        .isEqualTo(Expressions.predicate(IS_NULL, Literal.of(true)));
  }

  @Test
  void bareBooleanEntryPoints() {
    assertThat(ExpressionParser.fromJson("true")).isEqualTo(Expressions.alwaysTrue());
    assertThat(ExpressionParser.predicateFromJson("false")).isEqualTo(Expressions.alwaysFalse());
    assertThat(ExpressionParser.valueFromJson("true")).isEqualTo(Literal.of(true));
  }

  @Test
  void booleanLiteralArgumentRoundTrips() {
    Expression expression = Expressions.apply(FunctionReference.of(List.of("f")), Literal.of(true));
    assertThat(ExpressionParser.fromJson(ExpressionParser.toJson(expression)))
        .isEqualTo(expression);
  }

  private static final List<Arguments> NON_PREDICATES =
      List.of(
          Arguments.of(X_JSON, "Cannot parse reference as a predicate: " + X_JSON),
          Arguments.of(
              "{\"type\":\"literal\",\"value\":1}",
              "Cannot parse literal as a predicate: {\"type\":\"literal\",\"value\":1}"),
          Arguments.of(
              "{\"type\":\"literal\",\"value\":\"true\"}",
              "Cannot parse literal as a predicate: {\"type\":\"literal\",\"value\":\"true\"}"),
          Arguments.of(
              "{\"type\":\"apply\",\"function\":\"f\",\"arguments\":[]}",
              "Cannot parse apply as a predicate: "
                  + "{\"type\":\"apply\",\"function\":\"f\",\"arguments\":[]}"),
          Arguments.of("34", "Cannot parse predicate from: 34"),
          Arguments.of("\"x\"", "Cannot parse predicate from: \"x\""));

  @ParameterizedTest
  @FieldSource("NON_PREDICATES")
  void predicateEntryPointRejectsValues(String json, String message) {
    assertThatThrownBy(() -> ExpressionParser.predicateFromJson(json))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage(message);
  }

  private static final List<Arguments> NON_VALUES =
      List.of(
          Arguments.of(
              "{\"type\":\"is-null\",\"child\":" + X_JSON + "}",
              "Cannot parse is-null as a value expression: "
                  + "{\"type\":\"is-null\",\"child\":"
                  + X_JSON
                  + "}"),
          Arguments.of(
              "{\"type\":\"and\",\"left\":true,\"right\":true}",
              "Cannot parse and as a value expression: "
                  + "{\"type\":\"and\",\"left\":true,\"right\":true}"),
          Arguments.of(
              "{\"type\":\"in\",\"child\":" + X_JSON + ",\"values\":[]}",
              "Cannot parse in as a value expression: "
                  + "{\"type\":\"in\",\"child\":"
                  + X_JSON
                  + ",\"values\":[]}"));

  @ParameterizedTest
  @FieldSource("NON_VALUES")
  void valueEntryPointRejectsPredicates(String json, String message) {
    assertThatThrownBy(() -> ExpressionParser.valueFromJson(json))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage(message);
  }

  @Test
  void predicateOperandCannotBePredicateInValuePosition() {
    assertThatThrownBy(
            () ->
                ExpressionParser.fromJson(
                    "{\"type\":\"eq\",\"left\":{\"type\":\"is-null\",\"child\":"
                        + X_JSON
                        + "},\"right\":1}"))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage(
            "Cannot parse is-null as a value expression: {\"type\":\"is-null\",\"child\":%s}",
            X_JSON);
  }

  @Test
  void valueOperandCannotBeLogicalChild() {
    assertThatThrownBy(
            () -> ExpressionParser.fromJson("{\"type\":\"not\",\"child\":" + X_JSON + "}"))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Cannot parse reference as a predicate: %s", X_JSON);
  }

  @Test
  void boundExpressionsWriteIds() {
    Types.StructType struct =
        Types.StructType.of(
            required(1, "x", Types.IntegerType.get()), required(2, "y", Types.StringType.get()));
    Binder binder = Binder.of(struct);

    UnboundPredicate unbound =
        Expressions.and(
            Expressions.predicate(EQ, X, Literal.of(5)),
            Expressions.predicate(EQ, Expressions.apply(BUCKET, Literal.of(16), X), Literal.of(3)));
    BoundPredicate bound = binder.bind(unbound);

    String json = ExpressionParser.toJson(bound);
    assertThat(json)
        .isEqualTo(
            "{\"type\":\"and\",\"left\":{\"type\":\"eq\",\"left\":{\"type\":\"reference\","
                + "\"id\":1},\"right\":5},\"right\":{\"type\":\"eq\",\"left\":{\"type\":"
                + "\"apply\",\"function\":{\"catalog\":\"iceberg_functions\",\"identifier\":"
                + "[\"bucket\"]},\"arguments\":[16,{\"type\":\"reference\",\"id\":1}]},"
                + "\"right\":3}}");
    assertThat(ExpressionParser.predicateFromJson(json))
        .isEqualTo(
            Expressions.and(
                Expressions.predicate(EQ, Expressions.ref(1), Literal.of(5)),
                Expressions.predicate(
                    EQ,
                    Expressions.apply(BUCKET, Literal.of(16), Expressions.ref(1)),
                    Literal.of(3))));
  }

  private static Arguments invalidReference(String json) {
    return Arguments.of(
        json, "Cannot parse reference, requires exactly one of name, id, or term: " + json);
  }

  private static Arguments floatOutOfRange(String json, Object value) {
    return Arguments.of(
        json,
        String.format(
            "Cannot parse float literal, value is out of range (magnitude > %s): %s",
            Float.MAX_VALUE, value));
  }

  private static Arguments doubleOutOfRange(String json, Object value) {
    return Arguments.of(
        json,
        String.format(
            "Cannot parse double literal, value is out of range (magnitude > %s): %s",
            Double.MAX_VALUE, value));
  }

  private static Arguments invalidTypedLiteral(String type, String value) {
    return Arguments.of(
        "{\"type\":\"literal\",\"value\":\"" + value + "\",\"data-type\":\"" + type + "\"}",
        String.format("Cannot parse %s literal: \"%s\"", type, value));
  }

  private static final List<Arguments> MALFORMED =
      List.of(
          Arguments.of("[1, 2]", "Cannot parse literal: [1,2]"),
          Arguments.of("null", "Cannot parse literal: null"),
          Arguments.of("{}", "Cannot parse missing string: type"),
          Arguments.of("{\"type\":5}", "Cannot parse to a string value: type: 5"),
          Arguments.of("{\"type\":\"bogus\"}", "Unknown expression type: bogus"),
          Arguments.of(
              "{\"type\":\"transform\",\"transform\":\"day\"}",
              "Unknown expression type: transform"),
          Arguments.of(
              "{\"type\":\"literals\",\"values\":[],\"data-type\":\"int\"}",
              "Unknown expression type: literals"),
          Arguments.of(
              "{\"type\":\"reference\",\"name\":5}", "Cannot parse to a string value: name: 5"),
          Arguments.of(
              "{\"type\":\"reference\",\"id\":\"a\"}",
              "Cannot parse to an integer value: id: \"a\""),
          Arguments.of(
              "{\"type\":\"reference\",\"term\":5}", "Cannot parse to a string value: term: 5"),
          invalidReference("{\"type\":\"reference\"}"),
          invalidReference("{\"type\":\"reference\",\"name\":\"x\",\"id\":3}"),
          invalidReference("{\"type\":\"reference\",\"name\":\"x\",\"term\":\"x\"}"),
          invalidReference("{\"type\":\"reference\",\"id\":3,\"term\":\"x\"}"),
          invalidReference("{\"type\":\"reference\",\"name\":\"x\",\"id\":3,\"term\":\"x\"}"),
          Arguments.of("{\"type\":\"literal\"}", "Cannot parse missing field: value"),
          Arguments.of(
              "{\"type\":\"literal\",\"value\":null}", "Cannot parse missing field: value"),
          Arguments.of("{\"type\":\"literal\",\"value\":[1]}", "Cannot parse literal: [1]"),
          Arguments.of("{\"type\":\"literal\",\"value\":{}}", "Cannot parse literal: {}"),
          Arguments.of(
              "{\"type\":\"literal\",\"value\":1,\"data-type\":\"bogus\"}",
              "Cannot parse type string to primitive: bogus"),
          Arguments.of(
              "{\"type\":\"literal\",\"value\":1,\"data-type\":\"list<int>\"}",
              "Cannot parse type string to primitive: list<int>"),
          Arguments.of(
              "{\"type\":\"literal\",\"value\":1,\"data-type\":5}",
              "Cannot parse to a string value: data-type: 5"),
          Arguments.of(
              "{\"type\":\"literal\",\"value\":\"a\",\"data-type\":\"int\"}",
              "Cannot parse default as a int value: \"a\""),
          Arguments.of(
              "{\"type\":\"literal\",\"value\":\"abc\",\"data-type\":\"double\"}",
              "Cannot parse double literal: \"abc\""),
          Arguments.of(
              "123456789012345678901234567890",
              "Cannot parse integer literal, value does not fit long: "
                  + "123456789012345678901234567890"),
          floatOutOfRange("{\"type\":\"literal\",\"value\":1e300,\"data-type\":\"float\"}", 1e300),
          floatOutOfRange(
              "{\"type\":\"literal\",\"value\":-1e300,\"data-type\":\"float\"}", -1e300),
          // an integral JSON number, parsed as BigInteger rather than double
          floatOutOfRange(
              "{\"type\":\"literal\",\"value\":"
                  + BigInteger.TEN.pow(39)
                  + ",\"data-type\":\"float\"}",
              BigInteger.TEN.pow(39)),
          floatOutOfRange(
              "{\"type\":\"in\",\"child\":"
                  + X_JSON
                  + ",\"values\":{\"type\":\"literals\",\"values\":[1e300],\"data-type\":\"float\"}}",
              1e300),
          floatOutOfRange(
              "{\"type\":\"literal\",\"value\":1e400,\"data-type\":\"float\"}",
              Double.POSITIVE_INFINITY),
          doubleOutOfRange(
              "{\"type\":\"literal\",\"value\":1e400,\"data-type\":\"double\"}",
              Double.POSITIVE_INFINITY),
          doubleOutOfRange("{\"type\":\"literal\",\"value\":1e400}", Double.POSITIVE_INFINITY),
          doubleOutOfRange("1e400", Double.POSITIVE_INFINITY),
          doubleOutOfRange("-1e400", Double.NEGATIVE_INFINITY),
          // an integral JSON number, parsed as BigInteger rather than double
          doubleOutOfRange(
              "{\"type\":\"literal\",\"value\":"
                  + BigInteger.TEN.pow(400)
                  + ",\"data-type\":\"double\"}",
              BigInteger.TEN.pow(400)),
          invalidTypedLiteral("date", "+6000000-01-01"),
          invalidTypedLiteral("date", LocalDate.ofEpochDay(Integer.MAX_VALUE + 1L).toString()),
          invalidTypedLiteral("date", LocalDate.ofEpochDay(Integer.MIN_VALUE - 1L).toString()),
          invalidTypedLiteral("date", "2022-13-01"),
          Arguments.of(
              "{\"type\":\"in\",\"child\":"
                  + X_JSON
                  + ",\"values\":{\"type\":\"literals\",\"values\":[\"+6000000-01-01\"],"
                  + "\"data-type\":\"date\"}}",
              "Cannot parse date literal: \"+6000000-01-01\""),
          // UUID.fromString accepts a 9-digit first group and drops the extra digit
          invalidTypedLiteral("uuid", "100000000-000-0000-0000-000000000000"),
          invalidTypedLiteral("time", "10:00:00.1234567"),
          // truncating toward zero would move this value to 1970-01-01T00:00:00
          invalidTypedLiteral("timestamp", "1969-12-31T23:59:59.9999995"),
          invalidTypedLiteral("timestamp", "+300000-01-01T00:00:00"),
          invalidTypedLiteral("timestamptz", "2022-01-01T00:00:00.0000001+00:00"),
          invalidTypedLiteral("timestamp_ns", "9999-12-31T00:00:00"),
          Arguments.of(
              "{\"type\":\"apply\",\"arguments\":[]}", "Cannot parse missing field: function"),
          Arguments.of(
              "{\"type\":\"apply\",\"function\":\"f\"}", "Cannot parse missing field: arguments"),
          Arguments.of(
              "{\"type\":\"apply\",\"function\":\"f\",\"arguments\":1}",
              "Cannot parse arguments: 1"),
          Arguments.of(
              "{\"type\":\"apply\",\"function\":5,\"arguments\":[]}",
              "Cannot parse function reference: 5"),
          Arguments.of(
              "{\"type\":\"apply\",\"function\":[],\"arguments\":[]}",
              "Invalid function identifier: empty"),
          Arguments.of(
              "{\"type\":\"apply\",\"function\":[\"a\",1],\"arguments\":[]}",
              "Cannot parse function identifier: [\"a\",1]"),
          Arguments.of(
              "{\"type\":\"apply\",\"function\":{\"catalog\":\"c\"},\"arguments\":[]}",
              "Cannot parse missing field: identifier"),
          Arguments.of(
              "{\"type\":\"apply\",\"function\":\"f\",\"arguments\":[null]}",
              "Cannot parse literal: null"),
          Arguments.of("{\"type\":\"not\"}", "Cannot parse missing field: child"),
          Arguments.of("{\"type\":\"and\",\"left\":true}", "Cannot parse missing field: right"),
          Arguments.of("{\"type\":\"or\",\"right\":true}", "Cannot parse missing field: left"),
          Arguments.of("{\"type\":\"is-null\"}", "Cannot parse missing field: child"),
          Arguments.of(
              "{\"type\":\"eq\",\"left\":" + X_JSON + "}", "Cannot parse missing field: right"),
          Arguments.of("{\"type\":\"eq\",\"term\":\"x\"}", "Cannot parse missing field: value"),
          Arguments.of(
              "{\"type\":\"in\",\"child\":" + X_JSON + "}", "Cannot parse missing field: values"),
          Arguments.of(
              "{\"type\":\"in\",\"child\":" + X_JSON + ",\"values\":5}",
              "Cannot parse literals: 5"),
          Arguments.of(
              "{\"type\":\"in\",\"child\":"
                  + X_JSON
                  + ",\"values\":{\"type\":\"literals\",\"values\":[1]}}",
              "Cannot parse missing string: data-type"),
          Arguments.of(
              "{\"type\":\"in\",\"child\":"
                  + X_JSON
                  + ",\"values\":{\"type\":\"literals\",\"values\":[null],\"data-type\":\"int\"}}",
              "Cannot parse null as a int literal"),
          Arguments.of(
              "{\"type\":\"in\",\"child\":" + X_JSON + ",\"values\":{\"type\":\"in\"}}",
              "Cannot parse in as literals: {\"type\":\"in\"}"),
          Arguments.of(
              "{\"type\":\"is-null\",\"term\":{\"type\":\"bogus\"}}",
              "Cannot parse term, unknown type: bogus"),
          Arguments.of("{\"type\":\"is-null\",\"term\":5}", "Cannot parse term: 5"),
          Arguments.of(
              "{\"type\":\"is-null\",\"term\":{\"type\":\"transform\",\"term\":\"x\"}}",
              "Cannot parse missing string: transform"),
          Arguments.of(
              "{\"type\":\"is-null\",\"term\":{\"type\":\"transform\",\"transform\":\"bucket[16]\"}}",
              "Cannot parse missing field: term"));

  @ParameterizedTest
  @FieldSource("MALFORMED")
  void malformed(String json, String message) {
    assertThatThrownBy(() -> ExpressionParser.fromJson(json))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage(message);
  }

  @Test
  void toJsonRejectsNull() {
    assertThatThrownBy(() -> ExpressionParser.toJson(null))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Invalid expression: null");
  }
}
