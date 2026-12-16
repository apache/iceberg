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
import static org.apache.iceberg.types.Types.NestedField.required;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.databind.JsonNode;
import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.util.List;
import java.util.UUID;
import java.util.function.Function;
import java.util.stream.Stream;
import org.apache.iceberg.Schema;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.DateTimeUtil;
import org.junit.jupiter.api.Named;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.FieldSource;
import org.junit.jupiter.params.provider.MethodSource;

public class TestExpressionParser {

  private static final Types.StructType SUPPORTED_PRIMITIVES =
      Types.StructType.of(
          required(100, "id", Types.LongType.get()),
          optional(101, "data", Types.StringType.get()),
          required(102, "b", Types.BooleanType.get()),
          optional(103, "i", Types.IntegerType.get()),
          required(104, "l", Types.LongType.get()),
          optional(105, "f", Types.FloatType.get()),
          required(106, "d", Types.DoubleType.get()),
          optional(107, "date", Types.DateType.get()),
          required(108, "ts", Types.TimestampType.withoutZone()),
          required(110, "s", Types.StringType.get()),
          required(111, "uuid", Types.UUIDType.get()),
          required(112, "fixed", Types.FixedType.ofLength(7)),
          optional(113, "bytes", Types.BinaryType.get()),
          required(114, "dec_9_0", Types.DecimalType.of(9, 0)),
          required(115, "dec_11_2", Types.DecimalType.of(11, 2)),
          required(116, "dec_38_10", Types.DecimalType.of(38, 10)), // maximum precision
          required(117, "time", Types.TimeType.get()));
  private static final Schema SCHEMA = new Schema(SUPPORTED_PRIMITIVES.fields());

  private static final List<Expression> SIMPLE_EXPRESSIONS =
      List.of(
          Expressions.alwaysFalse(),
          Expressions.alwaysTrue(),
          Expressions.equal("id", 100),
          Expressions.equal("data", "abcd"),
          Expressions.equal("b", false),
          Expressions.equal("i", 34),
          Expressions.equal("l", 34L),
          Expressions.equal("f", 100.0f),
          Expressions.equal("d", 100.0d),
          Expressions.equal("date", "2022-08-14"),
          Expressions.equal("ts", "2022-08-14T10:00:00.123456"),
          Expressions.equal("uuid", UUID.randomUUID()),
          Expressions.equal("fixed", new byte[] {1, 2, 3, 4, 5, 6, 7}),
          Expressions.equal("bytes", ByteBuffer.wrap(new byte[] {1, 3, 5})),
          Expressions.equal("dec_11_2", new BigDecimal("34.56")),
          Expressions.equal("time", "23:59:59.654321"),
          Expressions.lessThan("id", 100),
          Expressions.lessThanOrEqual("id", 100),
          Expressions.greaterThan("id", 100),
          Expressions.greaterThanOrEqual("id", 100),
          Expressions.isNull("data"),
          Expressions.notNull("data"),
          Expressions.isNaN("d"),
          Expressions.notNaN("f"),
          Expressions.startsWith("s", "crackle"),
          Expressions.notStartsWith("s", "tackle"),
          Expressions.equal(Expressions.day("date"), "2022-08-14"),
          Expressions.equal(Expressions.bucket("id", 100), 0),
          Expressions.and(
              Expressions.or(
                  Expressions.equal("data", UUID.randomUUID().toString()),
                  Expressions.isNull("data")),
              Expressions.greaterThanOrEqual("id", 66)),
          Expressions.or(
              Expressions.greaterThan(Expressions.day("ts"), "2022-08-14"),
              Expressions.equal("date", "2022-08-14")),
          Expressions.not(Expressions.in("l", 1, 2, 3, 4)));

  @ParameterizedTest
  @FieldSource("SIMPLE_EXPRESSIONS")
  public void simpleExpressions(Expression expr) {
    Expression bound = Binder.bind(SUPPORTED_PRIMITIVES, expr);
    String boundJson = ExpressionParser.toJson(bound, true);
    String unboundJson = ExpressionParser.toJson(expr, true);

    assertThat(boundJson)
        .as("Bound and unbound should produce identical json")
        .isEqualTo(unboundJson);

    Expression parsed = ExpressionParser.fromJson(boundJson, SCHEMA);
    assertThat(ExpressionUtil.equivalent(expr, parsed, SUPPORTED_PRIMITIVES, true))
        .as("Round-trip value should be equivalent")
        .isTrue();
  }

  @Test
  public void nullExpression() {
    assertThatThrownBy(() -> ExpressionParser.toJson(null))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Invalid expression: null");

    assertThatThrownBy(() -> ExpressionParser.fromJson((JsonNode) null))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Cannot parse expression from null object");
  }

  @Test
  public void trueExpression() {
    assertThat(ExpressionParser.toJson(Expressions.alwaysTrue(), true)).isEqualTo("true");
    assertThat(ExpressionParser.fromJson("true")).isEqualTo(Expressions.alwaysTrue());

    // type=literal is also supported
    String longJson = "{\n  \"type\" : \"literal\",\n  \"value\" : true\n}";
    assertThat(ExpressionParser.fromJson(longJson)).isEqualTo(Expressions.alwaysTrue());
  }

  @Test
  public void falseExpression() {
    assertThat(ExpressionParser.toJson(Expressions.alwaysFalse(), true)).isEqualTo("false");
    assertThat(ExpressionParser.fromJson("false")).isEqualTo(Expressions.alwaysFalse());

    // type=literal is also supported
    String longJson = "{\n  \"type\" : \"literal\",\n  \"value\" : false\n}";
    assertThat(ExpressionParser.fromJson(longJson)).isEqualTo(Expressions.alwaysFalse());
  }

  @Test
  public void eqExpression() {
    String expected =
        "{\n" + "  \"type\" : \"eq\",\n" + "  \"term\" : \"name\",\n" + "  \"value\" : 25\n" + "}";
    assertThat(ExpressionParser.toJson(Expressions.equal("name", 25), true)).isEqualTo(expected);
    Expression expression = ExpressionParser.fromJson(expected);
    assertThat(ExpressionParser.toJson(expression, true)).isEqualTo(expected);
  }

  @Test
  public void testTransform() {
    String expected =
        "{\n"
            + "  \"type\" : \"lt-eq\",\n"
            + "  \"term\" : {\n"
            + "    \"type\" : \"transform\",\n"
            + "    \"transform\" : \"bucket[100]\",\n"
            + "    \"term\" : \"id\"\n"
            + "  },\n"
            + "  \"value\" : 50\n"
            + "}";

    assertThat(
            ExpressionParser.toJson(
                Expressions.lessThanOrEqual(Expressions.bucket("id", 100), 50), true))
        .isEqualTo(expected);
    // schema is required to parse transform expressions
    assertThat(ExpressionParser.toJson(ExpressionParser.fromJson(expected, SCHEMA), true))
        .isEqualTo(expected);
  }

  @Test
  public void extraFields() {
    assertThat(
            ExpressionParser.toJson(
                ExpressionParser.fromJson(
                    "{\n"
                        + "  \"type\" : \"in\",\n"
                        + "  \"term\" : \"column-name\",\n"
                        + "  \"extra-one\" : \"x\",\n"
                        + "  \"extra-twp\" : \"y\",\n"
                        + "  \"values\" : [ 1, 2, 3 ]\n"
                        + "}"),
                true))
        .isEqualTo(
            "{\n"
                + "  \"type\" : \"in\",\n"
                + "  \"term\" : \"column-name\",\n"
                + "  \"values\" : [ 1, 2, 3 ]\n"
                + "}");
  }

  @Test
  public void invalidTerm() {
    assertThatThrownBy(
            () ->
                ExpressionParser.fromJson(
                    "{\n"
                        + "  \"type\" : \"not\",\n"
                        + "  \"child\" : {\n"
                        + "    \"type\" : \"lt\",\n"
                        + "    \"term\" : 23,\n"
                        + "    \"value\" : [ \"a\" ]\n"
                        + "  }\n"
                        + "}"))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Cannot parse reference (requires string or object): 23");
  }

  @Test
  public void invalidValues() {
    assertThatThrownBy(
            () ->
                ExpressionParser.fromJson(
                    "{\n"
                        + "  \"type\" : \"not-nan\",\n"
                        + "  \"term\" : \"x\",\n"
                        + "  \"value\" : 34.0\n"
                        + "}"))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Cannot parse NOT_NAN predicate: has invalid value field");

    assertThatThrownBy(
            () ->
                ExpressionParser.fromJson(
                    "{\n"
                        + "  \"type\" : \"is-nan\",\n"
                        + "  \"term\" : \"x\",\n"
                        + "  \"values\" : [ 34.0, 35.0 ]\n"
                        + "}"))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Cannot parse IS_NAN predicate: has invalid values field");

    assertThatThrownBy(
            () ->
                ExpressionParser.fromJson(
                    "{\n"
                        + "  \"type\" : \"lt\",\n"
                        + "  \"term\" : \"x\",\n"
                        + "  \"values\" : [ 1 ]\n"
                        + "}"))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Cannot parse LT predicate: missing value");

    assertThatThrownBy(
            () ->
                ExpressionParser.fromJson(
                    "{\n"
                        + "  \"type\" : \"lt\",\n"
                        + "  \"term\" : \"x\",\n"
                        + "  \"value\" : 34,\n"
                        + "  \"values\" : [ 1 ]\n"
                        + "}"))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Cannot parse LT predicate: has invalid values field");

    assertThatThrownBy(
            () ->
                ExpressionParser.fromJson(
                    "{\n"
                        + "  \"type\" : \"not-in\",\n"
                        + "  \"term\" : \"x\",\n"
                        + "  \"value\" : [ 1, 2 ]\n"
                        + "}"))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Cannot parse NOT_IN predicate: missing values");

    assertThatThrownBy(
            () ->
                ExpressionParser.fromJson(
                    "{\n"
                        + "  \"type\" : \"in\",\n"
                        + "  \"term\" : \"x\",\n"
                        + "  \"value\" : \"min\",\n"
                        + "  \"values\" : [ 1, 2 ]\n"
                        + "}"))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Cannot parse IN predicate: has invalid value field");
  }

  @Test
  public void invalidOperationType() {
    assertThatThrownBy(
            () ->
                ExpressionParser.fromJson(
                    "{\n"
                        + "  \"type\" : \"not\",\n"
                        + "  \"child\" : {\n"
                        + "    \"type\" : \"illegal\",\n"
                        + "    \"term\" : \"column-name\",\n"
                        + "    \"values\" : [ \"a\" ]\n"
                        + "  }\n"
                        + "}"))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Invalid operation type: illegal");

    assertThatThrownBy(
            () ->
                ExpressionParser.fromJson(
                    "{\n"
                        + "  \"type\" : \"ILLEGAL\",\n"
                        + "  \"child\" : {\n"
                        + "    \"type\" : \"lt\",\n"
                        + "    \"term\" : \"column-name\",\n"
                        + "    \"values\" : [ \"a\" ]\n"
                        + "  }\n"
                        + "}"))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Invalid operation type: ILLEGAL");
  }

  @Test
  public void invalidAnd() {
    assertThatThrownBy(() -> ExpressionParser.fromJson("{\n  \"type\" : \"and\"\n}"))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Cannot parse missing field: left");

    assertThatThrownBy(
            () -> ExpressionParser.fromJson("{\n  \"type\" : \"and\",\n  \"left\": true}"))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Cannot parse missing field: right");

    assertThatThrownBy(
            () -> ExpressionParser.fromJson("{\n  \"type\" : \"and\",\n  \"right\": true}"))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Cannot parse missing field: left");
  }

  @Test
  public void testPredicate() {
    String expected =
        "{\n"
            + "  \"type\" : \"lt-eq\",\n"
            + "  \"term\" : \"column-name\",\n"
            + "  \"value\" : 50\n"
            + "}";

    assertThat(ExpressionParser.toJson(Expressions.lessThanOrEqual("column-name", 50), true))
        .isEqualTo(expected);
    assertThat(ExpressionParser.toJson(ExpressionParser.fromJson(expected), true))
        .isEqualTo(expected);
  }

  @Test
  public void testPredicateWithObjectLiteral() {
    String expected =
        "{\n"
            + "  \"type\" : \"lt-eq\",\n"
            + "  \"term\" : \"column-name\",\n"
            + "  \"value\" : 50\n"
            + "}";

    String json =
        "{\n"
            + "  \"type\" : \"lt-eq\",\n"
            + "  \"term\" : \"column-name\",\n"
            + "  \"value\" : {"
            + "    \"type\" : \"literal\",\n"
            + "    \"value\" : 50\n"
            + "  }\n"
            + "}";

    assertThat(ExpressionParser.toJson(ExpressionParser.fromJson(json), true)).isEqualTo(expected);
  }

  @Test
  public void testPredicateWithObjectReference() {
    String expected =
        "{\n"
            + "  \"type\" : \"lt-eq\",\n"
            + "  \"term\" : \"column-name\",\n"
            + "  \"value\" : 50\n"
            + "}";

    String json =
        "{\n"
            + "  \"type\" : \"lt-eq\",\n"
            + "  \"term\" : {\n"
            + "    \"type\" : \"reference\",\n"
            + "    \"term\" : \"column-name\"\n"
            + "  },\n"
            + "  \"value\" : 50\n"
            + "}";

    assertThat(ExpressionParser.toJson(ExpressionParser.fromJson(json), true)).isEqualTo(expected);
  }

  @Test
  public void testAnd() {
    String expected =
        "{\n"
            + "  \"type\" : \"and\",\n"
            + "  \"left\" : {\n"
            + "    \"type\" : \"gt-eq\",\n"
            + "    \"term\" : \"column-name-1\",\n"
            + "    \"value\" : 50\n"
            + "  },\n"
            + "  \"right\" : {\n"
            + "    \"type\" : \"in\",\n"
            + "    \"term\" : \"column-name-2\",\n"
            + "    \"values\" : [ \"one\", \"two\" ]\n"
            + "  }\n"
            + "}";

    Expression expression =
        Expressions.and(
            Expressions.greaterThanOrEqual("column-name-1", 50),
            Expressions.in("column-name-2", "one", "two"));

    assertThat(ExpressionParser.toJson(expression, true)).isEqualTo(expected);
    assertThat(ExpressionParser.toJson(ExpressionParser.fromJson(expected), true))
        .isEqualTo(expected);
  }

  @Test
  public void testOr() {
    String expected =
        "{\n"
            + "  \"type\" : \"or\",\n"
            + "  \"left\" : {\n"
            + "    \"type\" : \"lt\",\n"
            + "    \"term\" : \"column-name-1\",\n"
            + "    \"value\" : 50\n"
            + "  },\n"
            + "  \"right\" : {\n"
            + "    \"type\" : \"not-null\",\n"
            + "    \"term\" : \"column-name-2\"\n"
            + "  }\n"
            + "}";

    Expression expression =
        Expressions.or(
            Expressions.lessThan("column-name-1", 50), Expressions.notNull("column-name-2"));
    assertThat(ExpressionParser.toJson(expression, true)).isEqualTo(expected);
    assertThat(ExpressionParser.toJson(ExpressionParser.fromJson(expected), true))
        .isEqualTo(expected);
  }

  @Test
  public void testNot() {
    String expected =
        "{\n"
            + "  \"type\" : \"not\",\n"
            + "  \"child\" : {\n"
            + "    \"type\" : \"gt-eq\",\n"
            + "    \"term\" : \"column-name-1\",\n"
            + "    \"value\" : 50\n"
            + "  }\n"
            + "}";

    Expression expression = Expressions.not(Expressions.greaterThanOrEqual("column-name-1", 50));

    assertThat(ExpressionParser.toJson(expression, true)).isEqualTo(expected);
    assertThat(ExpressionParser.toJson(ExpressionParser.fromJson(expected), true))
        .isEqualTo(expected);
  }

  @Test
  public void testNestedExpression() {
    String expected =
        "{\n"
            + "  \"type\" : \"or\",\n"
            + "  \"left\" : {\n"
            + "    \"type\" : \"and\",\n"
            + "    \"left\" : {\n"
            + "      \"type\" : \"in\",\n"
            + "      \"term\" : \"column-name-1\",\n"
            + "      \"values\" : [ 50, 51, 52 ]\n"
            + "    },\n"
            + "    \"right\" : {\n"
            + "      \"type\" : \"eq\",\n"
            + "      \"term\" : \"column-name-2\",\n"
            + "      \"value\" : \"test\"\n"
            + "    }\n"
            + "  },\n"
            + "  \"right\" : {\n"
            + "    \"type\" : \"is-nan\",\n"
            + "    \"term\" : \"column-name-3\"\n"
            + "  }\n"
            + "}";

    Expression and =
        Expressions.and(
            Expressions.in("column-name-1", 50, 51, 52),
            Expressions.equal("column-name-2", "test"));
    Expression expression = Expressions.or(and, Expressions.isNaN("column-name-3"));

    assertThat(ExpressionParser.toJson(expression, true)).isEqualTo(expected);
    assertThat(ExpressionParser.toJson(ExpressionParser.fromJson(expected), true))
        .isEqualTo(expected);
  }

  @Test
  public void testFixedLiteral() {
    String expected =
        "{\n"
            + "  \"type\" : \"eq\",\n"
            + "  \"term\" : \"column-name\",\n"
            + "  \"value\" : \"010203\"\n"
            + "}";

    ByteBuffer byteBuffer = ByteBuffer.wrap(new byte[] {1, 2, 3});
    Expression expression = Expressions.equal("column-name", byteBuffer);

    assertThat(ExpressionParser.toJson(expression, true)).isEqualTo(expected);
    assertThat(ExpressionParser.toJson(ExpressionParser.fromJson(expected), true))
        .isEqualTo(expected);
  }

  @Test
  public void testDecimalLiteral() {
    String expected =
        "{\n"
            + "  \"type\" : \"in\",\n"
            + "  \"term\" : \"column-name\",\n"
            + "  \"values\" : [ \"3.14\" ]\n"
            + "}";

    Expression expression = Expressions.in("column-name", new BigDecimal("3.14"));

    assertThat(ExpressionParser.toJson(expression, true)).isEqualTo(expected);
    assertThat(ExpressionParser.toJson(ExpressionParser.fromJson(expected), true))
        .isEqualTo(expected);
  }

  @Test
  public void testNegativeScaleDecimalLiteral() {
    String expected =
        "{\n"
            + "  \"type\" : \"in\",\n"
            + "  \"term\" : \"column-name\",\n"
            + "  \"values\" : [ \"3.14E+4\" ]\n"
            + "}";

    Expression expression = Expressions.in("column-name", new BigDecimal("3.14E+4"));

    assertThat(ExpressionParser.toJson(expression, true)).isEqualTo(expected);
    assertThat(ExpressionParser.toJson(ExpressionParser.fromJson(expected), true))
        .isEqualTo(expected);
  }

  @ParameterizedTest
  @MethodSource("specFormPredicates")
  void writesSpecFormForPredicatesWithoutTerms(
      Function<Expression, String> writer, Expression expression, String json) {
    assertThat(writer.apply(expression)).isEqualTo(json);
  }

  private static Stream<Arguments> specFormPredicates() {
    Schema schema =
        new Schema(
            optional(1, "a", Types.IntegerType.get()), optional(2, "b", Types.IntegerType.get()));
    String idA = "{\"type\":\"reference\",\"id\":1}";
    String idB = "{\"type\":\"reference\",\"id\":2}";
    String intOne = "{\"type\":\"literal\",\"value\":1,\"data-type\":\"int\"}";
    String intTwo = "{\"type\":\"literal\",\"value\":2,\"data-type\":\"int\"}";
    String ifElse = "{\"catalog\":\"iceberg_functions\",\"identifier\":[\"if_else\"]}";
    UnboundValueExpression<Integer, ?> call =
        Expressions.apply(
            Expressions.function("iceberg_functions", "if_else"),
            Expressions.isNull("a"),
            Expressions.lit(1),
            Expressions.lit(2));
    Expression boundCall =
        Binder.bind(
            schema.asStruct(),
            Expressions.predicate(Expression.Operation.EQ, call, Expressions.lit(1)),
            true);
    Expression boundComparison =
        Binder.bind(
            schema.asStruct(),
            Expressions.predicate(
                Expression.Operation.LT, Expressions.ref("a"), Expressions.ref("b")),
            true);
    List<Arguments> cases =
        List.of(
            Arguments.of(
                Expressions.equal(Expressions.ref(1), 5L),
                "{\"type\":\"eq\",\"left\":" + idA + ",\"right\":5}"),
            Arguments.of(
                Expressions.predicate(
                    Expression.Operation.EQ,
                    Expressions.apply(Expressions.function("cat", "f"), Expressions.ref("a")),
                    Expressions.lit(3L)),
                "{\"type\":\"eq\",\"left\":{\"type\":\"apply\",\"function\":"
                    + "{\"catalog\":\"cat\",\"identifier\":[\"f\"]},\"arguments\":"
                    + "[{\"type\":\"reference\",\"name\":\"a\"}]},\"right\":3}"),
            Arguments.of(
                boundCall,
                "{\"type\":\"eq\",\"left\":{\"type\":\"apply\",\"function\":"
                    + ifElse
                    + ",\"arguments\":[{\"type\":\"is-null\",\"child\":"
                    + idA
                    + "},"
                    + intOne
                    + ","
                    + intTwo
                    + "]},\"right\":"
                    + intOne
                    + "}"),
            Arguments.of(
                boundComparison, "{\"type\":\"lt\",\"left\":" + idA + ",\"right\":" + idB + "}"));
    Function<Expression, String> toJson = ExpressionParser::toJson;
    Function<Expression, String> toSpecJson = ExpressionParser::toSpecJson;
    return Stream.of(Named.of("toJson", toJson), Named.of("toSpecJson", toSpecJson))
        .flatMap(
            writer ->
                cases.stream().map(args -> Arguments.of(writer, args.get()[0], args.get()[1])));
  }

  @Test
  void writesTermFormAfterSpecRead() {
    Expression expression =
        ExpressionParser.fromJson(ExpressionParser.toSpecJson(Expressions.in("x", 1, 2)));
    assertThat(ExpressionParser.toJson(expression))
        .isEqualTo("{\"type\":\"in\",\"term\":\"x\",\"values\":[1,2]}");
  }

  @Test
  void writesTermFormForTypedLiteralAfterSpecRead() {
    Expression expression =
        ExpressionParser.fromJson(
            "{\"type\":\"eq\",\"left\":{\"type\":\"reference\",\"name\":\"date\"},"
                + "\"right\":{\"type\":\"literal\",\"value\":\"2022-08-14\",\"data-type\":\"date\"}}");
    Schema schema = new Schema(Types.NestedField.optional(1, "date", Types.DateType.get()));
    Expression bound = Binder.bind(schema.asStruct(), expression, true);
    Expression reparsed = ExpressionParser.fromJson(ExpressionParser.toJson(expression));
    assertThat(reparsed).isInstanceOf(UnboundPredicate.class);
    assertThat(Binder.bind(schema.asStruct(), reparsed, true).isEquivalentTo(bound)).isTrue();
  }

  @Test
  void mixedClassicAndSpecTreesRoundTrip() {
    Expression expression =
        Expressions.and(
            Expressions.equal("x", 3),
            Expressions.predicate(Expression.Operation.LT, Expressions.ref(1), Expressions.ref(2)));
    String json =
        "{\"type\":\"and\",\"left\":{\"type\":\"eq\",\"term\":\"x\",\"value\":3},"
            + "\"right\":{\"type\":\"lt\",\"left\":{\"type\":\"reference\",\"id\":1},"
            + "\"right\":{\"type\":\"reference\",\"id\":2}}}";
    assertThat(ExpressionParser.toJson(expression)).isEqualTo(json);
    assertThat(ExpressionParser.toJson(ExpressionParser.fromJson(json))).isEqualTo(json);
  }

  @Test
  void extractCannotBeWritten() {
    UnboundTerm<Object> extract = Expressions.extract("v", "$.a", "long");
    assertThatThrownBy(() -> ExpressionParser.toJson(Expressions.isNull(extract)))
        .isInstanceOf(UnsupportedOperationException.class)
        .hasMessage("Cannot write unsupported term: %s", extract);
  }

  @ParameterizedTest
  @MethodSource("classicNumbers")
  void classicReaderKeepsNumberTypes(String json, Object expected) {
    UnboundPredicate<?> predicate =
        (UnboundPredicate<?>)
            ExpressionParser.fromJson("{\"type\":\"eq\",\"term\":\"x\",\"value\":" + json + "}");
    assertThat(predicate.literal().value()).isEqualTo(expected);
  }

  private static Stream<Arguments> classicNumbers() {
    return Stream.of(
        Arguments.of("-0.0", -0.0d),
        Arguments.of("1", 1L),
        Arguments.of("1.50", 1.5d),
        Arguments.of("0.10000000000000000001", 0.1d));
  }

  @Test
  void schemaTypesBareClassicLiteral() {
    UnboundPredicate<?> predicate =
        (UnboundPredicate<?>)
            ExpressionParser.fromJson(
                "{\"type\":\"eq\",\"term\":\"date\",\"value\":\"2022-08-14\"}", SCHEMA);
    assertThat(predicate.literal())
        .isEqualTo(Expressions.lit(DateTimeUtil.isoDateToDays("2022-08-14")));
  }

  @Test
  void classicSchemaTypesSetValues() {
    UnboundPredicate<?> predicate =
        (UnboundPredicate<?>)
            ExpressionParser.fromJson("{\"type\":\"in\",\"term\":\"i\",\"values\":[1,2]}", SCHEMA);
    assertThat(List.<Object>copyOf(predicate.literals()))
        .containsExactly(Expressions.lit(1), Expressions.lit(2));
  }

  @Test
  void schemaValidatesLegacyUnaryReference() {
    assertThatThrownBy(
            () -> ExpressionParser.fromJson("{\"type\":\"is-null\",\"term\":\"missing\"}", SCHEMA))
        .isInstanceOf(ValidationException.class)
        .hasMessage("Cannot find field '%s' in struct: %s", "missing", SCHEMA.asStruct());
  }
}
