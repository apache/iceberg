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

import com.fasterxml.jackson.core.JsonGenerator;
import com.fasterxml.jackson.databind.JsonNode;
import java.io.IOException;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import org.apache.iceberg.SingleValueParser;
import org.apache.iceberg.expressions.v2.Expression.Operation;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableList;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.JsonUtil;

/**
 * JSON serialization for {@link Expression expressions}, as defined by the expressions spec.
 *
 * <p>Expressions are written in the current form; the deprecated forms are also accepted when
 * parsing.
 *
 * <p>Numeric date, time, and timestamp values in deprecated term-based forms do not bind; to read
 * filters from older clients with their classic meaning, use the classic {@link
 * org.apache.iceberg.expressions.ExpressionParser} and {@link
 * ClassicExpressions#fromClassic(org.apache.iceberg.expressions.Expression)}.
 *
 * <p>Parsing keeps the structure of the JSON, so {@code and}, {@code or}, and {@code not} are not
 * simplified and a parsed expression may not equal one built with {@link Expressions}.
 */
public final class ExpressionParser {
  private static final String TYPE = "type";
  private static final String LITERAL = "literal";
  private static final String LITERALS = "literals";
  private static final String REFERENCE = "reference";
  private static final String APPLY = "apply";
  private static final String TRANSFORM = "transform";
  private static final String VALUE = "value";
  private static final String VALUES = "values";
  private static final String DATA_TYPE = "data-type";
  private static final String NAME = "name";
  private static final String ID = "id";
  private static final String TERM = "term";
  private static final String CHILD = "child";
  private static final String LEFT = "left";
  private static final String RIGHT = "right";
  private static final String FUNCTION = "function";
  private static final String ARGUMENTS = "arguments";
  private static final String CATALOG = "catalog";
  private static final String IDENTIFIER = "identifier";

  private static final Map<String, Operation> OPERATIONS = operationNames();

  private ExpressionParser() {}

  /**
   * Serializes an expression to JSON.
   *
   * @param expression an expression
   * @return the JSON representation of the expression
   */
  public static String toJson(Expression expression) {
    return toJson(expression, false);
  }

  /**
   * Serializes an expression to JSON, optionally pretty-printed.
   *
   * @param expression an expression
   * @param pretty whether to pretty-print the JSON
   * @return the JSON representation of the expression
   */
  public static String toJson(Expression expression, boolean pretty) {
    return JsonUtil.generate(gen -> toJson(expression, gen), pretty);
  }

  /**
   * Writes an expression as JSON to a generator.
   *
   * @param expression an expression
   * @param generator a JSON generator
   * @throws IOException if the generator fails to write
   */
  public static void toJson(Expression expression, JsonGenerator generator) throws IOException {
    Preconditions.checkArgument(expression != null, "Invalid expression: null");
    write(expression, false, generator);
  }

  /**
   * Parses an unbound expression from JSON, reading a bare JSON boolean as a predicate constant.
   *
   * @param json a JSON string
   * @return the parsed expression
   * @throws IllegalArgumentException if the JSON is not a valid expression
   */
  public static UnboundExpression fromJson(String json) {
    return JsonUtil.parse(json, ExpressionParser::fromJson);
  }

  /**
   * Parses an unbound expression from a JSON node, reading a bare JSON boolean as a predicate
   * constant.
   *
   * @param json a JSON node
   * @return the parsed expression
   * @throws IllegalArgumentException if the JSON is not a valid expression
   */
  public static UnboundExpression fromJson(JsonNode json) {
    Preconditions.checkArgument(json != null, "Cannot parse expression from null");
    if (json.isBoolean()) {
      return constant(json.booleanValue());
    }

    if (json.isObject() && !isValueOperation(operation(json))) {
      return parsePredicate(json);
    }

    return parseValue(json);
  }

  /**
   * Parses an unbound predicate from JSON.
   *
   * @param json a JSON string
   * @return the parsed predicate
   * @throws IllegalArgumentException if the JSON is not a valid predicate
   */
  public static UnboundPredicate predicateFromJson(String json) {
    return JsonUtil.parse(json, ExpressionParser::predicateFromJson);
  }

  /**
   * Parses an unbound predicate from a JSON node.
   *
   * @param json a JSON node
   * @return the parsed predicate
   * @throws IllegalArgumentException if the JSON is not a valid predicate
   */
  public static UnboundPredicate predicateFromJson(JsonNode json) {
    Preconditions.checkArgument(json != null, "Cannot parse predicate from null");
    return parsePredicate(json);
  }

  /**
   * Parses an unbound value expression from JSON, reading a bare JSON boolean as a literal.
   *
   * @param json a JSON string
   * @return the parsed value expression
   * @throws IllegalArgumentException if the JSON is not a valid value expression
   */
  public static UnboundValueExpression valueFromJson(String json) {
    return JsonUtil.parse(json, ExpressionParser::valueFromJson);
  }

  /**
   * Parses an unbound value expression from a JSON node, reading a bare JSON boolean as a literal.
   *
   * @param json a JSON node
   * @return the parsed value expression
   * @throws IllegalArgumentException if the JSON is not a valid value expression
   */
  public static UnboundValueExpression valueFromJson(JsonNode json) {
    Preconditions.checkArgument(json != null, "Cannot parse value expression from null");
    return parseValue(json);
  }

  private static void write(Expression expression, boolean bareBoolean, JsonGenerator gen)
      throws IOException {
    switch (expression.op()) {
      case TRUE -> gen.writeBoolean(true);
      case FALSE -> gen.writeBoolean(false);
      case LITERAL -> writeLiteral((Literal<?>) expression, bareBoolean, gen);
      case REFERENCE -> writeReference((Reference) expression, gen);
      case APPLY -> writeApply((Apply<?>) expression, gen);
      case NOT -> {
        gen.writeStartObject();
        gen.writeStringField(TYPE, name(expression.op()));
        gen.writeFieldName(CHILD);
        write(((Not<?>) expression).child(), false, gen);
        gen.writeEndObject();
      }
      case AND ->
          writeBinary(
              expression.op(), ((And<?>) expression).left(), ((And<?>) expression).right(), gen);
      case OR ->
          writeBinary(
              expression.op(), ((Or<?>) expression).left(), ((Or<?>) expression).right(), gen);
      case IS_NULL, NOT_NULL, IS_NAN, NOT_NAN -> {
        gen.writeStartObject();
        gen.writeStringField(TYPE, name(expression.op()));
        gen.writeFieldName(CHILD);
        write(((UnaryPredicate<?>) expression).child(), true, gen);
        gen.writeEndObject();
      }
      case EQ, NOT_EQ, LT, LT_EQ, GT, GT_EQ, STARTS_WITH, NOT_STARTS_WITH -> {
        Comparison<?> comparison = (Comparison<?>) expression;
        gen.writeStartObject();
        gen.writeStringField(TYPE, name(expression.op()));
        gen.writeFieldName(LEFT);
        write(comparison.left(), true, gen);
        gen.writeFieldName(RIGHT);
        write(comparison.right(), true, gen);
        gen.writeEndObject();
      }
      case IN, NOT_IN -> {
        SetPredicate<?> set = (SetPredicate<?>) expression;
        gen.writeStartObject();
        gen.writeStringField(TYPE, name(expression.op()));
        gen.writeFieldName(CHILD);
        write(set.child(), true, gen);
        gen.writeFieldName(VALUES);
        writeLiterals(set.values(), gen);
        gen.writeEndObject();
      }
    }
  }

  private static void writeBinary(
      Operation op, Expression left, Expression right, JsonGenerator gen) throws IOException {
    gen.writeStartObject();
    gen.writeStringField(TYPE, name(op));
    gen.writeFieldName(LEFT);
    write(left, false, gen);
    gen.writeFieldName(RIGHT);
    write(right, false, gen);
    gen.writeEndObject();
  }

  private static void writeReference(Reference reference, JsonGenerator gen) throws IOException {
    gen.writeStartObject();
    gen.writeStringField(TYPE, REFERENCE);
    if (reference instanceof NamedReference) {
      gen.writeStringField(NAME, ((NamedReference) reference).name());
    } else if (reference instanceof IdReference) {
      gen.writeNumberField(ID, ((IdReference) reference).id());
    } else if (reference instanceof BoundReference) {
      gen.writeNumberField(ID, ((BoundReference<?>) reference).id());
    } else {
      throw new IllegalArgumentException("Cannot serialize reference: " + reference);
    }

    gen.writeEndObject();
  }

  private static void writeApply(Apply<?> apply, JsonGenerator gen) throws IOException {
    FunctionReference function = apply.function();
    gen.writeStartObject();
    gen.writeStringField(TYPE, APPLY);
    gen.writeObjectFieldStart(FUNCTION);
    JsonUtil.writeStringFieldIfPresent(CATALOG, function.catalog(), gen);
    JsonUtil.writeStringArray(IDENTIFIER, function.identifier(), gen);
    gen.writeEndObject();
    gen.writeArrayFieldStart(ARGUMENTS);
    for (Expression argument : apply.arguments()) {
      write(argument, false, gen);
    }

    gen.writeEndArray();
    gen.writeEndObject();
  }

  private static void writeLiteral(Literal<?> literal, boolean bareBoolean, JsonGenerator gen)
      throws IOException {
    Type.PrimitiveType type = literal.type();
    if (type.typeId() == Type.TypeID.BOOLEAN && !bareBoolean) {
      // a bare boolean is a predicate constant outside of value positions
      gen.writeStartObject();
      gen.writeStringField(TYPE, LITERAL);
      gen.writeBooleanField(VALUE, (Boolean) literal.value());
      gen.writeEndObject();
    } else if (isBare(literal)) {
      SingleValueParser.toJson(type, literal.value(), gen);
    } else {
      gen.writeStartObject();
      gen.writeStringField(TYPE, LITERAL);
      gen.writeFieldName(VALUE);
      SingleValueParser.toJson(type, literal.value(), gen);
      gen.writeStringField(DATA_TYPE, type.toString());
      gen.writeEndObject();
    }
  }

  private static void writeLiterals(List<Literal<?>> literals, JsonGenerator gen)
      throws IOException {
    Type.PrimitiveType sharedType = sharedType(literals);
    if (sharedType != null && !literals.stream().allMatch(ExpressionParser::isBare)) {
      gen.writeStartObject();
      gen.writeStringField(TYPE, LITERALS);
      gen.writeArrayFieldStart(VALUES);
      for (Literal<?> literal : literals) {
        SingleValueParser.toJson(sharedType, literal.value(), gen);
      }

      gen.writeEndArray();
      gen.writeStringField(DATA_TYPE, sharedType.toString());
      gen.writeEndObject();
    } else {
      gen.writeStartArray();
      for (Literal<?> literal : literals) {
        writeLiteral(literal, true, gen);
      }

      gen.writeEndArray();
    }
  }

  private static Type.PrimitiveType sharedType(List<Literal<?>> literals) {
    if (literals.isEmpty()) {
      return null;
    }

    Type.PrimitiveType type = literals.get(0).type();
    for (Literal<?> literal : literals) {
      if (!type.equals(literal.type())) {
        return null;
      }
    }

    return type;
  }

  private static boolean isBare(Literal<?> literal) {
    return switch (literal.type().typeId()) {
      case BOOLEAN, STRING, INTEGER -> true;
      case DOUBLE -> Double.isFinite((Double) literal.value());
      default -> false;
    };
  }

  private static String name(Operation op) {
    return op.name().toLowerCase(Locale.ROOT).replace('_', '-');
  }

  private static UnboundPredicate parsePredicate(JsonNode node) {
    if (node.isBoolean()) {
      return constant(node.booleanValue());
    }

    Preconditions.checkArgument(node.isObject(), "Cannot parse predicate from: %s", node);
    Operation op = operation(node);
    // logical nodes are created directly because the Expressions factories simplify the tree
    return switch (op) {
      case NOT -> new UnboundNot(parsePredicate(JsonUtil.get(CHILD, node)));
      case AND ->
          new UnboundAnd(
              parsePredicate(JsonUtil.get(LEFT, node)), parsePredicate(JsonUtil.get(RIGHT, node)));
      case OR ->
          new UnboundOr(
              parsePredicate(JsonUtil.get(LEFT, node)), parsePredicate(JsonUtil.get(RIGHT, node)));
      case IS_NULL, NOT_NULL, IS_NAN, NOT_NAN -> Expressions.predicate(op, parseChild(node));
      case EQ, NOT_EQ, LT, LT_EQ, GT, GT_EQ, STARTS_WITH, NOT_STARTS_WITH ->
          parseComparison(op, node);
      case IN, NOT_IN ->
          Expressions.predicate(op, parseChild(node), parseLiterals(JsonUtil.get(VALUES, node)));
      case TRUE -> Expressions.alwaysTrue();
      case FALSE -> Expressions.alwaysFalse();
      case LITERAL -> booleanConstant(node);
      case REFERENCE, APPLY ->
          throw new IllegalArgumentException(
              String.format("Cannot parse %s as a predicate: %s", name(op), node));
    };
  }

  private static UnboundPredicate booleanConstant(JsonNode node) {
    // a boolean literal in a predicate position is read as a constant for classic compatibility
    Literal<?> literal = parseLiteral(node);
    Preconditions.checkArgument(
        literal.type().typeId() == Type.TypeID.BOOLEAN,
        "Cannot parse literal as a predicate: %s",
        node);
    return constant((Boolean) literal.value());
  }

  private static UnboundPredicate parseComparison(Operation op, JsonNode node) {
    if (node.has(TERM)) {
      // deprecated form: { "term": TERM, "value": LITERAL }
      return Expressions.predicate(
          op, parseTerm(node.get(TERM)), parseLiteral(JsonUtil.get(VALUE, node)));
    }

    return Expressions.predicate(
        op, parseValue(JsonUtil.get(LEFT, node)), parseValue(JsonUtil.get(RIGHT, node)));
  }

  private static UnboundValueExpression parseChild(JsonNode node) {
    if (!node.has(CHILD) && node.has(TERM)) {
      // deprecated form of unary and set predicates
      return parseTerm(node.get(TERM));
    }

    return parseValue(JsonUtil.get(CHILD, node));
  }

  private static UnboundValueExpression parseValue(JsonNode node) {
    if (node.isObject()) {
      Operation op = operation(node);
      return switch (op) {
        case LITERAL -> parseLiteral(node);
        case REFERENCE -> parseReference(node);
        case APPLY -> parseApply(node);
        default ->
            throw new IllegalArgumentException(
                String.format("Cannot parse %s as a value expression: %s", name(op), node));
      };
    }

    return parseBareLiteral(node);
  }

  private static UnboundValueExpression parseTerm(JsonNode node) {
    if (node.isTextual()) {
      return Expressions.ref(node.textValue());
    }

    Preconditions.checkArgument(node.isObject(), "Cannot parse term: %s", node);
    String type = JsonUtil.getString(TYPE, node);
    if (TRANSFORM.equalsIgnoreCase(type)) {
      return Expressions.transform(
          JsonUtil.getString(TRANSFORM, node), parseTerm(JsonUtil.get(TERM, node)));
    }

    Preconditions.checkArgument(
        REFERENCE.equalsIgnoreCase(type), "Cannot parse term, unknown type: %s", type);
    return parseReference(node);
  }

  private static UnboundValueExpression parseReference(JsonNode node) {
    int keys =
        (node.hasNonNull(NAME) ? 1 : 0)
            + (node.hasNonNull(ID) ? 1 : 0)
            + (node.hasNonNull(TERM) ? 1 : 0);
    Preconditions.checkArgument(
        keys == 1, "Cannot parse reference, requires exactly one of name, id, or term: %s", node);
    if (node.hasNonNull(NAME)) {
      return Expressions.ref(JsonUtil.getString(NAME, node));
    } else if (node.hasNonNull(ID)) {
      return Expressions.ref(JsonUtil.getInt(ID, node));
    }

    return Expressions.ref(JsonUtil.getString(TERM, node));
  }

  private static UnboundValueExpression parseApply(JsonNode node) {
    FunctionReference function = parseFunction(JsonUtil.get(FUNCTION, node));
    JsonNode arguments = JsonUtil.get(ARGUMENTS, node);
    Preconditions.checkArgument(arguments.isArray(), "Cannot parse arguments: %s", arguments);

    UnboundExpression[] parsed = new UnboundExpression[arguments.size()];
    for (int i = 0; i < parsed.length; i += 1) {
      JsonNode argument = arguments.get(i);
      parsed[i] = fromJson(argument);
    }

    return Expressions.apply(function, parsed);
  }

  private static FunctionReference parseFunction(JsonNode node) {
    if (node.isTextual()) {
      return FunctionReference.of(ImmutableList.of(node.textValue()));
    } else if (node.isArray()) {
      return FunctionReference.of(identifier(node));
    } else if (node.isObject()) {
      return FunctionReference.of(
          JsonUtil.getStringOrNull(CATALOG, node), identifier(JsonUtil.get(IDENTIFIER, node)));
    }

    throw new IllegalArgumentException("Cannot parse function reference: " + node);
  }

  private static List<String> identifier(JsonNode node) {
    Preconditions.checkArgument(node.isArray(), "Cannot parse function identifier: %s", node);
    ImmutableList.Builder<String> parts = ImmutableList.builder();
    for (JsonNode part : node) {
      Preconditions.checkArgument(part.isTextual(), "Cannot parse function identifier: %s", node);
      parts.add(part.textValue());
    }

    List<String> identifier = parts.build();
    Preconditions.checkArgument(!identifier.isEmpty(), "Invalid function identifier: empty");
    return identifier;
  }

  private static Literal<?> parseLiteral(JsonNode node) {
    if (!node.isObject()) {
      return parseBareLiteral(node);
    }

    Operation op = operation(node);
    Preconditions.checkArgument(
        op == Operation.LITERAL, "Cannot parse %s as a literal: %s", name(op), node);
    JsonNode value = JsonUtil.get(VALUE, node);
    if (!node.has(DATA_TYPE)) {
      return parseBareLiteral(value);
    }

    Type.PrimitiveType type = Types.fromPrimitiveString(JsonUtil.getString(DATA_TYPE, node));
    return Literal.of(type, typedValue(type, value));
  }

  private static Literal<?> parseBareLiteral(JsonNode node) {
    if (node.isBoolean()) {
      return Literal.of(node.booleanValue());
    } else if (node.isTextual()) {
      return Literal.of(node.textValue());
    } else if (node.isIntegralNumber()) {
      if (node.canConvertToInt()) {
        return Literal.of(node.intValue());
      }

      Preconditions.checkArgument(
          node.canConvertToLong(),
          "Cannot parse integer literal, value does not fit long: %s",
          node);
      return Literal.of(node.longValue());
    } else if (node.isFloatingPointNumber()) {
      return Literal.of(rangeCheckedValue(Types.DoubleType.get(), node));
    }

    throw new IllegalArgumentException("Cannot parse literal: " + node);
  }

  private static List<Literal<?>> parseLiterals(JsonNode node) {
    ImmutableList.Builder<Literal<?>> literals = ImmutableList.builder();
    if (node.isArray()) {
      for (JsonNode element : node) {
        literals.add(parseLiteral(element));
      }
    } else if (node.isObject()) {
      String type = JsonUtil.getString(TYPE, node);
      Preconditions.checkArgument(
          LITERALS.equalsIgnoreCase(type), "Cannot parse %s as literals: %s", type, node);
      JsonNode values = JsonUtil.get(VALUES, node);
      Preconditions.checkArgument(values.isArray(), "Cannot parse literals values: %s", values);
      Type.PrimitiveType dataType = Types.fromPrimitiveString(JsonUtil.getString(DATA_TYPE, node));
      for (JsonNode value : values) {
        literals.add(Literal.of(dataType, typedValue(dataType, value)));
      }
    } else {
      throw new IllegalArgumentException("Cannot parse literals: " + node);
    }

    return literals.build();
  }

  private static Object typedValue(Type.PrimitiveType type, JsonNode value) {
    Preconditions.checkArgument(
        value != null && !value.isNull(), "Cannot parse null as a %s literal", type);
    switch (type.typeId()) {
      case FLOAT, DOUBLE -> {
        // Expression literals allow non-finite values, unlike default values
        if (value.isNumber()) {
          return floatingPointValue(type, rangeCheckedValue(type, value));
        } else if (value.isTextual()) {
          return floatingPointValue(type, nonFinite(type, value.textValue()));
        }
      }
      case DATE, TIME, TIMESTAMP, TIMESTAMP_NANO, UUID ->
          // the shared decoder wraps or truncates some values that literal conversion rejects
          Preconditions.checkArgument(
              value.isTextual() && Literal.of(value.textValue()).to(type) != null,
              "Cannot parse %s literal: %s",
              type,
              value);
      default -> {}
    }

    return SingleValueParser.fromJson(type, value);
  }

  private static Object floatingPointValue(Type.PrimitiveType type, double value) {
    if (type.typeId() == Type.TypeID.FLOAT) {
      return (float) value;
    }

    return value;
  }

  private static double rangeCheckedValue(Type.PrimitiveType type, JsonNode number) {
    // JSON number text is always finite, so an infinite result means the value overflowed
    double value = number.doubleValue();
    if (type.typeId() == Type.TypeID.FLOAT) {
      if (Float.isInfinite((float) value)) {
        throw new IllegalArgumentException(
            String.format(
                "Cannot parse float literal, value is out of range (magnitude > %s): %s",
                Float.MAX_VALUE, number.asText()));
      }
    } else if (Double.isInfinite(value)) {
      throw new IllegalArgumentException(
          String.format(
              "Cannot parse double literal, value is out of range (magnitude > %s): %s",
              Double.MAX_VALUE, number.asText()));
    }

    return value;
  }

  private static double nonFinite(Type type, String text) {
    return switch (text) {
      case "NaN" -> Double.NaN;
      case "Infinity" -> Double.POSITIVE_INFINITY;
      case "-Infinity" -> Double.NEGATIVE_INFINITY;
      default ->
          throw new IllegalArgumentException(
              String.format("Cannot parse %s literal: \"%s\"", type, text));
    };
  }

  private static UnboundPredicate constant(boolean value) {
    return value ? Expressions.alwaysTrue() : Expressions.alwaysFalse();
  }

  private static boolean isValueOperation(Operation op) {
    return op == Operation.LITERAL || op == Operation.REFERENCE || op == Operation.APPLY;
  }

  private static Operation operation(JsonNode node) {
    Preconditions.checkArgument(node.isObject(), "Cannot parse expression from: %s", node);
    String type = JsonUtil.getString(TYPE, node);
    Operation op = OPERATIONS.get(type.toLowerCase(Locale.ROOT));
    Preconditions.checkArgument(op != null, "Unknown expression type: %s", type);
    return op;
  }

  private static Map<String, Operation> operationNames() {
    ImmutableMap.Builder<String, Operation> names = ImmutableMap.builder();
    for (Operation op : Operation.values()) {
      names.put(name(op), op);
    }

    return names.build();
  }
}
