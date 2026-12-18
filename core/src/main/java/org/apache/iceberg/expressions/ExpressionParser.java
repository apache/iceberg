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

import com.fasterxml.jackson.core.JsonGenerator;
import com.fasterxml.jackson.databind.JsonNode;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.UUID;
import java.util.function.Supplier;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SingleValueParser;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableList;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableSet;
import org.apache.iceberg.relocated.com.google.common.collect.Iterables;
import org.apache.iceberg.transforms.Transforms;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.JsonUtil;
import org.apache.iceberg.util.NaNUtil;

public class ExpressionParser {

  private static final String TYPE = "type";
  private static final String VALUE = "value";
  private static final String VALUES = "values";
  private static final String TRANSFORM = "transform";
  private static final String TERM = "term";
  private static final String LEFT = "left";
  private static final String RIGHT = "right";
  private static final String CHILD = "child";
  private static final String REFERENCE = "reference";
  private static final String LITERAL = "literal";
  private static final String LITERALS = "literals";
  private static final String DATA_TYPE = "data-type";
  private static final String ID = "id";
  private static final String NAME = "name";
  private static final String APPLY = "apply";
  private static final String FUNCTION = "function";
  private static final String ARGUMENTS = "arguments";
  private static final String CATALOG = "catalog";
  private static final String IDENTIFIER = "identifier";
  private static final Set<String> NON_FINITE = ImmutableSet.of("NaN", "Infinity", "-Infinity");

  private ExpressionParser() {}

  public static String toJson(Expression expression) {
    return toJson(expression, false);
  }

  public static String toJson(Expression expression, boolean pretty) {
    Preconditions.checkArgument(expression != null, "Invalid expression: null");
    return JsonUtil.generate(gen -> toJson(expression, gen), pretty);
  }

  public static void toJson(Expression expression, JsonGenerator gen) {
    ExpressionVisitors.visit(expression, new JsonGeneratorVisitor(gen));
  }

  /**
   * Serializes an expression using the expression spec JSON structure.
   *
   * <p>Predicates are written with value expression operands, bound references are written by field
   * ID, and transforms are written as {@code iceberg_functions} calls. Readers that only support
   * term-based predicates cannot parse the result.
   *
   * @param expression an expression
   * @return a JSON string
   */
  public static String toSpecJson(Expression expression) {
    Preconditions.checkArgument(expression != null, "Invalid expression: null");
    return JsonUtil.generate(gen -> toSpecJson(expression, gen), false);
  }

  private static void toSpecJson(Expression expression, JsonGenerator gen) throws IOException {
    if (expression instanceof ValueExpression valueExpr) {
      valueExpression(valueExpr, gen);
    } else if (expression instanceof BooleanExpression booleanExpr) {
      booleanExpression(booleanExpr, gen);
    } else {
      throw new UnsupportedOperationException(
          "Cannot serialize unsupported expression: " + expression);
    }
  }

  private static class JsonGeneratorVisitor
      extends ExpressionVisitors.CustomOrderExpressionVisitor<Void> {
    private final JsonGenerator gen;

    private JsonGeneratorVisitor(JsonGenerator gen) {
      this.gen = gen;
    }

    /**
     * A convenience method to make code more readable by calling {@code toJson} instead of {@code
     * get()}
     */
    private void toJson(Supplier<Void> child) {
      child.get();
    }

    @FunctionalInterface
    private interface Task {
      void run() throws IOException;
    }

    private Void generate(Task task) {
      try {
        task.run();
      } catch (IOException e) {
        throw new UncheckedIOException(e);
      }

      return null;
    }

    @Override
    public Void alwaysTrue() {
      return generate(() -> gen.writeBoolean(true));
    }

    @Override
    public Void alwaysFalse() {
      return generate(() -> gen.writeBoolean(false));
    }

    @Override
    public Void not(Supplier<Void> child) {
      return generate(
          () -> {
            gen.writeStartObject();
            gen.writeStringField(TYPE, "not");
            gen.writeFieldName(CHILD);
            toJson(child);
            gen.writeEndObject();
          });
    }

    @Override
    public Void and(Supplier<Void> left, Supplier<Void> right) {
      return generate(
          () -> {
            gen.writeStartObject();
            gen.writeStringField(TYPE, "and");
            gen.writeFieldName(LEFT);
            toJson(left);
            gen.writeFieldName(RIGHT);
            toJson(right);
            gen.writeEndObject();
          });
    }

    @Override
    public Void or(Supplier<Void> left, Supplier<Void> right) {
      return generate(
          () -> {
            gen.writeStartObject();
            gen.writeStringField(TYPE, "or");
            gen.writeFieldName(LEFT);
            toJson(left);
            gen.writeFieldName(RIGHT);
            toJson(right);
            gen.writeEndObject();
          });
    }

    @Override
    public <T> Void predicate(BoundPredicate<T> pred) {
      if (pred.child() instanceof BoundExtract<?>) {
        throw new UnsupportedOperationException("Cannot write unsupported term: " + pred.child());
      } else if (!classicTerm(pred.child())) {
        return generate(() -> booleanExpression(pred, gen));
      }

      return generate(
          () -> {
            gen.writeStartObject();

            gen.writeStringField(TYPE, operationType(pred.op()));
            gen.writeFieldName(TERM);
            term(pred.term());

            if (pred.isLiteralPredicate()) {
              gen.writeFieldName(VALUE);
              SingleValueParser.toJson(
                  pred.term().type(), pred.asLiteralPredicate().literal().value(), gen);
            } else if (pred.isSetPredicate()) {
              gen.writeArrayFieldStart(VALUES);
              for (T value : pred.asSetPredicate().literalSet()) {
                SingleValueParser.toJson(pred.term().type(), value, gen);
              }
              gen.writeEndArray();
            }

            gen.writeEndObject();
          });
    }

    @Override
    public <T> Void predicate(UnboundPredicate<T> pred) {
      if (pred.child() instanceof UnboundExtract<?>) {
        throw new UnsupportedOperationException("Cannot write unsupported term: " + pred.child());
      } else if (!classicTerm(pred.child())) {
        return generate(() -> booleanExpression(pred, gen));
      }

      return generate(
          () -> {
            gen.writeStartObject();

            gen.writeStringField(TYPE, operationType(pred.op()));
            gen.writeFieldName(TERM);
            term(pred.term());

            if (pred.literals() != null) {
              if (pred.op() == Expression.Operation.IN
                  || pred.op() == Expression.Operation.NOT_IN) {
                gen.writeArrayFieldStart(VALUES);
                for (Literal<T> lit : pred.literals()) {
                  unboundLiteral(lit.value());
                }
                gen.writeEndArray();

              } else {
                gen.writeFieldName(VALUE);
                unboundLiteral(pred.literal().value());
              }
            }

            gen.writeEndObject();
          });
    }

    @Override
    Void comparison(UnboundComparison comparison) {
      return generate(() -> booleanExpression(comparison, gen));
    }

    @Override
    Void comparison(BoundComparison comparison) {
      return generate(() -> booleanExpression(comparison, gen));
    }

    private void unboundLiteral(Object object) throws IOException {
      // this handles each type supported in Literals.from
      if (object instanceof Integer) {
        SingleValueParser.toJson(Types.IntegerType.get(), object, gen);
      } else if (object instanceof Long) {
        SingleValueParser.toJson(Types.LongType.get(), object, gen);
      } else if (object instanceof String) {
        SingleValueParser.toJson(Types.StringType.get(), object, gen);
      } else if (object instanceof Float) {
        SingleValueParser.toJson(Types.FloatType.get(), object, gen);
      } else if (object instanceof Double) {
        SingleValueParser.toJson(Types.DoubleType.get(), object, gen);
      } else if (object instanceof Boolean) {
        SingleValueParser.toJson(Types.BooleanType.get(), object, gen);
      } else if (object instanceof ByteBuffer) {
        SingleValueParser.toJson(Types.BinaryType.get(), object, gen);
      } else if (object instanceof byte[]) {
        SingleValueParser.toJson(Types.BinaryType.get(), ByteBuffer.wrap((byte[]) object), gen);
      } else if (object instanceof UUID) {
        SingleValueParser.toJson(Types.UUIDType.get(), object, gen);
      } else if (object instanceof BigDecimal) {
        BigDecimal decimal = (BigDecimal) object;
        SingleValueParser.toJson(
            Types.DecimalType.of(decimal.precision(), decimal.scale()), decimal, gen);
      }
    }

    private void term(Term term) throws IOException {
      if (term instanceof UnboundTransform) {
        UnboundTransform<?, ?> transform = (UnboundTransform<?, ?>) term;
        transform(transform.transform().toString(), transform.ref().name());
        return;
      } else if (term instanceof BoundTransform) {
        BoundTransform<?, ?> transform = (BoundTransform<?, ?>) term;
        transform(transform.transform().toString(), transform.ref().name());
        return;
      } else if (term instanceof Reference) {
        gen.writeString(((Reference<?>) term).name());
        return;
      }

      throw new UnsupportedOperationException("Cannot write unsupported term: " + term);
    }

    private void transform(String transform, String name) throws IOException {
      gen.writeStartObject();
      gen.writeStringField(TYPE, TRANSFORM);
      gen.writeStringField(TRANSFORM, transform);
      gen.writeStringField(TERM, name);
      gen.writeEndObject();
    }
  }

  private static boolean classicTerm(ValueExpression child) {
    if (child instanceof NamedReference<?> || child instanceof BoundReference<?>) {
      return true;
    } else if (child instanceof UnboundTransform<?, ?> transform) {
      return transform.source() instanceof NamedReference<?>;
    }

    return child instanceof BoundTransform<?, ?>;
  }

  private static String operationType(Expression.Operation op) {
    return op.toString().replace('_', '-').toLowerCase(Locale.ROOT);
  }

  private static String typeAsString(Type type) {
    if (type.isPrimitiveType() || type.isVariantType()) {
      return type.toString();
    }

    throw new UnsupportedOperationException("Cannot write complex type as string: " + type);
  }

  @SuppressWarnings("unchecked")
  private static void booleanExpression(BooleanExpression expr, JsonGenerator gen)
      throws IOException {
    if (expr instanceof UnboundPredicate<?> unbound) {
      booleanExpression(unbound, gen);
      return;
    } else if (expr instanceof BoundPredicate<?> bound) {
      booleanExpression(bound, gen);
      return;
    } else if (expr instanceof UnboundComparison comparison) {
      comparison(comparison.op(), comparison.left(), comparison.right(), gen);
      return;
    } else if (expr instanceof BoundComparison comparison) {
      comparison(comparison.op(), comparison.left(), comparison.right(), gen);
      return;
    }

    switch (expr.op()) {
      case TRUE -> gen.writeBoolean(true);
      case FALSE -> gen.writeBoolean(false);
      case NOT -> booleanExpression((Not) expr, gen);
      case AND -> booleanExpression((And) expr, gen);
      case OR -> booleanExpression((Or) expr, gen);
      default -> throw new UnsupportedOperationException("Unknown operation: " + expr.op());
    }
  }

  private static void booleanExpression(UnboundPredicate<?> pred, JsonGenerator gen)
      throws IOException {
    gen.writeStartObject();
    gen.writeStringField(TYPE, operationType(pred.op()));
    switch (pred.op()) {
      case IS_NULL, NOT_NULL, IS_NAN, NOT_NAN -> {
        gen.writeFieldName(CHILD);
        valueExpression(pred.child(), gen);
      }
      case IN, NOT_IN -> {
        gen.writeFieldName(CHILD);
        valueExpression(pred.child(), gen);
        gen.writeFieldName(VALUES);
        literals(pred.literals(), gen);
      }
      case LT, LT_EQ, GT, GT_EQ, EQ, NOT_EQ, STARTS_WITH, NOT_STARTS_WITH -> {
        gen.writeFieldName(LEFT);
        valueExpression(pred.child(), gen);
        gen.writeFieldName(RIGHT);
        valueExpression(pred.literal(), gen);
      }
      default -> throw new UnsupportedOperationException("Unsupported predicate op: " + pred.op());
    }

    gen.writeEndObject();
  }

  private static void booleanExpression(BoundPredicate<?> pred, JsonGenerator gen)
      throws IOException {
    gen.writeStartObject();

    gen.writeStringField(TYPE, operationType(pred.op()));
    if (pred.isUnaryPredicate()) {
      gen.writeFieldName(CHILD);
      valueExpression(pred.asUnaryPredicate().child(), gen);

    } else if (pred.isLiteralPredicate()) {
      BoundLiteralPredicate<?> literalPred = pred.asLiteralPredicate();
      gen.writeFieldName(LEFT);
      valueExpression(literalPred.left(), gen);
      gen.writeFieldName(RIGHT);
      typedLiteral(literalPred.child().type(), literalPred.literal().value(), gen);

    } else if (pred.isSetPredicate()) {
      BoundSetPredicate<?> setPred = pred.asSetPredicate();
      gen.writeFieldName(CHILD);
      valueExpression(pred.child(), gen);
      gen.writeFieldName(VALUES);
      typedLiterals(setPred.child().type(), setPred.literalSet(), gen);

    } else {
      throw new UnsupportedOperationException("Cannot write unsupported predicate: " + pred);
    }

    gen.writeEndObject();
  }

  private static void comparison(
      Expression.Operation op, ValueExpression left, ValueExpression right, JsonGenerator gen)
      throws IOException {
    gen.writeStartObject();
    gen.writeStringField(TYPE, operationType(op));
    gen.writeFieldName(LEFT);
    valueExpression(left, gen);
    gen.writeFieldName(RIGHT);
    valueExpression(right, gen);
    gen.writeEndObject();
  }

  private static void booleanExpression(Not not, JsonGenerator gen) throws IOException {
    gen.writeStartObject();
    gen.writeStringField(TYPE, "not");
    gen.writeFieldName(CHILD);
    booleanExpression(not.child(), gen);
    gen.writeEndObject();
  }

  private static void booleanExpression(And and, JsonGenerator gen) throws IOException {
    gen.writeStartObject();
    gen.writeStringField(TYPE, "and");
    gen.writeFieldName(LEFT);
    booleanExpression(and.left(), gen);
    gen.writeFieldName(RIGHT);
    booleanExpression(and.right(), gen);
    gen.writeEndObject();
  }

  private static void booleanExpression(Or or, JsonGenerator gen) throws IOException {
    gen.writeStartObject();
    gen.writeStringField(TYPE, "or");
    gen.writeFieldName(LEFT);
    booleanExpression(or.left(), gen);
    gen.writeFieldName(RIGHT);
    booleanExpression(or.right(), gen);
    gen.writeEndObject();
  }

  private static void valueExpression(ValueExpression expr, JsonGenerator gen) throws IOException {
    if (expr instanceof Literal<?> literal) {
      literal(literal, gen);
    } else if (expr instanceof Reference<?> ref) {
      reference(ref, gen);
    } else if (expr instanceof UnboundExtract<?> || expr instanceof BoundExtract<?>) {
      throw new UnsupportedOperationException(
          "Cannot serialize extract: it is not defined by the expressions spec");
    } else if (expr instanceof UnboundTransform<?, ?> transform) {
      checkSpecTransform(transform.function(), transform.transform().toString());
      apply(transform.function(), transform.arguments(), gen);
    } else if (expr instanceof BoundTransform<?, ?> transform) {
      checkSpecTransform(transform.function(), transform.transform().toString());
      apply(transform.function(), transform.arguments(), gen);
    } else if (expr instanceof UnboundApply<?, ?> apply) {
      apply(apply.function(), apply.arguments(), gen);
    } else if (expr instanceof BoundApply<?> apply) {
      apply(apply.function(), apply.arguments(), gen);
    } else {
      throw new UnsupportedOperationException("Cannot write unsupported value expression: " + expr);
    }
  }

  private static void checkSpecTransform(FunctionReference function, String transform) {
    String name = function.name();
    if (IcebergFunctions.sourceTransform(name) == null
        && !IcebergFunctions.isWidthTransform(name)) {
      throw new UnsupportedOperationException(
          "Cannot serialize transform not defined by the expressions spec: " + transform);
    }
  }

  // only types that the reader infers for a bare value are written without a data type
  private static void literal(Literal<?> literal, JsonGenerator gen) throws IOException {
    Type type = literal.type();
    boolean bare =
        switch (type.typeId()) {
          case BOOLEAN, LONG, STRING -> true;
          case DOUBLE -> Double.isFinite((Double) literal.value());
          default -> false;
        };
    if (bare) {
      SingleValueParser.toJson(type, literal.value(), gen);
    } else {
      typedLiteral(type, literal.value(), gen);
    }
  }

  private static void typedLiteral(Type type, Object value, JsonGenerator gen) throws IOException {
    gen.writeStartObject();
    gen.writeStringField(TYPE, LITERAL);
    gen.writeFieldName(VALUE);
    writeValue(type, value, gen);
    gen.writeStringField(DATA_TYPE, typeAsString(type));
    gen.writeEndObject();
  }

  private static void writeValue(Type type, Object value, JsonGenerator gen) throws IOException {
    Object serialized =
        type.typeId() == Type.TypeID.DECIMAL
            ? ((BigDecimal) value).setScale(((Types.DecimalType) type).scale())
            : value;
    SingleValueParser.toJson(type, serialized, gen);
  }

  private static <T> void literals(List<Literal<T>> literals, JsonGenerator gen)
      throws IOException {
    List<Type> types = literals.stream().map(Literal::type).distinct().toList();
    if (types.size() == 1) {
      typedLiterals(types.get(0), literals.stream().map(Literal::value).toList(), gen);
    } else {
      gen.writeStartArray();
      for (Literal<T> lit : literals) {
        literal(lit, gen);
      }
      gen.writeEndArray();
    }
  }

  private static <T> void typedLiterals(Type type, Iterable<T> values, JsonGenerator gen)
      throws IOException {
    gen.writeStartObject();
    gen.writeStringField(TYPE, LITERALS);
    gen.writeArrayFieldStart(VALUES);
    for (Object value : values) {
      writeValue(type, value, gen);
    }
    gen.writeEndArray();
    gen.writeStringField(DATA_TYPE, typeAsString(type));
    gen.writeEndObject();
  }

  private static void reference(Reference<?> ref, JsonGenerator gen) throws IOException {
    gen.writeStartObject();

    gen.writeStringField(TYPE, REFERENCE);
    if (ref instanceof NamedReference<?> byName) {
      gen.writeStringField(NAME, byName.name());
    } else if (ref instanceof IdReference<?> byId) {
      gen.writeNumberField(ID, byId.fieldId());
    } else if (ref instanceof BoundReference<?> bound) {
      gen.writeNumberField(ID, bound.fieldId());
    } else {
      throw new UnsupportedOperationException("Cannot serialize unsupported reference: " + ref);
    }

    gen.writeEndObject();
  }

  private static void apply(
      FunctionReference function, List<Expression> arguments, JsonGenerator gen)
      throws IOException {
    gen.writeStartObject();
    gen.writeStringField(TYPE, APPLY);
    gen.writeFieldName(FUNCTION);
    functionReference(function.catalog(), function.identifier(), gen);
    gen.writeArrayFieldStart(ARGUMENTS);
    for (Expression argument : arguments) {
      if (argument instanceof Literal<?> literal && literal.value() instanceof Boolean) {
        // a bare boolean argument is read as a predicate
        typedLiteral(literal.type(), literal.value(), gen);
      } else if (argument instanceof ValueExpression value) {
        valueExpression(value, gen);
      } else if (argument instanceof BooleanExpression bool) {
        booleanExpression(bool, gen);
      } else {
        throw new UnsupportedOperationException("Cannot serialize function argument: " + argument);
      }
    }

    gen.writeEndArray();
    gen.writeEndObject();
  }

  private static void functionReference(String catalog, String[] identifier, JsonGenerator gen)
      throws IOException {
    gen.writeStartObject();
    if (catalog != null) {
      gen.writeStringField(CATALOG, catalog);
    }

    gen.writeArrayFieldStart(IDENTIFIER);
    for (String level : identifier) {
      gen.writeString(level);
    }

    gen.writeEndArray();
    gen.writeEndObject();
  }

  public static Expression fromJson(String json) {
    return fromJson(json, null);
  }

  public static Expression fromJson(JsonNode json) {
    return booleanExprFromJson(json, null);
  }

  public static Expression fromJson(String json, Schema schema) {
    return JsonUtil.parse(json, node -> booleanExprFromJson(node, schema));
  }

  /**
   * Parses a boolean expression, such as a test, comparison, and/or/not combinations. Null and NaN
   * tests of constants are evaluated when read.
   *
   * @param json a JSON string
   * @return a boolean expression
   * @throws IllegalArgumentException if the JSON is not a valid boolean expression
   */
  public static BooleanExpression parseBooleanExpr(String json) {
    Preconditions.checkArgument(null != json, "Cannot parse value expression from null object");
    return JsonUtil.parse(json, node -> booleanExprFromJson(node, null));
  }

  /**
   * Parses a value expression, such as a function call, a reference, or a literal.
   *
   * @param json a JSON string
   * @return a value expression
   * @throws IllegalArgumentException if the JSON is not a valid value expression
   */
  public static ValueExpression parseValueExpr(String json) {
    Preconditions.checkArgument(null != json, "Cannot parse value expression from null object");
    return JsonUtil.parse(json, ExpressionParser::valueExprFromJson);
  }

  /**
   * Parses a value expression, such as a function call, a reference, or a literal.
   *
   * @param json a JSON node
   * @return a value expression
   * @throws IllegalArgumentException if the JSON is not a valid value expression
   */
  static ValueExpression valueExprFromJson(JsonNode json) {
    Preconditions.checkArgument(null != json, "Cannot parse value expression from null object");
    return valueExpression(json, null);
  }

  static BooleanExpression booleanExprFromJson(JsonNode json, Schema schema) {
    Preconditions.checkArgument(null != json, "Cannot parse expression from null object");
    // check for constant expressions
    if (json.isBoolean()) {
      if (json.asBoolean()) {
        return Expressions.alwaysTrue();
      } else {
        return Expressions.alwaysFalse();
      }
    }

    Preconditions.checkArgument(
        json.isObject(), "Cannot parse expression from non-object: %s", json);

    Expression.Operation op = fromType(JsonUtil.getString(TYPE, json));
    return (BooleanExpression)
        switch (op) {
          case TRUE -> Expressions.alwaysTrue();
          case FALSE -> Expressions.alwaysFalse();
          case NOT -> Expressions.not(booleanExprFromJson(JsonUtil.get(CHILD, json), schema));
          case AND ->
              Expressions.and(
                  booleanExprFromJson(JsonUtil.get(LEFT, json), schema),
                  booleanExprFromJson(JsonUtil.get(RIGHT, json), schema));
          case OR ->
              Expressions.or(
                  booleanExprFromJson(JsonUtil.get(LEFT, json), schema),
                  booleanExprFromJson(JsonUtil.get(RIGHT, json), schema));
          case IS_NULL, NOT_NULL, IS_NAN, NOT_NAN -> unaryPredicateFromJson(op, json, schema);
          case LT, LT_EQ, GT, GT_EQ, EQ, NOT_EQ, STARTS_WITH, NOT_STARTS_WITH ->
              literalPredicateFromJson(op, json, schema);
          case IN, NOT_IN -> setPredicateFromJson(op, json, schema);
          case LITERAL ->
              JsonUtil.getBool(VALUE, json) ? Expressions.alwaysTrue() : Expressions.alwaysFalse();
          default ->
              throw new UnsupportedOperationException(
                  "Unsupported operation for boolean expression: " + op);
        };
  }

  private static Expression.Operation fromType(String type) {
    return Expression.Operation.fromString(type.replace('-', '_'));
  }

  private static <T> BooleanExpression unaryPredicateFromJson(
      Expression.Operation op, JsonNode node, Schema schema) {
    UnboundTerm<T> term = null;
    if (node.has(TERM)) {
      term = term(JsonUtil.get(TERM, node));
      termType(term, schema);
    }

    Preconditions.checkArgument(
        !node.has(VALUE), "Cannot parse %s predicate: has invalid value field", op);
    Preconditions.checkArgument(
        !node.has(VALUES), "Cannot parse %s predicate: has invalid values field", op);
    if (term != null) {
      return Expressions.predicate(op, term);
    }

    ValueExpression child = valueExpression(JsonUtil.get(CHILD, node), schema);
    if (child instanceof Literal<?> literal) {
      return constantUnary(op, literal);
    }

    return Expressions.predicate(op, asUnbound(child));
  }

  private static BooleanExpression constantUnary(Expression.Operation op, Literal<?> literal) {
    boolean result;
    switch (op) {
      case IS_NULL -> result = false;
      case NOT_NULL -> result = true;
      case IS_NAN, NOT_NAN -> {
        Type.TypeID type = literal.type().typeId();
        Preconditions.checkArgument(
            type == Type.TypeID.FLOAT || type == Type.TypeID.DOUBLE,
            "Cannot apply %s to literal of type %s",
            op,
            literal.type());
        result = NaNUtil.isNaN(literal.value());
        if (op == Expression.Operation.NOT_NAN) {
          result = !result;
        }
      }
      default -> throw new IllegalArgumentException("Cannot fold unary operation: " + op);
    }

    return result ? Expressions.alwaysTrue() : Expressions.alwaysFalse();
  }

  @SuppressWarnings("unchecked")
  private static <T> UnboundValueExpression<T, ?> asUnbound(ValueExpression expr) {
    Preconditions.checkArgument(
        expr instanceof UnboundValueExpression<?, ?>,
        "Cannot parse unbound value expression: %s",
        expr);
    return (UnboundValueExpression<T, ?>) expr;
  }

  private static <T> BooleanExpression literalPredicateFromJson(
      Expression.Operation op, JsonNode node, Schema schema) {
    if (node.has(TERM)) {
      UnboundTerm<T> term = term(JsonUtil.get(TERM, node));
      Type typeHint = termType(term, schema);
      Preconditions.checkArgument(node.has(VALUE), "Cannot parse %s predicate: missing value", op);
      Preconditions.checkArgument(
          !node.has(VALUES), "Cannot parse %s predicate: has invalid values field", op);
      Literal<T> value = literal(JsonUtil.get(VALUE, node), typeHint);
      return Expressions.predicate(op, term, value);
    }

    Preconditions.checkArgument(
        !node.has(VALUE), "Cannot parse %s predicate: has invalid value field", op);
    Preconditions.checkArgument(
        !node.has(VALUES), "Cannot parse %s predicate: has invalid values field", op);
    ValueExpression left = valueExpression(JsonUtil.get(LEFT, node), schema);
    ValueExpression right = valueExpression(JsonUtil.get(RIGHT, node), schema);
    return Expressions.predicate(op, left, right);
  }

  private static <T> BooleanExpression setPredicateFromJson(
      Expression.Operation op, JsonNode node, Schema schema) {
    UnboundTerm<T> term = null;
    Type typeHint = null;
    if (node.has(TERM)) {
      term = term(JsonUtil.get(TERM, node));
      typeHint = termType(term, schema);
    }

    Preconditions.checkArgument(node.has(VALUES), "Cannot parse %s predicate: missing values", op);
    Preconditions.checkArgument(
        !node.has(VALUE), "Cannot parse %s predicate: has invalid value field", op);
    JsonNode valuesNode = JsonUtil.get(VALUES, node);
    if (term != null) {
      return Expressions.setPredicate(op, term, literals(valuesNode, typeHint));
    }

    ValueExpression child = valueExpression(JsonUtil.get(CHILD, node), schema);
    List<Literal<T>> values = literals(valuesNode, null);
    if (child instanceof Literal<?> literal) {
      return constantSet(op, literal, values);
    }

    return Expressions.setPredicate(op, asUnbound(child), values);
  }

  // the predicate model has no set test of a constant, so it is read as equality comparisons
  private static BooleanExpression constantSet(
      Expression.Operation op, Literal<?> child, List<? extends Literal<?>> values) {
    Expression in = balancedOr(child, values, 0, values.size());
    return (BooleanExpression) (op == Expression.Operation.IN ? in : Expressions.not(in));
  }

  // balanced so that the expression depth is logarithmic in the number of values
  private static Expression balancedOr(
      Literal<?> child, List<? extends Literal<?>> values, int from, int to) {
    if (from >= to) {
      return Expressions.alwaysFalse();
    } else if (to - from == 1) {
      return Expressions.predicate(Expression.Operation.EQ, child, values.get(from));
    }

    int mid = (from + to) / 2;
    return Expressions.or(balancedOr(child, values, from, mid), balancedOr(child, values, mid, to));
  }

  @SuppressWarnings("unchecked")
  private static <T> UnboundTerm<T> term(JsonNode node) {
    if (node.isTextual()) {
      return Expressions.ref(node.asText());
    } else if (node.isObject()) {
      String type = JsonUtil.getString(TYPE, node);
      switch (type) {
        case REFERENCE:
          return Expressions.ref(JsonUtil.getString(TERM, node));
        case TRANSFORM:
          UnboundTerm<T> child = term(JsonUtil.get(TERM, node));
          String transform = JsonUtil.getString(TRANSFORM, node);
          return (UnboundTerm<T>)
              Expressions.transform(child.ref().name(), Transforms.fromString(transform));
        default:
          throw new IllegalArgumentException("Cannot parse type as a reference: " + type);
      }
    }

    throw new IllegalArgumentException(
        "Cannot parse reference (requires string or object): " + node);
  }

  private static Type termType(UnboundTerm<?> term, Schema schema) {
    return schema != null ? term.bind(schema, false, IcebergFunctions.INSTANCE).type() : null;
  }

  private static ValueExpression valueExpression(JsonNode node, Schema schema) {
    if (node.isObject()) {
      String type = JsonUtil.getString(TYPE, node).toLowerCase(Locale.ROOT);
      return switch (type) {
        case LITERAL -> literal(node);
        case REFERENCE -> reference(node);
        case APPLY -> apply(node, schema);
        default ->
            throw new UnsupportedOperationException("Unsupported value expression type: " + type);
      };
    }

    Preconditions.checkArgument(
        !node.isArray(), "Cannot parse value expression from array: %s", node);

    return untypedLiteral(node);
  }

  private static <T> UnboundValueExpression<T, ?> reference(JsonNode node) {
    if (node.has(ID)) {
      Preconditions.checkArgument(
          !node.has(NAME), "Cannot parse reference with both id and name: %s", node);
      return Expressions.ref(JsonUtil.getInt(ID, node));
    } else if (node.has(NAME)) {
      return Expressions.ref(JsonUtil.getString(NAME, node));
    } else if (node.has(TERM)) {
      return Expressions.ref(JsonUtil.getString(TERM, node));
    }

    throw new IllegalArgumentException("Cannot parse reference without id or name: " + node);
  }

  private static <T> UnboundValueExpression<T, ?> apply(JsonNode node, Schema schema) {
    FunctionReference function = functionReference(JsonUtil.get(FUNCTION, node));
    JsonNode argumentsNode = JsonUtil.get(ARGUMENTS, node);
    Preconditions.checkArgument(
        argumentsNode.isArray(),
        "Cannot parse function arguments from non-array: %s",
        argumentsNode);
    Expression[] arguments = new Expression[argumentsNode.size()];
    for (int i = 0; i < arguments.length; i += 1) {
      arguments[i] = functionArgument(argumentsNode.get(i), schema);
    }

    return Expressions.apply(function, arguments);
  }

  private static Expression functionArgument(JsonNode node, Schema schema) {
    if (node.isObject()) {
      String type = JsonUtil.getString(TYPE, node).toLowerCase(Locale.ROOT);
      return switch (type) {
        case LITERAL, REFERENCE, APPLY -> valueExpression(node, schema);
        default -> booleanExprFromJson(node, schema);
      };
    } else if (node.isBoolean()) {
      // a bare boolean is a predicate; boolean literals are written as literal objects
      return booleanExprFromJson(node, schema);
    }

    return valueExpression(node, schema);
  }

  private static FunctionReference functionReference(JsonNode node) {
    if (node.isTextual()) {
      return Expressions.function(null, node.asText());
    } else if (node.isArray()) {
      return Expressions.function(null, JsonUtil.getStringArray(node));
    } else if (node.isObject()) {
      return Expressions.function(
          JsonUtil.getStringOrNull(CATALOG, node), JsonUtil.getStringArray(IDENTIFIER, node));
    }

    throw new IllegalArgumentException("Cannot parse function reference: " + node);
  }

  private static <T> List<Literal<T>> literals(JsonNode node, Type typeHint) {
    if (node.isArray()) {
      // literals are parsed individually
      return checkedLiterals(Iterables.transform(node::elements, elem -> literal(elem, typeHint)));

    } else if (node.isObject()) {
      String type = JsonUtil.getString(TYPE, node);
      Preconditions.checkArgument(
          LITERALS.equalsIgnoreCase(type), "Cannot parse literals from type: %s", type);

      JsonNode valuesNode = JsonUtil.get(VALUES, node);
      Preconditions.checkArgument(
          valuesNode.isArray(), "Cannot parse literals from non-array: %s", valuesNode);

      // do not pass type hint because data type is required for type=literals
      Type dataType = dataType(node);

      return checkedLiterals(
          Iterables.transform(valuesNode::elements, elem -> typedLiteral(dataType, elem)));
    }

    throw new IllegalArgumentException("Cannot parse literals from non-array, non-object: " + node);
  }

  private static <T> List<Literal<T>> checkedLiterals(Iterable<Literal<T>> literals) {
    List<Literal<T>> result = ImmutableList.copyOf(literals);
    for (Literal<T> literal : result) {
      Preconditions.checkArgument(
          !NaNUtil.isNaN(literal.value()),
          "Invalid expression literal: NaN, use isNaN or notNaN instead");
    }

    return result;
  }

  private static <T> Literal<T> literal(JsonNode litNode) {
    return literal(litNode, null);
  }

  @SuppressWarnings("unchecked")
  private static <T> Literal<T> literal(JsonNode litNode, Type typeHint) {
    if (litNode.isObject()) {
      String type = JsonUtil.getString(TYPE, litNode);
      Preconditions.checkArgument(
          type.equalsIgnoreCase(LITERAL), "Cannot parse literal from type: %s", type);

      JsonNode valueNode = JsonUtil.get(VALUE, litNode);
      if (litNode.has(DATA_TYPE)) {
        return typedLiteral(dataType(litNode), valueNode);
      }

      return literal(valueNode, typeHint);
    }

    if (typeHint != null) {
      return Expressions.lit((T) SingleValueParser.fromJson(typeHint, litNode));
    }

    return untypedLiteral(litNode);
  }

  private static <T> Literal<T> typedLiteral(Type dataType, JsonNode valueNode) {
    Preconditions.checkArgument(
        valueNode != null && !valueNode.isNull(), "Cannot parse null as an expression literal");
    Preconditions.checkArgument(
        dataType.isPrimitiveType(),
        "Cannot parse non-primitive expression literal of type: %s",
        dataType);
    Preconditions.checkArgument(
        dataType.typeId() != Type.TypeID.DECIMAL || valueNode.isTextual(),
        "Cannot parse literal as %s: %s",
        dataType,
        valueNode);
    Literal<?> value = jsonLiteral(dataType, valueNode);
    Preconditions.checkArgument(
        value != null, "Cannot parse literal as %s: %s", dataType, valueNode);
    Literal<T> literal;
    try {
      literal = SpecConversions.convertExactly(value, dataType);
    } catch (ValidationException e) {
      throw new IllegalArgumentException(
          String.format("Cannot parse literal as %s: %s", dataType, valueNode), e);
    }

    Preconditions.checkArgument(
        literal != Literals.aboveMax() && literal != Literals.belowMin(),
        "Cannot parse literal as %s: %s",
        dataType,
        valueNode);
    return literal;
  }

  // reads a JSON value as a literal of its JSON type, or returns null if it is not valid
  private static Literal<?> jsonLiteral(Type type, JsonNode node) {
    if (node.isTextual()) {
      return textLiteral(type, node);
    } else if (node.isBoolean()) {
      return Literal.of(node.booleanValue());
    } else if (node.isIntegralNumber()) {
      return node.canConvertToLong()
          ? Literal.of(node.longValue())
          : Literal.of(node.decimalValue());
    } else if (node.isFloatingPointNumber()) {
      return floatingLiteral(type, node);
    }

    return null;
  }

  private static Literal<?> textLiteral(Type type, JsonNode node) {
    String text = node.textValue();
    if (NON_FINITE.contains(text) && type.typeId() == Type.TypeID.FLOAT) {
      return Literal.of(Float.parseFloat(text));
    } else if (NON_FINITE.contains(text) && type.typeId() == Type.TypeID.DOUBLE) {
      return Literal.of(Double.parseDouble(text));
    } else if (type.typeId() == Type.TypeID.FIXED || type.typeId() == Type.TypeID.BINARY) {
      try {
        return Literal.of((ByteBuffer) SingleValueParser.fromJson(type, node)).to(type);
      } catch (IllegalArgumentException e) {
        throw new IllegalArgumentException(
            String.format("Cannot parse literal as %s: %s", type, node), e);
      }
    }

    return Literal.of(text);
  }

  private static Literal<?> floatingLiteral(Type type, JsonNode node) {
    if (type.typeId() == Type.TypeID.FLOAT) {
      float value = node.floatValue();
      return Float.isFinite(value) ? Literal.of(value) : null;
    }

    double value = node.doubleValue();
    return Double.isFinite(value) ? Literal.of(value) : null;
  }

  @SuppressWarnings("unchecked")
  private static <T> Literal<T> untypedLiteral(JsonNode valueNode) {
    return Expressions.lit((T) asObject(valueNode));
  }

  private static Object asObject(JsonNode node) {
    if (node.isIntegralNumber() && node.canConvertToLong()) {
      return node.asLong();
    } else if (node.isTextual()) {
      return node.asText();
    } else if (node.isFloatingPointNumber()) {
      return node.asDouble();
    } else if (node.isBoolean()) {
      return node.asBoolean();
    } else {
      throw new IllegalArgumentException("Cannot convert JSON to literal: " + node);
    }
  }

  private static Type dataType(JsonNode litNode) {
    return Types.fromTypeName(JsonUtil.getString(DATA_TYPE, litNode));
  }
}
