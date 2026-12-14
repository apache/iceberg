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

import java.nio.ByteBuffer;
import java.util.List;
import java.util.Locale;
import java.util.stream.Collectors;
import org.apache.iceberg.expressions.BoundTransform;
import org.apache.iceberg.expressions.Term;
import org.apache.iceberg.expressions.UnboundTerm;
import org.apache.iceberg.expressions.UnboundTransform;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.transforms.Transforms;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.DateTimeUtil;

/**
 * Converts between expressions in this package and expressions in {@link
 * org.apache.iceberg.expressions}.
 */
public final class ClassicExpressions {
  private static final String VOID_TRANSFORM = "void";

  private ClassicExpressions() {}

  /**
   * Converts a classic expression to an unbound predicate.
   *
   * <p>The result has the operations, terms, and literal values of the classic expression and is
   * evaluated with the semantics of this package, in which comparisons are false for null and NaN
   * values. Bound classic references become ID references and bound literals keep the type of their
   * term.
   *
   * <p>Literals of an unbound classic predicate are converted by the rules of this package when the
   * result is bound, so numeric literals for date, time, or timestamp values, which classic binding
   * reads as days or microseconds, fail to bind. To keep the classic meaning, bind the classic
   * expression and convert the bound expression.
   *
   * @param expr a classic expression
   * @return an unbound predicate with the same operations, terms, and literal values
   * @throws IllegalArgumentException if a term or literal has no exact equivalent, such as a {@code
   *     void} transform, a variant extract, or an unbound literal whose value does not determine
   *     its type
   */
  public static UnboundPredicate fromClassic(org.apache.iceberg.expressions.Expression expr) {
    return switch (expr.op()) {
      case TRUE -> Expressions.alwaysTrue();
      case FALSE -> Expressions.alwaysFalse();
      case NOT -> Expressions.not(fromClassic(((org.apache.iceberg.expressions.Not) expr).child()));
      case AND -> {
        org.apache.iceberg.expressions.And and = (org.apache.iceberg.expressions.And) expr;
        yield Expressions.and(fromClassic(and.left()), fromClassic(and.right()));
      }
      case OR -> {
        org.apache.iceberg.expressions.Or or = (org.apache.iceberg.expressions.Or) expr;
        yield Expressions.or(fromClassic(or.left()), fromClassic(or.right()));
      }
      default -> {
        if (expr instanceof org.apache.iceberg.expressions.UnboundPredicate<?> unbound) {
          yield fromClassicUnbound(unbound);
        } else if (expr instanceof org.apache.iceberg.expressions.BoundPredicate<?> bound) {
          yield fromClassicBound(bound);
        }

        throw new IllegalArgumentException("Cannot convert from classic expression: " + expr);
      }
    };
  }

  /**
   * Converts a bound predicate to an unbound classic expression that selects the same rows.
   *
   * <p>The result and its negation agree with the semantics of this package, in which comparisons
   * are false for null and NaN values, under the classic row evaluator and the classic metrics
   * evaluators. References in the result use the names of the bound fields. Terms must be
   * references or partition transforms of a reference.
   *
   * @param predicate a bound predicate
   * @return an unbound classic expression that selects the same rows
   * @throws IllegalArgumentException if the predicate has no exact classic equivalent
   */
  public static org.apache.iceberg.expressions.Expression toClassic(BoundPredicate predicate) {
    if (predicate instanceof BoundNot not) {
      return org.apache.iceberg.expressions.Expressions.not(toClassic(not.child()));
    } else if (predicate instanceof BoundAnd and) {
      return org.apache.iceberg.expressions.Expressions.and(
          toClassic(and.left()), toClassic(and.right()));
    } else if (predicate instanceof BoundOr or) {
      return org.apache.iceberg.expressions.Expressions.or(
          toClassic(or.left()), toClassic(or.right()));
    } else if (predicate instanceof BoundUnaryPredicate unary) {
      return org.apache.iceberg.expressions.Expressions.predicate(
          classicOp(unary.op()), classicTerm(unary.child()));
    } else if (predicate instanceof BoundSetPredicate set) {
      return setToClassic(set);
    } else if (predicate instanceof BoundComparison comparison) {
      return comparisonToClassic(comparison);
    }

    return switch (predicate.op()) {
      case TRUE -> org.apache.iceberg.expressions.Expressions.alwaysTrue();
      case FALSE -> org.apache.iceberg.expressions.Expressions.alwaysFalse();
      default ->
          throw new IllegalArgumentException("Cannot convert to classic expression: " + predicate);
    };
  }

  /**
   * Converts a classic unbound aggregate to an unbound aggregate.
   *
   * @param aggregate a classic aggregate
   * @return an equivalent unbound aggregate
   * @throws IllegalArgumentException if the aggregate cannot be represented
   */
  public static UnboundAggregate fromClassic(
      org.apache.iceberg.expressions.UnboundAggregate<?> aggregate) {
    return switch (aggregate.op()) {
      case COUNT_STAR -> Aggregates.countStar();
      case COUNT -> Aggregates.count(fromClassicTerm(aggregate.term()));
      case COUNT_NULL -> Aggregates.countNull(fromClassicTerm(aggregate.term()));
      case MAX -> Aggregates.max(fromClassicTerm(aggregate.term()));
      case MIN -> Aggregates.min(fromClassicTerm(aggregate.term()));
      default ->
          throw new IllegalArgumentException("Cannot convert from classic aggregate: " + aggregate);
    };
  }

  /**
   * Converts an aggregate to an unbound classic aggregate.
   *
   * <p>Classic aggregates are built over a column name, so the aggregate child must be a reference.
   *
   * @param aggregate an aggregate
   * @return an equivalent unbound classic aggregate
   * @throws IllegalArgumentException if the aggregate cannot be represented
   */
  public static org.apache.iceberg.expressions.UnboundAggregate<?> toClassic(
      Aggregate<?> aggregate) {
    return switch (aggregate.op()) {
      case COUNT_STAR -> org.apache.iceberg.expressions.Expressions.countStar();
      case COUNT -> org.apache.iceberg.expressions.Expressions.count(aggregateColumn(aggregate));
      case COUNT_NULL ->
          org.apache.iceberg.expressions.Expressions.countNull(aggregateColumn(aggregate));
      case MAX -> org.apache.iceberg.expressions.Expressions.max(aggregateColumn(aggregate));
      case MIN -> org.apache.iceberg.expressions.Expressions.min(aggregateColumn(aggregate));
    };
  }

  private static String aggregateColumn(Aggregate<?> aggregate) {
    ValueExpression child = aggregate.child();
    if (child instanceof NamedReference || child instanceof BoundReference) {
      return columnName(child);
    }

    throw new IllegalArgumentException("Cannot convert to classic aggregate: " + aggregate);
  }

  private static UnboundPredicate fromClassicUnbound(
      org.apache.iceberg.expressions.UnboundPredicate<?> predicate) {
    UnboundValueExpression term = fromClassicTerm(predicate.term());
    Expression.Operation op = v2Op(predicate);
    return switch (predicate.op()) {
      case IS_NULL, NOT_NULL, IS_NAN, NOT_NAN -> Expressions.predicate(op, term);
      case IN, NOT_IN ->
          Expressions.predicate(
              op,
              term,
              predicate.literals().stream()
                  .map(literal -> fromClassicLiteral(literal, predicate))
                  .collect(Collectors.toList()));
      default ->
          Expressions.predicate(op, term, fromClassicLiteral(predicate.literal(), predicate));
    };
  }

  private static Literal<?> fromClassicLiteral(
      org.apache.iceberg.expressions.Literal<?> literal,
      org.apache.iceberg.expressions.Expression predicate) {
    Object value = literal.value();
    // fixed and binary literals both hold a ByteBuffer and convert to the same types
    if (!(value instanceof ByteBuffer)
        && literal.getClass() != org.apache.iceberg.expressions.Expressions.lit(value).getClass()) {
      throw new IllegalArgumentException(
          "Cannot convert from classic expression, literal value does not determine its type: "
              + predicate);
    }

    return Literal.from(value);
  }

  private static UnboundPredicate fromClassicBound(
      org.apache.iceberg.expressions.BoundPredicate<?> predicate) {
    UnboundValueExpression term = fromClassicTerm(predicate.term());
    Expression.Operation op = v2Op(predicate);
    if (predicate.isUnaryPredicate()) {
      return Expressions.predicate(op, term);
    }

    Type.PrimitiveType type = predicate.term().type().asPrimitiveType();
    if (predicate.isLiteralPredicate()) {
      Object value = predicate.asLiteralPredicate().literal().value();
      return Expressions.predicate(op, term, Literal.of(type, value));
    } else if (predicate.isSetPredicate()) {
      return Expressions.predicate(
          op,
          term,
          predicate.asSetPredicate().literalSet().stream()
              .map(value -> (Literal<?>) Literal.of(type, (Object) value))
              .collect(Collectors.toList()));
    }

    throw new IllegalArgumentException("Cannot convert from classic expression: " + predicate);
  }

  private static UnboundValueExpression fromClassicTerm(Term term) {
    if (term instanceof org.apache.iceberg.expressions.NamedReference<?> named) {
      return Expressions.ref(named.name());
    } else if (term instanceof org.apache.iceberg.expressions.BoundReference<?> bound) {
      return Expressions.ref(bound.fieldId());
    } else if (term instanceof UnboundTransform<?, ?> transform) {
      return classicTransform(transform.transform().toString(), transform.ref(), term);
    } else if (term instanceof BoundTransform<?, ?> transform) {
      return classicTransform(transform.transform().toString(), transform.ref(), term);
    }

    throw new IllegalArgumentException("Cannot convert from classic term: " + term);
  }

  private static UnboundValueExpression classicTransform(String transform, Term ref, Term term) {
    if (VOID_TRANSFORM.equals(transform)) {
      throw new IllegalArgumentException("Cannot convert from classic term: " + term);
    }

    return Expressions.transform(transform, fromClassicTerm(ref));
  }

  private static org.apache.iceberg.expressions.Expression comparisonToClassic(
      BoundComparison comparison) {
    boolean literalLeft = comparison.left() instanceof Literal;
    boolean literalRight = comparison.right() instanceof Literal;
    if (literalLeft == literalRight) {
      throw new IllegalArgumentException(
          "Cannot convert to classic expression, exactly one side must be a literal: "
              + comparison);
    }

    org.apache.iceberg.expressions.Expression.Operation op = classicOp(comparison.op());
    if (literalLeft) {
      if (op == org.apache.iceberg.expressions.Expression.Operation.STARTS_WITH
          || op == org.apache.iceberg.expressions.Expression.Operation.NOT_STARTS_WITH) {
        throw new IllegalArgumentException(
            "Cannot convert to classic expression, literal must be on the right: " + comparison);
      }

      op = op.flipLR();
    }

    BoundValueExpression<?> term = literalRight ? comparison.left() : comparison.right();
    Literal<?> literal = (Literal<?>) (literalRight ? comparison.right() : comparison.left());
    Type.PrimitiveType type = term.type().asPrimitiveType();
    UnboundTerm<?> classicTerm = classicTerm(term);
    Object value = classicValue(type, literal, comparison);
    return switch (op) {
      case LT, LT_EQ, GT, GT_EQ -> orderingToClassic(op, classicTerm, type, value, comparison);
      case EQ, NOT_EQ -> {
        if (isZero(value)) {
          // classic equality distinguishes -0.0 from 0.0
          org.apache.iceberg.expressions.Expression in =
              classicPredicate(
                  org.apache.iceberg.expressions.Expression.Operation.IN, classicTerm, zeros(type));
          yield op == org.apache.iceberg.expressions.Expression.Operation.EQ ? in : in.negate();
        }

        yield classicComparison(op, classicTerm, value);
      }
      default -> classicComparison(op, classicTerm, value);
    };
  }

  private static org.apache.iceberg.expressions.Expression orderingToClassic(
      org.apache.iceberg.expressions.Expression.Operation op,
      UnboundTerm<?> term,
      Type.PrimitiveType type,
      Object value,
      BoundComparison comparison) {
    if (type.typeId() == Type.TypeID.UUID) {
      throw new IllegalArgumentException(
          "Cannot convert to classic expression, classic UUID order is signed: " + comparison);
    }

    // classic orders -0.0 before 0.0, so comparing with the right zero treats both zeros alike
    Object bound = value;
    if (isZero(value)) {
      boolean negative =
          op == org.apache.iceberg.expressions.Expression.Operation.LT
              || op == org.apache.iceberg.expressions.Expression.Operation.GT_EQ;
      bound = zeros(type).get(negative ? 1 : 0);
    }

    // classic evaluation orders null first and NaN last, and classic negation rewrites x < v to
    // x >= v, so null and NaN need explicit checks to stay false here and true when negated
    org.apache.iceberg.expressions.Expression result =
        org.apache.iceberg.expressions.Expressions.and(
            classicComparison(op, term, bound),
            org.apache.iceberg.expressions.Expressions.notNull(term));
    if (isFloating(type)) {
      return org.apache.iceberg.expressions.Expressions.and(
          result, org.apache.iceberg.expressions.Expressions.notNaN(term));
    }

    return result;
  }

  private static org.apache.iceberg.expressions.Expression setToClassic(BoundSetPredicate set) {
    Type.PrimitiveType type = set.child().type().asPrimitiveType();
    List<Object> values = Lists.newArrayList();
    for (Literal<?> literal : set.values()) {
      values.add(classicValue(type, literal, set));
    }

    // classic sets distinguish -0.0 from 0.0
    if (values.removeIf(ClassicExpressions::isZero)) {
      values.addAll(zeros(type));
    }

    return classicPredicate(classicOp(set.op()), classicTerm(set.child()), values);
  }

  private static Object classicValue(
      Type.PrimitiveType type, Literal<?> literal, Predicate predicate) {
    Literal<?> converted = literal.to(type);
    if (converted == null) {
      throw new IllegalArgumentException(
          String.format(
              "Cannot convert to classic expression, %s is not exactly representable as %s: %s",
              literal, type, predicate));
    }

    // classic binding reads long values as microseconds, but parses ISO strings exactly
    if (type instanceof Types.TimestampNanoType nanoType) {
      long nanos = (Long) converted.value();
      return nanoType.shouldAdjustToUTC()
          ? DateTimeUtil.nanosToIsoTimestamptz(nanos)
          : DateTimeUtil.nanosToIsoTimestamp(nanos);
    }

    return converted.value();
  }

  private static boolean isFloating(Type.PrimitiveType type) {
    return type.typeId() == Type.TypeID.FLOAT || type.typeId() == Type.TypeID.DOUBLE;
  }

  private static boolean isZero(Object value) {
    if (value instanceof Float floatValue) {
      return floatValue == 0.0f;
    } else if (value instanceof Double doubleValue) {
      return doubleValue == 0.0d;
    }

    return false;
  }

  private static List<Object> zeros(Type.PrimitiveType type) {
    return type.typeId() == Type.TypeID.FLOAT
        ? List.<Object>of(0.0f, -0.0f)
        : List.<Object>of(0.0d, -0.0d);
  }

  @SuppressWarnings({"unchecked", "rawtypes"})
  private static org.apache.iceberg.expressions.Expression classicComparison(
      org.apache.iceberg.expressions.Expression.Operation op, UnboundTerm<?> term, Object value) {
    UnboundTerm raw = term;
    return switch (op) {
      case LT -> org.apache.iceberg.expressions.Expressions.lessThan(raw, value);
      case LT_EQ -> org.apache.iceberg.expressions.Expressions.lessThanOrEqual(raw, value);
      case GT -> org.apache.iceberg.expressions.Expressions.greaterThan(raw, value);
      case GT_EQ -> org.apache.iceberg.expressions.Expressions.greaterThanOrEqual(raw, value);
      case EQ -> org.apache.iceberg.expressions.Expressions.equal(raw, value);
      case NOT_EQ -> org.apache.iceberg.expressions.Expressions.notEqual(raw, value);
      case STARTS_WITH ->
          org.apache.iceberg.expressions.Expressions.startsWith(raw, value.toString());
      case NOT_STARTS_WITH ->
          org.apache.iceberg.expressions.Expressions.notStartsWith(raw, value.toString());
      default -> throw new IllegalArgumentException("Invalid comparison operation: " + op);
    };
  }

  @SuppressWarnings({"unchecked", "rawtypes"})
  private static org.apache.iceberg.expressions.Expression classicPredicate(
      org.apache.iceberg.expressions.Expression.Operation op,
      UnboundTerm<?> term,
      Iterable<?> values) {
    return org.apache.iceberg.expressions.Expressions.predicate(
        op, (UnboundTerm) term, (Iterable) values);
  }

  private static org.apache.iceberg.expressions.Expression.Operation classicOp(
      Expression.Operation op) {
    return org.apache.iceberg.expressions.Expression.Operation.valueOf(op.name());
  }

  private static UnboundTerm<?> classicTerm(ValueExpression expr) {
    if (expr instanceof Apply<?> apply) {
      return classicApply(apply);
    }

    return org.apache.iceberg.expressions.Expressions.ref(columnName(expr));
  }

  private static UnboundTerm<?> classicApply(Apply<?> apply) {
    FunctionReference function = apply.function();
    List<? extends Expression> args = apply.arguments();
    if (!FunctionReference.ICEBERG_FUNCTIONS.equalsIgnoreCase(function.catalog())
        || function.identifier().size() != 1) {
      throw new IllegalArgumentException("Cannot convert to classic term: " + apply);
    }

    return switch (function.name().toLowerCase(Locale.ROOT)) {
      case "identity" ->
          org.apache.iceberg.expressions.Expressions.transform(
              singleColumn(apply, args), Transforms.identity());
      case "year" -> org.apache.iceberg.expressions.Expressions.year(singleColumn(apply, args));
      case "month" -> org.apache.iceberg.expressions.Expressions.month(singleColumn(apply, args));
      case "day" -> org.apache.iceberg.expressions.Expressions.day(singleColumn(apply, args));
      case "hour" -> org.apache.iceberg.expressions.Expressions.hour(singleColumn(apply, args));
      case "bucket" ->
          org.apache.iceberg.expressions.Expressions.bucket(
              columnAfterWidth(apply, args), width(apply, args));
      case "truncate" ->
          org.apache.iceberg.expressions.Expressions.truncate(
              columnAfterWidth(apply, args), width(apply, args));
      default -> throw new IllegalArgumentException("Cannot convert to classic term: " + apply);
    };
  }

  private static String singleColumn(Apply<?> apply, List<? extends Expression> args) {
    if (args.size() != 1) {
      throw new IllegalArgumentException("Cannot convert to classic term: " + apply);
    }

    return columnName(args.get(0));
  }

  private static String columnAfterWidth(Apply<?> apply, List<? extends Expression> args) {
    if (args.size() != 2) {
      throw new IllegalArgumentException("Cannot convert to classic term: " + apply);
    }

    return columnName(args.get(1));
  }

  private static int width(Apply<?> apply, List<? extends Expression> args) {
    if (args.get(0) instanceof Literal<?> literal) {
      Literal<Integer> width = literal.to(Types.IntegerType.get());
      if (width != null) {
        return width.value();
      }
    }

    throw new IllegalArgumentException("Cannot convert to classic term: " + apply);
  }

  private static String columnName(Expression expr) {
    if (expr instanceof NamedReference named) {
      return named.name();
    } else if (expr instanceof BoundReference<?> bound) {
      return bound.name();
    }

    throw new IllegalArgumentException("Cannot convert to classic term: " + expr);
  }

  private static Expression.Operation v2Op(org.apache.iceberg.expressions.Expression predicate) {
    return Expression.Operation.valueOf(predicate.op().name());
  }
}
