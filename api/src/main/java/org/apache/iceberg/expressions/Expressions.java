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

import java.util.List;
import java.util.stream.Stream;
import org.apache.iceberg.expressions.Expression.Operation;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.transforms.Transform;
import org.apache.iceberg.transforms.Transforms;
import org.apache.iceberg.util.NaNUtil;

/** Factory methods for creating {@link Expression expressions}. */
public class Expressions {
  private Expressions() {}

  public static Expression and(Expression left, Expression right) {
    Preconditions.checkNotNull(left, "Left expression cannot be null.");
    Preconditions.checkArgument(
        left instanceof BooleanExpression,
        "Invalid left expression, must be a boolean expression: %s",
        left);
    Preconditions.checkNotNull(right, "Right expression cannot be null.");
    Preconditions.checkArgument(
        right instanceof BooleanExpression,
        "Invalid right expression, must be a boolean expression: %s",
        right);

    if (left == alwaysFalse() || right == alwaysFalse()) {
      return alwaysFalse();
    } else if (left == alwaysTrue()) {
      return right;
    } else if (right == alwaysTrue()) {
      return left;
    }

    return new And((BooleanExpression) left, (BooleanExpression) right);
  }

  public static Expression and(Expression left, Expression right, Expression... expressions) {
    return Stream.of(expressions).reduce(and(left, right), Expressions::and);
  }

  public static Expression or(Expression left, Expression right) {
    Preconditions.checkNotNull(left, "Left expression cannot be null.");
    Preconditions.checkArgument(
        left instanceof BooleanExpression,
        "Invalid left expression, must be a boolean expression: %s",
        left);
    Preconditions.checkNotNull(right, "Right expression cannot be null.");
    Preconditions.checkArgument(
        right instanceof BooleanExpression,
        "Invalid right expression, must be a boolean expression: %s",
        right);

    if (left == alwaysTrue() || right == alwaysTrue()) {
      return alwaysTrue();
    } else if (left == alwaysFalse()) {
      return right;
    } else if (right == alwaysFalse()) {
      return left;
    }

    return new Or((BooleanExpression) left, (BooleanExpression) right);
  }

  public static Expression not(Expression child) {
    Preconditions.checkNotNull(child, "Child expression cannot be null.");
    Preconditions.checkArgument(
        child instanceof BooleanExpression,
        "Invalid child expression, must be a boolean expression: %s",
        child);

    if (child == alwaysTrue()) {
      return alwaysFalse();
    } else if (child == alwaysFalse()) {
      return alwaysTrue();
    } else if (child instanceof Not) {
      return ((Not) child).child();
    }

    return new Not((BooleanExpression) child);
  }

  @SuppressWarnings("unchecked")
  public static <T> UnboundTerm<T> bucket(String name, int numBuckets) {
    Transform<?, T> transform = (Transform<?, T>) Transforms.bucket(numBuckets);
    return new UnboundTransform<>(ref(name), transform);
  }

  @SuppressWarnings("unchecked")
  public static <T> UnboundTerm<T> year(String name) {
    return new UnboundTransform<>(ref(name), (Transform<?, T>) Transforms.year());
  }

  @SuppressWarnings("unchecked")
  public static <T> UnboundTerm<T> month(String name) {
    return new UnboundTransform<>(ref(name), (Transform<?, T>) Transforms.month());
  }

  @SuppressWarnings("unchecked")
  public static <T> UnboundTerm<T> day(String name) {
    return new UnboundTransform<>(ref(name), (Transform<?, T>) Transforms.day());
  }

  @SuppressWarnings("unchecked")
  public static <T> UnboundTerm<T> hour(String name) {
    return new UnboundTransform<>(ref(name), (Transform<?, T>) Transforms.hour());
  }

  public static <T> UnboundTerm<T> truncate(String name, int width) {
    return new UnboundTransform<>(ref(name), Transforms.truncate(width));
  }

  public static <T> UnboundTerm<T> extract(String name, String path, String type) {
    return new UnboundExtract<>(ref(name), path, type);
  }

  public static <T> UnboundPredicate<T> isNull(String name) {
    return new UnboundPredicate<>(Expression.Operation.IS_NULL, ref(name));
  }

  public static <T> UnboundPredicate<T> isNull(UnboundTerm<T> expr) {
    return new UnboundPredicate<>(Expression.Operation.IS_NULL, expr);
  }

  public static <T> UnboundPredicate<T> notNull(String name) {
    return new UnboundPredicate<>(Expression.Operation.NOT_NULL, ref(name));
  }

  public static <T> UnboundPredicate<T> notNull(UnboundTerm<T> expr) {
    return new UnboundPredicate<>(Expression.Operation.NOT_NULL, expr);
  }

  public static <T> UnboundPredicate<T> isNaN(String name) {
    return new UnboundPredicate<>(Expression.Operation.IS_NAN, ref(name));
  }

  public static <T> UnboundPredicate<T> isNaN(UnboundTerm<T> expr) {
    return new UnboundPredicate<>(Expression.Operation.IS_NAN, expr);
  }

  public static <T> UnboundPredicate<T> notNaN(String name) {
    return new UnboundPredicate<>(Expression.Operation.NOT_NAN, ref(name));
  }

  public static <T> UnboundPredicate<T> notNaN(UnboundTerm<T> expr) {
    return new UnboundPredicate<>(Expression.Operation.NOT_NAN, expr);
  }

  public static <T> UnboundPredicate<T> lessThan(String name, T value) {
    return new UnboundPredicate<>(Expression.Operation.LT, ref(name), value);
  }

  public static <T> UnboundPredicate<T> lessThan(UnboundTerm<T> expr, T value) {
    return new UnboundPredicate<>(Expression.Operation.LT, expr, value);
  }

  public static <T> UnboundPredicate<T> lessThanOrEqual(String name, T value) {
    return new UnboundPredicate<>(Expression.Operation.LT_EQ, ref(name), value);
  }

  public static <T> UnboundPredicate<T> lessThanOrEqual(UnboundTerm<T> expr, T value) {
    return new UnboundPredicate<>(Expression.Operation.LT_EQ, expr, value);
  }

  public static <T> UnboundPredicate<T> greaterThan(String name, T value) {
    return new UnboundPredicate<>(Expression.Operation.GT, ref(name), value);
  }

  public static <T> UnboundPredicate<T> greaterThan(UnboundTerm<T> expr, T value) {
    return new UnboundPredicate<>(Expression.Operation.GT, expr, value);
  }

  public static <T> UnboundPredicate<T> greaterThanOrEqual(String name, T value) {
    return new UnboundPredicate<>(Expression.Operation.GT_EQ, ref(name), value);
  }

  public static <T> UnboundPredicate<T> greaterThanOrEqual(UnboundTerm<T> expr, T value) {
    return new UnboundPredicate<>(Expression.Operation.GT_EQ, expr, value);
  }

  public static <T> UnboundPredicate<T> equal(String name, T value) {
    return new UnboundPredicate<>(Expression.Operation.EQ, ref(name), value);
  }

  public static <T> UnboundPredicate<T> equal(UnboundTerm<T> expr, T value) {
    return new UnboundPredicate<>(Expression.Operation.EQ, expr, value);
  }

  public static <T> UnboundPredicate<T> notEqual(String name, T value) {
    return new UnboundPredicate<>(Expression.Operation.NOT_EQ, ref(name), value);
  }

  public static <T> UnboundPredicate<T> notEqual(UnboundTerm<T> expr, T value) {
    return new UnboundPredicate<>(Expression.Operation.NOT_EQ, expr, value);
  }

  public static UnboundPredicate<String> startsWith(String name, String value) {
    return new UnboundPredicate<>(Expression.Operation.STARTS_WITH, ref(name), value);
  }

  public static UnboundPredicate<String> startsWith(UnboundTerm<String> expr, String value) {
    return new UnboundPredicate<>(Expression.Operation.STARTS_WITH, expr, value);
  }

  public static UnboundPredicate<String> notStartsWith(String name, String value) {
    return new UnboundPredicate<>(Expression.Operation.NOT_STARTS_WITH, ref(name), value);
  }

  public static UnboundPredicate<String> notStartsWith(UnboundTerm<String> expr, String value) {
    return new UnboundPredicate<>(Expression.Operation.NOT_STARTS_WITH, expr, value);
  }

  public static <T> UnboundPredicate<T> in(String name, T... values) {
    return predicate(Operation.IN, name, Lists.newArrayList(values));
  }

  public static <T> UnboundPredicate<T> in(UnboundTerm<T> expr, T... values) {
    return predicate(Operation.IN, expr, Lists.newArrayList(values));
  }

  public static <T> UnboundPredicate<T> in(String name, Iterable<T> values) {
    Preconditions.checkNotNull(values, "Values cannot be null for IN predicate.");
    return predicate(Operation.IN, ref(name), values);
  }

  public static <T> UnboundPredicate<T> in(UnboundTerm<T> expr, Iterable<T> values) {
    Preconditions.checkNotNull(values, "Values cannot be null for IN predicate.");
    return predicate(Operation.IN, expr, values);
  }

  public static <T> UnboundPredicate<T> notIn(String name, T... values) {
    return predicate(Operation.NOT_IN, name, Lists.newArrayList(values));
  }

  public static <T> UnboundPredicate<T> notIn(UnboundTerm<T> expr, T... values) {
    return predicate(Operation.NOT_IN, expr, Lists.newArrayList(values));
  }

  public static <T> UnboundPredicate<T> notIn(String name, Iterable<T> values) {
    Preconditions.checkNotNull(values, "Values cannot be null for NOT_IN predicate.");
    return predicate(Operation.NOT_IN, name, values);
  }

  public static <T> UnboundPredicate<T> notIn(UnboundTerm<T> expr, Iterable<T> values) {
    Preconditions.checkNotNull(values, "Values cannot be null for NOT_IN predicate.");
    return predicate(Operation.NOT_IN, expr, values);
  }

  public static <T> UnboundPredicate<T> predicate(Operation op, String name, T value) {
    return predicate(op, name, Literals.from(value));
  }

  public static <T> UnboundPredicate<T> predicate(Operation op, String name, Literal<T> lit) {
    Preconditions.checkArgument(
        op != Operation.IS_NULL
            && op != Operation.NOT_NULL
            && op != Operation.IS_NAN
            && op != Operation.NOT_NAN,
        "Cannot create %s predicate inclusive a value",
        op);
    Preconditions.checkArgument(
        !NaNUtil.isNaN(lit.value()),
        "Invalid expression literal: NaN, use isNaN or notNaN instead");
    return new UnboundPredicate<T>(op, ref(name), lit);
  }

  public static <T> UnboundPredicate<T> predicate(Operation op, String name, Iterable<T> values) {
    return predicate(op, ref(name), values);
  }

  public static <T> UnboundPredicate<T> predicate(Operation op, String name) {
    Preconditions.checkArgument(
        op == Operation.IS_NULL
            || op == Operation.NOT_NULL
            || op == Operation.IS_NAN
            || op == Operation.NOT_NAN,
        "Cannot create %s predicate without a value",
        op);
    return new UnboundPredicate<>(op, ref(name));
  }

  public static <T> UnboundPredicate<T> predicate(
      Operation op, UnboundTerm<T> expr, Iterable<T> values) {
    return new UnboundPredicate<>(op, expr, values);
  }

  public static <T> UnboundPredicate<T> predicate(Operation op, UnboundTerm<T> expr) {
    Preconditions.checkArgument(
        op == Operation.IS_NULL
            || op == Operation.NOT_NULL
            || op == Operation.IS_NAN
            || op == Operation.NOT_NAN,
        "Cannot create %s predicate without a value",
        op);
    return new UnboundPredicate<>(op, expr);
  }

  /**
   * Creates a unary predicate that tests a value expression for null or NaN.
   *
   * @param op one of IS_NULL, NOT_NULL, IS_NAN or NOT_NAN
   * @param expr the value expression to test
   * @param <T> the Java type produced by the value expression
   * @return an unbound predicate
   * @throws IllegalArgumentException if the operation is not a unary test
   */
  public static <T> UnboundPredicate<T> predicate(Operation op, UnboundValueExpression<T, ?> expr) {
    Preconditions.checkArgument(
        op == Operation.IS_NULL
            || op == Operation.NOT_NULL
            || op == Operation.IS_NAN
            || op == Operation.NOT_NAN,
        "Cannot create %s predicate without a value",
        op);
    return new UnboundPredicate<>(op, expr);
  }

  /**
   * Creates a set predicate that tests whether a value expression is in a set of constants.
   *
   * @param op either IN or NOT_IN
   * @param expr the value expression to test
   * @param values the constants to test against, not null
   * @param <T> the Java type produced by the value expression
   * @return an unbound predicate
   * @throws IllegalArgumentException if the operation is not IN or NOT_IN, or values is null
   */
  public static <T> UnboundPredicate<T> predicate(
      Operation op, UnboundValueExpression<T, ?> expr, Iterable<T> values) {
    checkSetOperation(op);
    Preconditions.checkArgument(values != null, "Invalid values for %s predicate: null", op);
    return new UnboundPredicate<>(op, expr, values);
  }

  private static void checkSetOperation(Operation op) {
    Preconditions.checkArgument(
        op == Operation.IN || op == Operation.NOT_IN,
        "Cannot create %s predicate with a set of values",
        op);
  }

  /**
   * Creates a comparison of two value expressions.
   *
   * <p>A comparison with a literal on one side is returned as an {@link UnboundPredicate}, with the
   * operation flipped when the literal is on the left.
   *
   * @param op a comparison operation: LT, LT_EQ, GT, GT_EQ, EQ, NOT_EQ, STARTS_WITH or
   *     NOT_STARTS_WITH
   * @param left the left value expression, unbound or a literal
   * @param right the right value expression, unbound or a literal
   * @return a comparison expression
   * @throws IllegalArgumentException if the operation is not a comparison, an operand is null or
   *     already bound, or a literal is NaN
   */
  public static BooleanExpression predicate(
      Operation op, ValueExpression left, ValueExpression right) {
    Preconditions.checkArgument(
        SpecComparisons.isComparison(op), "Cannot create %s comparison", op);
    Preconditions.checkArgument(left != null, "Invalid left expression: null");
    Preconditions.checkArgument(right != null, "Invalid right expression: null");
    checkNotNaNLiteral(left);
    checkNotNaNLiteral(right);

    if (left instanceof UnboundValueExpression<?, ?> expr && right instanceof Literal<?> lit) {
      return unboundPredicate(op, expr, lit);
    }

    Operation flipped = flipped(op);
    if (flipped != null
        && left instanceof Literal<?> lit
        && right instanceof UnboundValueExpression<?, ?> expr) {
      return unboundPredicate(flipped, expr, lit);
    }

    return new UnboundComparison(op, left, right);
  }

  private static void checkNotNaNLiteral(ValueExpression expr) {
    if (expr instanceof Literal<?> lit) {
      Preconditions.checkArgument(
          !NaNUtil.isNaN(lit.value()),
          "Invalid expression literal: NaN, use isNaN or notNaN instead");
    }
  }

  private static Operation flipped(Operation op) {
    return switch (op) {
      case LT, LT_EQ, GT, GT_EQ, EQ, NOT_EQ -> op.flipLR();
      default -> null;
    };
  }

  @SuppressWarnings("unchecked")
  private static BooleanExpression unboundPredicate(
      Operation op, UnboundValueExpression<?, ?> expr, Literal<?> lit) {
    return new UnboundPredicate<Object>(
        op, (UnboundValueExpression<Object, ?>) expr, (Literal<Object>) lit);
  }

  static <T> UnboundPredicate<T> setPredicate(
      Operation op, UnboundValueExpression<T, ?> expr, List<Literal<T>> literals) {
    checkSetOperation(op);
    Preconditions.checkArgument(literals != null, "Invalid values for %s predicate: null", op);
    return new UnboundPredicate<>(op, expr, literals);
  }

  public static True alwaysTrue() {
    return True.INSTANCE;
  }

  public static False alwaysFalse() {
    return False.INSTANCE;
  }

  public static Expression rewriteNot(Expression expr) {
    return ExpressionVisitors.visit(expr, RewriteNot.get());
  }

  /**
   * Constructs a reference for a given column.
   *
   * <p>The following are equivalent: equals("a", 5) and equals(ref("a"), 5).
   *
   * @param name a column name
   * @param <T> the Java type of this reference
   * @return a named reference
   */
  public static <T> NamedReference<T> ref(String name) {
    return new NamedReference<>(name);
  }

  /**
   * Constructs a reference to a field by field ID.
   *
   * @param fieldId a field ID
   * @param <T> the Java type of this reference
   * @return an ID reference
   */
  public static <T> IdReference<T> ref(int fieldId) {
    return new IdReference<>(fieldId);
  }

  /**
   * Constructs a transform expression for a given column.
   *
   * @param name a column name
   * @param transform a transform function
   * @param <T> the Java type of this term
   * @return an unbound transform expression
   */
  public static <T> UnboundTerm<T> transform(String name, Transform<?, T> transform) {
    return new UnboundTransform<>(ref(name), transform);
  }

  /**
   * Creates a reference to a function in a catalog.
   *
   * @param catalog a catalog name or a reserved name, like {@code iceberg_functions}; null refers
   *     to the catalog of the object that stores the expression
   * @param identifier zero or more namespace levels followed by the function name
   * @return a function reference
   * @throws IllegalArgumentException if the identifier is null or has no function name
   */
  public static FunctionReference function(String catalog, String... identifier) {
    return new FunctionReference(catalog, identifier);
  }

  /**
   * Constructs a function call.
   *
   * <p>A call to a spec transform in the {@code iceberg_functions} catalog, such as {@code
   * identity}, {@code day} or {@code bucket}, is returned as a transform term when its value
   * argument is a reference and, for {@code bucket} and {@code truncate}, its width is an int, or a
   * long in int range, greater than 0. Other calls are returned as function calls, and invalid
   * arguments are rejected when the call is bound.
   *
   * @param function a function reference
   * @param arguments literals, unbound value expressions, or unbound predicates passed to the
   *     function
   * @param <T> the Java type produced by the function
   * @return an unbound function call
   * @throws IllegalArgumentException if an argument is null, an aggregate, or already bound
   */
  public static <T> UnboundValueExpression<T, ?> apply(
      FunctionReference function, Expression... arguments) {
    if (IcebergFunctions.CATALOG.equals(function.catalog()) && function.identifier().length == 1) {
      UnboundValueExpression<T, ?> expr = icebergFunction(function.name(), arguments);
      if (expr != null) {
        return expr;
      }
    }

    return new UnboundApplyFunction<>(function, Lists.newArrayList(arguments));
  }

  @SuppressWarnings("unchecked")
  private static <T> UnboundValueExpression<T, ?> icebergFunction(
      String name, Expression[] arguments) {
    Transform<?, ?> transform = null;
    UnboundReference<?> ref = null;
    if (arguments.length == 1) {
      transform = IcebergFunctions.sourceTransform(name);
      ref = asRef(arguments[0]);
    } else if (arguments.length == 2 && IcebergFunctions.isWidthTransform(name)) {
      Integer width = IcebergFunctions.width(arguments[0]);
      transform = width != null ? IcebergFunctions.widthTransform(name, width) : null;
      ref = asRef(arguments[1]);
    }

    if (transform != null && ref != null) {
      return (UnboundValueExpression<T, ?>)
          new UnboundTransform<>((UnboundReference<Object>) ref, (Transform<Object, T>) transform);
    }

    return null;
  }

  @SuppressWarnings("unchecked")
  private static <T> UnboundReference<T> asRef(Expression expr) {
    if (expr instanceof UnboundReference<?> unbound) {
      return (UnboundReference<T>) unbound;
    }

    return null;
  }

  /**
   * Create a {@link Literal} from an Object.
   *
   * @param value a value
   * @param <T> Java type of value
   * @return a Literal for the given value
   * @throws IllegalArgumentException if the value has no literal implementation
   */
  public static <T> Literal<T> lit(T value) {
    return Literals.from(value);
  }

  /**
   * Create a {@link Literal} from a microsecond value.
   *
   * @param micros a timestamp in microseconds from the unix epoch
   * @return a literal representing the timestamp
   */
  public static Literal<Long> micros(long micros) {
    return new Literals.TimestampLiteral(micros);
  }

  /**
   * Create a {@link Literal} from a millisecond value.
   *
   * @param millis a timestamp in milliseconds from the unix epoch
   * @return a literal representing the timestamp
   */
  public static Literal<Long> millis(long millis) {
    return new Literals.TimestampLiteral(millis * 1000);
  }

  /**
   * Create a {@link Literal} from a nanosecond value.
   *
   * @param nanos a timestamp in nanoseconds from the unix epoch
   * @return a literal representing the timestamp
   */
  public static Literal<Long> nanos(long nanos) {
    return new Literals.TimestampNanoLiteral(nanos);
  }

  public static <T> UnboundAggregate<T> count(String name) {
    return new UnboundAggregate<>(Operation.COUNT, ref(name));
  }

  public static <T> UnboundAggregate<T> countNull(String name) {
    return new UnboundAggregate<>(Operation.COUNT_NULL, ref(name));
  }

  public static <T> UnboundAggregate<T> countStar() {
    return new UnboundAggregate<>(Operation.COUNT_STAR, null);
  }

  public static <T> UnboundAggregate<T> max(String name) {
    return new UnboundAggregate<>(Operation.MAX, ref(name));
  }

  public static <T> UnboundAggregate<T> min(String name) {
    return new UnboundAggregate<>(Operation.MIN, ref(name));
  }
}
