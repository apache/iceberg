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

import java.io.Serializable;
import java.util.Comparator;
import java.util.List;
import java.util.Set;
import java.util.function.Function;
import java.util.function.Predicate;
import org.apache.iceberg.Schema;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.util.NaNUtil;

/**
 * Evaluates expressions using the expressions specification's two-valued predicate semantics.
 *
 * <p>Functions are evaluated by {@link BoundFunction#eval(List)}, except {@code if_else}, which
 * evaluates only its selected branch.
 */
class ExpressionEvaluator implements Serializable {
  private final Expression expression;
  private transient volatile Function<StructLike, Object> evaluator;

  /**
   * Binds an expression, resolving only Iceberg's built-in functions.
   *
   * @param schema the input schema
   * @param expr an unbound expression
   * @param caseSensitive whether to resolve field names case sensitively
   * @throws IllegalArgumentException if the expression is bound or partially bound
   * @throws ValidationException if the expression cannot be bound
   */
  ExpressionEvaluator(Schema schema, Expression expr, boolean caseSensitive) {
    this(schema, expr, caseSensitive, IcebergFunctions.INSTANCE);
  }

  /**
   * Binds an expression, resolving functions with the given binder and Iceberg's built-ins.
   *
   * @param schema the input schema
   * @param expr an unbound expression
   * @param caseSensitive whether to resolve field names case sensitively
   * @param binder the function binder for functions outside {@code iceberg_functions}
   * @throws IllegalArgumentException if the expression is bound or partially bound
   * @throws ValidationException if the expression cannot be bound
   */
  ExpressionEvaluator(
      Schema schema, Expression expr, boolean caseSensitive, FunctionBinder binder) {
    this.expression = bind(schema, expr, caseSensitive, binder);
    this.evaluator = compile(expression);
  }

  private static Expression bind(
      Schema schema, Expression expr, boolean caseSensitive, FunctionBinder binder) {
    Preconditions.checkArgument(schema != null, "Invalid schema: null");
    Preconditions.checkArgument(expr != null, "Invalid expression: null");
    Preconditions.checkArgument(binder != null, "Invalid function binder: null");
    if (expr instanceof Literal<?>) {
      return expr;
    } else if (expr instanceof UnboundValueExpression<?, ?> value) {
      return value.bind(schema, caseSensitive, binder);
    } else if (expr instanceof BooleanExpression) {
      Preconditions.checkArgument(
          !Binder.isBound(expr), "Invalid expression, already bound: %s", expr);
      return Binder.bindSpecSafe(schema, expr, caseSensitive, binder);
    }

    throw new IllegalArgumentException("Invalid expression, already bound or unsupported: " + expr);
  }

  /**
   * Tests a row against a predicate.
   *
   * @param row a row matching the input schema
   * @return the result of the predicate
   * @throws IllegalStateException if this evaluator was constructed with a value expression
   */
  public boolean test(StructLike row) {
    Preconditions.checkState(
        expression instanceof BooleanExpression, "Cannot test a value expression");
    return (Boolean) evaluate(row);
  }

  /**
   * Evaluates an expression for a row.
   *
   * @param row a row matching the input schema
   * @return the value, or a Boolean for a predicate; null if the value expression produces null
   */
  public Object evaluate(StructLike row) {
    Function<StructLike, Object> current = evaluator;
    if (current == null) {
      current = compile(expression);
      this.evaluator = current;
    }

    return current.apply(row);
  }

  static Function<StructLike, Object> compile(Expression expr) {
    if (expr instanceof BooleanExpression) {
      Predicate<StructLike> predicate = compilePredicate(expr);
      return predicate::test;
    } else if (expr instanceof BoundApplyFunction<?> apply) {
      return compileApply(apply);
    } else if (expr instanceof BoundExtract<?>) {
      throw new UnsupportedOperationException(
          "Cannot evaluate extract: it is not defined by the expressions spec: " + expr);
    } else if (expr instanceof BoundValueExpression<?> value) {
      return value::eval;
    }

    throw new UnsupportedOperationException("Cannot evaluate expression: " + expr);
  }

  private static Predicate<StructLike> compilePredicate(Expression expression) {
    if (expression instanceof BoundComparison comparison) {
      Function<StructLike, Object> left = compile(comparison.left());
      Function<StructLike, Object> right = compile(comparison.right());
      return row -> comparison.eval(left.apply(row), right.apply(row));
    } else if (expression instanceof BoundPredicate<?> predicate) {
      return compileBoundPredicate(predicate);
    } else if (expression instanceof And and) {
      Predicate<StructLike> left = compilePredicate(and.left());
      Predicate<StructLike> right = compilePredicate(and.right());
      return row -> left.test(row) && right.test(row);
    } else if (expression instanceof Or or) {
      Predicate<StructLike> left = compilePredicate(or.left());
      Predicate<StructLike> right = compilePredicate(or.right());
      return row -> left.test(row) || right.test(row);
    } else if (expression instanceof Not not) {
      Predicate<StructLike> child = compilePredicate(not.child());
      return row -> !child.test(row);
    } else if (expression instanceof True) {
      return row -> true;
    } else if (expression instanceof False) {
      return row -> false;
    }

    throw new UnsupportedOperationException("Cannot evaluate predicate: " + expression);
  }

  private static Predicate<StructLike> compileBoundPredicate(BoundPredicate<?> predicate) {
    Function<StructLike, Object> value = compile(predicate.child());
    if (predicate.isUnaryPredicate()) {
      return switch (predicate.op()) {
        case IS_NULL -> row -> value.apply(row) == null;
        case NOT_NULL -> row -> value.apply(row) != null;
        case IS_NAN -> row -> NaNUtil.isNaN(value.apply(row));
        case NOT_NAN -> row -> !NaNUtil.isNaN(value.apply(row));
        default -> throw new IllegalStateException("Invalid unary predicate: " + predicate);
      };
    }

    if (predicate.isLiteralPredicate()) {
      Comparator<Object> comparator = SpecComparisons.comparator(predicate.child().type());
      Object literal = predicate.asLiteralPredicate().literal().value();
      return row -> SpecComparisons.compare(predicate.op(), comparator, value.apply(row), literal);
    } else if (predicate.isSetPredicate()) {
      Set<?> literals = predicate.asSetPredicate().literalSet();
      boolean in = predicate.op() == Expression.Operation.IN;
      return row -> {
        Object actual = value.apply(row);
        boolean found =
            actual != null
                && !NaNUtil.isNaN(actual)
                && literals.contains(SpecComparisons.positiveZero(actual));
        return in == found;
      };
    }

    throw new UnsupportedOperationException("Cannot evaluate predicate: " + predicate);
  }

  static Function<StructLike, Object> compileApply(BoundApplyFunction<?> apply) {
    List<Function<StructLike, Object>> arguments =
        Lists.newArrayListWithExpectedSize(apply.arguments().size());
    for (Expression argument : apply.arguments()) {
      arguments.add(compile(argument));
    }

    BoundFunction<?> function = apply.boundFunction();
    if (function instanceof IcebergFunctions.IfElseFunction ifElse) {
      return row -> {
        boolean condition = (Boolean) arguments.get(0).apply(row);
        Object result = arguments.get(condition ? 1 : 2).apply(row);
        return ifElse.branchResult(condition, result);
      };
    }

    return row -> {
      List<Object> values = Lists.newArrayListWithExpectedSize(arguments.size());
      for (Function<StructLike, Object> argument : arguments) {
        values.add(argument.apply(row));
      }
      return function.eval(values);
    };
  }
}
