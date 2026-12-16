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
import java.util.Set;
import org.apache.iceberg.Schema;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.expressions.ExpressionVisitors.ExpressionVisitor;
import org.apache.iceberg.relocated.com.google.common.annotations.VisibleForTesting;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableSet;
import org.apache.iceberg.relocated.com.google.common.collect.Sets;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types.StructType;

/**
 * Rewrites {@link Expression expressions} by replacing unbound named references with references to
 * fields in a struct schema.
 */
public class Binder {
  private Binder() {}

  /**
   * Replaces all unbound/named references with bound references to fields in the given struct.
   *
   * <p>When a reference is resolved, any literal used in a predicate for that field is converted to
   * the field's type using {@link Literal#to(Type)}. If automatic conversion to that type isn't
   * allowed, a {@link ValidationException validation exception} is thrown.
   *
   * <p>The result expression may be simplified when constructed. For example, {@code isNull("a")}
   * is replaced with {@code alwaysFalse()} when {@code "a"} is resolved to a required field.
   *
   * <p>The expression cannot contain references that are already bound, or an {@link
   * IllegalStateException} will be thrown.
   *
   * @param struct The {@link StructType struct type} to resolve references by name.
   * @param expr An {@link Expression expression} to rewrite with bound references.
   * @param caseSensitive A boolean flag to control whether the bind should enforce case
   *     sensitivity.
   * @return the expression rewritten with bound references
   * @throws ValidationException if literals do not match bound references, or if the expression
   *     calls a function outside {@code iceberg_functions} that cannot be resolved; use {@link
   *     #bind(Schema, Expression, boolean, FunctionBinder)} to resolve other functions
   * @throws IllegalStateException if any references are already bound
   */
  public static Expression bind(StructType struct, Expression expr, boolean caseSensitive) {
    return bind(struct.asSchema(), expr, caseSensitive, IcebergFunctions.INSTANCE);
  }

  /**
   * Replaces all unbound references with bound references to fields in the given struct, using a
   * function binder to resolve function calls.
   *
   * <p>Behaves like {@link #bind(StructType, Expression, boolean)} for everything other than
   * function calls.
   *
   * @param struct The {@link StructType struct type} to resolve references by name.
   * @param expr An {@link Expression expression} to rewrite with bound references.
   * @param caseSensitive A boolean flag to control whether the bind should enforce case
   *     sensitivity.
   * @param functionBinder a {@link FunctionBinder} used to resolve functions
   * @return the expression rewritten with bound references
   * @throws ValidationException if literals do not match bound references
   * @throws IllegalStateException if any references are already bound
   */
  public static Expression bind(
      StructType struct, Expression expr, boolean caseSensitive, FunctionBinder functionBinder) {
    return bind(struct.asSchema(), expr, caseSensitive, functionBinder);
  }

  /**
   * Replaces all unbound references with bound references to fields in the given struct, using a
   * function binder to resolve function calls.
   *
   * <p>Behaves like {@link #bind(StructType, Expression, boolean)} for everything other than
   * function calls.
   *
   * @param schema a {@link Schema} to bind references by name or ID
   * @param expr An {@link Expression expression} to rewrite with bound references.
   * @param caseSensitive A boolean flag to control whether the bind should enforce case
   *     sensitivity.
   * @param functionBinder a {@link FunctionBinder} used to resolve functions
   * @return the expression rewritten with bound references
   * @throws ValidationException if literals do not match bound references
   * @throws IllegalStateException if any references are already bound
   */
  public static Expression bind(
      Schema schema, Expression expr, boolean caseSensitive, FunctionBinder functionBinder) {
    Preconditions.checkNotNull(functionBinder, "Function binder cannot be null");
    return ExpressionVisitors.visit(
        expr, new BindVisitor(schema, caseSensitive, functionBinder, false));
  }

  // binds without the simplifications that are unsafe under 2-valued logic, for function calls
  // and spec evaluation
  static Expression bindSpecSafe(
      Schema schema, Expression expr, boolean caseSensitive, FunctionBinder functionBinder) {
    return ExpressionVisitors.visit(
        expr, new BindVisitor(schema, caseSensitive, functionBinder, true));
  }

  /**
   * Replaces all unbound/named references with bound references to fields in the given struct,
   * defaulting to case sensitive mode.
   *
   * <p>Access modifier is package-private, to only allow use from existing tests.
   *
   * <p>When a reference is resolved, any literal used in a predicate for that field is converted to
   * the field's type using {@link Literal#to(Type)}. If automatic conversion to that type isn't
   * allowed, a {@link ValidationException validation exception} is thrown.
   *
   * <p>The result expression may be simplified when constructed. For example, {@code isNull("a")}
   * is replaced with {@code alwaysFalse()} when {@code "a"} is resolved to a required field.
   *
   * <p>The expression cannot contain references that are already bound, or an {@link
   * IllegalStateException} will be thrown.
   *
   * @param struct The {@link StructType struct type} to resolve references by name.
   * @param expr An {@link Expression expression} to rewrite with bound references.
   * @return the expression rewritten with bound references
   * @throws IllegalStateException if any references are already bound
   */
  @VisibleForTesting
  static Expression bind(StructType struct, Expression expr) {
    return bind(struct.asSchema(), expr, true, IcebergFunctions.INSTANCE);
  }

  public static Set<Integer> boundReferences(
      StructType struct, Expression expr, boolean caseSensitive) {
    return boundReferences(struct, List.of(expr), caseSensitive);
  }

  public static Set<Integer> boundReferences(
      StructType struct, List<Expression> exprs, boolean caseSensitive) {
    if (exprs == null) {
      return ImmutableSet.of();
    }

    Set<Integer> references = Sets.newHashSet();
    for (Expression expr : exprs) {
      if (isBound(expr)) {
        references.addAll(ExpressionUtil.referencedFieldIds(expr));
      } else {
        references.addAll(ExpressionUtil.referencedFieldIds(bind(struct, expr, caseSensitive)));
      }
    }

    return references;
  }

  /**
   * Returns whether an expression is bound.
   *
   * <p>An expression is bound if all of its predicates are bound.
   *
   * @param expr an {@link Expression}
   * @return true if the expression is bound
   * @throws IllegalArgumentException if the expression has both bound and unbound predicates.
   */
  public static boolean isBound(Expression expr) {
    Boolean isBound = ExpressionVisitors.visit(expr, new IsBoundVisitor());
    return isBound != null ? isBound : false; // assume unbound if undetermined
  }

  private static class BindVisitor extends ExpressionVisitor<Expression> {
    private final Schema schema;
    private final boolean caseSensitive;
    private final FunctionBinder functionBinder;
    private final boolean specSafe;

    private BindVisitor(
        Schema schema, boolean caseSensitive, FunctionBinder functionBinder, boolean specSafe) {
      this.schema = schema;
      this.caseSensitive = caseSensitive;
      this.functionBinder = functionBinder;
      this.specSafe = specSafe;
    }

    @Override
    public Expression alwaysTrue() {
      return Expressions.alwaysTrue();
    }

    @Override
    public Expression alwaysFalse() {
      return Expressions.alwaysFalse();
    }

    @Override
    public Expression not(Expression result) {
      return Expressions.not(result);
    }

    // spec-safe binding keeps operands that simplification would drop, so they are still evaluated
    @Override
    public Expression and(Expression leftResult, Expression rightResult) {
      return specSafe
          ? new And((BooleanExpression) leftResult, (BooleanExpression) rightResult)
          : Expressions.and(leftResult, rightResult);
    }

    @Override
    public Expression or(Expression leftResult, Expression rightResult) {
      return specSafe
          ? new Or((BooleanExpression) leftResult, (BooleanExpression) rightResult)
          : Expressions.or(leftResult, rightResult);
    }

    @Override
    public <T> Expression predicate(BoundPredicate<T> pred) {
      throw new IllegalStateException("Found already bound predicate: " + pred);
    }

    @Override
    public <T> Expression predicate(UnboundPredicate<T> pred) {
      return specSafe
          ? pred.bindSpecSafe(schema, caseSensitive, functionBinder)
          : pred.bind(schema, caseSensitive, functionBinder);
    }

    @Override
    Expression comparison(UnboundComparison cmp) {
      return cmp.bind(schema, caseSensitive, functionBinder);
    }

    @Override
    Expression comparison(BoundComparison cmp) {
      throw new IllegalStateException("Found already bound comparison: " + cmp);
    }

    @Override
    public <T> Expression aggregate(UnboundAggregate<T> agg) {
      return agg.bind(schema, caseSensitive, functionBinder);
    }

    @Override
    public <T, C> Expression aggregate(BoundAggregate<T, C> agg) {
      throw new IllegalStateException("Found already bound aggregate: " + agg);
    }
  }

  private static class IsBoundVisitor extends ExpressionVisitor<Boolean> {
    @Override
    public Boolean not(Boolean result) {
      return result;
    }

    @Override
    public Boolean and(Boolean leftResult, Boolean rightResult) {
      return combineResults(leftResult, rightResult);
    }

    @Override
    public Boolean or(Boolean leftResult, Boolean rightResult) {
      return combineResults(leftResult, rightResult);
    }

    @Override
    public <T> Boolean predicate(BoundPredicate<T> pred) {
      return true;
    }

    @Override
    public <T> Boolean predicate(UnboundPredicate<T> pred) {
      return false;
    }

    @Override
    Boolean comparison(UnboundComparison cmp) {
      return false;
    }

    @Override
    Boolean comparison(BoundComparison cmp) {
      return true;
    }

    private Boolean combineResults(Boolean isLeftBound, Boolean isRightBound) {
      if (isLeftBound != null) {
        Preconditions.checkArgument(
            isRightBound == null || isLeftBound.equals(isRightBound),
            "Found partially bound expression");
        return isLeftBound;
      } else {
        return isRightBound;
      }
    }
  }
}
