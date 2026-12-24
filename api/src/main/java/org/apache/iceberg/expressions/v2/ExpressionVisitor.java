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

import java.util.List;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;

/**
 * A post-order fold over expressions.
 *
 * <p>The generic methods are called for the matching node shapes; specialized methods default to
 * the generic method and are overridden to handle specific node types.
 *
 * @param <R> the return type produced by the visitor
 */
public abstract class ExpressionVisitor<R> {
  /**
   * Visits an expression, calling the visitor for each node in post-order.
   *
   * @param expression the expression to traverse
   * @param visitor the visitor to call for each node
   * @param <R> the return type produced by the visitor
   * @return the value returned by the visitor for the root node
   */
  public static <R> R visit(Expression expression, ExpressionVisitor<R> visitor) {
    return switch (expression.op()) {
      case TRUE -> visitor.alwaysTrue();
      case FALSE -> visitor.alwaysFalse();
      case NOT -> {
        Not<?> not = (Not<?>) expression;
        yield visitor.not(not, visit(not.child(), visitor));
      }
      case AND -> {
        And<?> and = (And<?>) expression;
        yield visitor.and(and, visit(and.left(), visitor), visit(and.right(), visitor));
      }
      case OR -> {
        Or<?> or = (Or<?>) expression;
        yield visitor.or(or, visit(or.left(), visitor), visit(or.right(), visitor));
      }
      case IS_NULL, NOT_NULL, IS_NAN, NOT_NAN -> {
        UnaryPredicate<?> unary = (UnaryPredicate<?>) expression;
        yield visitor.unary(unary, visit(unary.child(), visitor));
      }
      case EQ, NOT_EQ, LT, LT_EQ, GT, GT_EQ, STARTS_WITH, NOT_STARTS_WITH -> {
        Comparison<?> comparison = (Comparison<?>) expression;
        yield visitor.comparison(
            comparison, visit(comparison.left(), visitor), visit(comparison.right(), visitor));
      }
      case IN, NOT_IN -> {
        SetPredicate<?> set = (SetPredicate<?>) expression;
        yield visitor.set(set, visit(set.child(), visitor));
      }
      case LITERAL -> visitor.literal((Literal<?>) expression);
      case REFERENCE -> visitReference((Reference) expression, visitor);
      case APPLY -> visitApply((Apply<?>) expression, visitor);
    };
  }

  private static <R> R visitReference(Reference reference, ExpressionVisitor<R> visitor) {
    if (reference instanceof NamedReference named) {
      return visitor.namedReference(named);
    } else if (reference instanceof IdReference id) {
      return visitor.idReference(id);
    } else if (reference instanceof BoundReference<?> bound) {
      return visitor.boundReference(bound);
    }

    return visitor.reference(reference);
  }

  private static <R> R visitApply(Apply<?> apply, ExpressionVisitor<R> visitor) {
    List<R> arguments = Lists.newArrayListWithExpectedSize(apply.arguments().size());
    for (Expression argument : apply.arguments()) {
      arguments.add(visit(argument, visitor));
    }

    if (apply instanceof UnboundApply unbound) {
      return visitor.unboundApply(unbound, arguments);
    } else if (apply instanceof BoundApply<?> bound) {
      return visitor.boundApply(bound, arguments);
    }

    return visitor.apply(apply, arguments);
  }

  /** Handles the true constant. */
  public R alwaysTrue() {
    throw new UnsupportedOperationException("Unsupported operation: TRUE");
  }

  /** Handles the false constant. */
  public R alwaysFalse() {
    throw new UnsupportedOperationException("Unsupported operation: FALSE");
  }

  /**
   * Handles a not predicate and its visited child.
   *
   * @param predicate the not predicate
   * @param result the result of visiting the child
   * @return the result for this node
   */
  public R not(Not<?> predicate, R result) {
    throw new UnsupportedOperationException("Unsupported operation: NOT");
  }

  /**
   * Handles an and predicate and its visited children.
   *
   * @param predicate the and predicate
   * @param left the result of visiting the left child
   * @param right the result of visiting the right child
   * @return the result for this node
   */
  public R and(And<?> predicate, R left, R right) {
    throw new UnsupportedOperationException("Unsupported operation: AND");
  }

  /**
   * Handles an or predicate and its visited children.
   *
   * @param predicate the or predicate
   * @param left the result of visiting the left child
   * @param right the result of visiting the right child
   * @return the result for this node
   */
  public R or(Or<?> predicate, R left, R right) {
    throw new UnsupportedOperationException("Unsupported operation: OR");
  }

  /**
   * Handles a unary predicate and its visited child.
   *
   * @param predicate the unary predicate
   * @param child the result of visiting the child
   * @return the result for this node
   */
  public R unary(UnaryPredicate<?> predicate, R child) {
    throw new UnsupportedOperationException("Unsupported predicate operation: " + predicate.op());
  }

  /**
   * Handles a comparison and its visited operands.
   *
   * @param predicate the comparison
   * @param left the result of visiting the left operand
   * @param right the result of visiting the right operand
   * @return the result for this node
   */
  public R comparison(Comparison<?> predicate, R left, R right) {
    throw new UnsupportedOperationException("Unsupported predicate operation: " + predicate.op());
  }

  /**
   * Handles a set predicate and its visited child.
   *
   * @param predicate the set predicate
   * @param child the result of visiting the child
   * @return the result for this node
   */
  public R set(SetPredicate<?> predicate, R child) {
    throw new UnsupportedOperationException("Unsupported predicate operation: " + predicate.op());
  }

  /**
   * Handles a literal.
   *
   * @param literal the literal
   * @return the result for this node
   */
  public R literal(Literal<?> literal) {
    throw new UnsupportedOperationException("Unsupported operation: LITERAL");
  }

  /**
   * Handles a field reference.
   *
   * @param reference the reference
   * @return the result for this node
   */
  public R reference(Reference reference) {
    throw new UnsupportedOperationException("Unsupported operation: REFERENCE");
  }

  /**
   * Handles a named reference, defaulting to {@link #reference(Reference)}.
   *
   * @param reference the named reference
   * @return the result for this node
   */
  public R namedReference(NamedReference reference) {
    return reference(reference);
  }

  /**
   * Handles an ID reference, defaulting to {@link #reference(Reference)}.
   *
   * @param reference the ID reference
   * @return the result for this node
   */
  public R idReference(IdReference reference) {
    return reference(reference);
  }

  /**
   * Handles a bound reference, defaulting to {@link #reference(Reference)}.
   *
   * @param reference the bound reference
   * @return the result for this node
   */
  public R boundReference(BoundReference<?> reference) {
    return reference(reference);
  }

  /**
   * Handles an apply expression and its visited arguments.
   *
   * @param apply the apply expression
   * @param arguments the results of visiting the arguments
   * @return the result for this node
   */
  public R apply(Apply<?> apply, List<R> arguments) {
    throw new UnsupportedOperationException("Unsupported operation: APPLY");
  }

  /**
   * Handles an unbound apply, defaulting to {@link #apply(Apply, List)}.
   *
   * @param apply the unbound apply
   * @param arguments the results of visiting the arguments
   * @return the result for this node
   */
  public R unboundApply(UnboundApply apply, List<R> arguments) {
    return apply(apply, arguments);
  }

  /**
   * Handles a bound apply, defaulting to {@link #apply(Apply, List)}.
   *
   * @param apply the bound apply
   * @param arguments the results of visiting the arguments
   * @return the result for this node
   */
  public R boundApply(BoundApply<?> apply, List<R> arguments) {
    return apply(apply, arguments);
  }
}
