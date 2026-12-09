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
import java.util.Set;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableSet;

/** Utilities for inspecting and converting expressions. */
public final class ExpressionUtil {
  private ExpressionUtil() {}

  /**
   * Returns the IDs of the fields that an expression references.
   *
   * <p>References within function arguments and predicates are included. Field IDs come from ID
   * references and bound references; the expression is not bound.
   *
   * @param expression an expression
   * @return the set of referenced field IDs
   * @throws IllegalArgumentException if the expression contains a named reference
   */
  public static Set<Integer> referencedFieldIds(Expression expression) {
    ImmutableSet.Builder<Integer> ids = ImmutableSet.builder();
    ExpressionVisitor.visit(
        expression,
        new AnyMatch() {
          @Override
          public Boolean namedReference(NamedReference reference) {
            throw new IllegalArgumentException(
                "Cannot determine the field ID of a named reference: " + reference);
          }

          @Override
          public Boolean idReference(IdReference reference) {
            ids.add(reference.id());
            return true;
          }

          @Override
          public Boolean boundReference(BoundReference<?> reference) {
            ids.add(reference.id());
            return true;
          }
        });

    return ids.build();
  }

  /**
   * Returns whether an expression references any field.
   *
   * <p>References within function arguments and predicates are included.
   *
   * @param expression an expression
   * @return true if the expression contains a field reference
   */
  public static boolean hasReferences(Expression expression) {
    return ExpressionVisitor.visit(
        expression,
        new AnyMatch() {
          @Override
          public Boolean reference(Reference reference) {
            return true;
          }
        });
  }

  /**
   * Returns whether an expression references any field by name.
   *
   * <p>References within function arguments and predicates are included. ID references and bound
   * references are not named references.
   *
   * @param expression an expression
   * @return true if the expression contains a named reference
   */
  public static boolean hasNamedReferences(Expression expression) {
    return ExpressionVisitor.visit(
        expression,
        new AnyMatch() {
          @Override
          public Boolean namedReference(NamedReference reference) {
            return true;
          }

          @Override
          public Boolean reference(Reference reference) {
            return false;
          }
        });
  }

  /**
   * Returns whether a bound expression always produces the same result for the same rows.
   *
   * @param expression a bound expression
   * @return true if every function in the expression is deterministic
   */
  public static boolean isDeterministic(BoundExpression expression) {
    return ExpressionVisitor.visit(expression, new IsDeterministic());
  }

  /**
   * Converts a bound predicate to an unbound predicate that uses ID references.
   *
   * @param predicate a bound predicate
   * @return the unbound form of the predicate
   */
  public static UnboundPredicate unbind(BoundPredicate predicate) {
    return (UnboundPredicate) unbind((BoundExpression) predicate);
  }

  /**
   * Converts a bound value expression to an unbound value expression that uses ID references.
   *
   * @param expression a bound value expression
   * @return the unbound form of the expression
   */
  public static UnboundValueExpression unbind(BoundValueExpression<?> expression) {
    return (UnboundValueExpression) unbind((BoundExpression) expression);
  }

  /**
   * Converts a bound expression to an unbound expression that uses ID references.
   *
   * @param expression a bound expression
   * @return the unbound form of the expression
   */
  public static UnboundExpression unbind(BoundExpression expression) {
    return ExpressionVisitor.visit(expression, new Unbind());
  }

  /** Folds a tree to whether any reference matches; subclasses define which references match. */
  private abstract static class AnyMatch extends ExpressionVisitor<Boolean> {
    @Override
    public Boolean alwaysTrue() {
      return false;
    }

    @Override
    public Boolean alwaysFalse() {
      return false;
    }

    @Override
    public Boolean not(Not<?> predicate, Boolean result) {
      return result;
    }

    @Override
    public Boolean and(And<?> predicate, Boolean left, Boolean right) {
      return left || right;
    }

    @Override
    public Boolean or(Or<?> predicate, Boolean left, Boolean right) {
      return left || right;
    }

    @Override
    public Boolean unary(UnaryPredicate<?> predicate, Boolean child) {
      return child;
    }

    @Override
    public Boolean comparison(Comparison<?> predicate, Boolean left, Boolean right) {
      return left || right;
    }

    @Override
    public Boolean set(SetPredicate<?> predicate, Boolean child) {
      return child;
    }

    @Override
    public Boolean literal(Literal<?> literal) {
      return false;
    }

    @Override
    public Boolean apply(Apply<?> apply, List<Boolean> arguments) {
      return arguments.contains(true);
    }
  }

  private static class IsDeterministic extends ExpressionVisitor<Boolean> {
    @Override
    public Boolean alwaysTrue() {
      return true;
    }

    @Override
    public Boolean alwaysFalse() {
      return true;
    }

    @Override
    public Boolean not(Not<?> predicate, Boolean result) {
      return result;
    }

    @Override
    public Boolean and(And<?> predicate, Boolean left, Boolean right) {
      return left && right;
    }

    @Override
    public Boolean or(Or<?> predicate, Boolean left, Boolean right) {
      return left && right;
    }

    @Override
    public Boolean unary(UnaryPredicate<?> predicate, Boolean child) {
      return child;
    }

    @Override
    public Boolean comparison(Comparison<?> predicate, Boolean left, Boolean right) {
      return left && right;
    }

    @Override
    public Boolean set(SetPredicate<?> predicate, Boolean child) {
      return child;
    }

    @Override
    public Boolean literal(Literal<?> literal) {
      return true;
    }

    @Override
    public Boolean boundReference(BoundReference<?> reference) {
      return true;
    }

    @Override
    public Boolean boundApply(BoundApply<?> apply, List<Boolean> arguments) {
      return apply.boundFunction().isDeterministic() && !arguments.contains(false);
    }
  }

  private static class Unbind extends ExpressionVisitor<UnboundExpression> {
    @Override
    public UnboundExpression alwaysTrue() {
      return True.INSTANCE;
    }

    @Override
    public UnboundExpression alwaysFalse() {
      return False.INSTANCE;
    }

    @Override
    public UnboundExpression not(Not<?> predicate, UnboundExpression child) {
      return new UnboundNot((UnboundPredicate) child);
    }

    @Override
    public UnboundExpression and(
        And<?> predicate, UnboundExpression left, UnboundExpression right) {
      return new UnboundAnd((UnboundPredicate) left, (UnboundPredicate) right);
    }

    @Override
    public UnboundExpression or(Or<?> predicate, UnboundExpression left, UnboundExpression right) {
      return new UnboundOr((UnboundPredicate) left, (UnboundPredicate) right);
    }

    @Override
    public UnboundExpression unary(UnaryPredicate<?> predicate, UnboundExpression child) {
      return new UnboundUnaryPredicate(predicate.op(), (UnboundValueExpression) child);
    }

    @Override
    public UnboundExpression comparison(
        Comparison<?> predicate, UnboundExpression left, UnboundExpression right) {
      return new UnboundComparison(
          predicate.op(), (UnboundValueExpression) left, (UnboundValueExpression) right);
    }

    @Override
    public UnboundExpression set(SetPredicate<?> predicate, UnboundExpression child) {
      return new UnboundSetPredicate(
          predicate.op(), (UnboundValueExpression) child, predicate.values());
    }

    @Override
    public UnboundExpression literal(Literal<?> literal) {
      return literal;
    }

    @Override
    public UnboundExpression boundReference(BoundReference<?> reference) {
      return new IdReference(reference.id());
    }

    @Override
    public UnboundExpression boundApply(BoundApply<?> apply, List<UnboundExpression> arguments) {
      return new UnboundApply(apply.function(), arguments);
    }
  }
}
