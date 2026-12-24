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

import java.io.Serializable;
import java.util.Comparator;
import java.util.Objects;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.expressions.v2.Expression.Operation;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.types.Type;

/** A bound predicate that compares two value expressions. */
final class BoundComparison
    implements Comparison<BoundValueExpression<?>>, BoundPredicate, Serializable {
  private static final long serialVersionUID = 1L;

  private final Operation op;
  private final BoundValueExpression<?> left;
  private final BoundValueExpression<?> right;
  private final Type alignedType;
  private final TypeAlignment.Promote leftPromote;
  private final TypeAlignment.Promote rightPromote;

  BoundComparison(
      Operation op,
      BoundValueExpression<?> left,
      BoundValueExpression<?> right,
      Type alignedType,
      TypeAlignment.Promote leftPromote,
      TypeAlignment.Promote rightPromote) {
    Preconditions.checkArgument(
        Operations.isComparison(op), "Invalid operation for a comparison: %s", op);
    Preconditions.checkArgument(left != null, "Invalid %s left operand: null", op);
    Preconditions.checkArgument(right != null, "Invalid %s right operand: null", op);
    this.op = op;
    this.left = left;
    this.right = right;
    this.alignedType = alignedType;
    this.leftPromote = leftPromote;
    this.rightPromote = rightPromote;
  }

  @Override
  public Operation op() {
    return op;
  }

  @Override
  public BoundValueExpression<?> left() {
    return left;
  }

  @Override
  public BoundValueExpression<?> right() {
    return right;
  }

  @Override
  public BoundPredicate negate() {
    if (op == Operation.LT
        || op == Operation.LT_EQ
        || op == Operation.GT
        || op == Operation.GT_EQ) {
      return new BoundNot(this);
    }

    return new BoundComparison(
        Operations.negate(op), left, right, alignedType, leftPromote, rightPromote);
  }

  @Override
  public boolean test(StructLike row) {
    Comparator<Object> comparator = SpecComparators.forType(alignedType);
    Object leftValue = leftPromote.apply(left.eval(row));
    Object rightValue = rightPromote.apply(right.eval(row));
    return switch (op) {
      case EQ -> SpecComparators.isEqual(comparator, leftValue, rightValue);
      case NOT_EQ -> !SpecComparators.isEqual(comparator, leftValue, rightValue);
      case LT -> SpecComparators.isLess(comparator, leftValue, rightValue);
      case GT -> SpecComparators.isLess(comparator, rightValue, leftValue);
      case LT_EQ ->
          SpecComparators.isEqual(comparator, leftValue, rightValue)
              || SpecComparators.isLess(comparator, leftValue, rightValue);
      case GT_EQ ->
          SpecComparators.isEqual(comparator, leftValue, rightValue)
              || SpecComparators.isLess(comparator, rightValue, leftValue);
      case STARTS_WITH -> SpecComparators.startsWith(leftValue, rightValue);
      case NOT_STARTS_WITH -> !SpecComparators.startsWith(leftValue, rightValue);
      default -> throw new IllegalStateException("Invalid comparison operation: " + op);
    };
  }

  @Override
  public boolean equals(Object other) {
    if (this == other) {
      return true;
    } else if (!(other instanceof BoundComparison)) {
      return false;
    }

    BoundComparison that = (BoundComparison) other;
    return op == that.op && left.equals(that.left) && right.equals(that.right);
  }

  @Override
  public int hashCode() {
    return Objects.hash(op, left, right);
  }

  @Override
  public String toString() {
    return switch (op) {
      case STARTS_WITH -> left + " starts with " + right;
      case NOT_STARTS_WITH -> left + " not starts with " + right;
      default -> left + " " + UnboundComparison.operator(op) + " " + right;
    };
  }
}
