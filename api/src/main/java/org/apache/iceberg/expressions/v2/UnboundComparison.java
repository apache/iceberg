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
import java.util.Objects;
import org.apache.iceberg.expressions.v2.Expression.Operation;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;

/** An unbound predicate that compares two value expressions. */
final class UnboundComparison
    implements Comparison<UnboundValueExpression>, UnboundPredicate, Serializable {
  private static final long serialVersionUID = 1L;

  private final Operation op;
  private final UnboundValueExpression left;
  private final UnboundValueExpression right;

  UnboundComparison(Operation op, UnboundValueExpression left, UnboundValueExpression right) {
    Preconditions.checkArgument(
        Operations.isComparison(op), "Invalid operation for a comparison: %s", op);
    Preconditions.checkArgument(left != null, "Invalid %s left operand: null", op);
    Preconditions.checkArgument(right != null, "Invalid %s right operand: null", op);
    Operations.checkNotNaN(op, left);
    Operations.checkNotNaN(op, right);
    this.op = op;
    this.left = left;
    this.right = right;
  }

  @Override
  public Operation op() {
    return op;
  }

  @Override
  public UnboundValueExpression left() {
    return left;
  }

  @Override
  public UnboundValueExpression right() {
    return right;
  }

  @Override
  public UnboundPredicate negate() {
    if (op == Operation.LT
        || op == Operation.LT_EQ
        || op == Operation.GT
        || op == Operation.GT_EQ) {
      return new UnboundNot(this);
    }

    return new UnboundComparison(Operations.negate(op), left, right);
  }

  @Override
  public BoundPredicate bind(Binder binder) {
    BoundValueExpression<?> boundLeft = left.bind(binder);
    BoundValueExpression<?> boundRight = right.bind(binder);
    TypeAlignment.Aligned aligned = TypeAlignment.comparison(this, boundLeft, boundRight);
    return new BoundComparison(
        op,
        (BoundValueExpression<?>) aligned.left(),
        (BoundValueExpression<?>) aligned.right(),
        aligned.type(),
        aligned.leftPromote(),
        aligned.rightPromote());
  }

  @Override
  public boolean equals(Object other) {
    if (this == other) {
      return true;
    } else if (!(other instanceof UnboundComparison)) {
      return false;
    }

    UnboundComparison that = (UnboundComparison) other;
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
      default -> left + " " + operator(op) + " " + right;
    };
  }

  static String operator(Operation op) {
    return switch (op) {
      case EQ -> "=";
      case NOT_EQ -> "!=";
      case LT -> "<";
      case LT_EQ -> "<=";
      case GT -> ">";
      case GT_EQ -> ">=";
      default -> op.toString();
    };
  }
}
