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

import org.apache.iceberg.Schema;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;

/**
 * A comparison of two value expressions, such as {@code a < b}.
 *
 * <p>Operands are unbound value expressions or literals.
 */
class UnboundComparison implements BooleanExpression, Unbound<Boolean, BooleanExpression> {
  private final Operation op;
  private final ValueExpression left;
  private final ValueExpression right;

  UnboundComparison(Operation op, ValueExpression left, ValueExpression right) {
    Preconditions.checkArgument(
        SpecComparisons.isComparison(op), "Invalid comparison operation: %s", op);
    this.op = op;
    this.left = checkOperand("left", left);
    this.right = checkOperand("right", right);
  }

  private static ValueExpression checkOperand(String side, ValueExpression operand) {
    Preconditions.checkArgument(operand != null, "Invalid %s expression: null", side);
    Preconditions.checkArgument(
        operand instanceof Literal || !(operand instanceof Bound),
        "Invalid %s expression, already bound: %s",
        side,
        operand);
    Preconditions.checkArgument(
        operand instanceof Literal || operand instanceof UnboundValueExpression,
        "Invalid %s expression, not a literal or unbound value expression: %s",
        side,
        operand);
    return operand;
  }

  @Override
  public Operation op() {
    return op;
  }

  ValueExpression left() {
    return left;
  }

  ValueExpression right() {
    return right;
  }

  @Override
  public BooleanExpression bind(
      Schema schema, boolean caseSensitive, FunctionBinder functionBinder) {
    Preconditions.checkNotNull(functionBinder, "Function binder cannot be null");
    BoundValueExpression<?> boundLeft = bindOperand(left, schema, caseSensitive, functionBinder);
    BoundValueExpression<?> boundRight = bindOperand(right, schema, caseSensitive, functionBinder);
    if (op != Operation.STARTS_WITH
        && op != Operation.NOT_STARTS_WITH
        && SpecComparisons.commonType(boundLeft.type(), boundRight.type()) == null) {
      if (boundRight instanceof Literal<?> rightLiteral) {
        try {
          boundRight = SpecConversions.convertExactly(rightLiteral, boundLeft.type());
        } catch (ValidationException e) {
          if (!(boundLeft instanceof Literal<?> leftLiteral)) {
            throw e;
          }

          try {
            boundLeft = SpecConversions.convertExactly(leftLiteral, boundRight.type());
          } catch (ValidationException unused) {
            throw e;
          }
        }
      }
    }

    return new BoundComparison(op, boundLeft, boundRight);
  }

  private static BoundValueExpression<?> bindOperand(
      ValueExpression operand,
      Schema schema,
      boolean caseSensitive,
      FunctionBinder functionBinder) {
    if (operand instanceof UnboundValueExpression<?, ?> unbound) {
      return unbound.bind(schema, caseSensitive, functionBinder);
    }

    return (Literal<?>) operand;
  }

  @Override
  public String toString() {
    return left + " " + SpecComparisons.symbol(op) + " " + right;
  }
}
