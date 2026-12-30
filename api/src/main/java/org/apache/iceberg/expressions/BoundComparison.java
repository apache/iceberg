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

import java.util.Comparator;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.types.Type;

/**
 * A comparison of two bound value expressions, such as {@code a < b}.
 *
 * <p>Evaluation follows the null and NaN rules of the expressions spec. When the operand types
 * differ, the narrower operand is promoted to the wider type first.
 */
class BoundComparison implements BooleanExpression, Bound<Boolean> {
  private final Operation op;
  private final BoundValueExpression<?> left;
  private final BoundValueExpression<?> right;
  private final Type leftType;
  private final Type rightType;
  private final Type type;
  private transient Comparator<Object> comparator;

  BoundComparison(Operation op, BoundValueExpression<?> left, BoundValueExpression<?> right) {
    Preconditions.checkArgument(
        SpecComparisons.isComparison(op), "Invalid comparison operation: %s", op);
    Preconditions.checkArgument(left != null, "Invalid left expression: null");
    Preconditions.checkArgument(right != null, "Invalid right expression: null");
    this.op = op;
    this.left = left;
    this.right = right;
    this.leftType = left.type();
    this.rightType = right.type();
    this.type = alignedType(op, leftType, rightType);
    this.comparator = comparator(leftType, rightType, type);
  }

  private static Type alignedType(Operation op, Type leftType, Type rightType) {
    if (op == Operation.STARTS_WITH || op == Operation.NOT_STARTS_WITH) {
      ValidationException.check(
          leftType.typeId() == Type.TypeID.STRING && rightType.typeId() == Type.TypeID.STRING,
          "Operation %s requires string operands, but found %s and %s",
          op,
          leftType,
          rightType);
      return leftType;
    }

    Type common = SpecComparisons.commonType(leftType, rightType);
    ValidationException.check(
        common != null && common.isPrimitiveType(),
        "Cannot compare %s and %s",
        leftType,
        rightType);
    return common;
  }

  private static Comparator<Object> comparator(Type leftType, Type rightType, Type type) {
    try {
      return SpecComparisons.comparator(type);
    } catch (UnsupportedOperationException e) {
      throw new ValidationException(
          e, "Cannot compare %s and %s: no order is defined for %s", leftType, rightType, type);
    }
  }

  @Override
  public Operation op() {
    return op;
  }

  BoundValueExpression<?> left() {
    return left;
  }

  BoundValueExpression<?> right() {
    return right;
  }

  /**
   * Compares the two operands for a row.
   *
   * @param struct a struct of incoming data
   * @return the result of the comparison, true or false
   */
  @Override
  public Boolean eval(StructLike struct) {
    return eval(left.eval(struct), right.eval(struct));
  }

  boolean eval(Object leftValue, Object rightValue) {
    Object promotedLeft = SpecComparisons.promote(leftType, type, leftValue);
    Object promotedRight = SpecComparisons.promote(rightType, type, rightValue);
    return SpecComparisons.compare(op, comparator(), promotedLeft, promotedRight);
  }

  private Comparator<Object> comparator() {
    if (comparator == null) {
      // the comparator is not serialized
      this.comparator = SpecComparisons.comparator(type);
    }

    return comparator;
  }

  @Override
  public BoundReference<?> ref() {
    throw new UnsupportedOperationException("Comparison has no single reference: " + this);
  }

  @Override
  public boolean isEquivalentTo(Expression other) {
    if (!(other instanceof BoundComparison that) || op != that.op) {
      return false;
    }

    boolean sameOrder = left.isEquivalentTo(that.left) && right.isEquivalentTo(that.right);
    boolean swapped =
        (op == Operation.EQ || op == Operation.NOT_EQ)
            && left.isEquivalentTo(that.right)
            && right.isEquivalentTo(that.left);
    return sameOrder || swapped;
  }

  @Override
  public String toString() {
    return left + " " + SpecComparisons.symbol(op) + " " + right;
  }
}
