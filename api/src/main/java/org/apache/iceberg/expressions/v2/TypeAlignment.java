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

import java.math.BigDecimal;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.expressions.v2.Expression.Operation;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.TypeUtil;
import org.apache.iceberg.types.Types;

/** Type alignment for comparisons and function branches, using exact conversions and promotion. */
final class TypeAlignment {
  private TypeAlignment() {}

  /** Runtime value conversions used to align non-literal operands to the aligned type. */
  enum Promote {
    NONE {
      @Override
      Object apply(Object value) {
        return value;
      }
    },
    INT_TO_LONG {
      @Override
      Object apply(Object value) {
        return value == null ? null : ((Integer) value).longValue();
      }
    },
    INT_TO_DOUBLE {
      @Override
      Object apply(Object value) {
        return value == null ? null : ((Integer) value).doubleValue();
      }
    },
    FLOAT_TO_DOUBLE {
      @Override
      Object apply(Object value) {
        return value == null ? null : ((Float) value).doubleValue();
      }
    },
    INT_TO_DECIMAL {
      @Override
      Object apply(Object value) {
        return value == null ? null : BigDecimal.valueOf(((Integer) value).longValue());
      }
    },
    LONG_TO_DECIMAL {
      @Override
      Object apply(Object value) {
        return value == null ? null : BigDecimal.valueOf((Long) value);
      }
    };

    abstract Object apply(Object value);
  }

  /** The aligned type of two operands with the conversion to apply to each operand. */
  static final class Aligned {
    private final Type type;
    private final BoundExpression left;
    private final BoundExpression right;
    private final Promote leftPromote;
    private final Promote rightPromote;

    Aligned(
        Type type,
        BoundExpression left,
        BoundExpression right,
        Promote leftPromote,
        Promote rightPromote) {
      this.type = type;
      this.left = left;
      this.right = right;
      this.leftPromote = leftPromote;
      this.rightPromote = rightPromote;
    }

    Type type() {
      return type;
    }

    BoundExpression left() {
      return left;
    }

    BoundExpression right() {
      return right;
    }

    Promote leftPromote() {
      return leftPromote;
    }

    Promote rightPromote() {
      return rightPromote;
    }
  }

  /**
   * Aligns the operands of a comparison, converting literal operands exactly when possible.
   *
   * @param predicate the unbound comparison, used in error messages
   * @param left the bound left operand
   * @param right the bound right operand
   * @return the aligned operands and type
   * @throws ValidationException if the operands are not primitive, cannot be aligned, or cannot be
   *     compared
   */
  static Aligned comparison(
      Comparison<?> predicate, BoundValueExpression<?> left, BoundValueExpression<?> right) {
    Type leftType = left.type();
    Type rightType = right.type();
    ValidationException.check(
        leftType.isPrimitiveType() && rightType.isPrimitiveType(),
        "Cannot bind %s: comparisons require primitive values, got %s and %s",
        predicate,
        leftType,
        rightType);

    if (predicate.op() == Operation.STARTS_WITH || predicate.op() == Operation.NOT_STARTS_WITH) {
      ValidationException.check(
          leftType.typeId() == Type.TypeID.STRING && rightType.typeId() == Type.TypeID.STRING,
          "Cannot bind %s: starts with requires strings, got %s and %s",
          predicate,
          leftType,
          rightType);
    }

    Aligned aligned = alignOperands(left, right);
    ValidationException.check(
        aligned != null, "Cannot bind %s: cannot align %s and %s", predicate, leftType, rightType);
    ValidationException.check(
        SpecComparators.isOrderable(aligned.type()),
        "Cannot bind %s: cannot compare %s values",
        predicate,
        aligned.type());
    return aligned;
  }

  /**
   * Aligns the value branches of a function to a result type.
   *
   * <p>A literal branch is converted exactly to the type of the other branch; otherwise one branch
   * type must be promotable to the other, and the result is the wider type.
   *
   * @param function the function reference, used in error messages
   * @param whenTrue the bound true branch
   * @param whenFalse the bound false branch
   * @return the aligned branches and result type
   * @throws ValidationException if the branch types cannot be aligned
   */
  static Aligned branches(
      FunctionReference function, BoundExpression whenTrue, BoundExpression whenFalse) {
    Type trueType = whenTrue.type();
    Type falseType = whenFalse.type();
    if (trueType.equals(falseType)) {
      return new Aligned(trueType, whenTrue, whenFalse, Promote.NONE, Promote.NONE);
    }

    Aligned converted = convertLiteral(whenTrue, whenFalse);
    if (converted != null) {
      return converted;
    }

    if (isPromotionAllowed(trueType, falseType)) {
      return new Aligned(
          falseType, whenTrue, whenFalse, promoteFor(trueType, falseType), Promote.NONE);
    } else if (isPromotionAllowed(falseType, trueType)) {
      return new Aligned(
          trueType, whenTrue, whenFalse, Promote.NONE, promoteFor(falseType, trueType));
    }

    throw new ValidationException(
        "Invalid branches for %s: cannot align %s and %s", function, trueType, falseType);
  }

  /**
   * Converts a set value to the type of the set's child.
   *
   * <p>A value that does not convert exactly is returned as is when the comparison of the child
   * with the value would align by promotion. Such a value has no exact representation in the child
   * type, so it cannot equal any child value.
   *
   * @param predicate the unbound set predicate, used in error messages
   * @param childType the type of the bound child
   * @param value a set value
   * @return the value converted to the child type, or the value itself if it cannot match
   * @throws ValidationException if the value cannot be compared with the child
   */
  static Literal<?> setValue(
      SetPredicate<?> predicate, Type.PrimitiveType childType, Literal<?> value) {
    Literal<?> converted = value.to(childType);
    if (converted != null) {
      return converted;
    }

    ValidationException.check(
        promotionTarget(childType, value.type()) != null,
        "Cannot bind %s: cannot align %s and %s",
        predicate,
        childType,
        value.type());
    return value;
  }

  private static Aligned alignOperands(BoundExpression left, BoundExpression right) {
    Type leftType = left.type();
    Type rightType = right.type();
    if (leftType.equals(rightType)) {
      return new Aligned(leftType, left, right, Promote.NONE, Promote.NONE);
    }

    Aligned converted = convertLiteral(left, right);
    if (converted != null) {
      return converted;
    }

    Type target = promotionTarget(leftType, rightType);
    if (target != null) {
      return new Aligned(
          target, left, right, promoteFor(leftType, target), promoteFor(rightType, target));
    }

    return null;
  }

  private static Aligned convertLiteral(BoundExpression left, BoundExpression right) {
    Type leftType = left.type();
    Type rightType = right.type();
    if (right instanceof Literal<?> literal && leftType.isPrimitiveType()) {
      Literal<?> converted = literal.to(leftType.asPrimitiveType());
      if (converted != null) {
        return new Aligned(leftType, left, converted, Promote.NONE, Promote.NONE);
      }
    }

    if (left instanceof Literal<?> literal && rightType.isPrimitiveType()) {
      Literal<?> converted = literal.to(rightType.asPrimitiveType());
      if (converted != null) {
        return new Aligned(rightType, converted, right, Promote.NONE, Promote.NONE);
      }
    }

    return null;
  }

  private static boolean isPromotionAllowed(Type from, Type to) {
    return to.isPrimitiveType() && TypeUtil.isPromotionAllowed(from, to.asPrimitiveType());
  }

  private static Type promotionTarget(Type leftType, Type rightType) {
    Type.TypeID rightId = rightType.typeId();
    return switch (leftType.typeId()) {
      case INTEGER ->
          switch (rightId) {
            case LONG, DECIMAL -> rightType;
            case FLOAT, DOUBLE -> Types.DoubleType.get();
            default -> null;
          };
      case LONG ->
          switch (rightId) {
            case INTEGER -> leftType;
            case DECIMAL -> rightType;
            default -> null;
          };
      case FLOAT ->
          switch (rightId) {
            case DOUBLE -> rightType;
            case INTEGER -> Types.DoubleType.get();
            default -> null;
          };
      case DOUBLE ->
          rightId == Type.TypeID.INTEGER || rightId == Type.TypeID.FLOAT ? leftType : null;
      case DECIMAL ->
          rightId == Type.TypeID.DECIMAL
                  || rightId == Type.TypeID.INTEGER
                  || rightId == Type.TypeID.LONG
              ? leftType
              : null;
      default -> null;
    };
  }

  private static Promote promoteFor(Type from, Type to) {
    if (from.equals(to)) {
      return Promote.NONE;
    }

    return switch (from.typeId()) {
      case INTEGER ->
          switch (to.typeId()) {
            case LONG -> Promote.INT_TO_LONG;
            case DOUBLE -> Promote.INT_TO_DOUBLE;
            case DECIMAL -> Promote.INT_TO_DECIMAL;
            default -> Promote.NONE;
          };
      case LONG -> to.typeId() == Type.TypeID.DECIMAL ? Promote.LONG_TO_DECIMAL : Promote.NONE;
      case FLOAT -> to.typeId() == Type.TypeID.DOUBLE ? Promote.FLOAT_TO_DOUBLE : Promote.NONE;
      default -> Promote.NONE;
    };
  }
}
