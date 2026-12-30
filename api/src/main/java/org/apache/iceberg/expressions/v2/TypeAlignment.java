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
import java.util.EnumSet;
import java.util.List;
import java.util.Set;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.expressions.v2.Expression.Operation;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.TypeUtil;
import org.apache.iceberg.types.Types;

/**
 * Type alignment for comparisons, sets, and function branches, using exact conversions and
 * promotion.
 */
final class TypeAlignment {
  private static final int INT_DIGITS = 10;
  private static final int LONG_DIGITS = 19;
  private static final int MAX_DECIMAL_PRECISION = 38;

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

  /** The aligned type of a set's child and constants, with the constants converted to it. */
  static final class AlignedSet {
    private final Type type;
    private final Promote childPromote;
    private final List<Literal<?>> values;

    private AlignedSet(Type type, Promote childPromote, List<Literal<?>> values) {
      this.type = type;
      this.childPromote = childPromote;
      this.values = values;
    }

    Type type() {
      return type;
    }

    Promote childPromote() {
      return childPromote;
    }

    List<Literal<?>> values() {
      return values;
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
    if (aligned == null) {
      throw new ValidationException(
          "Cannot bind %s: cannot align %s and %s%s",
          predicate, leftType, rightType, temporalHint(left, right));
    }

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
        "Invalid branches for %s: cannot align %s and %s%s",
        function, trueType, falseType, temporalHint(whenTrue, whenFalse));
  }

  /**
   * Aligns the child of a set predicate and all of its constants to one type.
   *
   * <p>The aligned type is the child type when every constant converts to it exactly. Otherwise it
   * is the first promotion of the child, in the order long, decimal, double, to which every
   * constant converts exactly. A decimal promotion is wide enough for both the child's values and
   * the constants.
   *
   * @param predicate the unbound set predicate, used in error messages
   * @param childType the type of the bound child
   * @param values the set constants
   * @return the aligned type, the promotion of the child, and the constants of the aligned type
   * @throws ValidationException if a constant cannot be compared with the child, or if the
   *     constants do not convert exactly to one aligned type
   */
  static AlignedSet setValues(
      SetPredicate<?> predicate, Type.PrimitiveType childType, List<Literal<?>> values) {
    List<Literal<?>> converted = convertAll(values, childType);
    if (converted != null) {
      return new AlignedSet(childType, Promote.NONE, converted);
    }

    Literal<?> firstPromoted = null;
    Set<Type.TypeID> promotions = EnumSet.noneOf(Type.TypeID.class);
    for (Literal<?> value : values) {
      if (value.to(childType) == null) {
        Type target = promotionTarget(childType, value.type());
        if (target == null) {
          throw new ValidationException(
              "Cannot bind %s: cannot align %s and %s%s",
              predicate,
              childType,
              value.type(),
              isNumericLiteral(value) && isTemporal(childType) ? temporalHint(childType) : "");
        }

        promotions.add(target.typeId());
        if (firstPromoted == null) {
          firstPromoted = value;
        }
      }
    }

    List<Type.PrimitiveType> candidates = setPromotions(childType, values, promotions);
    for (Type.PrimitiveType candidate : candidates) {
      List<Literal<?>> convertedToCandidate = convertAll(values, candidate);
      if (convertedToCandidate != null) {
        return new AlignedSet(candidate, promoteFor(childType, candidate), convertedToCandidate);
      }
    }

    for (Type.PrimitiveType candidate : candidates) {
      if (firstPromoted.to(candidate) != null) {
        Literal<?> conflict = firstUnconvertible(values, candidate);
        throw new ValidationException(
            "Cannot bind %s: constants %s (%s) and %s (%s) have no common type with %s",
            predicate, firstPromoted, firstPromoted.type(), conflict, conflict.type(), childType);
      }
    }

    throw new ValidationException(
        "Cannot bind %s: cannot align %s and %s", predicate, childType, firstPromoted.type());
  }

  // a fixed order makes the aligned type independent of the order of the constants
  private static List<Type.PrimitiveType> setPromotions(
      Type.PrimitiveType childType, List<Literal<?>> values, Set<Type.TypeID> promotions) {
    List<Type.PrimitiveType> candidates = Lists.newArrayList();
    if (promotions.contains(Type.TypeID.LONG)) {
      candidates.add(Types.LongType.get());
    }

    if (promotions.contains(Type.TypeID.DECIMAL)) {
      Types.DecimalType decimal = decimalPromotion(childType, values);
      if (decimal != null) {
        candidates.add(decimal);
      }
    }

    if (promotions.contains(Type.TypeID.DOUBLE)) {
      candidates.add(Types.DoubleType.get());
    }

    return candidates;
  }

  // enough integer digits for the child's values and for every int, long, and decimal constant,
  // with the largest constant scale; a decimal child keeps its own scale
  private static Types.DecimalType decimalPromotion(
      Type.PrimitiveType childType, List<Literal<?>> values) {
    boolean fixedScale = childType.typeId() == Type.TypeID.DECIMAL;
    long scale;
    long integerDigits;
    if (fixedScale) {
      Types.DecimalType decimal = (Types.DecimalType) childType;
      scale = decimal.scale();
      integerDigits = (long) decimal.precision() - decimal.scale();
    } else {
      scale = 0;
      integerDigits = childType.typeId() == Type.TypeID.INTEGER ? INT_DIGITS : LONG_DIGITS;
    }

    for (Literal<?> value : values) {
      BigDecimal decimal = decimalValue(value);
      if (decimal != null) {
        integerDigits = Math.max(integerDigits, (long) decimal.precision() - decimal.scale());
        if (!fixedScale) {
          scale = Math.max(scale, decimal.scale());
        }
      }
    }

    long precision = integerDigits + scale;
    if (precision > MAX_DECIMAL_PRECISION) {
      return null;
    }

    return Types.DecimalType.of((int) precision, (int) scale);
  }

  private static BigDecimal decimalValue(Literal<?> value) {
    return switch (value.type().typeId()) {
      case INTEGER -> BigDecimal.valueOf((Integer) value.value());
      case LONG -> BigDecimal.valueOf((Long) value.value());
      case DECIMAL -> (BigDecimal) value.value();
      default -> null;
    };
  }

  private static List<Literal<?>> convertAll(List<Literal<?>> values, Type.PrimitiveType type) {
    List<Literal<?>> converted = Lists.newArrayListWithExpectedSize(values.size());
    for (Literal<?> value : values) {
      Literal<?> convertedValue = value.to(type);
      if (convertedValue == null) {
        return null;
      }

      converted.add(convertedValue);
    }

    return converted;
  }

  private static Literal<?> firstUnconvertible(List<Literal<?>> values, Type.PrimitiveType type) {
    for (Literal<?> value : values) {
      if (value.to(type) == null) {
        return value;
      }
    }

    return null;
  }

  private static String temporalHint(BoundExpression left, BoundExpression right) {
    if (isNumericLiteral(left) && isTemporal(right.type())) {
      return temporalHint(right.type());
    } else if (isNumericLiteral(right) && isTemporal(left.type())) {
      return temporalHint(left.type());
    }

    return "";
  }

  private static String temporalHint(Type temporalType) {
    return String.format(" (use an ISO-8601 string for %s values)", temporalType);
  }

  private static boolean isNumericLiteral(BoundExpression expr) {
    return expr instanceof Literal<?> literal && isNumeric(literal.type());
  }

  private static boolean isTemporal(Type type) {
    return switch (type.typeId()) {
      case DATE, TIME, TIMESTAMP, TIMESTAMP_NANO -> true;
      default -> false;
    };
  }

  private static boolean isNumeric(Type type) {
    return switch (type.typeId()) {
      case INTEGER, LONG, FLOAT, DOUBLE, DECIMAL -> true;
      default -> false;
    };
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
