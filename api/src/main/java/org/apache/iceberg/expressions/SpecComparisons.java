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
import java.util.UUID;
import org.apache.iceberg.expressions.Expression.Operation;
import org.apache.iceberg.types.Comparators;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.TypeUtil;
import org.apache.iceberg.util.NaNUtil;

/** Comparison semantics of the expressions spec, shared by bound comparisons and evaluators. */
class SpecComparisons {
  private static final Comparator<Object> IEEE_ORDER =
      (left, right) -> compareIeee(((Number) left).doubleValue(), ((Number) right).doubleValue());
  private static final Comparator<Object> UNSIGNED_UUID_ORDER =
      (left, right) -> compareUnsigned((UUID) left, (UUID) right);
  private static final Double NEGATIVE_ZERO_DOUBLE = -0.0d;
  private static final Float NEGATIVE_ZERO_FLOAT = -0.0f;

  private SpecComparisons() {}

  static boolean isComparison(Operation op) {
    return switch (op) {
      case LT, LT_EQ, GT, GT_EQ, EQ, NOT_EQ, STARTS_WITH, NOT_STARTS_WITH -> true;
      default -> false;
    };
  }

  static String symbol(Operation op) {
    return switch (op) {
      case LT -> "<";
      case LT_EQ -> "<=";
      case GT -> ">";
      case GT_EQ -> ">=";
      case EQ -> "==";
      case NOT_EQ -> "!=";
      case STARTS_WITH -> "startsWith";
      case NOT_STARTS_WITH -> "notStartsWith";
      default -> throw new IllegalArgumentException("Not a comparison operation: " + op);
    };
  }

  /**
   * Returns the type that both operands are promoted to, or null if the types cannot be aligned.
   */
  static Type commonType(Type left, Type right) {
    if (left.equals(right)) {
      return left;
    } else if (right.isPrimitiveType()
        && TypeUtil.isPromotionAllowed(left, right.asPrimitiveType())) {
      return right;
    } else if (left.isPrimitiveType()
        && TypeUtil.isPromotionAllowed(right, left.asPrimitiveType())) {
      return left;
    }

    return null;
  }

  /**
   * Promotes a value of type {@code from} to type {@code to}.
   *
   * <p>Callers must pass a pair of types returned by {@link #commonType(Type, Type)}.
   *
   * @throws IllegalStateException if {@code from} cannot be promoted to {@code to}
   */
  static Object promote(Type from, Type to, Object value) {
    if (from.equals(to)) {
      return value;
    } else if (from.typeId() == Type.TypeID.INTEGER && to.typeId() == Type.TypeID.LONG) {
      return value != null ? ((Integer) value).longValue() : null;
    } else if (from.typeId() == Type.TypeID.FLOAT && to.typeId() == Type.TypeID.DOUBLE) {
      return value != null ? ((Float) value).doubleValue() : null;
    } else if (from.typeId() == Type.TypeID.DECIMAL
        && TypeUtil.isPromotionAllowed(from, to.asPrimitiveType())) {
      return value;
    }

    throw new IllegalStateException("Cannot promote " + from + " to " + to);
  }

  /**
   * Returns the order the spec defines for values of a primitive type.
   *
   * <p>Floating point values use IEEE order, where -0.0 and 0.0 are equal, and UUIDs use unsigned
   * order. The returned comparator does not handle null or NaN values.
   *
   * @throws UnsupportedOperationException if no order is defined for the type
   */
  @SuppressWarnings("unchecked")
  static Comparator<Object> comparator(Type type) {
    return switch (type.typeId()) {
      case FLOAT, DOUBLE -> IEEE_ORDER;
      case UUID -> UNSIGNED_UUID_ORDER;
      default -> (Comparator<Object>) Comparators.forType(type.asPrimitiveType());
    };
  }

  /**
   * Evaluates a comparison of two values that have already been promoted to the same type.
   *
   * <p>Null values, and NaN values for floating point types, are handled as the spec requires for
   * comparisons, so the result is always true or false.
   *
   * @param op a comparison operation
   * @param comparator the order of the values, from {@link #comparator(Type)}
   * @param left the left value
   * @param right the right value
   * @return the result of the comparison
   */
  static boolean compare(Operation op, Comparator<Object> comparator, Object left, Object right) {
    return switch (op) {
      case EQ -> isEqual(comparator, left, right);
      case NOT_EQ -> !isEqual(comparator, left, right);
      case LT -> isOrdered(left, right) && comparator.compare(left, right) < 0;
      case LT_EQ ->
          isEqual(comparator, left, right)
              || (isOrdered(left, right) && comparator.compare(left, right) < 0);
      case GT -> isOrdered(left, right) && comparator.compare(left, right) > 0;
      case GT_EQ ->
          isEqual(comparator, left, right)
              || (isOrdered(left, right) && comparator.compare(left, right) > 0);
      case STARTS_WITH -> startsWith(left, right);
      case NOT_STARTS_WITH -> !startsWith(left, right);
      default -> throw new IllegalArgumentException("Not a comparison operation: " + op);
    };
  }

  /** Returns 0.0 for a floating point -0.0, which is equal to 0.0, and the value otherwise. */
  static Object positiveZero(Object value) {
    if (NEGATIVE_ZERO_DOUBLE.equals(value)) {
      return 0.0d;
    } else if (NEGATIVE_ZERO_FLOAT.equals(value)) {
      return 0.0f;
    }

    return value;
  }

  private static boolean isEqual(Comparator<Object> comparator, Object left, Object right) {
    if (left == null || right == null) {
      return left == null && right == null;
    }

    boolean leftIsNaN = NaNUtil.isNaN(left);
    boolean rightIsNaN = NaNUtil.isNaN(right);
    if (leftIsNaN || rightIsNaN) {
      return leftIsNaN && rightIsNaN;
    }

    return comparator.compare(left, right) == 0;
  }

  private static boolean isOrdered(Object left, Object right) {
    return left != null && right != null && !NaNUtil.isNaN(left) && !NaNUtil.isNaN(right);
  }

  private static boolean startsWith(Object left, Object right) {
    return left != null && right != null && left.toString().startsWith(right.toString());
  }

  // -0.0 and 0.0 compare as equal, unlike Double.compare
  private static int compareIeee(double left, double right) {
    return left < right ? -1 : left > right ? 1 : 0;
  }

  private static int compareUnsigned(UUID left, UUID right) {
    int cmp = Long.compareUnsigned(left.getMostSignificantBits(), right.getMostSignificantBits());
    if (cmp != 0) {
      return cmp;
    }

    return Long.compareUnsigned(left.getLeastSignificantBits(), right.getLeastSignificantBits());
  }
}
