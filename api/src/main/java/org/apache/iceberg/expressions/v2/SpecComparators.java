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
import java.nio.ByteBuffer;
import java.util.Comparator;
import java.util.UUID;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.types.Comparators;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.util.NaNUtil;

/** Comparators for the ordering rules of the expressions spec. */
final class SpecComparators {
  private static final Comparator<Object> BOOLEANS =
      (left, right) -> Boolean.compare((Boolean) left, (Boolean) right);

  private static final Comparator<Object> SIGNED_INTS =
      (left, right) -> Integer.compare((Integer) left, (Integer) right);

  private static final Comparator<Object> SIGNED_LONGS =
      (left, right) -> Long.compare((Long) left, (Long) right);

  // IEEE 754 order for non-NaN values; -0.0 and 0.0 compare equal
  private static final Comparator<Object> FLOATING_POINT =
      (left, right) -> {
        double leftValue = ((Number) left).doubleValue();
        double rightValue = ((Number) right).doubleValue();
        if (leftValue < rightValue) {
          return -1;
        } else if (leftValue > rightValue) {
          return 1;
        }

        return 0;
      };

  // IEEE 754 total order for non-NaN values; -0.0 is less than 0.0
  private static final Comparator<Object> FLOATING_POINT_TOTAL_ORDER =
      (left, right) ->
          Double.compare(((Number) left).doubleValue(), ((Number) right).doubleValue());

  private static final Comparator<Object> DECIMALS =
      (left, right) -> ((BigDecimal) left).compareTo((BigDecimal) right);

  private static final Comparator<Object> STRINGS =
      (left, right) ->
          Comparators.charSequences().compare((CharSequence) left, (CharSequence) right);

  private static final Comparator<Object> UNSIGNED_UUID =
      (left, right) -> {
        UUID leftUuid = (UUID) left;
        UUID rightUuid = (UUID) right;
        int cmp =
            Long.compareUnsigned(
                leftUuid.getMostSignificantBits(), rightUuid.getMostSignificantBits());
        if (cmp != 0) {
          return cmp;
        }

        return Long.compareUnsigned(
            leftUuid.getLeastSignificantBits(), rightUuid.getLeastSignificantBits());
      };

  private static final Comparator<Object> UNSIGNED_BYTES =
      (left, right) -> Comparators.unsignedBytes().compare((ByteBuffer) left, (ByteBuffer) right);

  private SpecComparators() {}

  /**
   * Returns the comparator for non-null, non-NaN values of the given type.
   *
   * @param type a primitive type
   * @return a comparator for values in the type's internal representation
   * @throws ValidationException if the type cannot be ordered
   */
  static Comparator<Object> forType(Type type) {
    Comparator<Object> comparator = comparatorFor(type);
    ValidationException.check(comparator != null, "Cannot compare %s values", type);
    return comparator;
  }

  /**
   * Returns the comparator for the total order of the given type, in which -0.0 is less than 0.0.
   *
   * @param type a primitive type
   * @return a comparator for values in the type's internal representation
   * @throws ValidationException if the type cannot be ordered
   */
  static Comparator<Object> totalOrder(Type type) {
    return switch (type.typeId()) {
      case FLOAT, DOUBLE -> FLOATING_POINT_TOTAL_ORDER;
      default -> forType(type);
    };
  }

  /** Returns whether values of the given type can be compared. */
  static boolean isOrderable(Type type) {
    return comparatorFor(type) != null;
  }

  private static Comparator<Object> comparatorFor(Type type) {
    return switch (type.typeId()) {
      case BOOLEAN -> BOOLEANS;
      case INTEGER, DATE -> SIGNED_INTS;
      case LONG, TIME, TIMESTAMP, TIMESTAMP_NANO -> SIGNED_LONGS;
      case FLOAT, DOUBLE -> FLOATING_POINT;
      case DECIMAL -> DECIMALS;
      case STRING -> STRINGS;
      case UUID -> UNSIGNED_UUID;
      case FIXED, BINARY -> UNSIGNED_BYTES;
      default -> null;
    };
  }

  /** Returns whether two values are equal under the null-safe and NaN-safe rules of the spec. */
  static boolean isEqual(Comparator<Object> comparator, Object left, Object right) {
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

  /** Returns whether the left value orders before the right under the rules of the spec. */
  static boolean isLess(Comparator<Object> comparator, Object left, Object right) {
    if (left == null || right == null || NaNUtil.isNaN(left) || NaNUtil.isNaN(right)) {
      return false;
    }

    return comparator.compare(left, right) < 0;
  }

  /** Returns whether the prefix is a prefix of the value. */
  static boolean startsWith(Object value, Object prefix) {
    if (value == null || prefix == null) {
      return false;
    }

    CharSequence str = (CharSequence) value;
    CharSequence pre = (CharSequence) prefix;
    if (pre.length() > str.length()) {
      return false;
    }

    for (int i = 0; i < pre.length(); i += 1) {
      if (str.charAt(i) != pre.charAt(i)) {
        return false;
      }
    }

    return true;
  }
}
