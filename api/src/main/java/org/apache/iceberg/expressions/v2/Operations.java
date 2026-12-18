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

import java.util.Locale;
import org.apache.iceberg.expressions.v2.Expression.Operation;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.util.NaNUtil;

/** Helpers for working with expression operations. */
final class Operations {
  private Operations() {}

  /**
   * Returns the operation that is true exactly when the given operation is false.
   *
   * @param op a negatable predicate operation
   * @return the negated operation
   * @throws IllegalArgumentException if the operation cannot be negated
   */
  static Operation negate(Operation op) {
    return switch (op) {
      case IS_NULL -> Operation.NOT_NULL;
      case NOT_NULL -> Operation.IS_NULL;
      case IS_NAN -> Operation.NOT_NAN;
      case NOT_NAN -> Operation.IS_NAN;
      case EQ -> Operation.NOT_EQ;
      case NOT_EQ -> Operation.EQ;
      case STARTS_WITH -> Operation.NOT_STARTS_WITH;
      case NOT_STARTS_WITH -> Operation.STARTS_WITH;
      case IN -> Operation.NOT_IN;
      case NOT_IN -> Operation.IN;
      default -> throw new IllegalArgumentException("Operation cannot be negated: " + op);
    };
  }

  static boolean isUnary(Operation op) {
    return op == Operation.IS_NULL
        || op == Operation.NOT_NULL
        || op == Operation.IS_NAN
        || op == Operation.NOT_NAN;
  }

  static boolean isComparison(Operation op) {
    return op == Operation.EQ
        || op == Operation.NOT_EQ
        || op == Operation.LT
        || op == Operation.LT_EQ
        || op == Operation.GT
        || op == Operation.GT_EQ
        || op == Operation.STARTS_WITH
        || op == Operation.NOT_STARTS_WITH;
  }

  static boolean isSet(Operation op) {
    return op == Operation.IN || op == Operation.NOT_IN;
  }

  static void checkNotNaN(Operation op, Expression child) {
    Preconditions.checkArgument(
        !(child instanceof Literal<?> literal && NaNUtil.isNaN(literal.value())),
        "Invalid predicate %s: NaN literal is not allowed, use isNaN or notNaN",
        op);
  }

  static String predicateName(Operation op) {
    return switch (op) {
      case IS_NULL -> "is_null";
      case NOT_NULL -> "not_null";
      case IS_NAN -> "is_nan";
      case NOT_NAN -> "not_nan";
      case IN -> "in";
      case NOT_IN -> "not_in";
      default -> op.toString().toLowerCase(Locale.ROOT);
    };
  }
}
