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

import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.util.NaNUtil;

public class BoundUnaryPredicate<T> extends BoundPredicate<T>
    implements UnaryExpression<ValueExpression> {
  BoundUnaryPredicate(Operation op, BoundValueExpression<T> child) {
    super(op, child);
    Preconditions.checkNotNull(child, "Child expression cannot be null");
  }

  @Override
  public BooleanExpression negate() {
    return new BoundUnaryPredicate<>(op().negate(), child());
  }

  @Override
  public boolean isUnaryPredicate() {
    return true;
  }

  @Override
  public BoundValueExpression<T> child() {
    return super.child();
  }

  @Override
  public BoundUnaryPredicate<T> asUnaryPredicate() {
    return this;
  }

  @Override
  public boolean test(T value) {
    switch (op()) {
      case IS_NULL:
        return value == null;
      case NOT_NULL:
        return value != null;
      case IS_NAN:
        return NaNUtil.isNaN(value);
      case NOT_NAN:
        return !NaNUtil.isNaN(value);
      default:
        throw new IllegalStateException("Invalid operation for BoundUnaryPredicate: " + op());
    }
  }

  @Override
  public boolean isEquivalentTo(Expression other) {
    if (op() == other.op()) {
      return child().isEquivalentTo(((BoundUnaryPredicate<?>) other).child());
    }

    return false;
  }

  @Override
  public String toString() {
    switch (op()) {
      case IS_NULL:
        return "is_null(" + child() + ")";
      case NOT_NULL:
        return "not_null(" + child() + ")";
      case IS_NAN:
        return "is_nan(" + child() + ")";
      case NOT_NAN:
        return "not_nan(" + child() + ")";
      default:
        return "Invalid unary predicate: operation = " + op();
    }
  }
}
