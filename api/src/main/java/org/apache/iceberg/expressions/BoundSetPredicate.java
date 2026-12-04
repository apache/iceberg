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

import java.util.Set;
import org.apache.iceberg.relocated.com.google.common.base.Joiner;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;

public class BoundSetPredicate<T> extends BoundPredicate<T>
    implements UnaryExpression<ValueExpression> {
  private static final Joiner COMMA = Joiner.on(", ");
  private final Set<T> literalSet;

  BoundSetPredicate(Operation op, BoundValueExpression<T> child, Set<T> literals) {
    super(op, child);
    Preconditions.checkArgument(
        op == Operation.IN || op == Operation.NOT_IN,
        "%s predicate does not support a literal set",
        op);
    this.literalSet = literals;
  }

  @Override
  public BoundValueExpression<T> child() {
    return super.child();
  }

  @Override
  public BooleanExpression negate() {
    return new BoundSetPredicate<>(op().negate(), child(), literalSet);
  }

  @Override
  public boolean isSetPredicate() {
    return true;
  }

  @Override
  public BoundSetPredicate<T> asSetPredicate() {
    return this;
  }

  public Set<T> literalSet() {
    return literalSet;
  }

  @Override
  public boolean test(T value) {
    switch (op()) {
      case IN:
        return value != null && literalSet.contains(value);
      case NOT_IN:
        return value == null || !literalSet.contains(value);
      default:
        throw new IllegalStateException("Invalid operation for BoundSetPredicate: " + op());
    }
  }

  @Override
  public boolean isEquivalentTo(Expression other) {
    // only check bound set predicate; binding will convert sets of a single item to a literal
    // predicate
    if (op() == other.op()) {
      BoundSetPredicate<?> pred = (BoundSetPredicate<?>) other;
      return literalSet().equals(pred.literalSet());
    }

    return false;
  }

  @Override
  public String toString() {
    switch (op()) {
      case IN:
        return child() + " in (" + COMMA.join(literalSet) + ")";
      case NOT_IN:
        return child() + " not in (" + COMMA.join(literalSet) + ")";
      default:
        return "Invalid unary predicate: operation = " + op();
    }
  }
}
