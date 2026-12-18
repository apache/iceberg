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

/** An unbound predicate that is true when both children are true. */
final class UnboundAnd implements And<UnboundPredicate>, UnboundPredicate, Serializable {
  private static final long serialVersionUID = 1L;

  private final UnboundPredicate left;
  private final UnboundPredicate right;

  UnboundAnd(UnboundPredicate left, UnboundPredicate right) {
    Preconditions.checkArgument(left != null, "Invalid and left child: null");
    Preconditions.checkArgument(right != null, "Invalid and right child: null");
    this.left = left;
    this.right = right;
  }

  @Override
  public UnboundPredicate left() {
    return left;
  }

  @Override
  public UnboundPredicate right() {
    return right;
  }

  @Override
  public UnboundPredicate negate() {
    return new UnboundOr(left.negate(), right.negate());
  }

  @Override
  public BoundPredicate bind(Binder binder) {
    return new BoundAnd(left.bind(binder), right.bind(binder));
  }

  @Override
  public boolean equals(Object other) {
    if (this == other) {
      return true;
    } else if (!(other instanceof UnboundAnd)) {
      return false;
    }

    UnboundAnd that = (UnboundAnd) other;
    return left.equals(that.left) && right.equals(that.right);
  }

  @Override
  public int hashCode() {
    return Objects.hash(Operation.AND, left, right);
  }

  @Override
  public String toString() {
    return "(" + left + " and " + right + ")";
  }
}
