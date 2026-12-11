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

/** An unbound predicate that negates its child. */
final class UnboundNot implements Not<UnboundPredicate>, UnboundPredicate, Serializable {
  private static final long serialVersionUID = 1L;

  private final UnboundPredicate child;

  UnboundNot(UnboundPredicate child) {
    Preconditions.checkArgument(child != null, "Invalid not child: null");
    this.child = child;
  }

  @Override
  public UnboundPredicate child() {
    return child;
  }

  @Override
  public UnboundPredicate negate() {
    return child;
  }

  @Override
  public BoundPredicate bind(Binder binder) {
    return new BoundNot(child.bind(binder));
  }

  @Override
  public boolean equals(Object other) {
    if (this == other) {
      return true;
    } else if (!(other instanceof UnboundNot)) {
      return false;
    }

    return child.equals(((UnboundNot) other).child);
  }

  @Override
  public int hashCode() {
    return Objects.hash(Operation.NOT, child);
  }

  @Override
  public String toString() {
    return "not(" + child + ")";
  }
}
