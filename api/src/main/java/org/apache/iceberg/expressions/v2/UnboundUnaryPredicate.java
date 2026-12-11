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
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.expressions.v2.Expression.Operation;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.types.Type;

/** An unbound predicate that tests a single value expression. */
final class UnboundUnaryPredicate
    implements UnaryPredicate<UnboundValueExpression>, UnboundPredicate, Serializable {
  private static final long serialVersionUID = 1L;

  private final Operation op;
  private final UnboundValueExpression child;

  UnboundUnaryPredicate(Operation op, UnboundValueExpression child) {
    Preconditions.checkArgument(
        Operations.isUnary(op), "Invalid operation for a unary predicate: %s", op);
    Preconditions.checkArgument(child != null, "Invalid %s child: null", op);
    Operations.checkNotNaN(op, child);
    this.op = op;
    this.child = child;
  }

  @Override
  public Operation op() {
    return op;
  }

  @Override
  public UnboundValueExpression child() {
    return child;
  }

  @Override
  public UnboundPredicate negate() {
    return new UnboundUnaryPredicate(Operations.negate(op), child);
  }

  @Override
  public BoundPredicate bind(Binder binder) {
    BoundValueExpression<?> bound = child.bind(binder);
    if (op == Operation.IS_NAN || op == Operation.NOT_NAN) {
      Type type = bound.type();
      ValidationException.check(
          type.typeId() == Type.TypeID.FLOAT || type.typeId() == Type.TypeID.DOUBLE,
          "Cannot bind %s: NaN tests require float or double, got %s",
          this,
          type);
    }

    return new BoundUnaryPredicate(op, bound);
  }

  @Override
  public boolean equals(Object other) {
    if (this == other) {
      return true;
    } else if (!(other instanceof UnboundUnaryPredicate)) {
      return false;
    }

    UnboundUnaryPredicate that = (UnboundUnaryPredicate) other;
    return op == that.op && child.equals(that.child);
  }

  @Override
  public int hashCode() {
    return Objects.hash(op, child);
  }

  @Override
  public String toString() {
    return Operations.predicateName(op) + "(" + child + ")";
  }
}
