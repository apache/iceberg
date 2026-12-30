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
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.types.Type;

/** An aggregate whose value expression has not been resolved against a schema. */
public final class UnboundAggregate implements Aggregate<UnboundValueExpression> {
  private static final long serialVersionUID = 1L;

  private final Operation op;
  private final UnboundValueExpression child;

  UnboundAggregate(Operation op, UnboundValueExpression child) {
    Preconditions.checkArgument(op != null, "Invalid aggregate operation: null");
    Preconditions.checkArgument(
        (op == Operation.COUNT_STAR) == (child == null),
        "Invalid aggregate child for %s: %s",
        op,
        child);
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

  /**
   * Resolves the aggregate against a schema.
   *
   * @param binder the binder used to resolve the child
   * @return the bound aggregate
   * @throws ValidationException if the child cannot be bound or has an invalid type
   */
  public BoundAggregate<?> bind(Binder binder) {
    Preconditions.checkArgument(binder != null, "Invalid binder: null");
    BoundValueExpression<?> bound = child != null ? child.bind(binder) : null;
    if (op == Operation.MIN || op == Operation.MAX) {
      ValidationException.check(
          isOrderable(bound.type()),
          "Cannot bind %s: unsupported type %s",
          op.name().toLowerCase(Locale.ROOT),
          bound.type());
    }

    return new BoundAggregate<>(op, bound);
  }

  private static boolean isOrderable(Type type) {
    return switch (type.typeId()) {
      case BOOLEAN,
              INTEGER,
              LONG,
              FLOAT,
              DOUBLE,
              DECIMAL,
              DATE,
              TIME,
              TIMESTAMP,
              TIMESTAMP_NANO,
              STRING,
              UUID,
              FIXED,
              BINARY ->
          true;
      default -> false;
    };
  }

  @Override
  public String toString() {
    return BoundAggregate.describe(op, child);
  }
}
