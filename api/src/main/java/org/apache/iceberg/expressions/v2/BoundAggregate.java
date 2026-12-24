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

import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;

/**
 * An aggregate whose value expression has been resolved against a schema.
 *
 * @param <T> the Java type of the child values
 */
public final class BoundAggregate<T> implements Aggregate<BoundValueExpression<?>> {
  private static final long serialVersionUID = 1L;

  private final Operation op;
  private final BoundValueExpression<T> child;

  BoundAggregate(Operation op, BoundValueExpression<T> child) {
    this.op = op;
    this.child = child;
  }

  @Override
  public Operation op() {
    return op;
  }

  @Override
  public BoundValueExpression<T> child() {
    return child;
  }

  /**
   * Returns the aggregate result type.
   *
   * @return the type of the aggregate result
   */
  public Type type() {
    return switch (op) {
      case COUNT, COUNT_NULL, COUNT_STAR -> Types.LongType.get();
      case MIN, MAX -> child.type();
    };
  }

  static String describe(Operation op, ValueExpression child) {
    String description;
    if (child instanceof BoundReference<?> reference) {
      description = reference.name();
    } else if (child instanceof NamedReference reference) {
      description = reference.name();
    } else {
      description = String.valueOf(child);
    }

    return switch (op) {
      case COUNT -> "count(" + description + ")";
      case COUNT_NULL -> "count_if(" + description + " is null)";
      case COUNT_STAR -> "count(*)";
      case MIN -> "min(" + description + ")";
      case MAX -> "max(" + description + ")";
    };
  }

  @Override
  public String toString() {
    return describe(op, child);
  }
}
