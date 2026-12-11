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
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.expressions.v2.Expression.Operation;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.util.NaNUtil;

/** An unbound predicate that tests whether a value expression is in a set of constants. */
final class UnboundSetPredicate
    implements SetPredicate<UnboundValueExpression>, UnboundPredicate, Serializable {
  private static final long serialVersionUID = 1L;

  private final Operation op;
  private final UnboundValueExpression child;
  private final List<Literal<?>> values;

  UnboundSetPredicate(Operation op, UnboundValueExpression child, List<Literal<?>> values) {
    Preconditions.checkArgument(
        Operations.isSet(op), "Invalid operation for a set predicate: %s", op);
    Preconditions.checkArgument(child != null, "Invalid %s child: null", op);
    Preconditions.checkArgument(values != null, "Invalid %s values: null", op);
    Operations.checkNotNaN(op, child);
    for (Literal<?> literal : values) {
      Preconditions.checkArgument(literal != null, "Invalid %s value: null", op);
      Preconditions.checkArgument(
          !NaNUtil.isNaN(literal.value()), "Invalid %s value: NaN, use isNaN or notNaN", op);
    }

    this.op = op;
    this.child = child;
    this.values = Lists.newArrayList(values);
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
  public List<Literal<?>> values() {
    return Collections.unmodifiableList(values);
  }

  @Override
  public UnboundPredicate negate() {
    return new UnboundSetPredicate(Operations.negate(op), child, values);
  }

  @Override
  public BoundPredicate bind(Binder binder) {
    BoundValueExpression<?> bound = child.bind(binder);
    Type childType = bound.type();
    ValidationException.check(
        childType.isPrimitiveType(),
        "Cannot bind %s: sets require primitive values, got %s",
        this,
        childType);
    ValidationException.check(
        SpecComparators.isOrderable(childType),
        "Cannot bind %s: cannot compare %s values",
        this,
        childType);

    List<Literal<?>> aligned = Lists.newArrayListWithExpectedSize(values.size());
    for (Literal<?> literal : values) {
      aligned.add(TypeAlignment.setValue(this, childType.asPrimitiveType(), literal));
    }

    return new BoundSetPredicate(op, bound, aligned);
  }

  @Override
  public boolean equals(Object other) {
    if (this == other) {
      return true;
    } else if (!(other instanceof UnboundSetPredicate)) {
      return false;
    }

    UnboundSetPredicate that = (UnboundSetPredicate) other;
    return op == that.op && child.equals(that.child) && values.equals(that.values);
  }

  @Override
  public int hashCode() {
    return Objects.hash(op, child, values);
  }

  @Override
  public String toString() {
    return child
        + " "
        + Operations.predicateName(op)
        + " ("
        + String.join(", ", valueStrings())
        + ")";
  }

  private List<String> valueStrings() {
    List<String> strings = Lists.newArrayListWithExpectedSize(values.size());
    for (Literal<?> literal : values) {
      strings.add(literal.toString());
    }

    return strings;
  }
}
