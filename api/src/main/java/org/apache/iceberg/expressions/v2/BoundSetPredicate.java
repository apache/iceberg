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
import java.util.NavigableSet;
import java.util.Objects;
import java.util.TreeSet;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.expressions.v2.Expression.Operation;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.util.NaNUtil;

/** A bound predicate that tests whether a value expression is in a set of constants. */
final class BoundSetPredicate
    implements SetPredicate<BoundValueExpression<?>>, BoundPredicate, Serializable {
  private static final long serialVersionUID = 1L;

  private final Operation op;
  private final BoundValueExpression<?> child;
  private final List<Literal<?>> values;
  private final Type alignedType;
  private final TypeAlignment.Promote childPromote;
  private transient volatile NavigableSet<Object> valueSet;

  BoundSetPredicate(
      Operation op,
      BoundValueExpression<?> child,
      List<Literal<?>> values,
      Type alignedType,
      TypeAlignment.Promote childPromote) {
    Preconditions.checkArgument(
        Operations.isSet(op), "Invalid operation for a set predicate: %s", op);
    Preconditions.checkArgument(child != null, "Invalid %s child: null", op);
    Preconditions.checkArgument(values != null, "Invalid %s values: null", op);
    this.op = op;
    this.child = child;
    this.values = Lists.newArrayList(values);
    this.alignedType = alignedType;
    this.childPromote = childPromote;
  }

  @Override
  public Operation op() {
    return op;
  }

  @Override
  public BoundValueExpression<?> child() {
    return child;
  }

  @Override
  public List<Literal<?>> values() {
    return Collections.unmodifiableList(values);
  }

  @Override
  public BoundPredicate negate() {
    return new BoundSetPredicate(Operations.negate(op), child, values, alignedType, childPromote);
  }

  @Override
  public boolean test(StructLike row) {
    Object value = childPromote.apply(child.eval(row));
    boolean contained = value != null && !NaNUtil.isNaN(value) && set().contains(value);
    return op == Operation.IN ? contained : !contained;
  }

  private NavigableSet<Object> set() {
    NavigableSet<Object> set = valueSet;
    if (set == null) {
      synchronized (this) {
        set = valueSet;
        if (set == null) {
          NavigableSet<Object> created = new TreeSet<>(SpecComparators.forType(alignedType));
          for (Literal<?> literal : values) {
            created.add(literal.value());
          }

          this.valueSet = created;
          set = created;
        }
      }
    }

    return set;
  }

  @Override
  public boolean equals(Object other) {
    if (this == other) {
      return true;
    } else if (!(other instanceof BoundSetPredicate)) {
      return false;
    }

    BoundSetPredicate that = (BoundSetPredicate) other;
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
