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
import org.apache.iceberg.Accessor;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;

/** A reference to a field in a row, resolved against a schema. */
public final class BoundReference<T> implements Reference, BoundValueExpression<T>, Serializable {
  private static final long serialVersionUID = 1L;

  private final Types.NestedField field;
  private final Accessor<StructLike> accessor;
  private final String name;

  BoundReference(Types.NestedField field, Accessor<StructLike> accessor, String name) {
    this.field = field;
    this.accessor = accessor;
    this.name = name;
  }

  /**
   * Returns the ID of the referenced field.
   *
   * @return the field ID
   */
  public int id() {
    return field.fieldId();
  }

  /**
   * Returns the full dotted name of the referenced field.
   *
   * @return the field name
   */
  public String name() {
    return name;
  }

  /**
   * Returns the referenced field.
   *
   * @return the field
   */
  public Types.NestedField field() {
    return field;
  }

  @Override
  public Type type() {
    return field.type();
  }

  @SuppressWarnings("unchecked")
  @Override
  public T eval(StructLike row) {
    return (T) accessor.get(row);
  }

  @Override
  public boolean equals(Object other) {
    if (this == other) {
      return true;
    } else if (!(other instanceof BoundReference)) {
      return false;
    }

    BoundReference<?> that = (BoundReference<?>) other;
    return field.fieldId() == that.field.fieldId() && field.type().equals(that.field.type());
  }

  @Override
  public int hashCode() {
    return 31 * field.fieldId() + field.type().hashCode();
  }

  @Override
  public String toString() {
    return "ref(id=" + field.fieldId() + ")";
  }
}
