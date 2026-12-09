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

/**
 * A reference to a field by field ID, resolved when the reference is bound.
 *
 * <p>Binding resolves the field with this ID, so the reference is not affected by column renames
 * and produces the field's current type.
 */
public final class IdReference implements Reference, UnboundValueExpression, Serializable {
  private static final long serialVersionUID = 1L;

  private final int fieldId;

  IdReference(int fieldId) {
    this.fieldId = fieldId;
  }

  /**
   * Returns the ID of the referenced field.
   *
   * @return the field ID
   */
  public int id() {
    return fieldId;
  }

  @Override
  public BoundReference<?> bind(Binder binder) {
    return binder.reference(fieldId);
  }

  @Override
  public boolean equals(Object other) {
    if (this == other) {
      return true;
    } else if (!(other instanceof IdReference)) {
      return false;
    }

    return fieldId == ((IdReference) other).fieldId;
  }

  @Override
  public int hashCode() {
    return fieldId;
  }

  @Override
  public String toString() {
    return "ref(id=" + fieldId + ")";
  }
}
