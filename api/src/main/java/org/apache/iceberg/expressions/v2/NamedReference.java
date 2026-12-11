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
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;

/**
 * A reference to a field by name, resolved when the reference is bound.
 *
 * <p>Names are dot-separated paths to nested fields.
 */
public final class NamedReference implements Reference, UnboundValueExpression, Serializable {
  private static final long serialVersionUID = 1L;

  private final String name;

  NamedReference(String name) {
    Preconditions.checkArgument(name != null, "Invalid reference name: null");
    this.name = name;
  }

  /**
   * Returns the dot-separated name of the referenced field.
   *
   * @return the field name
   */
  public String name() {
    return name;
  }

  @Override
  public BoundReference<?> bind(Binder binder) {
    return binder.reference(name);
  }

  @Override
  public boolean equals(Object other) {
    if (this == other) {
      return true;
    } else if (!(other instanceof NamedReference)) {
      return false;
    }

    return name.equals(((NamedReference) other).name);
  }

  @Override
  public int hashCode() {
    return name.hashCode();
  }

  @Override
  public String toString() {
    return "ref(name=\"" + name + "\")";
  }
}
