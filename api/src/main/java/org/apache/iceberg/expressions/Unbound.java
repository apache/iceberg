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
package org.apache.iceberg.expressions;

import org.apache.iceberg.Schema;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.types.Types;

/**
 * Represents an unbound expression node.
 *
 * @param <T> the Java type of values produced by this node
 * @param <B> the Java type of expressions produced by binding this expression
 */
@SuppressWarnings("ExtendsObject")
public interface Unbound<T, B extends Object & Expression> {
  // B extends Object & Expression to maintain binary compatibility with bind -> Object

  /**
   * Bind this value expression to concrete types.
   *
   * @param struct input data types
   * @param caseSensitive whether binding should match columns using case sensitive resolution
   * @return a bound value expression
   * @throws ValidationException if literals do not match bound references, or if comparison on
   *     expression is invalid
   * @throws UnsupportedOperationException if this predicate calls a function outside {@code
   *     iceberg_functions}; use {@link #bind(Schema, boolean, FunctionBinder)} to resolve other
   *     functions
   * @deprecated will be removed in 2.0.0; use {{@link #bind(Schema, boolean, FunctionBinder)}}
   *     instead.
   */
  @Deprecated
  default B bind(Types.StructType struct, boolean caseSensitive) {
    return bind(struct.asSchema(), caseSensitive, IcebergFunctions.INSTANCE);
  }

  /**
   * Bind this value expression to concrete types.
   *
   * @param schema input schema
   * @param caseSensitive whether binding should match columns using case sensitive resolution
   * @param functionBinder a {@link FunctionBinder} used to resolve functions
   * @return a bound value expression
   * @throws ValidationException if literals do not match bound references, or if comparison on
   *     expression is invalid
   */
  default B bind(Schema schema, boolean caseSensitive, FunctionBinder functionBinder) {
    throw new UnsupportedOperationException(getClass().getSimpleName() + "does not implement bind");
  }

  /**
   * Returns this expression's underlying reference.
   *
   * @return the underlying reference
   * @throws UnsupportedOperationException if this expression does not have a reference
   */
  default NamedReference<?> ref() {
    throw new UnsupportedOperationException(
        getClass().getSimpleName() + " does not have a reference");
  }
}
