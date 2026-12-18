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

import java.io.Serializable;
import java.util.List;
import org.apache.iceberg.types.Type;

/**
 * A function that a {@link FunctionBinder} resolved for a function call.
 *
 * @param <T> the Java class of values produced by this function.
 */
public interface BoundFunction<T> extends Serializable {
  /** Returns the type of values produced by this function. */
  Type resultType();

  /**
   * Returns whether this function always produces the same result for the same arguments and has no
   * side effects.
   *
   * @return true if the function is deterministic, false otherwise
   */
  default boolean isDeterministic() {
    return false;
  }

  /**
   * Produces this function's result for the given argument values.
   *
   * <p>Arguments are already evaluated, so a predicate argument's value is a {@link Boolean}.
   *
   * @param arguments argument values, in the order of the function call's arguments
   * @return the function's result
   * @throws UnsupportedOperationException if this function cannot be evaluated from argument values
   */
  default T eval(List<Object> arguments) {
    throw new UnsupportedOperationException("Cannot evaluate function: " + this);
  }
}
