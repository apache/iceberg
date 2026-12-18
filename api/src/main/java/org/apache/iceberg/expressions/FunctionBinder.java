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

import java.util.List;
import org.apache.iceberg.exceptions.ValidationException;

/**
 * Resolves function calls outside the reserved {@code iceberg_functions} catalog.
 *
 * <p>Calls to {@code iceberg_functions} are always resolved to the built-in functions, and this
 * binder is not consulted for them.
 */
@FunctionalInterface
public interface FunctionBinder {
  /**
   * Resolves a function call to an implementation.
   *
   * @param function the function that is called
   * @param arguments the bound arguments of the call, in order; each is a bound value expression or
   *     a bound boolean expression
   * @return the resolved function, or null if this binder cannot resolve the function
   * @throws ValidationException if the function is known but cannot be applied to the arguments
   */
  BoundFunction<?> bind(FunctionReference function, List<Expression> arguments);
}
