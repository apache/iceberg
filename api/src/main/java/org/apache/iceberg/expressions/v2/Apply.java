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

import java.util.List;

/**
 * A value expression that applies a function to zero or more arguments.
 *
 * @param <E> the type of the argument expressions
 */
public interface Apply<E extends Expression> extends ValueExpression {
  @Override
  default Operation op() {
    return Operation.APPLY;
  }

  /**
   * Returns the reference to the function that is applied.
   *
   * @return the function reference
   */
  FunctionReference function();

  /**
   * Returns the arguments passed to the function, which may be value expressions or predicates.
   *
   * @return an immutable list of arguments
   */
  List<E> arguments();
}
