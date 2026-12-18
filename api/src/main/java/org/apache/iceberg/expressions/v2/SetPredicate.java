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
 * A predicate that tests whether a value expression is in a set of constants: {@code IN} or {@code
 * NOT_IN}.
 *
 * @param <E> the type of the tested value expression
 */
public interface SetPredicate<E extends ValueExpression> extends Predicate {
  /**
   * Returns the tested value expression.
   *
   * @return the child value expression
   */
  E child();

  /**
   * Returns the constants in the set; when bound, they all have one type, either the type of the
   * child or a type that the child's values are promoted to.
   *
   * @return an immutable list of literals
   */
  List<Literal<?>> values();
}
