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

/**
 * A predicate that compares two value expressions: {@code EQ}, {@code NOT_EQ}, {@code LT}, {@code
 * LT_EQ}, {@code GT}, {@code GT_EQ}, {@code STARTS_WITH}, or {@code NOT_STARTS_WITH}.
 *
 * <p>Comparisons are null-safe and NaN-safe as defined by the expressions spec.
 *
 * @param <E> the type of the compared value expressions
 */
public interface Comparison<E extends ValueExpression> extends Predicate {
  /**
   * Returns the left operand.
   *
   * @return the left value expression
   */
  E left();

  /**
   * Returns the right operand.
   *
   * @return the right value expression
   */
  E right();
}
