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

import org.apache.iceberg.expressions.v2.Aggregate.Operation;

/** Creates aggregate expressions. */
public final class Aggregates {
  private Aggregates() {}

  /**
   * Counts rows where the value is not null.
   *
   * @param child the value expression to aggregate
   * @return the aggregate
   */
  public static UnboundAggregate count(UnboundValueExpression child) {
    return new UnboundAggregate(Operation.COUNT, child);
  }

  /**
   * Counts rows where the named field is not null.
   *
   * @param name the field name
   * @return the aggregate
   */
  public static UnboundAggregate count(String name) {
    return count(Expressions.ref(name));
  }

  /**
   * Counts rows where the value is null.
   *
   * @param child the value expression to aggregate
   * @return the aggregate
   */
  public static UnboundAggregate countNull(UnboundValueExpression child) {
    return new UnboundAggregate(Operation.COUNT_NULL, child);
  }

  /**
   * Counts rows where the named field is null.
   *
   * @param name the field name
   * @return the aggregate
   */
  public static UnboundAggregate countNull(String name) {
    return countNull(Expressions.ref(name));
  }

  /**
   * Counts all rows.
   *
   * @return the aggregate
   */
  public static UnboundAggregate countStar() {
    return new UnboundAggregate(Operation.COUNT_STAR, null);
  }

  /**
   * Finds the maximum non-null value.
   *
   * <p>For float and double values, -0.0 is ordered before 0.0, so min(-0.0, 0.0) is -0.0 and
   * max(-0.0, 0.0) is 0.0.
   *
   * @param child the value expression to aggregate
   * @return the aggregate
   */
  public static UnboundAggregate max(UnboundValueExpression child) {
    return new UnboundAggregate(Operation.MAX, child);
  }

  /**
   * Finds the maximum non-null value of the named field.
   *
   * <p>For float and double values, -0.0 is ordered before 0.0, so min(-0.0, 0.0) is -0.0 and
   * max(-0.0, 0.0) is 0.0.
   *
   * @param name the field name
   * @return the aggregate
   */
  public static UnboundAggregate max(String name) {
    return max(Expressions.ref(name));
  }

  /**
   * Finds the minimum non-null value.
   *
   * <p>For float and double values, -0.0 is ordered before 0.0, so min(-0.0, 0.0) is -0.0 and
   * max(-0.0, 0.0) is 0.0.
   *
   * @param child the value expression to aggregate
   * @return the aggregate
   */
  public static UnboundAggregate min(UnboundValueExpression child) {
    return new UnboundAggregate(Operation.MIN, child);
  }

  /**
   * Finds the minimum non-null value of the named field.
   *
   * <p>For float and double values, -0.0 is ordered before 0.0, so min(-0.0, 0.0) is -0.0 and
   * max(-0.0, 0.0) is 0.0.
   *
   * @param name the field name
   * @return the aggregate
   */
  public static UnboundAggregate min(String name) {
    return min(Expressions.ref(name));
  }
}
