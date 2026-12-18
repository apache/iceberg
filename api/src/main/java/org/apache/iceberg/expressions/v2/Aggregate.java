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
 * An aggregate over a value expression or all rows.
 *
 * @param <E> the kind of the child value expression
 */
public interface Aggregate<E extends ValueExpression> extends Serializable {
  /** The aggregate operations. */
  enum Operation {
    COUNT,
    COUNT_NULL,
    COUNT_STAR,
    MAX,
    MIN
  }

  /**
   * Returns the aggregate operation.
   *
   * @return the operation
   */
  Operation op();

  /**
   * Returns the aggregated value expression.
   *
   * @return the child, or null for COUNT_STAR
   */
  E child();
}
