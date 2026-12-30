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

import org.apache.iceberg.StructLike;
import org.apache.iceberg.types.Type;

/** An expression that is resolved against a schema and can be evaluated on rows. */
public interface BoundExpression extends Expression {
  /**
   * Returns the type produced by this expression.
   *
   * @return the result type
   */
  Type type();

  /**
   * Evaluates this expression on a row.
   *
   * @param row a row of the schema this expression was bound to
   * @return the result, in the internal representation of {@link #type()}
   */
  Object eval(StructLike row);
}
