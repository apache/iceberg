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
import org.apache.iceberg.types.Types;

/** A predicate that is resolved against a schema and can be tested on rows. */
public interface BoundPredicate extends Predicate, BoundExpression {
  /**
   * Tests this predicate on a row.
   *
   * @param row a row of the schema this predicate was bound to
   * @return true if the row matches this predicate, false otherwise
   */
  boolean test(StructLike row);

  @Override
  BoundPredicate negate();

  @Override
  default Type type() {
    return Types.BooleanType.get();
  }

  @Override
  default Boolean eval(StructLike row) {
    return test(row);
  }
}
