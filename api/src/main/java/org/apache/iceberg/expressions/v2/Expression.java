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
 * An Iceberg expression: either a {@link ValueExpression} that produces a typed value or a {@link
 * Predicate} that produces true or false.
 */
public interface Expression extends Serializable {
  /** The kind of an expression node. */
  enum Operation {
    LITERAL,
    REFERENCE,
    APPLY,
    TRUE,
    FALSE,
    NOT,
    AND,
    OR,
    IS_NULL,
    NOT_NULL,
    IS_NAN,
    NOT_NAN,
    EQ,
    NOT_EQ,
    LT,
    LT_EQ,
    GT,
    GT_EQ,
    STARTS_WITH,
    NOT_STARTS_WITH,
    IN,
    NOT_IN
  }

  /**
   * Returns the operation of this expression node.
   *
   * @return the operation of this node
   */
  Operation op();
}
