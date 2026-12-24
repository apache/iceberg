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
import org.apache.iceberg.StructLike;
import org.apache.iceberg.expressions.v2.Expression.Operation;

/** The predicate constant false. */
final class False implements ConstantPredicate, Serializable {
  static final False INSTANCE = new False();

  private static final long serialVersionUID = 1L;

  private False() {}

  private Object readResolve() {
    return INSTANCE;
  }

  @Override
  public Operation op() {
    return Operation.FALSE;
  }

  @Override
  public ConstantPredicate negate() {
    return True.INSTANCE;
  }

  @Override
  public BoundPredicate bind(Binder binder) {
    return this;
  }

  @Override
  public boolean test(StructLike row) {
    return false;
  }

  @Override
  public boolean equals(Object other) {
    return other instanceof False;
  }

  @Override
  public int hashCode() {
    return Operation.FALSE.hashCode();
  }

  @Override
  public String toString() {
    return "false";
  }
}
