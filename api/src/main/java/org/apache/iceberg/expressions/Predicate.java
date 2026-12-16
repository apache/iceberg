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

import org.apache.iceberg.relocated.com.google.common.base.Preconditions;

/**
 * Base class for boolean expressions that evaluate tests and comparisons.
 *
 * <p>This is not the same as a predicate in the expressions spec because it predates the spec. The
 * equivalent of predicate in the expressions spec is {@link BooleanExpression}.
 *
 * @param <T> the Java type of values tested or compared by this predicate
 * @param <C> the Java type of terms in this expression
 * @param <V> the Java type of value expressions in this expression
 */
public abstract class Predicate<T, C extends Term, V extends ValueExpression>
    implements BooleanExpression {
  private final Operation op;
  private final V child;

  Predicate(Operation op, V child) {
    Preconditions.checkNotNull(child, "Invalid child value expression: null");
    this.op = op;
    this.child = child;
  }

  Predicate(Operation op) {
    this.op = op;
    this.child = null;
  }

  @Override
  public Operation op() {
    return op;
  }

  /**
   * Returns the value expression that this predicate tests or compares.
   *
   * @return the value expression tested or compared by this predicate
   */
  public V child() {
    return child;
  }

  /**
   * Returns the term tested by this predicate.
   *
   * @return the term tested by this predicate
   * @throws UnsupportedOperationException if this predicate's child is a value expression that is
   *     not a {@link Term}
   * @deprecated will be removed in 2.0.0
   */
  @SuppressWarnings("unchecked")
  @Deprecated
  public C term() {
    if (child instanceof Term) {
      return (C) child;
    }

    throw new UnsupportedOperationException("Predicate does not have a term: " + this);
  }
}
