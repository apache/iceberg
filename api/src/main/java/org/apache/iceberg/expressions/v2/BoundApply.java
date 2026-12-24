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
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.expressions.v2.Expression.Operation;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.types.Type;

/**
 * A bound value expression that applies a function to zero or more arguments.
 *
 * @param <T> the Java type of values produced by the function
 */
public final class BoundApply<T>
    implements Apply<BoundExpression>, BoundValueExpression<T>, Serializable {
  private static final long serialVersionUID = 1L;

  private final FunctionReference function;
  private final List<BoundExpression> arguments;
  private final BoundFunction<T> boundFunction;

  BoundApply(
      FunctionReference function, List<BoundExpression> arguments, BoundFunction<T> boundFunction) {
    Preconditions.checkArgument(function != null, "Invalid function: null");
    Preconditions.checkArgument(arguments != null, "Invalid arguments for %s: null", function);
    Preconditions.checkArgument(boundFunction != null, "Invalid function implementation: null");
    this.function = function;
    this.arguments = Lists.newArrayList(arguments);
    this.boundFunction = boundFunction;
  }

  @SuppressWarnings("unchecked")
  static BoundApply<?> of(
      FunctionReference function, BoundFunction<?> boundFunction, List<BoundExpression> arguments) {
    return new BoundApply<>(function, arguments, (BoundFunction<Object>) boundFunction);
  }

  @Override
  public FunctionReference function() {
    return function;
  }

  @Override
  public List<BoundExpression> arguments() {
    return Collections.unmodifiableList(arguments);
  }

  BoundFunction<T> boundFunction() {
    return boundFunction;
  }

  @Override
  public Type type() {
    return boundFunction.resultType();
  }

  @Override
  public T eval(StructLike row) {
    return boundFunction.eval(arguments, row);
  }

  @Override
  public boolean equals(Object other) {
    if (this == other) {
      return true;
    } else if (!(other instanceof BoundApply)) {
      return false;
    }

    BoundApply<?> that = (BoundApply<?>) other;
    return function.equals(that.function)
        && arguments.equals(that.arguments)
        && boundFunction.resultType().equals(that.boundFunction.resultType());
  }

  @Override
  public int hashCode() {
    return Objects.hash(Operation.APPLY, function, arguments, boundFunction.resultType());
  }

  @Override
  public String toString() {
    return function + "(" + String.join(", ", argumentStrings()) + ")";
  }

  private List<String> argumentStrings() {
    List<String> strings = Lists.newArrayListWithExpectedSize(arguments.size());
    for (BoundExpression argument : arguments) {
      strings.add(argument.toString());
    }

    return strings;
  }
}
