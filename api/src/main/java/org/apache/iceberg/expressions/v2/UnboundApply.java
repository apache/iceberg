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
import org.apache.iceberg.expressions.v2.Expression.Operation;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableList;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;

/** An unbound value expression that applies a function to zero or more arguments. */
public final class UnboundApply
    implements Apply<UnboundExpression>, UnboundValueExpression, Serializable {
  private static final long serialVersionUID = 1L;

  private final FunctionReference function;
  private final List<UnboundExpression> arguments;

  UnboundApply(FunctionReference function, List<UnboundExpression> arguments) {
    Preconditions.checkArgument(function != null, "Invalid function: null");
    Preconditions.checkArgument(arguments != null, "Invalid arguments for %s: null", function);
    this.function = function;
    this.arguments = Lists.newArrayList(arguments);
  }

  @Override
  public FunctionReference function() {
    return function;
  }

  @Override
  public List<UnboundExpression> arguments() {
    return Collections.unmodifiableList(arguments);
  }

  @Override
  public BoundApply<?> bind(Binder binder) {
    ImmutableList.Builder<BoundExpression> boundArguments =
        ImmutableList.builderWithExpectedSize(arguments.size());
    for (UnboundExpression argument : arguments) {
      boundArguments.add(argument.bind(binder));
    }

    List<BoundExpression> bound = boundArguments.build();
    return BoundApply.of(function, binder.function(function, bound), bound);
  }

  @Override
  public boolean equals(Object other) {
    if (this == other) {
      return true;
    } else if (!(other instanceof UnboundApply)) {
      return false;
    }

    UnboundApply that = (UnboundApply) other;
    return function.equals(that.function) && arguments.equals(that.arguments);
  }

  @Override
  public int hashCode() {
    return Objects.hash(Operation.APPLY, function, arguments);
  }

  @Override
  public String toString() {
    return function + "(" + String.join(", ", argumentStrings()) + ")";
  }

  private List<String> argumentStrings() {
    ImmutableList.Builder<String> strings = ImmutableList.builderWithExpectedSize(arguments.size());
    for (UnboundExpression argument : arguments) {
      strings.add(argument.toString());
    }

    return strings.build();
  }
}
