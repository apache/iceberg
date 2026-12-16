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

import java.util.List;
import java.util.Objects;
import org.apache.iceberg.Schema;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.relocated.com.google.common.base.Joiner;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.relocated.com.google.common.collect.Iterables;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;

public class UnboundApplyFunction<T> implements UnboundApply<T, BoundApplyFunction<T>> {
  private static final Joiner COMMA = Joiner.on(", ");

  private final FunctionReference functionReference;
  private final List<Expression> arguments;

  UnboundApplyFunction(FunctionReference functionReference, List<Expression> arguments) {
    Preconditions.checkArgument(functionReference != null, "Invalid function reference: null");
    Preconditions.checkArgument(arguments != null, "Invalid arguments: null");
    Preconditions.checkArgument(
        Iterables.all(arguments, Objects::nonNull),
        "Invalid arguments, contains null: %s",
        arguments);
    Preconditions.checkArgument(
        !Iterables.any(arguments, Aggregate.class::isInstance),
        "Invalid arguments, contains aggregation: %s",
        arguments);
    arguments.forEach(UnboundApplyFunction::checkArgument);
    this.functionReference = functionReference;
    this.arguments = arguments;
  }

  private static void checkArgument(Expression argument) {
    if (argument instanceof BooleanExpression) {
      Preconditions.checkArgument(
          !Binder.isBound(argument), "Invalid argument, already bound: %s", argument);
    } else {
      Preconditions.checkArgument(
          argument instanceof Literal || !(argument instanceof Bound),
          "Invalid argument, already bound: %s",
          argument);
      Preconditions.checkArgument(
          argument instanceof Literal || argument instanceof UnboundValueExpression,
          "Invalid argument, not a literal, unbound value expression, or predicate: %s",
          argument);
    }
  }

  @Override
  public FunctionReference function() {
    return functionReference;
  }

  @Override
  public List<Expression> arguments() {
    return arguments;
  }

  @Override
  @SuppressWarnings("unchecked")
  public BoundApplyFunction<T> bind(
      Schema schema, boolean caseSensitive, FunctionBinder functionBinder) {
    List<Expression> boundArguments = Lists.newArrayListWithExpectedSize(arguments.size());
    for (Expression argument : arguments) {
      boundArguments.add(bindArgument(argument, schema, caseSensitive, functionBinder));
    }

    FunctionBinder binder =
        IcebergFunctions.CATALOG.equals(functionReference.catalog())
            ? IcebergFunctions.INSTANCE
            : functionBinder;
    BoundFunction<T> resolved = (BoundFunction<T>) binder.bind(functionReference, boundArguments);
    ValidationException.check(resolved != null, "Cannot resolve function: %s", functionReference);
    return new BoundApplyFunction<>(functionReference, resolved, boundArguments);
  }

  private static Expression bindArgument(
      Expression argument, Schema schema, boolean caseSensitive, FunctionBinder functionBinder) {
    if (argument instanceof BooleanExpression) {
      return Binder.bindSpecSafe(schema, argument, caseSensitive, functionBinder);
    } else if (argument instanceof UnboundValueExpression<?, ?> unbound) {
      return unbound.bind(schema, caseSensitive, functionBinder);
    }

    return argument;
  }

  @Override
  public String toString() {
    return functionReference + "(" + COMMA.join(arguments) + ")";
  }
}
