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

import java.math.BigDecimal;
import java.util.List;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.transforms.Transform;
import org.apache.iceberg.transforms.Transforms;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.SerializableFunction;

class IcebergFunctions implements FunctionBinder {
  static final IcebergFunctions INSTANCE = new IcebergFunctions();
  static final String CATALOG = "iceberg_functions";
  private static final String IF_ELSE = "if_else";

  private IcebergFunctions() {}

  static Transform<?, ?> sourceTransform(String name) {
    return switch (name) {
      case "identity" -> Transforms.identity();
      case "year" -> Transforms.year();
      case "month" -> Transforms.month();
      case "day" -> Transforms.day();
      case "hour" -> Transforms.hour();
      default -> null;
    };
  }

  static boolean isWidthTransform(String name) {
    return name.equals("bucket") || name.equals("truncate");
  }

  /** Callers must check {@link #isWidthTransform(String)} first. */
  static Transform<?, ?> widthTransform(String name, int width) {
    return name.equals("bucket") ? Transforms.bucket(width) : Transforms.truncate(width);
  }

  /** Returns a valid width (an int, or a long in int range, greater than 0) or null. */
  static Integer width(Expression argument) {
    long value;
    if (argument instanceof Literals.IntegerLiteral integer) {
      value = integer.value();
    } else if (argument instanceof Literals.LongLiteral longLiteral) {
      value = longLiteral.value();
    } else {
      return null;
    }

    return value > 0 && value <= Integer.MAX_VALUE ? (int) value : null;
  }

  @Override
  public BoundFunction<?> bind(FunctionReference function, List<Expression> arguments) {
    if (!CATALOG.equals(function.catalog())) {
      return null;
    }

    ValidationException.check(function.identifier().length == 1, "Unknown function: %s", function);
    String name = function.name();
    Transform<?, ?> sourceTransform = sourceTransform(name);
    if (name.equals(IF_ELSE)) {
      return ifElse(function, arguments);
    } else if (sourceTransform != null) {
      checkArity(function, arguments, 1);
      return transform(function, arguments.get(0), sourceTransform, 0);
    } else if (isWidthTransform(name)) {
      checkArity(function, arguments, 2);
      Integer width = width(arguments.get(0));
      ValidationException.check(
          width != null, "Invalid width for function %s: %s", function, arguments.get(0));
      return transform(function, arguments.get(1), widthTransform(name, width), 1);
    }

    throw new ValidationException("Unknown function: %s", function);
  }

  private static void checkArity(FunctionReference function, List<Expression> args, int arity) {
    ValidationException.check(
        args.size() == arity,
        "Invalid number of arguments for %s: expected %s, got %s",
        function,
        arity,
        args.size());
  }

  private static Type valueType(FunctionReference function, Expression argument) {
    ValidationException.check(
        argument instanceof BoundValueExpression<?>,
        "Invalid value argument for function %s: %s",
        function,
        argument);
    return ((BoundValueExpression<?>) argument).type();
  }

  private static BoundFunction<?> ifElse(FunctionReference function, List<Expression> arguments) {
    checkArity(function, arguments, 3);
    ValidationException.check(
        arguments.get(0) instanceof BooleanExpression,
        "Invalid predicate argument for function: %s",
        function);
    Type trueType = valueType(function, arguments.get(1));
    Type falseType = valueType(function, arguments.get(2));
    Type resultType = SpecComparisons.commonType(trueType, falseType);
    ValidationException.check(
        resultType != null, "Cannot align function argument types: %s and %s", trueType, falseType);
    return new IfElseFunction(trueType, falseType, resultType);
  }

  @SuppressWarnings("unchecked")
  private static BoundFunction<?> transform(
      FunctionReference function, Expression argument, Transform<?, ?> transform, int index) {
    Type source = valueType(function, argument);
    boolean canTransform;
    try {
      canTransform = transform.canTransform(source);
    } catch (IllegalArgumentException e) {
      throw new ValidationException(e, "Cannot apply %s to %s", function, source);
    }

    ValidationException.check(canTransform, "Cannot apply %s to %s", function, source);
    Transform<Object, Object> typed = (Transform<Object, Object>) transform;
    return new TransformFunction(source, typed.getResultType(source), typed.bind(source), index);
  }

  // a decimal value, like 1E+3, may have a different scale than its decimal type
  private static Object alignScale(Type type, Object value) {
    if (value instanceof BigDecimal decimal
        && type instanceof Types.DecimalType decimalType
        && decimal.scale() != decimalType.scale()) {
      return decimal.setScale(decimalType.scale());
    }

    return value;
  }

  static final class IfElseFunction implements BoundFunction<Object> {
    private final Type trueType;
    private final Type falseType;
    private final Type resultType;

    private IfElseFunction(Type trueType, Type falseType, Type resultType) {
      this.trueType = trueType;
      this.falseType = falseType;
      this.resultType = resultType;
    }

    @Override
    public Type resultType() {
      return resultType;
    }

    @Override
    public boolean isDeterministic() {
      return true;
    }

    @Override
    public Object eval(List<Object> arguments) {
      throw new UnsupportedOperationException(
          "Cannot evaluate if_else from argument values: only the selected branch is evaluated");
    }

    /** Converts the value of the branch selected by {@code condition} to the result type. */
    Object branchResult(boolean condition, Object value) {
      Type branchType = condition ? trueType : falseType;
      return SpecComparisons.promote(branchType, resultType, alignScale(branchType, value));
    }
  }

  private static class TransformFunction implements BoundFunction<Object> {
    private final Type sourceType;
    private final Type resultType;
    private final SerializableFunction<Object, Object> transform;
    private final int index;

    private TransformFunction(
        Type sourceType,
        Type resultType,
        SerializableFunction<Object, Object> transform,
        int index) {
      this.sourceType = sourceType;
      this.resultType = resultType;
      this.transform = transform;
      this.index = index;
    }

    @Override
    public Type resultType() {
      return resultType;
    }

    @Override
    public boolean isDeterministic() {
      return true;
    }

    @Override
    public Object eval(List<Object> arguments) {
      Object value = arguments.get(index);
      return value != null ? transform.apply(alignScale(sourceType, value)) : null;
    }
  }
}
