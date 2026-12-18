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
import java.util.List;
import java.util.Locale;
import java.util.function.IntFunction;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.transforms.Transform;
import org.apache.iceberg.transforms.Transforms;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.SerializableFunction;

/** The built-in functions of the reserved {@code iceberg_functions} catalog. */
final class IcebergFunctions {
  private IcebergFunctions() {}

  /**
   * Resolves a function reference to a built-in function for the given bound arguments.
   *
   * @param ref a function reference whose catalog is {@code iceberg_functions}
   * @param arguments the bound arguments
   * @return the bound function
   * @throws ValidationException if the function is unknown or the arguments are invalid
   */
  static BoundFunction<?> bind(FunctionReference ref, List<BoundExpression> arguments) {
    ValidationException.check(
        ref.identifier().size() == 1,
        "Invalid function reference %s: expected a single-part function name",
        ref);

    return switch (ref.name().toLowerCase(Locale.ROOT)) {
      case "if_else" -> ifElse(ref, arguments);
      case "identity" -> transform(ref, Transforms.identity(), arguments);
      case "year" -> transform(ref, Transforms.year(), arguments);
      case "month" -> transform(ref, Transforms.month(), arguments);
      case "day" -> transform(ref, Transforms.day(), arguments);
      case "hour" -> transform(ref, Transforms.hour(), arguments);
      case "bucket" -> parameterizedTransform(ref, Transforms::bucket, arguments);
      case "truncate" -> parameterizedTransform(ref, Transforms::truncate, arguments);
      default -> throw new ValidationException("Unknown function: %s", ref);
    };
  }

  private static BoundFunction<?> ifElse(FunctionReference ref, List<BoundExpression> arguments) {
    checkArgumentCount(ref, arguments, 3);
    ValidationException.check(
        arguments.get(0) instanceof Predicate,
        "Invalid condition for %s: expected a predicate, got %s",
        ref,
        arguments.get(0));

    TypeAlignment.Aligned aligned = TypeAlignment.branches(ref, arguments.get(1), arguments.get(2));
    Literal<?> trueConstant = aligned.left() instanceof Literal<?> literal ? literal : null;
    Literal<?> falseConstant = aligned.right() instanceof Literal<?> literal ? literal : null;
    return new IfElseFunction(
        aligned.type(), aligned.leftPromote(), aligned.rightPromote(), trueConstant, falseConstant);
  }

  private static BoundFunction<?> transform(
      FunctionReference ref, Transform<?, ?> transform, List<BoundExpression> arguments) {
    checkArgumentCount(ref, arguments, 1);
    return boundTransform(ref, transform, arguments, 0);
  }

  private static BoundFunction<?> parameterizedTransform(
      FunctionReference ref,
      IntFunction<Transform<?, ?>> transform,
      List<BoundExpression> arguments) {
    checkArgumentCount(ref, arguments, 2);
    int parameter = intParameter(ref, arguments.get(0));
    return boundTransform(ref, transform.apply(parameter), arguments, 1);
  }

  private static BoundFunction<?> boundTransform(
      FunctionReference ref,
      Transform<?, ?> transform,
      List<BoundExpression> arguments,
      int valuePos) {
    Type sourceType = arguments.get(valuePos).type();
    ValidationException.check(
        transform.canTransform(sourceType),
        "Invalid argument for %s: unsupported source type %s",
        ref,
        sourceType);

    return bindTransform(transform, sourceType, valuePos);
  }

  @SuppressWarnings("unchecked")
  private static <S, T> BoundFunction<T> bindTransform(
      Transform<S, T> transform, Type sourceType, int valuePos) {
    return new TransformFunction<>(
        transform.bind(sourceType), transform.getResultType(sourceType), valuePos);
  }

  private static int intParameter(FunctionReference ref, BoundExpression argument) {
    ValidationException.check(
        argument instanceof Literal,
        "Invalid parameter for %s: expected an int literal, got %s",
        ref,
        argument);

    Literal<Integer> parameter = ((Literal<?>) argument).to(Types.IntegerType.get());
    ValidationException.check(
        parameter != null,
        "Invalid parameter for %s: expected an int literal, got %s",
        ref,
        argument);
    ValidationException.check(
        parameter.value() > 0,
        "Invalid parameter for %s: must be positive, got %s",
        ref,
        parameter.value());

    return parameter.value();
  }

  private static void checkArgumentCount(
      FunctionReference ref, List<BoundExpression> arguments, int expected) {
    ValidationException.check(
        arguments.size() == expected,
        "Invalid arguments for %s: expected %s arguments, got %s",
        ref,
        expected,
        arguments.size());
  }

  private static final class TransformFunction<S, T> implements BoundFunction<T>, Serializable {
    private static final long serialVersionUID = 1L;

    private final SerializableFunction<S, T> function;
    private final Type resultType;
    private final int valuePos;

    TransformFunction(SerializableFunction<S, T> function, Type resultType, int valuePos) {
      this.function = function;
      this.resultType = resultType;
      this.valuePos = valuePos;
    }

    @Override
    public Type resultType() {
      return resultType;
    }

    @Override
    public boolean isDeterministic() {
      return true;
    }

    @SuppressWarnings("unchecked")
    @Override
    public T eval(List<BoundExpression> arguments, StructLike row) {
      Object value = arguments.get(valuePos).eval(row);
      return value == null ? null : function.apply((S) value);
    }
  }

  private static final class IfElseFunction implements BoundFunction<Object>, Serializable {
    private static final long serialVersionUID = 1L;

    private final Type resultType;
    private final TypeAlignment.Promote whenTrue;
    private final TypeAlignment.Promote whenFalse;
    // constants replace literal branches that were converted to the result type at bind time
    private final Literal<?> trueConstant;
    private final Literal<?> falseConstant;

    IfElseFunction(
        Type resultType,
        TypeAlignment.Promote whenTrue,
        TypeAlignment.Promote whenFalse,
        Literal<?> trueConstant,
        Literal<?> falseConstant) {
      this.resultType = resultType;
      this.whenTrue = whenTrue;
      this.whenFalse = whenFalse;
      this.trueConstant = trueConstant;
      this.falseConstant = falseConstant;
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
    public Object eval(List<BoundExpression> arguments, StructLike row) {
      Object condition = arguments.get(0).eval(row);
      if (Boolean.TRUE.equals(condition)) {
        return trueConstant != null
            ? trueConstant.value()
            : whenTrue.apply(arguments.get(1).eval(row));
      }

      return falseConstant != null
          ? falseConstant.value()
          : whenFalse.apply(arguments.get(2).eval(row));
    }
  }
}
