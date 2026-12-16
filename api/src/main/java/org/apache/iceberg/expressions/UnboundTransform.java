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
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.apache.iceberg.Schema;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.transforms.Transform;
import org.apache.iceberg.types.Types;

public class UnboundTransform<S, T> implements UnboundApply<T, BoundTerm<T>>, UnboundTerm<T> {
  private static final Pattern TRANSFORM_WITH_WIDTH = Pattern.compile("(\\w+)\\[(\\d+)\\]");

  private final FunctionReference function;
  private final UnboundReference<S> ref;
  private final Transform<S, T> transform;

  UnboundTransform(UnboundReference<S> ref, Transform<S, T> transform) {
    this.function = toFunctionReference(transform);
    this.ref = ref;
    this.transform = transform;
  }

  @Override
  public NamedReference<S> ref() {
    if (ref instanceof NamedReference<S> named) {
      return named;
    }

    throw new UnsupportedOperationException("Transform source is not a named reference: " + this);
  }

  UnboundReference<S> source() {
    return ref;
  }

  public Transform<S, T> transform() {
    return transform;
  }

  @Override
  public FunctionReference function() {
    return function;
  }

  @Override
  public List<Expression> arguments() {
    return transformArguments(transform, ref);
  }

  /** Needed to avoid breaking binary compatibility. */
  @Override
  public BoundTransform<S, T> bind(Types.StructType struct, boolean caseSensitive) {
    return bind(struct.asSchema(), caseSensitive, IcebergFunctions.INSTANCE);
  }

  @Override
  public BoundTransform<S, T> bind(
      Schema schema, boolean caseSensitive, FunctionBinder functionBinder) {
    BoundReference<S> boundRef =
        (BoundReference<S>) ref.bind(schema, caseSensitive, functionBinder);

    try {
      ValidationException.check(
          transform.canTransform(boundRef.type()),
          "Cannot bind: %s cannot transform %s values from '%s'",
          transform,
          boundRef.type(),
          boundRef.name());
    } catch (IllegalArgumentException e) {
      throw new ValidationException(
          "Cannot bind: %s cannot transform %s values from '%s'",
          transform, boundRef.type(), boundRef.name());
    }

    return new BoundTransform<>(boundRef, transform, function);
  }

  @Override
  public String toString() {
    return transform + "(" + ref + ")";
  }

  static List<Expression> transformArguments(Transform<?, ?> transform, Expression ref) {
    Matcher hasWidth = TRANSFORM_WITH_WIDTH.matcher(transform.toString());
    if (hasWidth.matches() && IcebergFunctions.isWidthTransform(hasWidth.group(1))) {
      return List.of(Expressions.lit(Integer.parseInt(hasWidth.group(2))), ref);
    }

    return List.of(ref);
  }

  private static FunctionReference toFunctionReference(Transform<?, ?> transform) {
    return new FunctionReference(
        IcebergFunctions.CATALOG, removeTransformParam(transform.toString()));
  }

  static String removeTransformParam(String name) {
    Matcher hasWidth = TRANSFORM_WITH_WIDTH.matcher(name);
    if (hasWidth.matches()) {
      return hasWidth.group(1);
    }

    return name;
  }
}
