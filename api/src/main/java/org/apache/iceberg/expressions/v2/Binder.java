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

import java.util.List;
import java.util.stream.Collectors;
import org.apache.iceberg.Accessor;
import org.apache.iceberg.Schema;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.types.Types;

/**
 * Resolves the references and functions of an unbound expression against a schema.
 *
 * <p>References are resolved by name or field ID; names are matched case-sensitively unless the
 * binder is built with case sensitivity off. Functions in the reserved {@code iceberg_functions}
 * catalog resolve to the built-in functions.
 */
public final class Binder {
  /**
   * Creates a case-sensitive binder.
   *
   * @param struct the struct type that rows of the bound expression conform to
   * @return a binder
   */
  public static Binder of(Types.StructType struct) {
    return builder(struct).build();
  }

  /**
   * Creates a builder for a binder.
   *
   * @param struct the struct type that rows of the bound expression conform to
   * @return a binder builder
   */
  public static Builder builder(Types.StructType struct) {
    return new Builder(struct);
  }

  /** A builder for {@link Binder}. */
  public static final class Builder {
    private final Types.StructType struct;
    private boolean caseSensitive = true;
    private FunctionResolver functions;

    private Builder(Types.StructType struct) {
      Preconditions.checkArgument(struct != null, "Invalid struct type: null");
      this.struct = struct;
    }

    /**
     * Sets whether field names are matched case-sensitively.
     *
     * @param caseSensitive whether name matching is case-sensitive
     * @return this for method chaining
     */
    @SuppressWarnings("checkstyle:HiddenField")
    public Builder caseSensitive(boolean caseSensitive) {
      this.caseSensitive = caseSensitive;
      return this;
    }

    @SuppressWarnings("checkstyle:HiddenField")
    Builder functions(FunctionResolver functions) {
      this.functions = functions;
      return this;
    }

    /**
     * Builds the binder.
     *
     * @return a binder for the configured struct type
     */
    public Binder build() {
      return new Binder(struct, caseSensitive, functions);
    }
  }

  private final Types.StructType struct;
  private final boolean caseSensitive;
  private final FunctionResolver functions;
  private final Schema schema;

  private Binder(Types.StructType struct, boolean caseSensitive, FunctionResolver functions) {
    this.struct = struct;
    this.caseSensitive = caseSensitive;
    this.functions = functions;
    this.schema = struct.asSchema();
  }

  /**
   * Binds an unbound expression.
   *
   * @param expression an unbound expression
   * @return the bound expression
   * @throws ValidationException if a reference or function cannot be resolved or types are
   *     incompatible
   */
  public BoundExpression bind(UnboundExpression expression) {
    return expression.bind(this);
  }

  /**
   * Binds an unbound predicate.
   *
   * @param predicate an unbound predicate
   * @return the bound predicate
   * @throws ValidationException if a reference or function cannot be resolved or types are
   *     incompatible
   */
  public BoundPredicate bind(UnboundPredicate predicate) {
    return predicate.bind(this);
  }

  /**
   * Binds an unbound value expression.
   *
   * @param expression an unbound value expression
   * @return the bound value expression
   * @throws ValidationException if a reference or function cannot be resolved or types are
   *     incompatible
   */
  public BoundValueExpression<?> bind(UnboundValueExpression expression) {
    return expression.bind(this);
  }

  /**
   * Returns the struct type this binder resolves references against.
   *
   * @return the struct type
   */
  public Types.StructType struct() {
    return struct;
  }

  /**
   * Returns whether field names are matched case-sensitively.
   *
   * @return true if name matching is case-sensitive
   */
  public boolean isCaseSensitive() {
    return caseSensitive;
  }

  BoundReference<?> reference(String name) {
    Types.NestedField field =
        caseSensitive ? schema.findField(name) : schema.caseInsensitiveFindField(name);
    ValidationException.check(field != null, "Cannot find field '%s' in struct: %s", name, struct);

    return boundReference(field, schema.findColumnName(field.fieldId()));
  }

  BoundReference<?> reference(int id) {
    Types.NestedField field = schema.findField(id);
    ValidationException.check(
        field != null, "Cannot find field with ID %s in struct: %s", id, struct);

    return boundReference(field, schema.findColumnName(id));
  }

  private BoundReference<?> boundReference(Types.NestedField field, String name) {
    Accessor<StructLike> accessor = schema.accessorForField(field.fieldId());
    ValidationException.check(
        accessor != null,
        "Cannot bind reference '%s': fields inside lists and maps cannot be accessed",
        name);

    return new BoundReference<>(field, accessor, name);
  }

  BoundFunction<?> function(FunctionReference ref, List<BoundExpression> arguments) {
    if (FunctionReference.ICEBERG_FUNCTIONS.equalsIgnoreCase(ref.catalog())) {
      return IcebergFunctions.bind(ref, arguments);
    }

    if (functions != null) {
      BoundFunction<?> resolved = functions.resolve(ref, arguments);
      if (resolved != null) {
        return resolved;
      }
    }

    String argumentTypes =
        arguments.stream()
            .map(argument -> argument.type().toString())
            .collect(Collectors.joining(", "));
    throw new ValidationException("Cannot resolve function: %s(%s)", ref, argumentTypes);
  }
}
