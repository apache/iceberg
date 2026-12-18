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
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;

/** A reference to a function: an optional catalog and a possibly namespaced function name. */
public final class FunctionReference implements Serializable {
  private static final long serialVersionUID = 1L;

  /** The reserved catalog name that always resolves to the built-in Iceberg functions. */
  public static final String ICEBERG_FUNCTIONS = "iceberg_functions";

  /** The reserved catalog name for SQL functions. */
  public static final String SQL_FUNCTIONS = "sql_functions";

  /**
   * Creates a reference to a function without a catalog.
   *
   * @param identifier one or more name levels, ending with the function name
   * @return a function reference
   */
  public static FunctionReference of(List<String> identifier) {
    return of(null, identifier);
  }

  /**
   * Creates a reference to a function in a catalog.
   *
   * @param catalog a catalog name, or null for no catalog
   * @param identifier one or more name levels, ending with the function name
   * @return a function reference
   */
  public static FunctionReference of(String catalog, List<String> identifier) {
    return new FunctionReference(catalog, identifier);
  }

  /**
   * Creates a reference to a built-in function in the {@code iceberg_functions} catalog.
   *
   * @param name the single-part function name
   * @return a function reference
   */
  public static FunctionReference iceberg(String name) {
    return new FunctionReference(ICEBERG_FUNCTIONS, Collections.singletonList(name));
  }

  private final String catalog;
  private final List<String> identifier;

  private FunctionReference(String catalog, List<String> identifier) {
    Preconditions.checkArgument(
        catalog == null || !catalog.isEmpty(), "Invalid function catalog: empty");
    Preconditions.checkArgument(identifier != null, "Invalid function identifier: null");
    Preconditions.checkArgument(
        !identifier.isEmpty(), "Invalid function identifier: missing function name");
    for (String part : identifier) {
      Preconditions.checkArgument(
          part != null && !part.isEmpty(), "Invalid function identifier: empty name");
    }

    this.catalog = catalog;
    this.identifier = Lists.newArrayList(identifier);
  }

  /**
   * Returns the catalog of this function reference.
   *
   * @return the catalog name, or null if the reference has no catalog
   */
  public String catalog() {
    return catalog;
  }

  /**
   * Returns the levels of the function name, ending with the function name.
   *
   * @return an immutable list of name levels
   */
  public List<String> identifier() {
    return Collections.unmodifiableList(identifier);
  }

  /**
   * Returns the last level of the function name.
   *
   * @return the function name
   */
  public String name() {
    return identifier.get(identifier.size() - 1);
  }

  @Override
  public boolean equals(Object other) {
    if (this == other) {
      return true;
    } else if (!(other instanceof FunctionReference)) {
      return false;
    }

    FunctionReference that = (FunctionReference) other;
    return Objects.equals(catalog, that.catalog) && identifier.equals(that.identifier);
  }

  @Override
  public int hashCode() {
    return Objects.hash(catalog, identifier);
  }

  @Override
  public String toString() {
    String joined = String.join(".", identifier);
    return catalog != null ? catalog + "." + joined : joined;
  }
}
