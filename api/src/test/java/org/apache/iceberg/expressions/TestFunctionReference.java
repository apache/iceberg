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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.Locale;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class TestFunctionReference {
  @Test
  void identifierIsCopiedOnConstruction() {
    String[] identifier = {"ns", "f"};
    FunctionReference ref = Expressions.function("catalog", identifier);
    identifier[0] = "changed";

    assertThat(ref.identifier()).containsExactly("ns", "f");
  }

  @Test
  void identifierIsCopiedOnAccess() {
    FunctionReference ref = Expressions.function("catalog", "ns", "f");
    ref.identifier()[1] = "changed";

    assertThat(ref.identifier()).containsExactly("ns", "f");
  }

  @Test
  void referencesWithSameCatalogAndIdentifierAreEqual() {
    FunctionReference ref = Expressions.function("catalog", "ns", "f");
    FunctionReference same = Expressions.function("catalog", "ns", "f");

    assertThat(ref).isEqualTo(same).hasSameHashCodeAs(same);
  }

  @Test
  void otherCatalogsAreCaseSensitive() {
    FunctionReference ref = Expressions.function("Catalog", "NS", "F");

    assertThat(ref.catalog()).isEqualTo("Catalog");
    assertThat(ref.identifier()).containsExactly("NS", "F");
    assertThat(ref).isNotEqualTo(Expressions.function("catalog", "ns", "f"));
  }

  @ParameterizedTest
  @ValueSource(strings = {"iceberg_functions", "sql_functions"})
  void reservedCatalogsAreNormalizedToLowerCase(String catalog) {
    FunctionReference ref = Expressions.function(catalog.toUpperCase(Locale.ROOT), "If_Else");

    assertThat(ref.catalog()).isEqualTo(catalog);
    assertThat(ref.name()).isEqualTo("if_else");
    assertThat(ref).isEqualTo(Expressions.function(catalog, "if_else"));
  }

  @Test
  void identifierWithNullPartIsRejected() {
    assertThatThrownBy(() -> Expressions.function("catalog", "ns", null))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Invalid function identifier: contains null: [ns, null]");
  }
}
