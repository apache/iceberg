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
package org.apache.iceberg.spark;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;

import java.util.List;
import java.util.stream.Stream;
import org.apache.iceberg.catalog.LoadContext;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.spark.source.SparkChangelogTable;
import org.apache.spark.sql.connector.catalog.Identifier;
import org.apache.spark.sql.connector.catalog.Table;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

class TestSparkCatalogLoadContext {
  private static final Identifier IDENT = Identifier.of(new String[] {"default"}, "table");

  private static Stream<LoadContext> loadContexts() {
    return Stream.of(
        LoadContext.empty(),
        LoadContext.builder().referencedBy(List.of(TableIdentifier.of("default", "view"))).build());
  }

  @ParameterizedTest
  @MethodSource("loadContexts")
  void loadTableAsOfVersionUsesLoadTableMatchingContext(LoadContext context) {
    assertThatThrownBy(() -> changelogCatalog(context).loadTable(IDENT, "1", context))
        .isInstanceOf(UnsupportedOperationException.class)
        .hasMessage("AS OF is not supported for changelogs");
  }

  @ParameterizedTest
  @MethodSource("loadContexts")
  void loadTableAsOfTimestampUsesLoadTableMatchingContext(LoadContext context) {
    assertThatThrownBy(() -> changelogCatalog(context).loadTable(IDENT, 1L, context))
        .isInstanceOf(UnsupportedOperationException.class)
        .hasMessage("AS OF is not supported for changelogs");
  }

  private static SparkCatalog changelogCatalog(LoadContext expectedContext) {
    Table table = mock(SparkChangelogTable.class);
    return new SparkCatalog() {
      @Override
      public Table loadTable(Identifier ident) {
        assertThat(expectedContext.referencedBy()).isEmpty();
        return table;
      }

      @Override
      public Table loadTable(Identifier ident, LoadContext context) {
        assertThat(expectedContext.referencedBy()).isNotEmpty();
        assertThat(context).isSameAs(expectedContext);
        return table;
      }
    };
  }
}
