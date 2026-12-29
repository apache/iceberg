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
package org.apache.iceberg.rest;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SchemaParser;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.rest.requests.CreateNamespaceRequest;
import org.apache.iceberg.rest.requests.CreateTableRequest;
import org.apache.iceberg.rest.requests.RenameTableRequest;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;

public class TestRESTSerializers {

  private static final ObjectMapper STRICT_MAPPER =
      RESTObjectMapper.mapper().copy().enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);

  @Test
  public void namespaceWithFailOnTrailingTokens() throws IOException {
    String json = "{\"namespace\":[\"a\",\"b\"],\"properties\":{\"x\":\"y\"}}";

    CreateNamespaceRequest request = STRICT_MAPPER.readValue(json, CreateNamespaceRequest.class);

    assertThat(request.namespace().levels()).containsExactly("a", "b");
    assertThat(request.properties()).containsEntry("x", "y");
  }

  @Test
  public void tableIdentifierWithFailOnTrailingTokens() throws IOException {
    String json =
        "{\"source\":{\"namespace\":[\"a\"],\"name\":\"t1\"},"
            + "\"destination\":{\"namespace\":[\"a\"],\"name\":\"t2\"}}";

    RenameTableRequest request = STRICT_MAPPER.readValue(json, RenameTableRequest.class);

    assertThat(request.source()).isEqualTo(TableIdentifier.of("a", "t1"));
    assertThat(request.destination()).isEqualTo(TableIdentifier.of("a", "t2"));
  }

  @Test
  public void schemaWithFailOnTrailingTokens() throws IOException {
    Schema schema = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()));
    String json =
        String.format(
            "{\"name\":\"t\",\"schema\":%s,\"properties\":{\"x\":\"y\"}}",
            SchemaParser.toJson(schema));

    CreateTableRequest request = STRICT_MAPPER.readValue(json, CreateTableRequest.class);

    assertThat(request.schema().asStruct()).isEqualTo(schema.asStruct());
    assertThat(request.properties()).containsEntry("x", "y");
  }

  @Test
  public void partitionSpecAndSortOrderWithFailOnTrailingTokens() throws IOException {
    Schema schema = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()));
    PartitionSpec spec = PartitionSpec.builderFor(schema).identity("id").build();
    SortOrder order = SortOrder.builderFor(schema).asc("id").build();
    CreateTableRequest expected =
        CreateTableRequest.builder()
            .withName("t")
            .withSchema(schema)
            .withPartitionSpec(spec)
            .withWriteOrder(order)
            .build();

    CreateTableRequest actual =
        STRICT_MAPPER.readValue(
            STRICT_MAPPER.writeValueAsString(expected), CreateTableRequest.class);

    assertThat(actual.spec()).isEqualTo(spec);
    assertThat(actual.writeOrder()).isEqualTo(order);
  }
}
