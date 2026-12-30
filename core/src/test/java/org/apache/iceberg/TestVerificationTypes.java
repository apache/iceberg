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
package org.apache.iceberg;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.assertj.core.api.Assumptions.assumeThat;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.List;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.JsonUtil;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

class TestVerificationTypes {

  private static final List<String> SURFACES =
      List.of("primitive", "nested", "variant", "geospatial");

  private static final int FIELD_ID = 1000;

  @ParameterizedTest(name = "{0}")
  @MethodSource("cases")
  void fixtureCase(String name, JsonNode testCase) throws IOException {
    JsonNode input = testCase.get("input");
    if (!testCase.get("valid").asBoolean()) {
      assertThat(catchThrowable(() -> parse(input)))
          .as("%s must be rejected", input)
          .isInstanceOf(IllegalArgumentException.class);
      return;
    }

    Schema schema = parse(input);
    assertThat(decoded(schema.columns().get(0).type())).isEqualTo(testCase.get("decoded"));

    if (testCase.has("canonical")) {
      JsonNode written = JsonUtil.mapper().readTree(SchemaParser.toJson(schema));
      assertThat(written.get("fields").get(0).get("type")).isEqualTo(testCase.get("canonical"));
    }
  }

  private static List<Arguments> cases() throws IOException {
    String dir = System.getProperty("verificationDir");
    if (System.getenv("GITHUB_ACTIONS") != null) {
      assertThat(dir).as("verificationDir must be set on CI").isNotNull();
    }

    assumeThat(dir).as("verificationDir is not set").isNotNull();
    Path root = Paths.get(dir, "table-spec", "types");

    List<Arguments> cases = Lists.newArrayList();
    for (String surface : SURFACES) {
      JsonNode array =
          JsonUtil.mapper()
              .readTree(root.resolve(surface).resolve("cases.json").toFile())
              .get("cases");
      assertThat(array).as("cases in %s", surface).isNotEmpty();
      array.forEach(node -> cases.add(Arguments.of(surface + "/" + node.get("id").asText(), node)));
    }

    return cases;
  }

  private static Schema parse(JsonNode type) {
    ObjectNode field =
        JsonUtil.mapper()
            .createObjectNode()
            .put("id", FIELD_ID)
            .put("name", "f")
            .put("required", false);
    field.set("type", type);
    ObjectNode struct = JsonUtil.mapper().createObjectNode().put("type", "struct");
    struct.putArray("fields").add(field);
    return SchemaParser.fromJson(struct);
  }

  private static JsonNode decoded(Type type) {
    ObjectNode node = JsonUtil.mapper().createObjectNode();
    switch (type.typeId()) {
      case DECIMAL:
        Types.DecimalType decimal = (Types.DecimalType) type;
        return node.put("type", "decimal")
            .put("precision", decimal.precision())
            .put("scale", decimal.scale());
      case FIXED:
        return node.put("type", "fixed").put("length", ((Types.FixedType) type).length());
      case GEOMETRY:
        return node.put("type", "geometry").put("crs", ((Types.GeometryType) type).crs());
      case GEOGRAPHY:
        Types.GeographyType geography = (Types.GeographyType) type;
        return node.put("type", "geography")
            .put("crs", geography.crs())
            .put("algorithm", geography.algorithm().toString());
      case STRUCT:
        ArrayNode fields = node.put("type", "struct").putArray("fields");
        for (Types.NestedField field : type.asStructType().fields()) {
          fields
              .addObject()
              .put("id", field.fieldId())
              .put("name", field.name())
              .put("required", field.isRequired())
              .set("type", decoded(field.type()));
        }

        return node;
      case LIST:
        Types.ListType list = type.asListType();
        node.put("type", "list")
            .put("element-id", list.elementId())
            .put("element-required", list.isElementRequired())
            .set("element", decoded(list.elementType()));
        return node;
      case MAP:
        Types.MapType map = type.asMapType();
        node.put("type", "map").put("key-id", map.keyId()).set("key", decoded(map.keyType()));
        node.put("value-id", map.valueId())
            .put("value-required", map.isValueRequired())
            .set("value", decoded(map.valueType()));
        return node;
      default:
        return node.put("type", type.toString());
    }
  }
}
