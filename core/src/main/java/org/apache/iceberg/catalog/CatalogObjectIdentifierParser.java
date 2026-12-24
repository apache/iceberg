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
package org.apache.iceberg.catalog;

import com.fasterxml.jackson.core.JsonGenerator;
import com.fasterxml.jackson.databind.JsonNode;
import java.io.IOException;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.util.JsonTree;
import org.apache.iceberg.util.JsonUtil;
import org.apache.iceberg.util.JsonWriter;

/**
 * Parses {@link CatalogObjectIdentifier} from its JSON representation used by the REST catalog.
 *
 * <p>{@code CatalogObjectIdentifier.of("accounting", "tax", "paid")} serializes to {@code
 * ["accounting", "tax", "paid"]}.
 */
public class CatalogObjectIdentifierParser {

  private CatalogObjectIdentifierParser() {}

  public static String toJson(CatalogObjectIdentifier identifier) {
    return toJson(identifier, false);
  }

  public static String toJson(CatalogObjectIdentifier identifier, boolean pretty) {
    return JsonUtil.generateJson(gen -> toJson(identifier, gen), pretty);
  }

  /**
   * @deprecated since 1.13.0, will be removed in 1.14.0; use {@link
   *     #toJson(CatalogObjectIdentifier, JsonWriter)} instead.
   */
  @Deprecated
  public static void toJson(CatalogObjectIdentifier identifier, JsonGenerator generator)
      throws IOException {
    toJson(identifier, JsonUtil.newJsonWriter(generator));
  }

  public static void toJson(CatalogObjectIdentifier identifier, JsonWriter generator)
      throws IOException {
    Preconditions.checkArgument(null != identifier, "Invalid catalog object identifier: null");
    generator.writeArray(identifier.levels(), 0, identifier.length());
  }

  public static CatalogObjectIdentifier fromJson(String json) {
    Preconditions.checkArgument(
        json != null, "Cannot parse catalog object identifier from invalid JSON: null");
    Preconditions.checkArgument(
        !json.isEmpty(), "Cannot parse catalog object identifier from invalid JSON: ''");
    return CatalogObjectIdentifierParser.fromJson(JsonUtil.parseJson(json));
  }

  /**
   * @deprecated since 1.13.0, will be removed in 1.14.0; use {@link #fromJson(JsonTree)} instead.
   */
  @Deprecated
  public static CatalogObjectIdentifier fromJson(JsonNode node) {
    return fromJson(JsonUtil.wrap(node));
  }

  public static CatalogObjectIdentifier fromJson(JsonTree node) {
    return CatalogObjectIdentifier.of(JsonUtil.getStringArray(node));
  }
}
