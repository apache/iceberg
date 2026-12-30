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

import com.fasterxml.jackson.core.JsonGenerator;
import com.fasterxml.jackson.databind.JsonNode;
import java.io.IOException;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.util.JsonTree;
import org.apache.iceberg.util.JsonUtil;
import org.apache.iceberg.util.JsonWriter;

public class LabelsParser {
  private static final String OBJECT_LABELS = "object-labels";
  private static final String FIELDS = "fields";

  private LabelsParser() {}

  public static String toJson(Labels labels) {
    return toJson(labels, false);
  }

  public static String toJson(Labels labels, boolean pretty) {
    return JsonUtil.generateJson(gen -> toJson(labels, gen), pretty);
  }

  /**
   * @deprecated since 1.13.0, will be removed in 1.14.0; use {@link #toJson(Labels, JsonWriter)}
   *     instead.
   */
  @Deprecated
  public static void toJson(Labels labels, JsonGenerator gen) throws IOException {
    toJson(labels, JsonUtil.newJsonWriter(gen));
  }

  public static void toJson(Labels labels, JsonWriter gen) throws IOException {
    Preconditions.checkArgument(null != labels, "Invalid labels: null");

    gen.writeStartObject();

    if (!labels.objectLabels().isEmpty()) {
      JsonUtil.writeStringMap(OBJECT_LABELS, labels.objectLabels(), gen);
    }

    if (!labels.fields().isEmpty()) {
      gen.writeArrayFieldStart(FIELDS);
      for (FieldLabel fieldLabel : labels.fields()) {
        FieldLabelParser.toJson(fieldLabel, gen);
      }

      gen.writeEndArray();
    }

    gen.writeEndObject();
  }

  public static Labels fromJson(String json) {
    return LabelsParser.fromJson(JsonUtil.parseJson(json));
  }

  /**
   * @deprecated since 1.13.0, will be removed in 1.14.0; use {@link #fromJson(JsonTree)} instead.
   */
  @Deprecated
  public static Labels fromJson(JsonNode json) {
    return fromJson(JsonUtil.wrap(json));
  }

  public static Labels fromJson(JsonTree json) {
    Preconditions.checkArgument(null != json, "Cannot parse labels from null object");

    ImmutableLabels.Builder builder = ImmutableLabels.builder();

    if (json.hasNonNull(OBJECT_LABELS)) {
      builder.objectLabels(JsonUtil.getStringMap(OBJECT_LABELS, json));
    }

    if (json.hasNonNull(FIELDS)) {
      builder.fields(JsonUtil.getObjectList(FIELDS, json, FieldLabelParser::fromJson));
    }

    return builder.build();
  }
}
