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
package org.apache.iceberg.util;

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.JsonFactoryBuilder;
import com.fasterxml.jackson.core.JsonGenerator;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.io.InputStream;
import java.io.StringWriter;
import java.io.UncheckedIOException;
import java.io.Writer;
import java.nio.ByteBuffer;
import java.util.Iterator;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableList;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableSet;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.relocated.com.google.common.io.BaseEncoding;

public class JsonUtil {

  private JsonUtil() {}

  private static final JsonFactory FACTORY =
      new JsonFactoryBuilder()
          .configure(JsonFactory.Feature.INTERN_FIELD_NAMES, false)
          .configure(JsonFactory.Feature.FAIL_ON_SYMBOL_HASH_OVERFLOW, false)
          .build();
  private static final ObjectMapper MAPPER = new ObjectMapper(FACTORY);

  /**
   * Writes JSON with the given function and returns it as a string.
   *
   * @param toJson a function that writes JSON to a {@link JsonWriter}
   * @param pretty whether to pretty-print JSON for readability
   * @return a JSON string
   */
  public static String generateJson(IOConsumer<JsonWriter> toJson, boolean pretty) {
    StringWriter out = new StringWriter();
    try (JsonWriter writer = newJsonWriter(out, pretty)) {
      toJson.accept(writer);
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }

    return out.toString();
  }

  /**
   * Creates a {@link JsonWriter} that writes JSON to a {@link Writer}.
   *
   * <p>Closing the returned writer flushes it, but does not close the {@link Writer}.
   *
   * @param writer a writer that receives the JSON
   * @param pretty whether to pretty-print JSON for readability
   * @return a writer that must be closed by the caller
   */
  public static JsonWriter newJsonWriter(Writer writer, boolean pretty) throws IOException {
    JsonGenerator generator = FACTORY.createGenerator(writer);
    generator.disable(JsonGenerator.Feature.AUTO_CLOSE_TARGET);
    if (pretty) {
      generator.useDefaultPrettyPrinter();
    }

    return Jackson2JsonWriter.owning(generator);
  }

  /**
   * Parses JSON from a stream. The stream is not closed.
   *
   * <p>Malformed or empty input fails with an {@link IOException}.
   *
   * @param stream a stream of UTF-8 encoded JSON
   * @return the parsed {@link JsonTree}
   */
  public static JsonTree parseJson(InputStream stream) throws IOException {
    JsonNode node = MAPPER.reader().without(JsonParser.Feature.AUTO_CLOSE_SOURCE).readTree(stream);
    if (node == null || node.isMissingNode()) {
      throw new IOException("No content to map due to end-of-input");
    }

    return Jackson2JsonTree.of(node);
  }

  /**
   * Parses a JSON string.
   *
   * <p>Malformed or empty input fails with an {@link UncheckedIOException}.
   *
   * @param json a JSON string
   * @return the parsed {@link JsonTree}
   */
  public static JsonTree parseJson(String json) {
    JsonNode node;
    try {
      node = MAPPER.readTree(json);
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }

    if (node == null || node.isMissingNode()) {
      throw new UncheckedIOException(
          new IOException("No content to map due to end-of-input: " + json));
    }

    return Jackson2JsonTree.of(node);
  }

  // ---------------------------------------------------------------------------
  // Jackson 2 support, deprecated and to be removed
  // ---------------------------------------------------------------------------

  /**
   * Returns a view of a Jackson 2 node that can be passed to methods that take a {@link JsonTree}.
   *
   * @deprecated since 1.13.0, will be removed in 1.14.0; only used by the deprecated Jackson 2
   *     overloads, which take their place.
   */
  @Deprecated
  public static JsonTree wrap(JsonNode node) {
    return Jackson2JsonTree.of(node);
  }

  /**
   * Creates a {@link JsonWriter} that writes to a Jackson 2 generator.
   *
   * @deprecated since 1.13.0, will be removed in 1.14.0; only used by the deprecated Jackson 2
   *     overloads, which take their place.
   */
  @Deprecated
  public static JsonWriter newJsonWriter(JsonGenerator generator) {
    return Jackson2JsonWriter.borrowing(generator);
  }

  private static JsonNode unwrap(JsonTree tree) {
    return tree == null ? null : ((Jackson2JsonTree) tree).node();
  }

  /**
   * Returns the shared Jackson 2 {@link JsonFactory}.
   *
   * @deprecated since 1.13.0, will be removed in 1.14.0; use {@link #generateJson(IOConsumer,
   *     boolean)} or {@link #parseJson(String)} instead.
   */
  @Deprecated
  public static JsonFactory factory() {
    return FACTORY;
  }

  /**
   * Returns the shared Jackson 2 {@link ObjectMapper}.
   *
   * @deprecated since 1.13.0, will be removed in 1.14.0; use {@link #generateJson(IOConsumer,
   *     boolean)} and {@link #parseJson(String)} instead.
   */
  @Deprecated
  public static ObjectMapper mapper() {
    return MAPPER;
  }

  /**
   * A function that writes JSON using a Jackson 2 {@link JsonGenerator}.
   *
   * @deprecated since 1.13.0, will be removed in 1.14.0; use a {@link IOConsumer} with {@link
   *     #generateJson(IOConsumer, boolean)} instead.
   */
  @Deprecated
  @FunctionalInterface
  public interface ToJson {
    void generate(JsonGenerator gen) throws IOException;
  }

  /**
   * Helper for writing JSON with a Jackson 2 JsonGenerator.
   *
   * @deprecated since 1.13.0, will be removed in 1.14.0; use {@link #generateJson(IOConsumer,
   *     boolean)} instead.
   */
  @Deprecated
  public static String generate(ToJson toJson, boolean pretty) {
    try (StringWriter writer = new StringWriter();
        JsonGenerator generator = JsonUtil.factory().createGenerator(writer)) {
      if (pretty) {
        generator.useDefaultPrettyPrinter();
      }
      toJson.generate(generator);
      generator.flush();
      return writer.toString();

    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  /**
   * A function that parses JSON from a Jackson 2 {@link JsonNode}.
   *
   * @deprecated since 1.13.0, will be removed in 1.14.0; use {@link #parseJson(String)} and a
   *     function of {@link JsonTree} instead.
   */
  @Deprecated
  @FunctionalInterface
  public interface FromJson<T> {
    T parse(JsonNode node);
  }

  /**
   * Helper for parsing JSON from a String using a Jackson 2 {@link FromJson} function.
   *
   * @deprecated since 1.13.0, will be removed in 1.14.0; use {@link #parseJson(String)} instead.
   */
  @Deprecated
  public static <T> T parse(String json, FromJson<T> parser) {
    try {
      return parser.parse(JsonUtil.mapper().readValue(json, JsonNode.class));
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  /**
   * @deprecated since 1.13.0, will be removed in 1.14.0; use the overload that takes a {@link
   *     JsonTree} instead.
   */
  @Deprecated
  public static JsonNode get(String property, JsonNode node) {
    return unwrap(get(property, wrap(node)));
  }

  /**
   * @deprecated since 1.13.0, will be removed in 1.14.0; use the overload that takes a {@link
   *     JsonTree} instead.
   */
  @Deprecated
  public static int getInt(String property, JsonNode node) {
    return getInt(property, wrap(node));
  }

  /**
   * @deprecated since 1.13.0, will be removed in 1.14.0; use the overload that takes a {@link
   *     JsonTree} instead.
   */
  @Deprecated
  public static Integer getIntOrNull(String property, JsonNode node) {
    return getIntOrNull(property, wrap(node));
  }

  /**
   * @deprecated since 1.13.0, will be removed in 1.14.0; use the overload that takes a {@link
   *     JsonTree} instead.
   */
  @Deprecated
  public static Long getLongOrNull(String property, JsonNode node) {
    return getLongOrNull(property, wrap(node));
  }

  /**
   * @deprecated since 1.13.0, will be removed in 1.14.0; use the overload that takes a {@link
   *     JsonTree} instead.
   */
  @Deprecated
  public static long getLong(String property, JsonNode node) {
    return getLong(property, wrap(node));
  }

  /**
   * @deprecated since 1.13.0, will be removed in 1.14.0; use the overload that takes a {@link
   *     JsonTree} instead.
   */
  @Deprecated
  public static Boolean getBoolOrNull(String property, JsonNode node) {
    return getBoolOrNull(property, wrap(node));
  }

  /**
   * @deprecated since 1.13.0, will be removed in 1.14.0; use the overload that takes a {@link
   *     JsonTree} instead.
   */
  @Deprecated
  public static boolean getBool(String property, JsonNode node) {
    return getBool(property, wrap(node));
  }

  /**
   * @deprecated since 1.13.0, will be removed in 1.14.0; use the overload that takes a {@link
   *     JsonTree} instead.
   */
  @Deprecated
  public static String getString(String property, JsonNode node) {
    return getString(property, wrap(node));
  }

  /**
   * @deprecated since 1.13.0, will be removed in 1.14.0; use the overload that takes a {@link
   *     JsonTree} instead.
   */
  @Deprecated
  public static String getStringOrNull(String property, JsonNode node) {
    return getStringOrNull(property, wrap(node));
  }

  /**
   * @deprecated since 1.13.0, will be removed in 1.14.0; use the overload that takes a {@link
   *     JsonTree} instead.
   */
  @Deprecated
  public static String getDurationStringOrNull(String property, JsonNode node) {
    return getDurationStringOrNull(property, wrap(node));
  }

  /**
   * @deprecated since 1.13.0, will be removed in 1.14.0; use the overload that takes a {@link
   *     JsonTree} instead.
   */
  @Deprecated
  public static ByteBuffer getByteBufferOrNull(String property, JsonNode node) {
    return getByteBufferOrNull(property, wrap(node));
  }

  /**
   * @deprecated since 1.13.0, will be removed in 1.14.0; use the overload that takes a {@link
   *     JsonTree} instead.
   */
  @Deprecated
  public static Map<String, String> getStringMapOrNull(String property, JsonNode node) {
    return getStringMapOrNull(property, wrap(node));
  }

  /**
   * @deprecated since 1.13.0, will be removed in 1.14.0; use the overload that takes a {@link
   *     JsonTree} instead.
   */
  @Deprecated
  public static Map<String, String> getStringMap(String property, JsonNode node) {
    return getStringMap(property, wrap(node));
  }

  /**
   * @deprecated since 1.13.0, will be removed in 1.14.0; use the overload that takes a {@link
   *     JsonTree} instead.
   */
  @Deprecated
  public static Map<String, String> getStringMapNullableValues(String property, JsonNode node) {
    return getStringMapNullableValues(property, wrap(node));
  }

  /**
   * @deprecated since 1.13.0, will be removed in 1.14.0; use the overload that takes a {@link
   *     JsonTree} instead.
   */
  @Deprecated
  public static String[] getStringArray(JsonNode node) {
    return getStringArray(wrap(node));
  }

  /**
   * @deprecated since 1.13.0, will be removed in 1.14.0; use the overload that takes a {@link
   *     JsonTree} instead.
   */
  @Deprecated
  public static String[] getStringArray(String property, JsonNode node) {
    return getStringArray(property, wrap(node));
  }

  /**
   * @deprecated since 1.13.0, will be removed in 1.14.0; use the overload that takes a {@link
   *     JsonTree} instead.
   */
  @Deprecated
  public static List<String> getStringList(String property, JsonNode node) {
    return getStringList(property, wrap(node));
  }

  /**
   * @deprecated since 1.13.0, will be removed in 1.14.0; use the overload that takes a {@link
   *     JsonTree} instead.
   */
  @Deprecated
  public static Set<String> getStringSet(String property, JsonNode node) {
    return getStringSet(property, wrap(node));
  }

  /**
   * @deprecated since 1.13.0, will be removed in 1.14.0; use the overload that takes a {@link
   *     JsonTree} instead.
   */
  @Deprecated
  public static List<String> getStringListOrNull(String property, JsonNode node) {
    return getStringListOrNull(property, wrap(node));
  }

  /**
   * @deprecated since 1.13.0, will be removed in 1.14.0; use the overload that takes a {@link
   *     JsonTree} instead.
   */
  @Deprecated
  public static int[] getIntArrayOrNull(String property, JsonNode node) {
    return getIntArrayOrNull(property, wrap(node));
  }

  /**
   * @deprecated since 1.13.0, will be removed in 1.14.0; use the overload that takes a {@link
   *     JsonTree} instead.
   */
  @Deprecated
  public static List<Integer> getIntegerList(String property, JsonNode node) {
    return getIntegerList(property, wrap(node));
  }

  /**
   * @deprecated since 1.13.0, will be removed in 1.14.0; use the overload that takes a {@link
   *     JsonTree} instead.
   */
  @Deprecated
  public static Set<Integer> getIntegerSetOrNull(String property, JsonNode node) {
    return getIntegerSetOrNull(property, wrap(node));
  }

  /**
   * @deprecated since 1.13.0, will be removed in 1.14.0; use the overload that takes a {@link
   *     JsonTree} instead.
   */
  @Deprecated
  public static Set<Integer> getIntegerSet(String property, JsonNode node) {
    return getIntegerSet(property, wrap(node));
  }

  /**
   * @deprecated since 1.13.0, will be removed in 1.14.0; use the overload that takes a {@link
   *     JsonTree} instead.
   */
  @Deprecated
  public static List<Long> getLongList(String property, JsonNode node) {
    return getLongList(property, wrap(node));
  }

  /**
   * @deprecated since 1.13.0, will be removed in 1.14.0; use the overload that takes a {@link
   *     JsonTree} instead.
   */
  @Deprecated
  public static List<Long> getLongListOrNull(String property, JsonNode node) {
    return getLongListOrNull(property, wrap(node));
  }

  /**
   * @deprecated since 1.13.0, will be removed in 1.14.0; use the overload that takes a {@link
   *     JsonTree} instead.
   */
  @Deprecated
  public static Set<Long> getLongSetOrNull(String property, JsonNode node) {
    return getLongSetOrNull(property, wrap(node));
  }

  /**
   * @deprecated since 1.13.0, will be removed in 1.14.0; use the overload that takes a {@link
   *     JsonTree} instead.
   */
  @Deprecated
  public static Set<Long> getLongSet(String property, JsonNode node) {
    return getLongSet(property, wrap(node));
  }

  /**
   * @deprecated since 1.13.0, will be removed in 1.14.0; use the overload that takes a {@link
   *     JsonTree} instead.
   */
  @Deprecated
  public static <T> List<T> getObjectListOrNull(
      String property, JsonNode node, FromJson<T> fromJson) {
    return getObjectListOrNull(property, wrap(node), t -> fromJson.parse(unwrap(t)));
  }

  /**
   * @deprecated since 1.13.0, will be removed in 1.14.0; use the overload that takes a {@link
   *     JsonTree} instead.
   */
  @Deprecated
  public static <T> List<T> getObjectList(String property, JsonNode node, FromJson<T> fromJson) {
    return getObjectList(property, wrap(node), t -> fromJson.parse(unwrap(t)));
  }

  /**
   * @deprecated since 1.13.0, will be removed in 1.14.0; use the overload that takes a {@link
   *     JsonWriter} instead.
   */
  @Deprecated
  public static void writeIntegerFieldIf(
      boolean condition, String key, Integer value, JsonGenerator generator) throws IOException {
    writeIntegerFieldIf(condition, key, value, newJsonWriter(generator));
  }

  /**
   * @deprecated since 1.13.0, will be removed in 1.14.0; use the overload that takes a {@link
   *     JsonWriter} instead.
   */
  @Deprecated
  public static void writeIntegerFieldIfPresent(String key, Integer value, JsonGenerator generator)
      throws IOException {
    writeIntegerFieldIfPresent(key, value, newJsonWriter(generator));
  }

  /**
   * @deprecated since 1.13.0, will be removed in 1.14.0; use the overload that takes a {@link
   *     JsonWriter} instead.
   */
  @Deprecated
  public static void writeLongFieldIf(
      boolean condition, String key, Long value, JsonGenerator generator) throws IOException {
    writeLongFieldIf(condition, key, value, newJsonWriter(generator));
  }

  /**
   * @deprecated since 1.13.0, will be removed in 1.14.0; use the overload that takes a {@link
   *     JsonWriter} instead.
   */
  @Deprecated
  public static void writeLongFieldIfPresent(String key, Long value, JsonGenerator generator)
      throws IOException {
    writeLongFieldIfPresent(key, value, newJsonWriter(generator));
  }

  /**
   * @deprecated since 1.13.0, will be removed in 1.14.0; use the overload that takes a {@link
   *     JsonWriter} instead.
   */
  @Deprecated
  public static void writeStringFieldIfPresent(String key, String value, JsonGenerator generator)
      throws IOException {
    writeStringFieldIfPresent(key, value, newJsonWriter(generator));
  }

  /**
   * @deprecated since 1.13.0, will be removed in 1.14.0; use the overload that takes a {@link
   *     JsonWriter} instead.
   */
  @Deprecated
  public static void writeIntegerArray(String property, Iterable<Integer> items, JsonGenerator gen)
      throws IOException {
    writeIntegerArray(property, items, newJsonWriter(gen));
  }

  /**
   * @deprecated since 1.13.0, will be removed in 1.14.0; use the overload that takes a {@link
   *     JsonWriter} instead.
   */
  @Deprecated
  public static void writeLongArray(String property, Iterable<Long> items, JsonGenerator gen)
      throws IOException {
    writeLongArray(property, items, newJsonWriter(gen));
  }

  /**
   * @deprecated since 1.13.0, will be removed in 1.14.0; use the overload that takes a {@link
   *     JsonWriter} instead.
   */
  @Deprecated
  public static void writeStringArray(String property, Iterable<String> items, JsonGenerator gen)
      throws IOException {
    writeStringArray(property, items, newJsonWriter(gen));
  }

  /**
   * @deprecated since 1.13.0, will be removed in 1.14.0; use the overload that takes a {@link
   *     JsonWriter} instead.
   */
  @Deprecated
  public static void writeStringMap(String property, Map<String, String> map, JsonGenerator gen)
      throws IOException {
    writeStringMap(property, map, newJsonWriter(gen));
  }

  // ---------------------------------------------------------------------------
  // Node getter methods
  // ---------------------------------------------------------------------------

  public static JsonTree get(String property, JsonTree node) {
    Preconditions.checkArgument(
        node.hasNonNull(property), "Cannot parse missing field: %s", property);
    return node.get(property);
  }

  public static int getInt(String property, JsonTree node) {
    Preconditions.checkArgument(node.has(property), "Cannot parse missing int: %s", property);
    JsonTree pNode = node.get(property);
    Preconditions.checkArgument(
        pNode != null && !pNode.isNull() && pNode.isIntegralNumber() && pNode.canConvertToInt(),
        "Cannot parse to an integer value: %s: %s",
        property,
        pNode);
    return pNode.asInt();
  }

  public static Integer getIntOrNull(String property, JsonTree node) {
    if (!node.hasNonNull(property)) {
      return null;
    }
    return getInt(property, node);
  }

  public static Long getLongOrNull(String property, JsonTree node) {
    if (!node.hasNonNull(property)) {
      return null;
    }
    return getLong(property, node);
  }

  public static long getLong(String property, JsonTree node) {
    Preconditions.checkArgument(node.has(property), "Cannot parse missing long: %s", property);
    JsonTree pNode = node.get(property);
    Preconditions.checkArgument(
        pNode != null && !pNode.isNull() && pNode.isIntegralNumber() && pNode.canConvertToLong(),
        "Cannot parse to a long value: %s: %s",
        property,
        pNode);
    return pNode.asLong();
  }

  public static Boolean getBoolOrNull(String property, JsonTree node) {
    if (!node.hasNonNull(property)) {
      return null;
    }
    return getBool(property, node);
  }

  public static boolean getBool(String property, JsonTree node) {
    Preconditions.checkArgument(node.has(property), "Cannot parse missing boolean: %s", property);
    JsonTree pNode = node.get(property);
    Preconditions.checkArgument(
        pNode != null && !pNode.isNull() && pNode.isBoolean(),
        "Cannot parse to a boolean value: %s: %s",
        property,
        pNode);
    return pNode.asBoolean();
  }

  public static String getString(String property, JsonTree node) {
    Preconditions.checkArgument(node.has(property), "Cannot parse missing string: %s", property);
    JsonTree pNode = node.get(property);
    Preconditions.checkArgument(
        pNode != null && !pNode.isNull() && pNode.isTextual(),
        "Cannot parse to a string value: %s: %s",
        property,
        pNode);
    return pNode.asText();
  }

  public static String getStringOrNull(String property, JsonTree node) {
    if (!node.has(property)) {
      return null;
    }
    JsonTree pNode = node.get(property);
    if (pNode != null && pNode.isNull()) {
      return null;
    }
    return getString(property, node);
  }

  public static String getDurationStringOrNull(String property, JsonTree node) {
    String value = getStringOrNull(property, node);
    if (value == null) {
      return null;
    }

    try {
      java.time.Duration.parse(value);
    } catch (RuntimeException e) {
      throw new IllegalArgumentException(
          String.format(
              "Cannot parse to a duration string value: %s: %s", property, node.get(property)),
          e);
    }

    return value;
  }

  public static ByteBuffer getByteBufferOrNull(String property, JsonTree node) {
    if (!node.has(property) || node.get(property).isNull()) {
      return null;
    }

    JsonTree pNode = node.get(property);
    Preconditions.checkArgument(
        pNode.isTextual(), "Cannot parse byte buffer from non-text value: %s: %s", property, pNode);
    return ByteBuffer.wrap(
        BaseEncoding.base16().decode(pNode.textValue().toUpperCase(Locale.ROOT)));
  }

  public static Map<String, String> getStringMapOrNull(String property, JsonTree node) {
    if (!node.has(property)) {
      return null;
    }

    return getStringMap(property, node);
  }

  public static Map<String, String> getStringMap(String property, JsonTree node) {
    Preconditions.checkArgument(node.has(property), "Cannot parse missing map: %s", property);
    JsonTree pNode = node.get(property);
    Preconditions.checkArgument(
        pNode != null && !pNode.isNull() && pNode.isObject(),
        "Cannot parse string map from non-object value: %s: %s",
        property,
        pNode);

    ImmutableMap.Builder<String, String> builder = ImmutableMap.builder();
    Iterator<String> fields = pNode.fieldNames();
    while (fields.hasNext()) {
      String field = fields.next();
      builder.put(field, getString(field, pNode));
    }
    return builder.build();
  }

  public static Map<String, String> getStringMapNullableValues(String property, JsonTree node) {
    Preconditions.checkArgument(node.has(property), "Cannot parse missing map: %s", property);
    JsonTree pNode = node.get(property);
    Preconditions.checkArgument(
        pNode != null && !pNode.isNull() && pNode.isObject(),
        "Cannot parse string map from non-object value: %s: %s",
        property,
        pNode);

    Map<String, String> map = Maps.newHashMap();
    Iterator<String> fields = pNode.fieldNames();
    while (fields.hasNext()) {
      String field = fields.next();
      map.put(field, getStringOrNull(field, pNode));
    }

    return map;
  }

  public static String[] getStringArray(JsonTree node) {
    Preconditions.checkArgument(
        node != null && !node.isNull() && node.isArray(),
        "Cannot parse string array from non-array: %s",
        node);
    String[] arr = new String[node.size()];
    for (int i = 0; i < arr.length; i++) {
      JsonTree element = node.get(i);
      Preconditions.checkArgument(
          element.isTextual(), "Cannot parse string from non-text value: %s", element);
      arr[i] = element.asText();
    }
    return arr;
  }

  public static String[] getStringArray(String property, JsonTree node) {
    return getStringList(property, node).toArray(new String[0]);
  }

  public static List<String> getStringList(String property, JsonTree node) {
    Preconditions.checkArgument(node.has(property), "Cannot parse missing list: %s", property);
    return ImmutableList.<String>builder()
        .addAll(new JsonStringArrayIterator(property, node))
        .build();
  }

  public static Set<String> getStringSet(String property, JsonTree node) {
    Preconditions.checkArgument(node.has(property), "Cannot parse missing set: %s", property);
    return ImmutableSet.<String>builder()
        .addAll(new JsonStringArrayIterator(property, node))
        .build();
  }

  public static List<String> getStringListOrNull(String property, JsonTree node) {
    if (!node.has(property) || node.get(property).isNull()) {
      return null;
    }

    return ImmutableList.<String>builder()
        .addAll(new JsonStringArrayIterator(property, node))
        .build();
  }

  public static int[] getIntArrayOrNull(String property, JsonTree node) {
    if (!node.has(property) || node.get(property).isNull()) {
      return null;
    }

    return ArrayUtil.toIntArray(getIntegerList(property, node));
  }

  public static List<Integer> getIntegerList(String property, JsonTree node) {
    Preconditions.checkArgument(node.has(property), "Cannot parse missing list: %s", property);
    return ImmutableList.<Integer>builder()
        .addAll(new JsonIntegerArrayIterator(property, node))
        .build();
  }

  public static Set<Integer> getIntegerSetOrNull(String property, JsonTree node) {
    if (!node.has(property) || node.get(property).isNull()) {
      return null;
    }

    return getIntegerSet(property, node);
  }

  public static Set<Integer> getIntegerSet(String property, JsonTree node) {
    Preconditions.checkArgument(node.has(property), "Cannot parse missing set: %s", property);
    return ImmutableSet.<Integer>builder()
        .addAll(new JsonIntegerArrayIterator(property, node))
        .build();
  }

  public static List<Long> getLongList(String property, JsonTree node) {
    Preconditions.checkArgument(node.has(property), "Cannot parse missing list: %s", property);
    return ImmutableList.<Long>builder().addAll(new JsonLongArrayIterator(property, node)).build();
  }

  public static List<Long> getLongListOrNull(String property, JsonTree node) {
    if (!node.has(property) || node.get(property).isNull()) {
      return null;
    }

    return ImmutableList.<Long>builder().addAll(new JsonLongArrayIterator(property, node)).build();
  }

  public static Set<Long> getLongSetOrNull(String property, JsonTree node) {
    if (!node.hasNonNull(property)) {
      return null;
    }

    return getLongSet(property, node);
  }

  public static Set<Long> getLongSet(String property, JsonTree node) {
    Preconditions.checkArgument(node.has(property), "Cannot parse missing set: %s", property);
    return ImmutableSet.<Long>builder().addAll(new JsonLongArrayIterator(property, node)).build();
  }

  public static <T> List<T> getObjectListOrNull(
      String property, JsonTree node, Function<JsonTree, T> fromJson) {
    if (!node.has(property)) {
      return null;
    }

    return getObjectList(property, node, fromJson);
  }

  public static <T> List<T> getObjectList(
      String property, JsonTree node, Function<JsonTree, T> fromJson) {
    Preconditions.checkArgument(node.has(property), "Cannot parse missing list: %s", property);
    Iterator<T> iter =
        new JsonArrayIterator<>(property, node) {
          @Override
          T convert(JsonTree element) {
            return fromJson.apply(element);
          }

          @Override
          void validate(JsonTree element) {
            Preconditions.checkArgument(
                element.isObject(), "Cannot parse object from non-object value: %s", element);
          }
        };

    return ImmutableList.copyOf(iter);
  }

  // ---------------------------------------------------------------------------
  // Generator write methods
  // ---------------------------------------------------------------------------

  public static void writeIntegerFieldIf(
      boolean condition, String key, Integer value, JsonWriter generator) throws IOException {
    if (condition) {
      generator.writeNumberField(key, value);
    }
  }

  public static void writeIntegerFieldIfPresent(String key, Integer value, JsonWriter generator)
      throws IOException {
    writeIntegerFieldIf(value != null, key, value, generator);
  }

  public static void writeLongFieldIf(
      boolean condition, String key, Long value, JsonWriter generator) throws IOException {
    if (condition) {
      generator.writeNumberField(key, value);
    }
  }

  public static void writeLongFieldIfPresent(String key, Long value, JsonWriter generator)
      throws IOException {
    writeLongFieldIf(value != null, key, value, generator);
  }

  public static void writeStringFieldIfPresent(String key, String value, JsonWriter generator)
      throws IOException {
    if (value != null) {
      generator.writeStringField(key, value);
    }
  }

  public static void writeIntegerArray(String property, Iterable<Integer> items, JsonWriter gen)
      throws IOException {
    gen.writeArrayFieldStart(property);
    for (Integer item : items) {
      gen.writeNumber(item);
    }
    gen.writeEndArray();
  }

  public static void writeLongArray(String property, Iterable<Long> items, JsonWriter gen)
      throws IOException {
    gen.writeArrayFieldStart(property);
    for (Long item : items) {
      gen.writeNumber(item);
    }
    gen.writeEndArray();
  }

  public static void writeStringArray(String property, Iterable<String> items, JsonWriter gen)
      throws IOException {
    gen.writeArrayFieldStart(property);
    for (String item : items) {
      gen.writeString(item);
    }
    gen.writeEndArray();
  }

  public static void writeStringMap(String property, Map<String, String> map, JsonWriter gen)
      throws IOException {
    gen.writeObjectFieldStart(property);
    for (Map.Entry<String, String> pair : map.entrySet()) {
      gen.writeStringField(pair.getKey(), pair.getValue());
    }
    gen.writeEndObject();
  }

  // ---------------------------------------------------------------------------
  // Internal iterator classes (package-private)
  // ---------------------------------------------------------------------------

  abstract static class JsonArrayIterator<T> implements Iterator<T> {

    private final Iterator<JsonTree> elements;

    JsonArrayIterator(String property, JsonTree node) {
      JsonTree pNode = node.get(property);
      Preconditions.checkArgument(
          pNode != null && !pNode.isNull() && pNode.isArray(),
          "Cannot parse JSON array from non-array value: %s: %s",
          property,
          pNode);
      this.elements = pNode.elements();
    }

    @Override
    public boolean hasNext() {
      return elements.hasNext();
    }

    @Override
    public T next() {
      JsonTree element = elements.next();
      validate(element);
      return convert(element);
    }

    abstract T convert(JsonTree element);

    abstract void validate(JsonTree element);
  }

  static class JsonStringArrayIterator extends JsonArrayIterator<String> {
    private final String property;

    JsonStringArrayIterator(String property, JsonTree node) {
      super(property, node);
      this.property = property;
    }

    @Override
    String convert(JsonTree element) {
      return element.asText();
    }

    @Override
    void validate(JsonTree element) {
      Preconditions.checkArgument(
          element.isTextual(),
          "Cannot parse string from non-text value in %s: %s",
          property,
          element);
    }
  }

  static class JsonIntegerArrayIterator extends JsonArrayIterator<Integer> {
    private final String property;

    JsonIntegerArrayIterator(String property, JsonTree node) {
      super(property, node);
      this.property = property;
    }

    @Override
    Integer convert(JsonTree element) {
      return element.asInt();
    }

    @Override
    void validate(JsonTree element) {
      Preconditions.checkArgument(
          element.isInt(), "Cannot parse integer from non-int value in %s: %s", property, element);
    }
  }

  static class JsonLongArrayIterator extends JsonArrayIterator<Long> {
    private final String property;

    JsonLongArrayIterator(String property, JsonTree node) {
      super(property, node);
      this.property = property;
    }

    @Override
    Long convert(JsonTree element) {
      return element.asLong();
    }

    @Override
    void validate(JsonTree element) {
      Preconditions.checkArgument(
          element.isIntegralNumber() && element.canConvertToLong(),
          "Cannot parse long from non-long value in %s: %s",
          property,
          element);
    }
  }
}
