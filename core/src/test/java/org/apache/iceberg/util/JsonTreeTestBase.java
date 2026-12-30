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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.IOException;
import java.util.Iterator;
import java.util.List;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

/** Tests the {@link JsonTree} that is backed by a JSON library, which is created by subclasses. */
abstract class JsonTreeTestBase {

  /** Parses a JSON document with the JSON library that is tested. */
  abstract JsonTree parse(String json) throws IOException;

  @Test
  void testObject() throws IOException {
    JsonTree tree = parse("{\"b\":1,\"a\":\"x\",\"c\":null}");

    assertThat(tree.isObject()).isTrue();
    assertThat(tree.isArray()).isFalse();
    assertThat(tree.size()).isEqualTo(3);
    assertThat(tree.isEmpty()).isFalse();
    assertThat(tree.has("a")).isTrue();
    assertThat(tree.has("c")).isTrue();
    assertThat(tree.has("d")).isFalse();
    assertThat(tree.hasNonNull("a")).isTrue();
    assertThat(tree.hasNonNull("c")).isFalse();
    assertThat(tree.hasNonNull("d")).isFalse();
    assertThat(tree.get("a").textValue()).isEqualTo("x");
    assertThat(tree.get("b").intValue()).isEqualTo(1);
    assertThat(tree.get("c").isNull()).isTrue();
    assertThat(tree.get("d")).isNull();
    assertThat(tree.get(0)).isNull();
  }

  @Test
  void testObjectKeepsTheOrderOfTheDocument() throws IOException {
    JsonTree tree = parse("{\"z\":1,\"a\":2,\"m\":3}");

    assertThat(names(tree.fieldNames())).containsExactly("z", "a", "m");
    assertThat(values(tree.elements())).containsExactly("1", "2", "3");
  }

  @Test
  void testEmptyObject() throws IOException {
    JsonTree tree = parse("{}");

    assertThat(tree.isObject()).isTrue();
    assertThat(tree.size()).isEqualTo(0);
    assertThat(tree.isEmpty()).isTrue();
    assertThat(tree.fieldNames()).isExhausted();
    assertThat(tree.elements()).isExhausted();
  }

  @Test
  void testArray() throws IOException {
    JsonTree tree = parse("[1,\"a\",null,[2],{\"k\":true}]");

    assertThat(tree.isArray()).isTrue();
    assertThat(tree.isObject()).isFalse();
    assertThat(tree.size()).isEqualTo(5);
    assertThat(tree.get(0).intValue()).isEqualTo(1);
    assertThat(tree.get(1).textValue()).isEqualTo("a");
    assertThat(tree.get(2).isNull()).isTrue();
    assertThat(tree.get(3).isArray()).isTrue();
    assertThat(tree.get(3).get(0).intValue()).isEqualTo(2);
    assertThat(tree.get(4).get("k").booleanValue()).isTrue();
    assertThat(tree.get(5)).isNull();
    assertThat(tree.get(-1)).isNull();
    assertThat(tree.get("k")).isNull();
    assertThat(tree.has("k")).isFalse();
    assertThat(tree.fieldNames()).isExhausted();
  }

  @Test
  void testIterationOverElements() throws IOException {
    JsonTree array = parse("[\"a\",\"b\",\"c\"]");
    JsonTree object = parse("{\"x\":\"a\",\"y\":\"b\"}");

    List<String> fromArray = Lists.newArrayList();
    for (JsonTree element : array) {
      fromArray.add(element.textValue());
    }

    List<String> fromObject = Lists.newArrayList();
    for (JsonTree element : object) {
      fromObject.add(element.textValue());
    }

    assertThat(fromArray).containsExactly("a", "b", "c");
    assertThat(fromObject).containsExactly("a", "b");
    assertThat(values(array.elements())).hasSize(3);
  }

  @Test
  void testIteratorsAreReadOnly() throws IOException {
    JsonTree object = parse("{\"a\":1,\"b\":2}");
    JsonTree array = parse("[1,2]");
    Iterator<String> names = object.fieldNames();
    Iterator<JsonTree> values = object.elements();
    Iterator<JsonTree> elements = array.elements();
    names.next();
    values.next();
    elements.next();

    assertThatThrownBy(names::remove)
        .isInstanceOf(UnsupportedOperationException.class)
        .hasMessage(null);
    assertThatThrownBy(values::remove)
        .isInstanceOf(UnsupportedOperationException.class)
        .hasMessage(null);
    assertThatThrownBy(elements::remove)
        .isInstanceOf(UnsupportedOperationException.class)
        .hasMessage(null);
    assertThat(object.toString()).isEqualTo("{\"a\":1,\"b\":2}");
    assertThat(array.toString()).isEqualTo("[1,2]");
  }

  @ParameterizedTest
  @ValueSource(strings = {"1", "1.5", "\"a\"", "true", "null"})
  void testScalarsHaveNoChildren(String json) throws IOException {
    JsonTree tree = parse(json);

    assertThat(tree.isObject()).isFalse();
    assertThat(tree.isArray()).isFalse();
    assertThat(tree.size()).isEqualTo(0);
    assertThat(tree.isEmpty()).isTrue();
    assertThat(tree.has("a")).isFalse();
    assertThat(tree.hasNonNull("a")).isFalse();
    assertThat(tree.get("a")).isNull();
    assertThat(tree.get(0)).isNull();
    assertThat(tree.elements()).isExhausted();
    assertThat(tree.fieldNames()).isExhausted();
  }

  @Test
  void testTypesOfValues() throws IOException {
    JsonTree tree =
        parse(
            "{\"string\":\"a\",\"int\":1,\"long\":10000000000,\"float\":1.5,"
                + "\"true\":true,\"false\":false,\"null\":null,\"array\":[],\"object\":{}}");

    assertThat(tree.get("string").isTextual()).isTrue();
    assertThat(tree.get("int").isTextual()).isFalse();
    assertThat(tree.get("null").isNull()).isTrue();
    assertThat(tree.get("string").isNull()).isFalse();
    assertThat(tree.get("true").isBoolean()).isTrue();
    assertThat(tree.get("false").isBoolean()).isTrue();
    assertThat(tree.get("string").isBoolean()).isFalse();
    assertThat(tree.get("int").isIntegralNumber()).isTrue();
    assertThat(tree.get("long").isIntegralNumber()).isTrue();
    assertThat(tree.get("float").isIntegralNumber()).isFalse();
    assertThat(tree.get("float").isFloatingPointNumber()).isTrue();
    assertThat(tree.get("int").isFloatingPointNumber()).isFalse();
    assertThat(tree.get("string").isIntegralNumber()).isFalse();
    assertThat(tree.get("int").isNumber()).isTrue();
    assertThat(tree.get("long").isNumber()).isTrue();
    assertThat(tree.get("float").isNumber()).isTrue();
    assertThat(tree.get("string").isNumber()).isFalse();
    assertThat(tree.get("true").isNumber()).isFalse();
    assertThat(tree.get("null").isNumber()).isFalse();
    assertThat(tree.get("array").isNumber()).isFalse();
    assertThat(tree.get("object").isNumber()).isFalse();
    assertThat(tree.get("array").isArray()).isTrue();
    assertThat(tree.get("object").isObject()).isTrue();
  }

  @ParameterizedTest
  @CsvSource(
      delimiter = '|',
      value = {
        "0|true|true|true",
        "-1|true|true|true",
        "2147483647|true|true|true",
        "-2147483648|true|true|true",
        "2147483648|false|true|false",
        "-2147483649|false|true|false",
        "9223372036854775807|false|true|false",
        "9223372036854775808|false|false|false",
        "-9223372036854775808|false|true|false",
        "-9223372036854775809|false|false|false",
        "1.0|false|true|true",
        "1.5|false|true|true",
        "2147483647.5|false|true|false",
        "2147483648.5|false|true|false",
        "1e10|false|true|false",
        "1e19|false|false|false",
        "\"5\"|false|false|false",
        "true|false|false|false",
        "null|false|false|false",
        "[1]|false|false|false",
        "{}|false|false|false"
      })
  void testIntegerRanges(
      String json, boolean isInt, boolean canConvertToLong, boolean canConvertToInt)
      throws IOException {
    JsonTree tree = parse(json);

    assertThat(tree.isInt()).as("isInt").isEqualTo(isInt);
    assertThat(tree.canConvertToLong()).as("canConvertToLong").isEqualTo(canConvertToLong);
    assertThat(tree.canConvertToInt()).as("canConvertToInt").isEqualTo(canConvertToInt);
  }

  @Test
  void testNumberValues() throws IOException {
    JsonTree integer = parse("42");
    JsonTree large = parse("10000000000");
    JsonTree fraction = parse("2.5");

    assertThat(integer.intValue()).isEqualTo(42);
    assertThat(integer.longValue()).isEqualTo(42L);
    assertThat(integer.floatValue()).isEqualTo(42.0f);
    assertThat(integer.doubleValue()).isEqualTo(42.0d);
    assertThat(large.longValue()).isEqualTo(10_000_000_000L);
    assertThat(large.doubleValue()).isEqualTo(1.0E10d);
    assertThat(fraction.floatValue()).isEqualTo(2.5f);
    assertThat(fraction.doubleValue()).isEqualTo(2.5d);
    assertThat(fraction.intValue()).isEqualTo(2);
    assertThat(fraction.longValue()).isEqualTo(2L);
  }

  @Test
  void testNumberValuesOfOtherValues() throws IOException {
    for (String json : new String[] {"\"5\"", "true", "null", "[1]", "{}"}) {
      JsonTree tree = parse(json);

      assertThat(tree.intValue()).as(json).isEqualTo(0);
      assertThat(tree.longValue()).as(json).isEqualTo(0L);
      assertThat(tree.floatValue()).as(json).isEqualTo(0.0f);
      assertThat(tree.doubleValue()).as(json).isEqualTo(0.0d);
    }
  }

  @Test
  void testBooleanValues() throws IOException {
    assertThat(parse("true").booleanValue()).isTrue();
    assertThat(parse("false").booleanValue()).isFalse();
    assertThat(parse("\"true\"").booleanValue()).isFalse();
    assertThat(parse("1").booleanValue()).isFalse();
    assertThat(parse("null").booleanValue()).isFalse();
  }

  @Test
  void testTextValue() throws IOException {
    assertThat(parse("\"abc\"").textValue()).isEqualTo("abc");
    assertThat(parse("\"\"").textValue()).isEmpty();
    assertThat(parse("\"a\\\"b\\u00e9\"").textValue()).isEqualTo("a\"bé");
    assertThat(parse("1").textValue()).isNull();
    assertThat(parse("true").textValue()).isNull();
    assertThat(parse("null").textValue()).isNull();
    assertThat(parse("[]").textValue()).isNull();
    assertThat(parse("{}").textValue()).isNull();
  }

  @ParameterizedTest
  @CsvSource(
      delimiter = '|',
      nullValues = "NULL",
      value = {
        "\"abc\"|abc",
        "\"\"|",
        "1|1",
        "-5|-5",
        "1.5|1.5",
        "true|true",
        "false|false",
        "null|null",
        "[]|",
        "{}|"
      })
  void testAsText(String json, String expected) throws IOException {
    assertThat(parse(json).asText()).isEqualTo(expected == null ? "" : expected);
  }

  @ParameterizedTest
  @CsvSource(
      delimiter = '|',
      value = {
        "5|5|5|5.0|true",
        "0|0|0|0.0|false",
        "-3|-3|-3|-3.0|true",
        "1.9|1|1|1.9|false",
        "10000000000|1410065408|10000000000|1.0E10|true",
        "\"7\"|7|7|7.0|false",
        "\"7.5\"|7|7|7.5|false",
        "\"abc\"|0|0|0.0|false",
        "\" 7 \"|7|7|7.0|false",
        "\"1e3\"|1000|1000|1000.0|false",
        "\"10000000000\"|0|10000000000|1.0E10|false",
        "\"-7\"|-7|-7|-7.0|false",
        "\"+7\"|7|7|7.0|false",
        "\"7.9\"|7|7|7.9|false",
        "\"\"|0|0|0.0|false",
        "\"TRUE\"|0|0|0.0|false",
        "\" true \"|0|0|0.0|true",
        "\"true\"|0|0|0.0|true",
        "true|1|1|1.0|true",
        "false|0|0|0.0|false",
        "null|0|0|0.0|false",
        "[1]|0|0|0.0|false",
        "{}|0|0|0.0|false"
      })
  void testConversions(String json, int asInt, long asLong, double asDouble, boolean asBoolean)
      throws IOException {
    JsonTree tree = parse(json);

    assertThat(tree.asInt()).as("asInt").isEqualTo(asInt);
    assertThat(tree.asLong()).as("asLong").isEqualTo(asLong);
    assertThat(tree.asDouble()).as("asDouble").isEqualTo(asDouble);
    assertThat(tree.asBoolean()).as("asBoolean").isEqualTo(asBoolean);
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "null",
        "1",
        "1.5",
        "\"a\"",
        "true",
        "[]",
        "[1,\"a\",null]",
        "{}",
        "{\"a\":1,\"b\":[true,{\"c\":null}]}"
      })
  void testToStringIsJson(String json) throws IOException {
    assertThat(parse(json).toString()).isEqualTo(json);
  }

  @Test
  void testToStringOfChildren() throws IOException {
    JsonTree tree = parse("{\"a\":{\"b\":[1,2]},\"s\":\"x\"}");

    assertThat(tree.get("a").toString()).isEqualTo("{\"b\":[1,2]}");
    assertThat(tree.get("a").get("b").toString()).isEqualTo("[1,2]");
    assertThat(tree.get("s").toString()).isEqualTo("\"x\"");
  }

  @Test
  void testDeeplyNestedDocument() throws IOException {
    int depth = 400;
    String json = "[".repeat(depth) + "1" + "]".repeat(depth);

    JsonTree tree = parse(json);
    for (int i = 0; i < depth; i++) {
      assertThat(tree.isArray()).isTrue();
      tree = tree.get(0);
    }

    assertThat(tree.intValue()).isEqualTo(1);
  }

  private static List<String> names(Iterator<String> iterator) {
    List<String> list = Lists.newArrayList();
    iterator.forEachRemaining(list::add);
    return list;
  }

  private static List<String> values(Iterator<JsonTree> iterator) {
    List<String> list = Lists.newArrayList();
    iterator.forEachRemaining(tree -> list.add(tree.toString()));
    return list;
  }
}
