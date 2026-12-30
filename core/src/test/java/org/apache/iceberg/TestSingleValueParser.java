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

import static org.apache.iceberg.types.Types.NestedField.optional;
import static org.apache.iceberg.types.Types.NestedField.required;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.IOException;
import java.util.Locale;
import java.util.Map;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.JsonUtil;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.FieldSource;

public class TestSingleValueParser {

  private static final Object[][] VALID_DEFAULTS =
      new Object[][] {
        {Types.BooleanType.get(), "null"},
        {Types.BooleanType.get(), "true"},
        {Types.IntegerType.get(), "1"},
        {Types.LongType.get(), "9999999"},
        {Types.FloatType.get(), "1.23"},
        {Types.DoubleType.get(), "123.456"},
        {Types.DateType.get(), "\"2007-12-03\""},
        {Types.TimeType.get(), "\"10:15:30\""},
        {Types.TimestampType.withoutZone(), "\"2007-12-03T10:15:30\""},
        {Types.TimestampType.withZone(), "\"2007-12-03T10:15:30+00:00\""},
        {Types.TimestampNanoType.withoutZone(), "\"2007-12-03T10:15:30.123456789\""},
        {Types.TimestampNanoType.withZone(), "\"2007-12-03T10:15:30.123456789+00:00\""},
        {Types.StringType.get(), "\"foo\""},
        {Types.UUIDType.get(), "\"eb26bdb1-a1d8-4aa6-990e-da940875492c\""},
        {Types.FixedType.ofLength(2), "\"111f\""},
        {Types.BinaryType.get(), "\"0000ff\""},
        {Types.DecimalType.of(9, 4), "\"123.4500\""},
        {Types.DecimalType.of(9, 0), "\"2\""},
        {Types.DecimalType.of(9, -20), "\"2E+20\""},
        {Types.ListType.ofOptional(1, Types.IntegerType.get()), "[1, 2, 3]"},
        {
          Types.MapType.ofOptional(2, 3, Types.IntegerType.get(), Types.StringType.get()),
          "{\"keys\": [1, 2], \"values\": [\"foo\", \"bar\"]}"
        },
        {
          Types.StructType.of(
              required(4, "f1", Types.IntegerType.get()),
              optional(5, "f2", Types.StringType.get())),
          "{\"4\": 1, \"5\": \"bar\"}"
        },
        // deeply nested complex types
        {
          Types.ListType.ofOptional(
              6,
              Types.StructType.of(
                  required(7, "f1", Types.IntegerType.get()),
                  optional(8, "f2", Types.StringType.get()))),
          "[{\"7\": 1, \"8\": \"bar\"}, {\"7\": 2, \"8\": " + "\"foo\"}]"
        },
        {
          Types.MapType.ofOptional(
              9,
              10,
              Types.IntegerType.get(),
              Types.StructType.of(
                  required(11, "f1", Types.IntegerType.get()),
                  optional(12, "f2", Types.StringType.get()))),
          "{\"keys\": [1, 2], \"values\": [{\"11\": 1, \"12\": \"bar\"}, {\"11\": 2, \"12\": \"foo\"}]}"
        },
        {
          Types.StructType.of(
              required(
                  13,
                  "f1",
                  Types.StructType.of(
                      optional(14, "ff1", Types.IntegerType.get()),
                      optional(15, "ff2", Types.StringType.get()))),
              optional(
                  16,
                  "f2",
                  Types.StructType.of(
                      optional(17, "ff1", Types.StringType.get()),
                      optional(18, "ff2", Types.IntegerType.get())))),
          "{\"13\": {\"14\": 1, \"15\": \"bar\"}, \"16\": {\"17\": \"bar\", \"18\": 1}}"
        },
      };

  private static final Object[][] VALID_FLOAT_AND_DOUBLE = {
    {Types.FloatType.get(), "0", "0.0"},
    {Types.FloatType.get(), "1", "1.0"},
    {Types.FloatType.get(), "-1", "-1.0"},
    {Types.FloatType.get(), "3000000000", "3.0E9"},
    {Types.FloatType.get(), "9223372036854775808", "9.223372E18"},
    {Types.FloatType.get(), "16777217", "1.6777216E7"},
    {Types.FloatType.get(), "3.4028235e38", "3.4028235E38"},
    {Types.DoubleType.get(), "0", "0.0"},
    {Types.DoubleType.get(), "1", "1.0"},
    {Types.DoubleType.get(), "-1", "-1.0"},
    {Types.DoubleType.get(), "2147483648", "2.147483648E9"},
    {Types.DoubleType.get(), "9223372036854775808", "9.223372036854776E18"},
    {Types.DoubleType.get(), "9007199254740993", "9.007199254740992E15"},
    {Types.DoubleType.get(), "1" + "0".repeat(39), "1.0E39"},
    {Types.DoubleType.get(), "1.7976931348623157e308", "1.7976931348623157E308"},
  };

  private static final Object[][] INVALID_FLOAT_AND_DOUBLE = {
    {Types.FloatType.get(), "1" + "0".repeat(39)},
    {Types.FloatType.get(), "-1" + "0".repeat(39)},
    {Types.FloatType.get(), "1e39"},
    {Types.FloatType.get(), "3.4028236e38"},
    {Types.FloatType.get(), "\"1.5\""},
    {Types.FloatType.get(), "\"1\""},
    {Types.FloatType.get(), "true"},
    {Types.DoubleType.get(), "1" + "0".repeat(400)},
    {Types.DoubleType.get(), "-1e400"},
    {Types.DoubleType.get(), "1e400"},
    {Types.DoubleType.get(), "1.7976931348623159e308"},
    {Types.DoubleType.get(), "\"1.5\""},
    {Types.DoubleType.get(), "\"1\""},
    {Types.DoubleType.get(), "true"},
  };

  @ParameterizedTest
  @FieldSource("VALID_DEFAULTS")
  public void validDefaults(Type type, String defaultValue) throws IOException {
    String roundTripDefaultValue = defaultValueParseAndUnParseRoundTrip(type, defaultValue);
    jsonStringEquals(
        defaultValue.toLowerCase(Locale.ROOT), roundTripDefaultValue.toLowerCase(Locale.ROOT));
  }

  @ParameterizedTest
  @FieldSource("VALID_FLOAT_AND_DOUBLE")
  void validFloatAndDouble(Type type, String json, String expectedJson) {
    assertThat(defaultValueParseAndUnParseRoundTrip(type, json)).isEqualTo(expectedJson);
  }

  @ParameterizedTest
  @FieldSource("INVALID_FLOAT_AND_DOUBLE")
  void testInvalidFloatAndDouble(Type type, String json) {
    assertThatThrownBy(() -> SingleValueParser.fromJson(type, json))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageStartingWith("Cannot parse default as a %s value".formatted(type));
  }

  @Test
  public void testOptionalNullMapValues() {
    Types.MapType type =
        Types.MapType.ofOptional(1, 2, Types.StringType.get(), Types.IntegerType.get());
    Map<String, Integer> value = Maps.newHashMap();
    value.put("a", null);

    String json = SingleValueParser.toJson(type, value);

    assertThat(SingleValueParser.fromJson(type, json)).isEqualTo(value);
  }

  @Test
  public void testInvalidFixed() {
    Type expectedType = Types.FixedType.ofLength(2);
    String defaultJson = "\"111ff\"";
    assertThatThrownBy(() -> defaultValueParseAndUnParseRoundTrip(expectedType, defaultJson))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageStartingWith("Cannot parse default fixed[2] value");
  }

  @Test
  public void testInvalidUUID() {
    Type expectedType = Types.UUIDType.get();
    String defaultJson = "\"eb26bdb1-a1d8-4aa6-990e-da940875492c-abcde\"";
    assertThatThrownBy(() -> defaultValueParseAndUnParseRoundTrip(expectedType, defaultJson))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageStartingWith("Cannot parse default as a uuid value");
  }

  @Test
  public void testInvalidMap() {
    Type expectedType =
        Types.MapType.ofOptional(1, 2, Types.IntegerType.get(), Types.StringType.get());
    String defaultJson = "{\"keys\": [1, 2, 3], \"values\": [\"foo\", \"bar\"]}";
    assertThatThrownBy(() -> defaultValueParseAndUnParseRoundTrip(expectedType, defaultJson))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageStartingWith("Cannot parse default as a map<int, string> value");
  }

  @Test
  public void testNullMapKey() {
    Type expectedType =
        Types.MapType.ofOptional(1, 2, Types.StringType.get(), Types.IntegerType.get());
    String defaultJson = "{\"keys\": [null], \"values\": [1]}";
    assertThatThrownBy(() -> defaultValueParseAndUnParseRoundTrip(expectedType, defaultJson))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("null map key");
  }

  @Test
  public void testNullValueForRequiredMapValue() {
    Type expectedType =
        Types.MapType.ofRequired(1, 2, Types.StringType.get(), Types.IntegerType.get());
    String defaultJson = "{\"keys\": [\"a\"], \"values\": [null]}";
    assertThatThrownBy(() -> defaultValueParseAndUnParseRoundTrip(expectedType, defaultJson))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("null required map value for key a");
  }

  @Test
  public void testNullValueForOptionalMapValue() {
    Type expectedType =
        Types.MapType.ofOptional(1, 2, Types.StringType.get(), Types.IntegerType.get());
    String defaultJson = "{\"keys\": [\"a\"], \"values\": [null]}";

    Map<String, Integer> expected = Maps.newHashMap();
    expected.put("a", null);

    assertThat(SingleValueParser.fromJson(expectedType, defaultJson)).isEqualTo(expected);
  }

  @Test
  public void testInvalidDecimal() {
    Type expectedType = Types.DecimalType.of(5, 2);
    String defaultJson = "123.456";
    assertThatThrownBy(() -> defaultValueParseAndUnParseRoundTrip(expectedType, defaultJson))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageStartingWith("Cannot parse default as a decimal(5, 2) value");
  }

  @Test
  public void testInvalidTimestamptz() {
    Type expectedType = Types.TimestampType.withZone();
    String defaultJson = "\"2007-12-03T10:15:30+01:00\"";
    assertThatThrownBy(() -> defaultValueParseAndUnParseRoundTrip(expectedType, defaultJson))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageStartingWith("Cannot parse default as a timestamptz value");
  }

  @Test
  public void testInvalidTimestamptzNano() {
    Type expectedType = Types.TimestampNanoType.withZone();
    String defaultJson = "\"2007-12-03T10:15:30+01:00\"";
    assertThatThrownBy(() -> defaultValueParseAndUnParseRoundTrip(expectedType, defaultJson))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageStartingWith("Cannot parse default as a timestamptz_ns value");
  }

  // serialize to json and deserialize back should return the same result
  private static String defaultValueParseAndUnParseRoundTrip(Type type, String defaultValue) {
    Object javaDefaultValue = SingleValueParser.fromJson(type, defaultValue);
    return SingleValueParser.toJson(type, javaDefaultValue);
  }

  private static void jsonStringEquals(String s1, String s2) throws IOException {
    assertThat(JsonUtil.mapper().readTree(s2)).isEqualTo(JsonUtil.mapper().readTree(s1));
  }
}
