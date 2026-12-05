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
import java.io.StringWriter;
import java.io.Writer;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * Tests the {@link JsonWriter} that is backed by a JSON library, which is created by subclasses.
 */
abstract class JsonWriterTestBase {

  /** Creates a writer for the JSON library that is tested. It must not close the target. */
  abstract JsonWriter newWriter(Writer target) throws IOException;

  private final StringWriter out = new StringWriter();

  private String write(IOConsumer<JsonWriter> action) throws IOException {
    out.getBuffer().setLength(0);
    try (JsonWriter writer = newWriter(out)) {
      action.accept(writer);
    }

    return out.toString();
  }

  @Test
  void testObjectWithAllTypesOfValues() throws IOException {
    String json =
        write(
            writer -> {
              writer.writeStartObject();
              writer.writeStringField("string", "a");
              writer.writeNumberField("int", 1);
              writer.writeNumberField("long", 10_000_000_000L);
              writer.writeNumberField("float", 1.5f);
              writer.writeNumberField("double", 2.25d);
              writer.writeBooleanField("true", true);
              writer.writeBooleanField("false", false);
              writer.writeNullField("null");
              writer.writeEndObject();
            });

    assertThat(json)
        .isEqualTo(
            "{\"string\":\"a\",\"int\":1,\"long\":10000000000,\"float\":1.5,\"double\":2.25,"
                + "\"true\":true,\"false\":false,\"null\":null}");
  }

  @Test
  void testValuesWithoutFieldNames() throws IOException {
    String json =
        write(
            writer -> {
              writer.writeStartArray();
              writer.writeString("a");
              writer.writeNumber(1);
              writer.writeNumber(2L);
              writer.writeNumber(1.5f);
              writer.writeNumber(2.5d);
              writer.writeBoolean(true);
              writer.writeNull();
              writer.writeEndArray();
            });

    assertThat(json).isEqualTo("[\"a\",1,2,1.5,2.5,true,null]");
  }

  @Test
  void testNestedContainers() throws IOException {
    String json =
        write(
            writer -> {
              writer.writeStartObject();
              writer.writeArrayFieldStart("list");
              writer.writeStartObject();
              writer.writeObjectFieldStart("inner");
              writer.writeEndObject();
              writer.writeEndObject();
              writer.writeStartArray();
              writer.writeEndArray();
              writer.writeEndArray();
              writer.writeObjectFieldStart("map");
              writer.writeNumberField("k", 1);
              writer.writeEndObject();
              writer.writeEndObject();
            });

    assertThat(json).isEqualTo("{\"list\":[{\"inner\":{}},[]],\"map\":{\"k\":1}}");
  }

  @Test
  void testWriteFieldNameThenValue() throws IOException {
    String json =
        write(
            writer -> {
              writer.writeStartObject();
              writer.writeFieldName("a");
              writer.writeString("x");
              writer.writeFieldName("b");
              writer.writeStartArray();
              writer.writeEndArray();
              writer.writeEndObject();
            });

    assertThat(json).isEqualTo("{\"a\":\"x\",\"b\":[]}");
  }

  @Test
  void testArrayOfStrings() throws IOException {
    String[] values = {"a", "b", "c", "d"};

    String json =
        write(
            writer -> {
              writer.writeStartObject();
              writer.writeFieldName("all");
              writer.writeArray(values, 0, values.length);
              writer.writeFieldName("middle");
              writer.writeArray(values, 1, 2);
              writer.writeFieldName("none");
              writer.writeArray(values, 2, 0);
              writer.writeEndObject();
            });

    assertThat(json)
        .isEqualTo("{\"all\":[\"a\",\"b\",\"c\",\"d\"],\"middle\":[\"b\",\"c\"],\"none\":[]}");
  }

  static Stream<Arguments> strings() {
    return Stream.of(
        Arguments.of("plain", "\"plain\""),
        Arguments.of("", "\"\""),
        Arguments.of("a\"b", "\"a\\\"b\""),
        Arguments.of("a\\b", "\"a\\\\b\""),
        Arguments.of("a/b", "\"a/b\""),
        Arguments.of("tab\tend", "\"tab\\tend\""),
        Arguments.of("line\nend", "\"line\\nend\""),
        Arguments.of("é", "\"é\""),
        Arguments.of("日本", "\"日本\""));
  }

  @ParameterizedTest
  @MethodSource("strings")
  void testStrings(String value, String expected) throws IOException {
    assertThat(write(writer -> writer.writeString(value))).isEqualTo(expected);
  }

  @Test
  void testControlCharactersAreEscaped() throws IOException {
    assertThat(write(writer -> writer.writeString("a\u0001b"))).isEqualTo("\"a\\u0001b\"");
  }

  @Test
  void testSupplementaryCharacters() throws IOException {
    String value = new String(Character.toChars(0x1F600));

    assertThat(write(writer -> writer.writeString(value))).isEqualTo("\"" + value + "\"");
  }

  @Test
  void testFieldNamesAreEscaped() throws IOException {
    String json =
        write(
            writer -> {
              writer.writeStartObject();
              writer.writeNumberField("a\"b", 1);
              writer.writeEndObject();
            });

    assertThat(json).isEqualTo("{\"a\\\"b\":1}");
  }

  @ParameterizedTest
  @CsvSource(
      delimiter = '|',
      value = {"0|0", "-1|-1", "2147483647|2147483647", "-2147483648|-2147483648"})
  void testInts(int value, String expected) throws IOException {
    assertThat(write(writer -> writer.writeNumber(value))).isEqualTo(expected);
  }

  @Test
  void testLongs() throws IOException {
    assertThat(write(writer -> writer.writeNumber(Long.MAX_VALUE)))
        .isEqualTo("9223372036854775807");
  }

  @Test
  void testFloatsAndDoubles() throws IOException {
    assertThat(write(writer -> writer.writeNumber(0.1f))).isEqualTo("0.1");
    assertThat(write(writer -> writer.writeNumber(1.0d))).isEqualTo("1.0");
  }

  @Test
  void testFlushMakesTheOutputAvailable() throws IOException {
    try (JsonWriter writer = newWriter(out)) {
      writer.writeStartArray();
      writer.writeNumber(1);
      writer.flush();

      assertThat(out.toString()).isEqualTo("[1");

      writer.writeEndArray();
    }

    assertThat(out.toString()).isEqualTo("[1]");
  }

  @Test
  void testCloseFlushesTheOutput() throws IOException {
    JsonWriter writer = newWriter(out);
    writer.writeStartArray();
    writer.writeString("a");
    writer.writeEndArray();
    writer.close();

    assertThat(out.toString()).isEqualTo("[\"a\"]");
  }

  @Test
  void testValueWithoutFieldNameInObject() throws IOException {
    try (JsonWriter writer = newWriter(out)) {
      writer.writeStartObject();

      assertThatThrownBy(() -> writer.writeNumber(1))
          .isInstanceOf(IOException.class)
          .hasMessageContaining("expecting");
    }
  }

  @Test
  void testEndOfAnObjectThatWasNotStarted() throws IOException {
    try (JsonWriter writer = newWriter(out)) {
      writer.writeStartArray();

      assertThatThrownBy(writer::writeEndObject)
          .isInstanceOf(IOException.class)
          .hasMessageContaining("Current context not Object");
    }
  }
}
