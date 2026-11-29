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

import java.io.Closeable;
import java.io.Flushable;
import java.io.IOException;

/**
 * A writer for JSON documents.
 *
 * <p>Methods follow the structure of streaming JSON generators: values are written between matching
 * start and end calls, and a property is a name followed by a value. Failures to write are reported
 * with {@link IOException}.
 */
public interface JsonWriter extends Closeable, Flushable {

  /** Starts an object. It must be closed with {@link #writeEndObject()}. */
  void writeStartObject() throws IOException;

  /** Ends the current object. */
  void writeEndObject() throws IOException;

  /** Starts an array. It must be closed with {@link #writeEndArray()}. */
  void writeStartArray() throws IOException;

  /** Ends the current array. */
  void writeEndArray() throws IOException;

  /** Writes the name of the next property of the current object. */
  void writeFieldName(String name) throws IOException;

  /** Writes a string value. */
  void writeString(String value) throws IOException;

  /** Writes an int value. */
  void writeNumber(int value) throws IOException;

  /** Writes a long value. */
  void writeNumber(long value) throws IOException;

  /** Writes a float value. */
  void writeNumber(float value) throws IOException;

  /** Writes a double value. */
  void writeNumber(double value) throws IOException;

  /** Writes a boolean value. */
  void writeBoolean(boolean value) throws IOException;

  /** Writes a null value. */
  void writeNull() throws IOException;

  /** Flushes the output to the target, without closing this writer. */
  @Override
  void flush() throws IOException;

  /**
   * Flushes the output and closes this writer, but not the target it writes to.
   *
   * <p>Only the code that obtained a writer, for example with {@link JsonUtil#newJsonWriter},
   * closes it. Parsers write to a writer they are given and never close it.
   */
  @Override
  void close() throws IOException;

  /** Writes a property with a string value. */
  default void writeStringField(String name, String value) throws IOException {
    writeFieldName(name);
    writeString(value);
  }

  /** Writes a property with an int value. */
  default void writeNumberField(String name, int value) throws IOException {
    writeFieldName(name);
    writeNumber(value);
  }

  /** Writes a property with a long value. */
  default void writeNumberField(String name, long value) throws IOException {
    writeFieldName(name);
    writeNumber(value);
  }

  /** Writes a property with a float value. */
  default void writeNumberField(String name, float value) throws IOException {
    writeFieldName(name);
    writeNumber(value);
  }

  /** Writes a property with a double value. */
  default void writeNumberField(String name, double value) throws IOException {
    writeFieldName(name);
    writeNumber(value);
  }

  /** Writes a property with a boolean value. */
  default void writeBooleanField(String name, boolean value) throws IOException {
    writeFieldName(name);
    writeBoolean(value);
  }

  /** Writes a property with a null value. */
  default void writeNullField(String name) throws IOException {
    writeFieldName(name);
    writeNull();
  }

  /** Writes the name of a property and starts an array as its value. */
  default void writeArrayFieldStart(String name) throws IOException {
    writeFieldName(name);
    writeStartArray();
  }

  /** Writes the name of a property and starts an object as its value. */
  default void writeObjectFieldStart(String name) throws IOException {
    writeFieldName(name);
    writeStartObject();
  }

  /** Writes an array of strings, from {@code values[offset]} to {@code values[offset+length-1]}. */
  default void writeArray(String[] values, int offset, int length) throws IOException {
    writeStartArray();
    for (int i = offset; i < offset + length; i++) {
      writeString(values[i]);
    }
    writeEndArray();
  }
}
