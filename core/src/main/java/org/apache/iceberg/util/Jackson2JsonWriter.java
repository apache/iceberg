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

import com.fasterxml.jackson.core.JsonGenerator;
import java.io.IOException;

/**
 * A {@link JsonWriter} that writes with a Jackson 2 generator, so that deprecated methods that take
 * a Jackson 2 generator keep working.
 */
class Jackson2JsonWriter implements JsonWriter {
  private final JsonGenerator generator;
  private final boolean ownsGenerator;

  private Jackson2JsonWriter(JsonGenerator generator, boolean ownsGenerator) {
    this.generator = generator;
    this.ownsGenerator = ownsGenerator;
  }

  /** Returns a writer that closes the generator when it is closed. */
  static Jackson2JsonWriter owning(JsonGenerator generator) {
    return new Jackson2JsonWriter(generator, true);
  }

  /**
   * Returns a writer for the generator of a caller, which is only flushed when the writer is
   * closed.
   */
  static Jackson2JsonWriter borrowing(JsonGenerator generator) {
    return new Jackson2JsonWriter(generator, false);
  }

  @Override
  public void close() throws IOException {
    if (ownsGenerator) {
      generator.close();
    } else {
      generator.flush();
    }
  }

  @Override
  public void flush() throws IOException {
    generator.flush();
  }

  @Override
  public void writeStartObject() throws IOException {
    generator.writeStartObject();
  }

  @Override
  public void writeEndObject() throws IOException {
    generator.writeEndObject();
  }

  @Override
  public void writeStartArray() throws IOException {
    generator.writeStartArray();
  }

  @Override
  public void writeEndArray() throws IOException {
    generator.writeEndArray();
  }

  @Override
  public void writeFieldName(String name) throws IOException {
    generator.writeFieldName(name);
  }

  @Override
  public void writeString(String value) throws IOException {
    generator.writeString(value);
  }

  @Override
  public void writeNumber(int value) throws IOException {
    generator.writeNumber(value);
  }

  @Override
  public void writeNumber(long value) throws IOException {
    generator.writeNumber(value);
  }

  @Override
  public void writeNumber(float value) throws IOException {
    generator.writeNumber(value);
  }

  @Override
  public void writeNumber(double value) throws IOException {
    generator.writeNumber(value);
  }

  @Override
  public void writeBoolean(boolean value) throws IOException {
    generator.writeBoolean(value);
  }

  @Override
  public void writeNull() throws IOException {
    generator.writeNull();
  }
}
