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

import com.fasterxml.jackson.databind.JsonNode;
import java.util.Iterator;
import org.apache.iceberg.relocated.com.google.common.collect.Iterators;

/**
 * A {@link JsonTree} that reads a Jackson 2 node, so that deprecated methods that take a Jackson 2
 * node keep working.
 */
class Jackson2JsonTree implements JsonTree {
  private final JsonNode node;

  private Jackson2JsonTree(JsonNode node) {
    this.node = node;
  }

  /** Returns a view of the node, or null if the node is null. */
  static JsonTree of(JsonNode node) {
    return node == null ? null : new Jackson2JsonTree(node);
  }

  JsonNode node() {
    return node;
  }

  @Override
  public boolean isObject() {
    return node.isObject();
  }

  @Override
  public boolean isArray() {
    return node.isArray();
  }

  @Override
  public boolean isTextual() {
    return node.isTextual();
  }

  @Override
  public boolean isNull() {
    return node.isNull();
  }

  @Override
  public boolean isBoolean() {
    return node.isBoolean();
  }

  @Override
  public boolean isIntegralNumber() {
    return node.isIntegralNumber();
  }

  @Override
  public boolean isFloatingPointNumber() {
    return node.isFloatingPointNumber();
  }

  @Override
  public boolean isNumber() {
    return node.isNumber();
  }

  @Override
  public boolean isInt() {
    return node.isInt();
  }

  @Override
  public boolean canConvertToInt() {
    return node.canConvertToInt();
  }

  @Override
  public boolean canConvertToLong() {
    return node.canConvertToLong();
  }

  @Override
  public boolean has(String name) {
    return node.has(name);
  }

  @Override
  public boolean hasNonNull(String name) {
    return node.hasNonNull(name);
  }

  @Override
  public JsonTree get(String name) {
    return of(node.get(name));
  }

  @Override
  public JsonTree get(int index) {
    return of(node.get(index));
  }

  @Override
  public int size() {
    return node.size();
  }

  @Override
  public Iterator<JsonTree> elements() {
    return Iterators.unmodifiableIterator(
        Iterators.transform(node.elements(), Jackson2JsonTree::of));
  }

  @Override
  public Iterator<String> fieldNames() {
    return Iterators.unmodifiableIterator(node.fieldNames());
  }

  @Override
  public String textValue() {
    return node.textValue();
  }

  @Override
  public String asText() {
    return node.asText();
  }

  @Override
  public int intValue() {
    return node.intValue();
  }

  @Override
  public long longValue() {
    return node.longValue();
  }

  @Override
  public float floatValue() {
    return node.floatValue();
  }

  @Override
  public double doubleValue() {
    return node.doubleValue();
  }

  @Override
  public boolean booleanValue() {
    return node.booleanValue();
  }

  @Override
  public int asInt() {
    return node.asInt();
  }

  @Override
  public long asLong() {
    return node.asLong();
  }

  @Override
  public double asDouble() {
    return node.asDouble();
  }

  @Override
  public boolean asBoolean() {
    return node.asBoolean();
  }

  @Override
  public String toString() {
    return node.toString();
  }
}
