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

import java.util.Iterator;

/** A read-only view of a parsed JSON document. */
public interface JsonTree extends Iterable<JsonTree> {

  /** Returns true if this is a JSON object. */
  boolean isObject();

  /** Returns true if this is a JSON array. */
  boolean isArray();

  /** Returns true if this is a JSON string. */
  boolean isTextual();

  /** Returns true if this is a JSON null. */
  boolean isNull();

  /** Returns true if this is a JSON boolean. */
  boolean isBoolean();

  /** Returns true for numbers without a fractional part, regardless of their size. */
  boolean isIntegralNumber();

  /** Returns true for numbers with a fractional part or an exponent. */
  boolean isFloatingPointNumber();

  /** Returns true if this is a number, whether integral or with a fractional part. */
  boolean isNumber();

  /**
   * Returns true if this is an integral number that the JSON library represents as a 32-bit
   * integer. Parsing gives that representation to the values that fit in a Java int, but a tree
   * that was not parsed, such as a wrapped Jackson 2 node, may use a wider type for a small value.
   */
  boolean isInt();

  /**
   * Returns true if this is a number whose integral part is in the range of a Java int. A
   * fractional part is ignored: the conversion truncates it.
   */
  boolean canConvertToInt();

  /**
   * Returns true if this is a number whose integral part is in the range of a Java long. A
   * fractional part is ignored: the conversion truncates it.
   */
  boolean canConvertToLong();

  /** Returns true if this is an object that has the given property, whatever its value. */
  boolean has(String name);

  /** Returns true if this is an object that has the given property with a non-null value. */
  boolean hasNonNull(String name);

  /** Returns the value of a property of an object, or null if this has no such property. */
  JsonTree get(String name);

  /** Returns the element of an array at the given index, or null if there is no such element. */
  JsonTree get(int index);

  /** Returns the number of elements of an array or properties of an object, otherwise 0. */
  int size();

  /** Returns true if {@link #size()} is 0, which includes all values that are not containers. */
  default boolean isEmpty() {
    return size() == 0;
  }

  /** Returns the elements of an array, or the property values of an object. */
  Iterator<JsonTree> elements();

  /** Returns the elements of an array, or the property values of an object. */
  @Override
  default Iterator<JsonTree> iterator() {
    return elements();
  }

  /** Returns the names of the properties of an object, in document order. */
  Iterator<String> fieldNames();

  /** Returns the value of a string, or null if this is not a string. */
  String textValue();

  /** Returns the value of a number as an int, or 0 if this is not a number. */
  int intValue();

  /** Returns the value of a number as a long, or 0 if this is not a number. */
  long longValue();

  /** Returns the value of a number as a float, or 0 if this is not a number. */
  float floatValue();

  /** Returns the value of a number as a double, or 0 if this is not a number. */
  double doubleValue();

  /** Returns the value of a boolean, or false if this is not a boolean. */
  boolean booleanValue();

  /** Returns the value of a string, or a textual form of other scalar values. */
  String asText();

  /**
   * Returns the value converted to an int, or 0 if it cannot be converted. Numbers are truncated,
   * and booleans are 1 or 0. Strings may be numeric, with surrounding whitespace, a sign, a
   * fraction or an exponent: the fraction is truncated, and integers that are out of range convert
   * to 0.
   */
  int asInt();

  /**
   * Returns the value converted to a long, or 0 if it cannot be converted. It converts like {@link
   * #asInt()}, to a long.
   */
  long asLong();

  /**
   * Returns the value converted to a double, or 0 if it cannot be converted. Booleans are 1.0 or
   * 0.0, and strings may be numeric, with surrounding whitespace.
   */
  double asDouble();

  /**
   * Returns the value converted to a boolean. It is true for a boolean that is true, for the string
   * "true" with surrounding whitespace, and for an integral number that is not zero. It is false in
   * all other cases, including floating point numbers.
   */
  boolean asBoolean();
}
