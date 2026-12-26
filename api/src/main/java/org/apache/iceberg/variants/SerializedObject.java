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
package org.apache.iceberg.variants;

import java.io.Serializable;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.Arrays;
import java.util.Iterator;
import java.util.Map;
import org.apache.iceberg.relocated.com.google.common.annotations.VisibleForTesting;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.util.ByteBuffers;

class SerializedObject implements VariantObject, SerializedValue, Serializable {
  private static final int HEADER_SIZE = 1;
  private static final int OFFSET_SIZE_MASK = 0b1100;
  private static final int OFFSET_SIZE_SHIFT = 2;
  private static final int FIELD_ID_SIZE_MASK = 0b110000;
  private static final int FIELD_ID_SIZE_SHIFT = 4;
  private static final int IS_LARGE = 0b1000000;

  static SerializedObject from(VariantMetadata metadata, byte[] bytes) {
    return from(metadata, ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN), bytes[0]);
  }

  static SerializedObject from(VariantMetadata metadata, ByteBuffer value, int header) {
    return from(metadata, value, header, 0);
  }

  static SerializedObject from(VariantMetadata metadata, ByteBuffer value, int header, int depth) {
    Preconditions.checkArgument(
        value.order() == ByteOrder.LITTLE_ENDIAN, "Unsupported byte order: big endian");
    BasicType basicType = VariantUtil.basicType(header);
    Preconditions.checkArgument(
        basicType == BasicType.OBJECT, "Invalid object, basic type: " + basicType);
    return new SerializedObject(metadata, value, header, depth);
  }

  private final VariantMetadata metadata;
  private final ByteBuffer value;
  private final int fieldIdSize;
  private final int fieldIdListOffset;
  private final Integer[] fieldIds;
  private final int offsetSize;
  private final int offsetListOffset;
  private final int[] offsets;
  private final int[] lengths;
  private final int dataOffset;
  private final int depth;
  private final VariantValue[] values;
  private int lastIndex = -1;

  private SerializedObject(VariantMetadata metadata, ByteBuffer value, int header, int depth) {
    this.metadata = metadata;
    this.value = value;
    this.depth = depth;
    this.offsetSize = 1 + ((header & OFFSET_SIZE_MASK) >> OFFSET_SIZE_SHIFT);
    this.fieldIdSize = 1 + ((header & FIELD_ID_SIZE_MASK) >> FIELD_ID_SIZE_SHIFT);
    int numElementsSize = ((header & IS_LARGE) == IS_LARGE) ? 4 : 1;
    Preconditions.checkArgument(
        value.remaining() >= HEADER_SIZE + numElementsSize,
        "Invalid variant object: buffer too small for element count field");
    int numElements = ByteBuffers.readLittleEndianUnsigned(value, HEADER_SIZE, numElementsSize);
    Preconditions.checkArgument(
        numElements >= 0, "Invalid variant object: negative element count %s", numElements);
    Preconditions.checkArgument(
        numElements <= VariantUtil.MAX_ELEMENTS,
        "Invalid variant object: element count %s exceeds maximum %s",
        numElements,
        VariantUtil.MAX_ELEMENTS);
    this.fieldIdListOffset = HEADER_SIZE + numElementsSize;
    long dataStart =
        (long) fieldIdListOffset
            + (long) numElements * fieldIdSize
            + ((long) numElements + 1L) * offsetSize;
    Preconditions.checkArgument(
        dataStart <= value.remaining(),
        "Invalid variant object: element count %s exceeds buffer",
        numElements);
    this.offsetListOffset =
        Math.toIntExact((long) fieldIdListOffset + (long) numElements * fieldIdSize);
    this.fieldIds = new Integer[numElements];
    this.offsets = new int[numElements];
    this.lengths = new int[numElements];
    this.dataOffset = Math.toIntExact(dataStart);
    this.values = new VariantValue[numElements];

    if (numElements > 0) {
      initOffsetsAndLengths(numElements);
    }
  }

  private void initOffsetsAndLengths(int numElements) {
    for (int index = 0; index < numElements; index += 1) {
      offsets[index] =
          ByteBuffers.readLittleEndianUnsigned(
              value, offsetListOffset + (index * offsetSize), offsetSize);
    }

    int dataLength =
        ByteBuffers.readLittleEndianUnsigned(
            value, offsetListOffset + (numElements * offsetSize), offsetSize);
    long dataLen = value.remaining() - (long) dataOffset;
    Preconditions.checkArgument(
        dataLength >= 0 && dataLength <= dataLen,
        "Invalid variant object: data length %s out of data region [0, %s]",
        dataLength,
        dataLen);
    for (int index = 0; index < numElements; index += 1) {
      Preconditions.checkArgument(
          offsets[index] >= 0 && offsets[index] <= dataLength,
          "Invalid variant object: offset %s out of declared data length %s",
          offsets[index],
          dataLength);
    }

    if (!lengthsFromIncreasingOffsets(numElements, dataLength)) {
      lengthsFromSortedOffsets(numElements, dataLength);
    }
  }

  // values are usually stored in field order, so each one ends where the next one starts
  private boolean lengthsFromIncreasingOffsets(int numElements, int dataLength) {
    for (int index = 1; index < numElements; index += 1) {
      if (offsets[index - 1] >= offsets[index]) {
        return false;
      }
    }

    for (int index = 0; index < numElements; index += 1) {
      int end = index + 1 < numElements ? offsets[index + 1] : dataLength;
      lengths[index] = end - offsets[index];
    }

    return true;
  }

  // each value ends at the next larger offset; shared offsets are spec-legal zero-length spans
  private void lengthsFromSortedOffsets(int numElements, int dataLength) {
    int[] sorted = Arrays.copyOf(offsets, numElements + 1);
    sorted[numElements] = dataLength;
    Arrays.sort(sorted);
    for (int index = 0; index < numElements; index += 1) {
      int next = Arrays.binarySearch(sorted, offsets[index]) + 1;
      while (next <= numElements && sorted[next] == offsets[index]) {
        next += 1;
      }

      lengths[index] = next <= numElements ? sorted[next] - offsets[index] : 0;
    }
  }

  @Override
  public int numFields() {
    return fieldIds.length;
  }

  @VisibleForTesting
  VariantMetadata metadata() {
    return metadata;
  }

  Iterable<Map.Entry<String, Integer>> fields() {
    return () ->
        new Iterator<>() {
          private int index = 0;

          @Override
          public boolean hasNext() {
            return index < fieldIds.length;
          }

          @Override
          public Map.Entry<String, Integer> next() {
            Map.Entry<String, Integer> next = Map.entry(metadata.get(id(index)), index);
            index += 1;
            return next;
          }
        };
  }

  @Override
  public Iterable<String> fieldNames() {
    return () ->
        new Iterator<>() {
          private int index = 0;

          @Override
          public boolean hasNext() {
            return index < fieldIds.length;
          }

          @Override
          public String next() {
            int id = id(index);
            index += 1;
            return metadata.get(id);
          }
        };
  }

  // Field id range is validated lazily on first access, not at construction.
  private int id(int index) {
    if (null == fieldIds[index]) {
      int dictSize = metadata.dictionarySize();
      int id =
          ByteBuffers.readLittleEndianUnsigned(
              value, fieldIdListOffset + (index * fieldIdSize), fieldIdSize);
      Preconditions.checkArgument(
          id >= 0 && id < dictSize,
          "Invalid variant object: field id %s out of range [0, %s)",
          id,
          dictSize);
      fieldIds[index] = id;
    }

    return fieldIds[index];
  }

  @Override
  public VariantValue get(String name) {
    // fields are often read in order, so the one after the last field found is checked first
    int next = lastIndex + 1;
    int index;
    if (next < fieldIds.length && name.equals(metadata.get(id(next)))) {
      index = next;
    } else {
      // keys are ordered lexicographically by the name
      index = VariantUtil.find(fieldIds.length, name, pos -> metadata.get(id(pos)));
    }

    if (index < 0) {
      return null;
    }

    this.lastIndex = index;

    if (null == values[index]) {
      values[index] =
          VariantUtil.fromBuffer(
              metadata,
              VariantUtil.slice(value, dataOffset + offsets[index], lengths[index]),
              depth + 1);
    }

    return values[index];
  }

  /**
   * Retrieve a field value as a ByteBuffer.
   *
   * @param name field name
   * @return the field value as a ByteBuffer
   */
  ByteBuffer sliceValue(String name) {
    int index = VariantUtil.find(fieldIds.length, name, pos -> metadata.get(id(pos)));

    if (index < 0) {
      return null;
    }

    return sliceValue(index);
  }

  /**
   * Retrieve a field value as a ByteBuffer.
   *
   * @param index field index within the object
   * @return the field value as a ByteBuffer
   */
  ByteBuffer sliceValue(int index) {
    if (values[index] != null) {
      return ((Serialized) values[index]).buffer();
    }

    return VariantUtil.slice(value, dataOffset + offsets[index], lengths[index]);
  }

  @Override
  public ByteBuffer buffer() {
    return value;
  }

  @Override
  public int hashCode() {
    return VariantObject.hash(this);
  }

  @Override
  public boolean equals(Object obj) {
    return VariantObject.equals(this, obj);
  }

  @Override
  public String toString() {
    return VariantObject.asString(this);
  }

  private Object writeReplace() {
    return new SerializationProxy(this);
  }

  private static class SerializationProxy implements Serializable {
    private final VariantMetadata metadata;
    private final byte[] valueBytes;

    private SerializationProxy(SerializedObject object) {
      this.metadata = object.metadata;
      this.valueBytes = ByteBuffers.toByteArray(object.buffer());
    }

    private Object readResolve() {
      return SerializedObject.from(metadata, valueBytes);
    }
  }
}
