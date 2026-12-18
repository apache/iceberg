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

import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.UUID;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.util.ByteBuffers;
import org.apache.iceberg.util.UUIDUtil;

/**
 * Builds one serialized variant value at a time into a reusable buffer, using field names from an
 * existing metadata dictionary.
 *
 * <p>Values are appended in order. In an object, each value follows {@link #appendKey(String)} or
 * {@link #appendFieldId(int)}; in an array, each value is an element. The result is the same bytes
 * that {@link VariantValue#writeTo(ByteBuffer, int)} writes for the equivalent value built with
 * {@link Variants}.
 */
public class VariantBuilder {
  private static final int UUID_SIZE = 16;
  private static final int MAX_DECIMAL4_UNSCALED = 999_999_999;
  private static final long MAX_DECIMAL8_UNSCALED = 999_999_999_999_999_999L;
  private static final BigInteger MAX_DECIMAL16_UNSCALED =
      BigInteger.TEN.pow(38).subtract(BigInteger.ONE);

  private final VariantMetadata metadata;
  private final int fieldIdSize;
  private final List<Container> containers = Lists.newArrayList();
  private ByteBuffer buffer = ByteBuffer.allocate(64).order(ByteOrder.LITTLE_ENDIAN);
  private byte[] scratch = new byte[0];
  private int depth = 0;
  private int position = 0;
  private boolean complete = false;

  /** Creates a builder whose object fields refer to names in the given metadata dictionary. */
  public VariantBuilder(VariantMetadata metadata) {
    Preconditions.checkArgument(metadata != null, "Invalid metadata: null");
    this.metadata = metadata;
    this.fieldIdSize = VariantUtil.sizeOf(metadata.dictionarySize());
  }

  /** Discards the current value so that the next value can be built. */
  public void reset() {
    this.depth = 0;
    this.position = 0;
    this.complete = false;
  }

  /**
   * Returns the serialized value.
   *
   * <p>The returned little-endian buffer shares this builder's memory and is valid until the next
   * call to {@link #reset()}.
   *
   * @throws IllegalStateException if no value is complete
   */
  public ByteBuffer value() {
    checkComplete();
    return buffer.duplicate().position(0).limit(position).slice().order(ByteOrder.LITTLE_ENDIAN);
  }

  /**
   * Returns a {@link Variant} that holds a copy of the serialized value.
   *
   * @throws IllegalStateException if no value is complete
   */
  public Variant build() {
    ByteBuffer copy = ByteBuffers.copy(value()).order(ByteOrder.LITTLE_ENDIAN);
    return Variant.of(metadata, VariantValue.from(metadata, copy));
  }

  /** Appends a variant null. */
  public void appendNull() {
    startValue(PrimitiveWrapper.sizeOf(PhysicalType.NULL));
    position += PrimitiveWrapper.writeHeader(buffer, position, PrimitiveWrapper.NULL_HEADER);
  }

  /** Appends a boolean. */
  public void appendBoolean(boolean value) {
    startValue(PrimitiveWrapper.sizeOf(PhysicalType.BOOLEAN_TRUE));
    byte header = value ? PrimitiveWrapper.TRUE_HEADER : PrimitiveWrapper.FALSE_HEADER;
    position += PrimitiveWrapper.writeHeader(buffer, position, header);
  }

  /** Appends an int8. */
  public void appendByte(byte value) {
    startValue(PrimitiveWrapper.sizeOf(PhysicalType.INT8));
    position += PrimitiveWrapper.writeInt8(buffer, position, value);
  }

  /** Appends an int16. */
  public void appendShort(short value) {
    startValue(PrimitiveWrapper.sizeOf(PhysicalType.INT16));
    position += PrimitiveWrapper.writeInt16(buffer, position, value);
  }

  /** Appends an int32. */
  public void appendInt(int value) {
    appendInt32(PrimitiveWrapper.INT32_HEADER, value);
  }

  /** Appends an int64. */
  public void appendLong(long value) {
    appendInt64(PrimitiveWrapper.INT64_HEADER, value);
  }

  /** Appends a float. */
  public void appendFloat(float value) {
    startValue(PrimitiveWrapper.sizeOf(PhysicalType.FLOAT));
    position += PrimitiveWrapper.writeFloat(buffer, position, value);
  }

  /** Appends a double. */
  public void appendDouble(double value) {
    startValue(PrimitiveWrapper.sizeOf(PhysicalType.DOUBLE));
    position += PrimitiveWrapper.writeDouble(buffer, position, value);
  }

  /** Appends a date as days from the Unix epoch. */
  public void appendDate(int days) {
    appendInt32(PrimitiveWrapper.DATE_HEADER, days);
  }

  /** Appends a time of day in microseconds from midnight. */
  public void appendTime(long micros) {
    appendInt64(PrimitiveWrapper.TIME_HEADER, micros);
  }

  /** Appends a timestamp with time zone in microseconds from the Unix epoch. */
  public void appendTimestamptz(long micros) {
    appendInt64(PrimitiveWrapper.TIMESTAMPTZ_HEADER, micros);
  }

  /** Appends a timestamp without time zone in microseconds from the Unix epoch. */
  public void appendTimestampntz(long micros) {
    appendInt64(PrimitiveWrapper.TIMESTAMPNTZ_HEADER, micros);
  }

  /** Appends a timestamp with time zone in nanoseconds from the Unix epoch. */
  public void appendTimestamptzNanos(long nanos) {
    appendInt64(PrimitiveWrapper.TIMESTAMPTZ_NANOS_HEADER, nanos);
  }

  /** Appends a timestamp without time zone in nanoseconds from the Unix epoch. */
  public void appendTimestampntzNanos(long nanos) {
    appendInt64(PrimitiveWrapper.TIMESTAMPNTZ_NANOS_HEADER, nanos);
  }

  /**
   * Appends a 4-byte decimal from its unscaled value.
   *
   * @throws IllegalArgumentException if the unscaled value has more than 9 digits or the scale is
   *     not between 0 and 9
   */
  public void appendDecimal4(int unscaledValue, int scale) {
    Preconditions.checkArgument(
        unscaledValue >= -MAX_DECIMAL4_UNSCALED && unscaledValue <= MAX_DECIMAL4_UNSCALED,
        "Invalid decimal4 value: %s has more than 9 digits",
        unscaledValue);
    checkScale(scale, 9);
    startValue(PrimitiveWrapper.sizeOf(PhysicalType.DECIMAL4));
    position += PrimitiveWrapper.writeDecimal4(buffer, position, unscaledValue, scale);
  }

  /**
   * Appends an 8-byte decimal from its unscaled value.
   *
   * @throws IllegalArgumentException if the unscaled value has more than 18 digits or the scale is
   *     not between 0 and 18
   */
  public void appendDecimal8(long unscaledValue, int scale) {
    Preconditions.checkArgument(
        unscaledValue >= -MAX_DECIMAL8_UNSCALED && unscaledValue <= MAX_DECIMAL8_UNSCALED,
        "Invalid decimal8 value: %s has more than 18 digits",
        unscaledValue);
    checkScale(scale, 18);
    startValue(PrimitiveWrapper.sizeOf(PhysicalType.DECIMAL8));
    position += PrimitiveWrapper.writeDecimal8(buffer, position, unscaledValue, scale);
  }

  /**
   * Appends a 16-byte decimal from the remaining big-endian two's-complement bytes of its unscaled
   * value, without changing the buffer's position.
   *
   * @throws IllegalArgumentException if the unscaled value is empty, longer than 16 bytes or has
   *     more than 38 digits, or the scale is not between 0 and 38
   */
  public void appendDecimal16(ByteBuffer unscaledValue, int scale) {
    Preconditions.checkArgument(
        unscaledValue.hasRemaining() && unscaledValue.remaining() <= 16,
        "Invalid decimal16 unscaled value length: %s",
        unscaledValue.remaining());
    if (unscaledValue.remaining() == 16) {
      // only 16 bytes can hold more than 38 digits
      BigInteger value = new BigInteger(ByteBuffers.toByteArray(unscaledValue));
      Preconditions.checkArgument(
          value.abs().compareTo(MAX_DECIMAL16_UNSCALED) <= 0,
          "Invalid decimal16 value: %s has more than 38 digits",
          value);
    }

    checkScale(scale, 38);
    startValue(PrimitiveWrapper.sizeOf(PhysicalType.DECIMAL16));
    position += PrimitiveWrapper.writeDecimal16(buffer, position, unscaledValue, scale);
  }

  /** Appends a string. */
  public void appendString(String value) {
    appendString(ByteBuffer.wrap(value.getBytes(StandardCharsets.UTF_8)));
  }

  /** Appends a string from its remaining UTF-8 bytes, without changing the buffer's position. */
  public void appendString(ByteBuffer utf8) {
    startValue(PrimitiveWrapper.sizeOfString(utf8.remaining()));
    position += PrimitiveWrapper.writeString(buffer, position, utf8);
  }

  /** Appends the remaining bytes of a buffer as binary, without changing its position. */
  public void appendBinary(ByteBuffer value) {
    startValue(PrimitiveWrapper.sizeOfBinary(value.remaining()));
    position += PrimitiveWrapper.writeBinary(buffer, position, value);
  }

  /** Appends a UUID. */
  public void appendUUID(UUID value) {
    appendUUID(UUIDUtil.convertToByteBuffer(value));
  }

  /**
   * Appends a UUID from the next 16 big-endian bytes of a buffer, without changing its position.
   *
   * @throws IllegalArgumentException if fewer than 16 bytes remain
   */
  public void appendUUID(ByteBuffer bigEndian) {
    Preconditions.checkArgument(
        bigEndian.remaining() >= UUID_SIZE, "Invalid UUID length: %s", bigEndian.remaining());
    startValue(PrimitiveWrapper.sizeOf(PhysicalType.UUID));
    position += PrimitiveWrapper.writeUUID(buffer, position, bigEndian);
  }

  /**
   * Appends an existing value, serialized or built with {@link Variants}.
   *
   * <p>Field IDs in the value must refer to this builder's metadata.
   */
  public void appendValue(VariantValue value) {
    int size = value.sizeInBytes();
    checkCanAppend();
    ensure(size);
    int written = value.writeTo(buffer, position);
    Preconditions.checkState(
        written == size,
        "Wrote %s bytes for a value but expected %s (writeTo and sizeInBytes disagree)",
        written,
        size);
    recordValue();
    position += size;
  }

  /** Starts an object whose fields are appended as a key followed by a value. */
  public void startObject() {
    startValue(0);
    push(true /* object */);
  }

  /**
   * Starts the next field of the current object by name.
   *
   * @throws IllegalArgumentException if the name is not in the metadata dictionary
   * @throws IllegalStateException if no object is open or the previous key has no value
   */
  public void appendKey(String name) {
    int id = metadata.id(name);
    Preconditions.checkArgument(id >= 0, "Cannot find field name in metadata: %s", name);
    appendFieldId(id);
  }

  /**
   * Starts the next field of the current object by its metadata dictionary ID.
   *
   * @throws IllegalArgumentException if the ID is not in the metadata dictionary
   * @throws IllegalStateException if no object is open or the previous key has no value
   */
  public void appendFieldId(int id) {
    Preconditions.checkArgument(
        id >= 0 && id < metadata.dictionarySize(), "Invalid field ID: %s", id);
    Container object = current();
    Preconditions.checkState(
        object != null && object.isObject, "Cannot add a key: no object is open");
    Preconditions.checkState(
        object.pendingId < 0, "Cannot add a key: the previous key has no value");
    object.pendingId = id;
  }

  /**
   * Finishes the current object. Its fields may be appended in any order.
   *
   * @throws IllegalArgumentException if two fields have the same name
   * @throws IllegalStateException if no object is open or the last key has no value
   */
  public void endObject() {
    Container object = current();
    Preconditions.checkState(
        object != null && object.isObject, "Cannot end an object: no object is open");
    Preconditions.checkState(
        object.pendingId < 0, "Cannot end an object: the last key has no value");

    int count = object.count;
    Integer[] order = object.sortedOrder(metadata);
    int dataSize = position - object.dataStart;
    int offsetSize = VariantUtil.sizeOf(dataSize);
    int headerSize = VariantUtil.objectHeaderSize(count, fieldIdSize, offsetSize);
    int dataOffset = moveData(object.dataStart, dataSize, headerSize, order == null);
    this.depth -= 1;

    int fieldIdListOffset =
        VariantUtil.writeObjectHeader(buffer, object.dataStart, count, fieldIdSize, offsetSize);
    int offsetListOffset = fieldIdListOffset + count * fieldIdSize;
    int nextOffset = 0;
    for (int index = 0; index < count; index += 1) {
      int field = order == null ? index : order[index];
      int fieldSize = object.size(field, dataSize);
      ByteBuffers.writeLittleEndianUnsigned(
          buffer, object.ids[field], fieldIdListOffset + index * fieldIdSize, fieldIdSize);
      ByteBuffers.writeLittleEndianUnsigned(
          buffer, nextOffset, offsetListOffset + index * offsetSize, offsetSize);
      if (order != null) {
        System.arraycopy(
            scratch, object.offsets[field], buffer.array(), dataOffset + nextOffset, fieldSize);
      }

      nextOffset += fieldSize;
    }

    ByteBuffers.writeLittleEndianUnsigned(
        buffer, dataSize, offsetListOffset + count * offsetSize, offsetSize);
    this.position = dataOffset + dataSize;
  }

  /** Starts an array whose elements are the values appended until {@link #endArray()}. */
  public void startArray() {
    startValue(0);
    push(false /* array */);
  }

  /**
   * Finishes the current array.
   *
   * @throws IllegalStateException if no array is open
   */
  public void endArray() {
    Container array = current();
    Preconditions.checkState(
        array != null && !array.isObject, "Cannot end an array: no array is open");

    int count = array.count;
    int dataSize = position - array.dataStart;
    int offsetSize = VariantUtil.sizeOf(dataSize);
    int headerSize = VariantUtil.arrayHeaderSize(count, offsetSize);
    int dataOffset = moveData(array.dataStart, dataSize, headerSize, true /* keep order */);
    this.depth -= 1;

    int offsetListOffset = VariantUtil.writeArrayHeader(buffer, array.dataStart, count, offsetSize);
    for (int index = 0; index < count; index += 1) {
      ByteBuffers.writeLittleEndianUnsigned(
          buffer, array.offsets[index], offsetListOffset + index * offsetSize, offsetSize);
    }

    ByteBuffers.writeLittleEndianUnsigned(
        buffer, dataSize, offsetListOffset + count * offsetSize, offsetSize);
    this.position = dataOffset + dataSize;
  }

  private static void checkScale(int scale, int maxScale) {
    Preconditions.checkArgument(
        scale >= 0 && scale <= maxScale,
        "Invalid decimal scale: %s (must be between 0 and %s)",
        scale,
        maxScale);
  }

  private void appendInt32(byte header, int value) {
    startValue(PrimitiveWrapper.sizeOf(PhysicalType.INT32));
    position += PrimitiveWrapper.writeInt32(buffer, position, header, value);
  }

  private void appendInt64(byte header, long value) {
    startValue(PrimitiveWrapper.sizeOf(PhysicalType.INT64));
    position += PrimitiveWrapper.writeInt64(buffer, position, header, value);
  }

  private void startValue(int size) {
    checkCanAppend();
    ensure(size);
    recordValue();
  }

  private void checkCanAppend() {
    Container container = current();
    if (container == null) {
      Preconditions.checkState(!complete, "Cannot append a second value: call reset() first");
    } else {
      Preconditions.checkState(
          !container.isObject || container.pendingId >= 0,
          "Cannot add an object field without a key");
    }
  }

  private void recordValue() {
    Container container = current();
    if (container == null) {
      this.complete = true;
    } else {
      container.add(container.pendingId, position - container.dataStart);
      container.pendingId = -1;
    }
  }

  private void push(boolean isObject) {
    if (depth == containers.size()) {
      containers.add(new Container());
    }

    containers.get(depth).reset(isObject, position);
    this.depth += 1;
  }

  private Container current() {
    return depth == 0 ? null : containers.get(depth - 1);
  }

  // makes room for a container header in front of its data; returns where the data now starts
  private int moveData(int dataStart, int dataSize, int headerSize, boolean keepOrder) {
    ensure(headerSize);
    if (keepOrder) {
      System.arraycopy(buffer.array(), dataStart, buffer.array(), dataStart + headerSize, dataSize);
    } else {
      if (scratch.length < dataSize) {
        this.scratch = new byte[dataSize];
      }

      System.arraycopy(buffer.array(), dataStart, scratch, 0, dataSize);
    }

    return dataStart + headerSize;
  }

  private void checkComplete() {
    Preconditions.checkState(complete && depth == 0, "Cannot get value: no value is complete");
  }

  private void ensure(int size) {
    long required = (long) position + size;
    Preconditions.checkState(
        size >= 0 && required <= Integer.MAX_VALUE - 8, "Cannot build a value larger than 2 GB");
    if (required > buffer.capacity()) {
      int capacity =
          (int) Math.min(Integer.MAX_VALUE - 8, Math.max(required, 2L * buffer.capacity()));
      ByteBuffer grown = ByteBuffer.allocate(capacity).order(ByteOrder.LITTLE_ENDIAN);
      System.arraycopy(buffer.array(), 0, grown.array(), 0, position);
      this.buffer = grown;
    }
  }

  private static final class Container {
    private boolean isObject;
    private int dataStart;
    private int[] ids = new int[8];
    private int[] offsets = new int[8];
    private Integer[] order = new Integer[0];
    private String[] names = new String[0];
    private final Comparator<Integer> byName =
        (left, right) -> VariantMetadata.FIELD_NAME_ORDER.compare(names[left], names[right]);
    private int count;
    private int pendingId;

    private void reset(boolean newIsObject, int newDataStart) {
      this.isObject = newIsObject;
      this.dataStart = newDataStart;
      this.count = 0;
      this.pendingId = -1;
    }

    private void add(int id, int offset) {
      if (count == offsets.length) {
        this.ids = Arrays.copyOf(ids, count * 2);
        this.offsets = Arrays.copyOf(offsets, count * 2);
      }

      ids[count] = id;
      offsets[count] = offset;
      count += 1;
    }

    // values are appended in order, so each one ends where the next one starts
    private int size(int index, int dataSize) {
      return (index + 1 < count ? offsets[index + 1] : dataSize) - offsets[index];
    }

    // returns null when the fields are already in name order, else the indexes in name order
    private Integer[] sortedOrder(VariantMetadata metadata) {
      if (names.length < count) {
        this.names = new String[count];
        this.order = new Integer[count];
      }

      boolean sorted = true;
      for (int index = 0; index < count; index += 1) {
        names[index] = metadata.get(ids[index]);
        sorted &=
            index == 0
                || VariantMetadata.FIELD_NAME_ORDER.compare(names[index - 1], names[index]) < 0;
      }

      if (sorted) {
        return null;
      }

      for (int index = 0; index < count; index += 1) {
        order[index] = index;
      }

      Arrays.sort(order, 0, count, byName);
      for (int index = 1; index < count; index += 1) {
        Preconditions.checkArgument(
            !names[order[index - 1]].equals(names[order[index]]),
            "Cannot add duplicate field: %s",
            names[order[index]]);
      }

      return order;
    }
  }
}
