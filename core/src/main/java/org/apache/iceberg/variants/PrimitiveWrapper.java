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
import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.UUID;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.util.ByteBuffers;
import org.apache.iceberg.util.UUIDUtil;

class PrimitiveWrapper<T> implements VariantPrimitive<T>, Serializable {
  static final byte NULL_HEADER = VariantUtil.primitiveHeader(Primitives.TYPE_NULL);
  static final byte TRUE_HEADER = VariantUtil.primitiveHeader(Primitives.TYPE_TRUE);
  static final byte FALSE_HEADER = VariantUtil.primitiveHeader(Primitives.TYPE_FALSE);
  private static final byte INT8_HEADER = VariantUtil.primitiveHeader(Primitives.TYPE_INT8);
  private static final byte INT16_HEADER = VariantUtil.primitiveHeader(Primitives.TYPE_INT16);
  static final byte INT32_HEADER = VariantUtil.primitiveHeader(Primitives.TYPE_INT32);
  static final byte INT64_HEADER = VariantUtil.primitiveHeader(Primitives.TYPE_INT64);
  private static final byte FLOAT_HEADER = VariantUtil.primitiveHeader(Primitives.TYPE_FLOAT);
  private static final byte DOUBLE_HEADER = VariantUtil.primitiveHeader(Primitives.TYPE_DOUBLE);
  static final byte DATE_HEADER = VariantUtil.primitiveHeader(Primitives.TYPE_DATE);
  static final byte TIMESTAMPTZ_HEADER = VariantUtil.primitiveHeader(Primitives.TYPE_TIMESTAMPTZ);
  static final byte TIMESTAMPNTZ_HEADER = VariantUtil.primitiveHeader(Primitives.TYPE_TIMESTAMPNTZ);
  private static final byte DECIMAL4_HEADER = VariantUtil.primitiveHeader(Primitives.TYPE_DECIMAL4);
  private static final byte DECIMAL8_HEADER = VariantUtil.primitiveHeader(Primitives.TYPE_DECIMAL8);
  private static final byte DECIMAL16_HEADER =
      VariantUtil.primitiveHeader(Primitives.TYPE_DECIMAL16);
  private static final byte BINARY_HEADER = VariantUtil.primitiveHeader(Primitives.TYPE_BINARY);
  private static final byte STRING_HEADER = VariantUtil.primitiveHeader(Primitives.TYPE_STRING);
  static final byte TIME_HEADER = VariantUtil.primitiveHeader(Primitives.TYPE_TIME);
  static final byte TIMESTAMPTZ_NANOS_HEADER =
      VariantUtil.primitiveHeader(Primitives.TYPE_TIMESTAMPTZ_NANOS);
  static final byte TIMESTAMPNTZ_NANOS_HEADER =
      VariantUtil.primitiveHeader(Primitives.TYPE_TIMESTAMPNTZ_NANOS);
  private static final byte UUID_HEADER = VariantUtil.primitiveHeader(Primitives.TYPE_UUID);
  private static final int MAX_SHORT_STRING_LENGTH = 63;

  private final PhysicalType type;
  private final T value;
  // binary values are held as a serializable byte array rather than a non-serializable ByteBuffer
  private final byte[] binary;
  private transient ByteBuffer buffer = null;

  PrimitiveWrapper(PhysicalType type, T value) {
    if (value instanceof Boolean
        && (type == PhysicalType.BOOLEAN_TRUE || type == PhysicalType.BOOLEAN_FALSE)) {
      // set the boolean type from the value so that callers can use BOOLEAN_* interchangeably
      this.type = ((Boolean) value) ? PhysicalType.BOOLEAN_TRUE : PhysicalType.BOOLEAN_FALSE;
    } else {
      this.type = type;
    }

    if (this.type == PhysicalType.BINARY) {
      this.binary = ByteBuffers.toByteArray((ByteBuffer) value);
      this.value = null;
    } else {
      this.value = value;
      this.binary = null;
    }
  }

  @Override
  public PhysicalType type() {
    return type;
  }

  @Override
  @SuppressWarnings("unchecked")
  public T get() {
    if (type == PhysicalType.BINARY) {
      return (T) ByteBuffer.wrap(binary);
    }

    return value;
  }

  @Override
  public int sizeInBytes() {
    switch (type()) {
      case BINARY:
        return sizeOfBinary(binary.length);
      case STRING:
        if (null == buffer) {
          this.buffer = ByteBuffer.wrap(((String) value).getBytes(StandardCharsets.UTF_8));
        }
        return sizeOfString(buffer.remaining());
      default:
        return sizeOf(type());
    }
  }

  static int sizeOf(PhysicalType type) {
    switch (type) {
      case NULL:
      case BOOLEAN_TRUE:
      case BOOLEAN_FALSE:
        return 1; // 1 header only
      case INT8:
        return 2; // 1 header + 1 value
      case INT16:
        return 3; // 1 header + 2 value
      case INT32:
      case DATE:
      case FLOAT:
        return 5; // 1 header + 4 value
      case INT64:
      case DOUBLE:
      case TIMESTAMPTZ:
      case TIMESTAMPNTZ:
      case TIMESTAMPTZ_NANOS:
      case TIMESTAMPNTZ_NANOS:
      case TIME:
        return 9; // 1 header + 8 value
      case DECIMAL4:
        return 6; // 1 header + 1 scale + 4 unscaled value
      case DECIMAL8:
        return 10; // 1 header + 1 scale + 8 unscaled value
      case DECIMAL16:
        return 18; // 1 header + 1 scale + 16 unscaled value
      case UUID:
        return 1 + 16; // 1 header + 16 length
    }

    throw new UnsupportedOperationException("Unsupported primitive type: " + type);
  }

  @Override
  public int writeTo(ByteBuffer outBuffer, int offset) {
    Preconditions.checkArgument(
        outBuffer.order() == ByteOrder.LITTLE_ENDIAN, "Invalid byte order: big endian");
    switch (type()) {
      case NULL:
        return writeHeader(outBuffer, offset, NULL_HEADER);
      case BOOLEAN_TRUE:
        return writeHeader(outBuffer, offset, TRUE_HEADER);
      case BOOLEAN_FALSE:
        return writeHeader(outBuffer, offset, FALSE_HEADER);
      case INT8:
        return writeInt8(outBuffer, offset, (Byte) value);
      case INT16:
        return writeInt16(outBuffer, offset, (Short) value);
      case INT32:
        return writeInt32(outBuffer, offset, INT32_HEADER, (Integer) value);
      case INT64:
        return writeInt64(outBuffer, offset, INT64_HEADER, (Long) value);
      case FLOAT:
        return writeFloat(outBuffer, offset, (Float) value);
      case DOUBLE:
        return writeDouble(outBuffer, offset, (Double) value);
      case DATE:
        return writeInt32(outBuffer, offset, DATE_HEADER, (Integer) value);
      case TIMESTAMPTZ:
        return writeInt64(outBuffer, offset, TIMESTAMPTZ_HEADER, (Long) value);
      case TIMESTAMPNTZ:
        return writeInt64(outBuffer, offset, TIMESTAMPNTZ_HEADER, (Long) value);
      case DECIMAL4:
        BigDecimal decimal4 = (BigDecimal) value;
        return writeDecimal4(
            outBuffer, offset, decimal4.unscaledValue().intValueExact(), decimalScale(decimal4));
      case DECIMAL8:
        BigDecimal decimal8 = (BigDecimal) value;
        return writeDecimal8(
            outBuffer, offset, decimal8.unscaledValue().longValueExact(), decimalScale(decimal8));
      case DECIMAL16:
        BigDecimal decimal16 = (BigDecimal) value;
        byte[] bytes = decimal16.unscaledValue().toByteArray();
        Preconditions.checkState(
            bytes.length <= 16, "Invalid decimal16 value: %s needs more than 16 bytes", decimal16);
        return writeDecimal16(outBuffer, offset, ByteBuffer.wrap(bytes), decimalScale(decimal16));
      case BINARY:
        return writeBinary(outBuffer, offset, ByteBuffer.wrap(binary));
      case STRING:
        if (null == buffer) {
          this.buffer = ByteBuffer.wrap(((String) value).getBytes(StandardCharsets.UTF_8));
        }
        return writeString(outBuffer, offset, buffer);
      case TIME:
        return writeInt64(outBuffer, offset, TIME_HEADER, (Long) value);
      case TIMESTAMPTZ_NANOS:
        return writeInt64(outBuffer, offset, TIMESTAMPTZ_NANOS_HEADER, (Long) value);
      case TIMESTAMPNTZ_NANOS:
        return writeInt64(outBuffer, offset, TIMESTAMPNTZ_NANOS_HEADER, (Long) value);
      case UUID:
        return writeUUID(outBuffer, offset, UUIDUtil.convertToByteBuffer((UUID) value));
    }

    throw new UnsupportedOperationException("Unsupported primitive type: " + type());
  }

  static int writeHeader(ByteBuffer out, int offset, byte header) {
    out.put(offset, header);
    return sizeOf(PhysicalType.NULL);
  }

  static int writeInt8(ByteBuffer out, int offset, byte value) {
    out.put(offset, INT8_HEADER);
    out.put(offset + 1, value);
    return sizeOf(PhysicalType.INT8);
  }

  static int writeInt16(ByteBuffer out, int offset, short value) {
    out.put(offset, INT16_HEADER);
    out.putShort(offset + 1, value);
    return sizeOf(PhysicalType.INT16);
  }

  static int writeInt32(ByteBuffer out, int offset, byte header, int value) {
    out.put(offset, header);
    out.putInt(offset + 1, value);
    return sizeOf(PhysicalType.INT32);
  }

  static int writeInt64(ByteBuffer out, int offset, byte header, long value) {
    out.put(offset, header);
    out.putLong(offset + 1, value);
    return sizeOf(PhysicalType.INT64);
  }

  static int writeFloat(ByteBuffer out, int offset, float value) {
    out.put(offset, FLOAT_HEADER);
    out.putFloat(offset + 1, value);
    return sizeOf(PhysicalType.FLOAT);
  }

  static int writeDouble(ByteBuffer out, int offset, double value) {
    out.put(offset, DOUBLE_HEADER);
    out.putDouble(offset + 1, value);
    return sizeOf(PhysicalType.DOUBLE);
  }

  static int writeDecimal4(ByteBuffer out, int offset, int unscaledValue, int scale) {
    out.put(offset, DECIMAL4_HEADER);
    out.put(offset + 1, (byte) scale);
    out.putInt(offset + 2, unscaledValue);
    return sizeOf(PhysicalType.DECIMAL4);
  }

  static int writeDecimal8(ByteBuffer out, int offset, long unscaledValue, int scale) {
    out.put(offset, DECIMAL8_HEADER);
    out.put(offset + 1, (byte) scale);
    out.putLong(offset + 2, unscaledValue);
    return sizeOf(PhysicalType.DECIMAL8);
  }

  /** Writes a decimal16 from the remaining big-endian two's-complement unscaled bytes. */
  static int writeDecimal16(ByteBuffer out, int offset, ByteBuffer unscaledValue, int scale) {
    int start = unscaledValue.position();
    int length = unscaledValue.remaining();
    byte padding = (byte) (unscaledValue.get(start) < 0 ? 0xFF : 0x00);
    out.put(offset, DECIMAL16_HEADER);
    out.put(offset + 1, (byte) scale);
    for (int i = 0; i < 16; i += 1) {
      if (i < length) {
        // copy the big endian value and convert to little endian
        out.put(offset + 2 + i, unscaledValue.get(start + length - i - 1));
      } else {
        // pad with 0x00 or 0xFF depending on the sign
        out.put(offset + 2 + i, padding);
      }
    }
    return sizeOf(PhysicalType.DECIMAL16);
  }

  static int writeBinary(ByteBuffer out, int offset, ByteBuffer value) {
    out.put(offset, BINARY_HEADER);
    out.putInt(offset + 1, value.remaining());
    out.put(offset + 5, value, value.position(), value.remaining());
    return sizeOfBinary(value.remaining());
  }

  static int sizeOfBinary(int length) {
    return 5 + length; // 1 header + 4 length + value length
  }

  static int sizeOfString(int length) {
    return length <= MAX_SHORT_STRING_LENGTH ? 1 + length : 5 + length;
  }

  static int writeString(ByteBuffer out, int offset, ByteBuffer utf8) {
    int length = utf8.remaining();
    if (length <= MAX_SHORT_STRING_LENGTH) {
      out.put(offset, VariantUtil.shortStringHeader(length));
      out.put(offset + 1, utf8, utf8.position(), length);
    } else {
      out.put(offset, STRING_HEADER);
      out.putInt(offset + 1, length);
      out.put(offset + 5, utf8, utf8.position(), length);
    }

    return sizeOfString(length);
  }

  static int writeUUID(ByteBuffer out, int offset, ByteBuffer bigEndian) {
    out.put(offset, UUID_HEADER);
    out.put(offset + 1, bigEndian, bigEndian.position(), 16);
    return sizeOf(PhysicalType.UUID);
  }

  private static byte decimalScale(BigDecimal decimal) {
    int scale = decimal.scale();
    Preconditions.checkState(
        scale >= 0 && scale <= 38, "Invalid decimal scale: %s (must be between 0 and 38)", scale);
    return (byte) scale;
  }

  @Override
  public int hashCode() {
    return VariantPrimitive.hash(this);
  }

  @Override
  public boolean equals(Object other) {
    return VariantPrimitive.equals(this, other);
  }

  @Override
  public String toString() {
    return VariantPrimitive.asString(this);
  }
}
