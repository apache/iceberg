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
package org.apache.iceberg.expressions;

import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.util.Map;
import java.util.Set;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableSet;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.DateTimeUtil;
import org.apache.iceberg.variants.PhysicalType;
import org.apache.iceberg.variants.VariantValue;

public class VariantExpressionUtil {
  private static final Map<Type, PhysicalType> NO_CONVERSION_NEEDED =
      ImmutableMap.<Type, PhysicalType>builder()
          .put(Types.IntegerType.get(), PhysicalType.INT32)
          .put(Types.LongType.get(), PhysicalType.INT64)
          .put(Types.FloatType.get(), PhysicalType.FLOAT)
          .put(Types.DoubleType.get(), PhysicalType.DOUBLE)
          .put(Types.DateType.get(), PhysicalType.DATE)
          .put(Types.TimestampType.withoutZone(), PhysicalType.TIMESTAMPNTZ)
          .put(Types.TimestampType.withZone(), PhysicalType.TIMESTAMPTZ)
          .put(Types.TimestampNanoType.withoutZone(), PhysicalType.TIMESTAMPNTZ_NANOS)
          .put(Types.TimestampNanoType.withZone(), PhysicalType.TIMESTAMPTZ_NANOS)
          .put(Types.TimeType.get(), PhysicalType.TIME)
          .put(Types.UUIDType.get(), PhysicalType.UUID)
          .put(Types.StringType.get(), PhysicalType.STRING)
          .put(Types.BinaryType.get(), PhysicalType.BINARY)
          .put(Types.UnknownType.get(), PhysicalType.NULL)
          .build();

  private static final Map<Type, Set<PhysicalType>> WIDENED =
      ImmutableMap.of(
          Types.IntegerType.get(),
          ImmutableSet.of(PhysicalType.INT8, PhysicalType.INT16),
          Types.LongType.get(),
          ImmutableSet.of(PhysicalType.INT8, PhysicalType.INT16, PhysicalType.INT32),
          Types.DoubleType.get(),
          ImmutableSet.of(PhysicalType.FLOAT));

  private static final Set<PhysicalType> DECIMALS =
      ImmutableSet.of(PhysicalType.DECIMAL4, PhysicalType.DECIMAL8, PhysicalType.DECIMAL16);

  private static final Set<PhysicalType> BOOLEANS =
      ImmutableSet.of(PhysicalType.BOOLEAN_FALSE, PhysicalType.BOOLEAN_TRUE);

  private VariantExpressionUtil() {}

  /**
   * Returns whether {@link #castTo(VariantValue, Type)} returns every value of a variant physical
   * type as the same value of the given type, either unchanged or numerically widened.
   *
   * <p>Casts that change the unit or the representation of a value, such as date to timestamp or
   * nanoseconds to microseconds, and casts that depend on the value, such as binary to fixed,
   * return false.
   *
   * @param physicalType a variant physical type
   * @param scale the decimal scale of the values, used only for decimal physical types
   * @param type an Iceberg type
   * @return true if the cast keeps every value of the physical type
   */
  public static boolean castsWithoutConversion(PhysicalType physicalType, int scale, Type type) {
    if (NO_CONVERSION_NEEDED.get(type) == physicalType) {
      return true;
    }

    switch (type.typeId()) {
      case INTEGER:
      case LONG:
      case DOUBLE:
        return WIDENED.get(type).contains(physicalType);
      case DECIMAL:
        return DECIMALS.contains(physicalType) && ((Types.DecimalType) type).scale() == scale;
      case BOOLEAN:
        return BOOLEANS.contains(physicalType);
      default:
        return false;
    }
  }

  @SuppressWarnings({"unchecked", "CyclomaticComplexity"})
  static <T> T castTo(VariantValue value, Type type) {
    if (value == null) {
      return null;
    } else if (NO_CONVERSION_NEEDED.get(type) == value.type()) {
      return (T) value.asPrimitive().get();
    }

    switch (type.typeId()) {
      case INTEGER:
        if (WIDENED.get(type).contains(value.type())) {
          return (T) (Integer) ((Number) value.asPrimitive().get()).intValue();
        }

        break;
      case LONG:
        if (WIDENED.get(type).contains(value.type())) {
          return (T) (Long) ((Number) value.asPrimitive().get()).longValue();
        }

        break;
      case DOUBLE:
        if (WIDENED.get(type).contains(value.type())) {
          return (T) (Double) ((Number) value.asPrimitive().get()).doubleValue();
        }

        break;
      case FIXED:
        Types.FixedType fixedType = (Types.FixedType) type;
        if (value.type() == PhysicalType.BINARY) {
          ByteBuffer buffer = (ByteBuffer) value.asPrimitive().get();
          if (buffer.remaining() == fixedType.length()) {
            return (T) buffer;
          }
        }

        break;
      case DECIMAL:
        Types.DecimalType decimalType = (Types.DecimalType) type;
        if (DECIMALS.contains(value.type())) {
          BigDecimal decimalValue = (BigDecimal) value.asPrimitive().get();
          if (decimalValue.scale() == decimalType.scale()) {
            return (T) decimalValue;
          }
        }

        break;
      case BOOLEAN:
        switch (value.type()) {
          case BOOLEAN_FALSE:
            return (T) Boolean.FALSE;
          case BOOLEAN_TRUE:
            return (T) Boolean.TRUE;
        }

        break;
      case TIMESTAMP:
        if (value.type() == PhysicalType.TIMESTAMPTZ_NANOS
            || value.type() == PhysicalType.TIMESTAMPNTZ_NANOS) {
          return (T)
              (Long) DateTimeUtil.nanosToMicros(((Number) value.asPrimitive().get()).longValue());
        } else if (value.type() == PhysicalType.DATE) {
          return (T)
              (Long)
                  DateTimeUtil.microsFromTimestamp(
                      DateTimeUtil.dateFromDays(((Number) value.asPrimitive().get()).intValue())
                          .atStartOfDay());
        }
        break;
      case TIMESTAMP_NANO:
        if (value.type() == PhysicalType.TIMESTAMPTZ || value.type() == PhysicalType.TIMESTAMPNTZ) {
          return (T)
              (Long) DateTimeUtil.microsToNanos(((Number) value.asPrimitive().get()).longValue());
        } else if (value.type() == PhysicalType.DATE) {
          return (T)
              (Long)
                  DateTimeUtil.nanosFromTimestamp(
                      DateTimeUtil.dateFromDays(((Number) value.asPrimitive().get()).intValue())
                          .atStartOfDay());
        }
        break;
      case DATE:
        if (value.type() == PhysicalType.TIMESTAMPTZ || value.type() == PhysicalType.TIMESTAMPNTZ) {
          return (T)
              (Integer) DateTimeUtil.microsToDays(((Number) value.asPrimitive().get()).longValue());
        } else if (value.type() == PhysicalType.TIMESTAMPTZ_NANOS
            || value.type() == PhysicalType.TIMESTAMPNTZ_NANOS) {
          return (T)
              (Integer) DateTimeUtil.nanosToDays(((Number) value.asPrimitive().get()).longValue());
        }
    }

    return null;
  }
}
