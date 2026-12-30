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
import java.math.RoundingMode;
import java.time.DateTimeException;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.format.DateTimeFormatter;
import java.util.UUID;
import java.util.function.Predicate;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.DateTimeUtil;

/** Literal conversions that the expressions spec allows because they preserve the value. */
class SpecConversions {
  private static final long NANOS_PER_MICRO = 1_000L;
  private static final long MICROS_PER_DAY = 86_400_000_000L;
  private static final long NANOS_PER_DAY = MICROS_PER_DAY * NANOS_PER_MICRO;

  private SpecConversions() {}

  /**
   * Converts a literal to a type without changing its value.
   *
   * <p>A long outside the int range converts to {@link Literals#aboveMax()} or {@link
   * Literals#belowMin()}, which callers must handle.
   *
   * @throws ValidationException if the types cannot be aligned or the value would change
   */
  @SuppressWarnings("unchecked")
  static <T> Literal<T> convertExactly(Literal<?> literal, Type type) {
    Type from = literal.type();
    if (from.equals(type)) {
      return (Literal<T>) literal;
    }

    Literal<?> converted;
    try {
      converted = convert(literal, type);
    } catch (DateTimeException | ArithmeticException | NumberFormatException e) {
      throw new ValidationException(e, "Cannot convert %s literal to %s: %s", from, type, literal);
    }

    ValidationException.check(converted != null, "Cannot compare %s and %s", type, from);
    return (Literal<T>) converted;
  }

  private static Literal<?> convert(Literal<?> literal, Type type) {
    Object value = literal.value();
    return switch (literal.type().typeId()) {
      case INTEGER, LONG -> fromIntegral(literal, ((Number) value).longValue(), type);
      case FLOAT ->
          switch (type.typeId()) {
            case DOUBLE -> literal.to(type);
            case DECIMAL -> floatToDecimal(literal, (Types.DecimalType) type);
            default -> null;
          };
      case DOUBLE ->
          switch (type.typeId()) {
            case FLOAT -> {
              float converted = ((Double) value).floatValue();
              checkExact((double) converted == (Double) value, literal, type);
              yield Literal.of(converted);
            }
            case DECIMAL -> doubleToDecimal(literal, (Types.DecimalType) type);
            default -> null;
          };
      case DECIMAL ->
          type.typeId() == Type.TypeID.DECIMAL ? decimal(literal, (BigDecimal) value, type) : null;
      case STRING -> fromString(literal, value.toString(), type);
      case DATE -> fromDate(((Integer) value).longValue(), type);
      case TIMESTAMP -> fromTimestamp(literal, (Types.TimestampType) literal.type(), type);
      case TIMESTAMP_NANO ->
          fromTimestampNano(literal, (Types.TimestampNanoType) literal.type(), type);
      case FIXED, BINARY -> isBytes(type) ? checkConverted(literal, type) : null;
      default -> null;
    };
  }

  private static Literal<?> fromIntegral(Literal<?> literal, long value, Type type) {
    return switch (type.typeId()) {
      case INTEGER, LONG -> literal.to(type);
      case FLOAT -> {
        float converted = (float) value;
        checkExact(
            new BigDecimal(converted).compareTo(BigDecimal.valueOf(value)) == 0, literal, type);
        yield Literal.of(converted);
      }
      case DOUBLE -> {
        double converted = (double) value;
        checkExact(
            new BigDecimal(converted).compareTo(BigDecimal.valueOf(value)) == 0, literal, type);
        yield Literal.of(converted);
      }
      case DECIMAL -> decimal(literal, BigDecimal.valueOf(value), type);
      default -> null;
    };
  }

  private static Literal<?> fromString(Literal<?> literal, String value, Type type) {
    return switch (type.typeId()) {
      case DATE ->
          new Literals.DateLiteral(
              Math.toIntExact(
                  LocalDate.parse(value, DateTimeFormatter.ISO_LOCAL_DATE).toEpochDay()));
      case TIME -> {
        LocalTime time = LocalTime.parse(value, DateTimeFormatter.ISO_LOCAL_TIME);
        checkExact(time.toNanoOfDay() % NANOS_PER_MICRO == 0, literal, type);
        yield new Literals.TimeLiteral(DateTimeUtil.microsFromTime(time));
      }
      case TIMESTAMP -> {
        Types.TimestampType timestampType = (Types.TimestampType) type;
        if (timestampType.shouldAdjustToUTC()) {
          OffsetDateTime timestamp = OffsetDateTime.parse(value, DateTimeFormatter.ISO_DATE_TIME);
          checkExact(timestamp.toLocalTime().toNanoOfDay() % NANOS_PER_MICRO == 0, literal, type);
          yield new Literals.TimestampLiteral(
              DateTimeUtil.microsFromTimestamptz(timestamp), timestampType);
        }

        LocalDateTime timestamp = LocalDateTime.parse(value, DateTimeFormatter.ISO_LOCAL_DATE_TIME);
        checkExact(timestamp.toLocalTime().toNanoOfDay() % NANOS_PER_MICRO == 0, literal, type);
        yield new Literals.TimestampLiteral(
            DateTimeUtil.microsFromTimestamp(timestamp), timestampType);
      }
      case UUID -> {
        UUID uuid;
        try {
          uuid = UUID.fromString(value);
        } catch (IllegalArgumentException e) {
          throw new ValidationException(
              e, "Cannot convert string literal to %s: %s", type, literal);
        }

        checkExact(uuid.toString().equalsIgnoreCase(value), literal, type);
        yield Literal.of(uuid);
      }
      case DECIMAL -> decimal(literal, new BigDecimal(value), type);
      case TIMESTAMP_NANO -> checkConverted(literal, type);
      default -> null;
    };
  }

  private static Literal<?> fromDate(long days, Type type) {
    if (type instanceof Types.TimestampType timestamp && !timestamp.shouldAdjustToUTC()) {
      return new Literals.TimestampLiteral(Math.multiplyExact(days, MICROS_PER_DAY), timestamp);
    } else if (type instanceof Types.TimestampNanoType nanos && !nanos.shouldAdjustToUTC()) {
      return new Literals.TimestampNanoLiteral(Math.multiplyExact(days, NANOS_PER_DAY), nanos);
    }

    return null;
  }

  private static Literal<?> fromTimestamp(Literal<?> literal, Types.TimestampType from, Type type) {
    long micros = (Long) literal.value();
    if (type.typeId() == Type.TypeID.DATE && !from.shouldAdjustToUTC()) {
      checkExact(Math.floorMod(micros, MICROS_PER_DAY) == 0, literal, type);
      return literal.to(type);
    } else if (type instanceof Types.TimestampNanoType nanos
        && nanos.shouldAdjustToUTC() == from.shouldAdjustToUTC()) {
      return literal.to(type);
    }

    return null;
  }

  private static Literal<?> fromTimestampNano(
      Literal<?> literal, Types.TimestampNanoType from, Type type) {
    long nanos = (Long) literal.value();
    if (type.typeId() == Type.TypeID.DATE && !from.shouldAdjustToUTC()) {
      checkExact(Math.floorMod(nanos, NANOS_PER_DAY) == 0, literal, type);
      return literal.to(type);
    } else if (type instanceof Types.TimestampType micros
        && micros.shouldAdjustToUTC() == from.shouldAdjustToUTC()) {
      checkExact(Math.floorMod(nanos, NANOS_PER_MICRO) == 0, literal, type);
      return literal.to(type);
    }

    return null;
  }

  private static Literal<?> floatToDecimal(Literal<?> literal, Types.DecimalType type) {
    float value = (Float) literal.value();
    BigDecimal exact = new BigDecimal((double) value);
    BigDecimal rounded =
        smallestRoundTrip(exact, type.scale(), candidate -> candidate.floatValue() == value);
    return decimal(literal, rounded, type);
  }

  private static Literal<?> doubleToDecimal(Literal<?> literal, Types.DecimalType type) {
    double value = (Double) literal.value();
    BigDecimal exact = new BigDecimal(value);
    BigDecimal rounded =
        smallestRoundTrip(exact, type.scale(), candidate -> candidate.doubleValue() == value);
    return decimal(literal, rounded, type);
  }

  private static BigDecimal smallestRoundTrip(
      BigDecimal exact, int scale, Predicate<BigDecimal> readsBack) {
    for (int candidateScale = 0; candidateScale <= scale; candidateScale += 1) {
      BigDecimal candidate = exact.setScale(candidateScale, RoundingMode.HALF_EVEN);
      if (readsBack.test(candidate)) {
        return candidate;
      }
    }

    return null;
  }

  private static Literal<?> decimal(Literal<?> literal, BigDecimal value, Type type) {
    Types.DecimalType decimalType = (Types.DecimalType) type;
    checkExact(value != null, literal, type);
    BigDecimal scaled = value.setScale(decimalType.scale(), RoundingMode.UNNECESSARY);
    checkExact(scaled.precision() <= decimalType.precision(), literal, type);
    return new Literals.DecimalLiteral(scaled, decimalType);
  }

  private static boolean isBytes(Type type) {
    return type.typeId() == Type.TypeID.FIXED || type.typeId() == Type.TypeID.BINARY;
  }

  private static Literal<?> checkConverted(Literal<?> literal, Type type) {
    Literal<?> converted = literal.to(type);
    checkExact(converted != null, literal, type);
    return converted;
  }

  private static void checkExact(boolean exact, Literal<?> literal, Type type) {
    ValidationException.check(
        exact, "Cannot convert %s literal to %s exactly: %s", literal.type(), type, literal);
  }
}
