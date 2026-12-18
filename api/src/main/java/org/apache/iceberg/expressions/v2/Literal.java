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
package org.apache.iceberg.expressions.v2;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.nio.ByteBuffer;
import java.time.DateTimeException;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.format.DateTimeFormatter;
import java.util.Arrays;
import java.util.Objects;
import java.util.UUID;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.expressions.v2.Expression.Operation;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.relocated.com.google.common.io.BaseEncoding;
import org.apache.iceberg.types.Comparators;
import org.apache.iceberg.types.JavaHashes;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.DateTimeUtil;

/**
 * A constant value that is usable as a bound and an unbound expression.
 *
 * <p>Values use Iceberg's internal representation: {@link Integer} for {@code int} and {@code
 * date}, {@link Long} for {@code long}, {@code time}, and timestamps, {@link CharSequence} for
 * {@code string}, {@link ByteBuffer} for {@code fixed} and {@code binary}, {@link BigDecimal} for
 * {@code decimal}, and {@link UUID}.
 *
 * @param <T> the Java type of the value
 */
public final class Literal<T> implements UnboundValueExpression, BoundValueExpression<T> {
  private static final long serialVersionUID = 1L;

  private static final long NANOS_PER_MICRO = 1000L;
  private static final float FLOAT_LONG_LIMIT = 0x1p63f;
  private static final double DOUBLE_LONG_LIMIT = 0x1p63;

  /**
   * Creates a boolean literal.
   *
   * @param value a boolean value
   * @return a boolean literal
   */
  public static Literal<Boolean> of(boolean value) {
    return new Literal<>(Types.BooleanType.get(), value);
  }

  /**
   * Creates an int literal.
   *
   * @param value an int value
   * @return an int literal
   */
  public static Literal<Integer> of(int value) {
    return new Literal<>(Types.IntegerType.get(), value);
  }

  /**
   * Creates a long literal.
   *
   * @param value a long value
   * @return a long literal
   */
  public static Literal<Long> of(long value) {
    return new Literal<>(Types.LongType.get(), value);
  }

  /**
   * Creates a float literal.
   *
   * @param value a float value
   * @return a float literal
   */
  public static Literal<Float> of(float value) {
    return new Literal<>(Types.FloatType.get(), value);
  }

  /**
   * Creates a double literal.
   *
   * @param value a double value
   * @return a double literal
   */
  public static Literal<Double> of(double value) {
    return new Literal<>(Types.DoubleType.get(), value);
  }

  /**
   * Creates a string literal.
   *
   * @param value a string value
   * @return a string literal
   */
  public static Literal<CharSequence> of(CharSequence value) {
    return new Literal<>(Types.StringType.get(), value);
  }

  /**
   * Creates a decimal literal whose type is derived from the value's precision and scale.
   *
   * @param value a decimal value
   * @return a decimal literal
   */
  public static Literal<BigDecimal> of(BigDecimal value) {
    return new Literal<>(Types.DecimalType.of(value.precision(), value.scale()), value);
  }

  /**
   * Creates a UUID literal.
   *
   * @param value a UUID value
   * @return a UUID literal
   */
  public static Literal<UUID> of(UUID value) {
    return new Literal<>(Types.UUIDType.get(), value);
  }

  /**
   * Creates a binary literal.
   *
   * @param value a binary value
   * @return a binary literal
   */
  public static Literal<ByteBuffer> of(ByteBuffer value) {
    return new Literal<>(Types.BinaryType.get(), value);
  }

  /**
   * Creates a literal of the given primitive type, validating the value against the type's internal
   * representation.
   *
   * @param type a primitive type other than {@code unknown}
   * @param value a non-null value in the internal representation of the type
   * @param <T> the Java type of the value
   * @return a literal of the given type
   * @throws IllegalArgumentException if the value is null or does not match the type
   */
  public static <T> Literal<T> of(Type.PrimitiveType type, T value) {
    return new Literal<>(type, value);
  }

  /**
   * Creates a literal whose type is inferred from the Java class of the value.
   *
   * @param value a non-null value; {@code byte[]} produces a fixed literal, a literal is returned
   *     as is, and other supported classes produce the matching primitive type
   * @return a literal for the given value
   * @throws IllegalArgumentException if the value is null, an expression other than a literal, or
   *     its class has no matching primitive type
   */
  public static Literal<?> from(Object value) {
    Preconditions.checkArgument(
        value != null, "Cannot create a literal from null, use isNull or notNull");

    if (value instanceof Literal<?> literal) {
      return literal;
    }

    Preconditions.checkArgument(
        !(value instanceof Expression), "Cannot create a literal from an expression: %s", value);
    if (value instanceof Boolean bool) {
      return of(bool);
    } else if (value instanceof Integer intValue) {
      return of(intValue);
    } else if (value instanceof Long longValue) {
      return of(longValue);
    } else if (value instanceof Float floatValue) {
      return of(floatValue);
    } else if (value instanceof Double doubleValue) {
      return of(doubleValue);
    } else if (value instanceof CharSequence chars) {
      return of(chars);
    } else if (value instanceof UUID uuid) {
      return of(uuid);
    } else if (value instanceof byte[] bytes) {
      return of(Types.FixedType.ofLength(bytes.length), ByteBuffer.wrap(bytes));
    } else if (value instanceof ByteBuffer buffer) {
      return of(buffer);
    } else if (value instanceof BigDecimal decimal) {
      return of(decimal);
    }

    throw new IllegalArgumentException(
        String.format("Cannot create a literal from %s: %s", value.getClass().getName(), value));
  }

  private final Type.PrimitiveType type;
  // the value for all types except fixed and binary, which are held as bytes
  private final T value;
  private final byte[] bytes;

  private Literal(Type.PrimitiveType type, T value) {
    Preconditions.checkArgument(type != null, "Invalid literal type: null");
    Preconditions.checkArgument(value != null, "Literal values cannot be null");
    this.type = type;
    if (type.typeId() == Type.TypeID.FIXED || type.typeId() == Type.TypeID.BINARY) {
      Preconditions.checkArgument(
          value instanceof ByteBuffer, "Invalid value for type %s: %s", type, value.getClass());
      ByteBuffer valueBuffer = (ByteBuffer) value;
      if (type.typeId() == Type.TypeID.FIXED) {
        int length = ((Types.FixedType) type).length();
        Preconditions.checkArgument(
            valueBuffer.remaining() == length,
            "Invalid fixed value length: %s (expected %s)",
            valueBuffer.remaining(),
            length);
      }

      this.bytes = new byte[valueBuffer.remaining()];
      valueBuffer.duplicate().get(bytes);
      this.value = null;
    } else {
      validate(type, value);
      this.bytes = null;
      this.value = value;
    }
  }

  /**
   * Returns the primitive type of this literal.
   *
   * @return the literal type
   */
  @Override
  public Type.PrimitiveType type() {
    return type;
  }

  /**
   * Returns the value of this literal.
   *
   * <p>Values of {@code fixed} and {@code binary} literals are returned as a new read-only buffer.
   *
   * @return the value, in the internal representation of the literal type
   */
  @SuppressWarnings("unchecked")
  public T value() {
    if (bytes == null) {
      return value;
    }

    return (T) ByteBuffer.wrap(bytes).asReadOnlyBuffer();
  }

  /**
   * Converts this literal to a literal of the given type when the value converts exactly.
   *
   * <p>Numeric values convert to other numeric types, except decimal to float or double. ISO-8601
   * strings convert to date, time, and timestamp types, UUID strings to UUID, and decimal strings
   * to decimal. Timestamps convert between microsecond and nanosecond precision when both types
   * have the same UTC adjustment, and fixed and binary values convert to each other when the length
   * matches.
   *
   * <p>Float and double values convert to decimal using their shortest decimal representation, the
   * value as written such as {@code 0.1}, not their exact binary value.
   *
   * @param target the target primitive type
   * @param <S> the Java type of the converted value
   * @return a literal of the target type, or null if there is no conversion to the target type or
   *     the value is not exactly representable in it, such as a value outside the target's range
   */
  @SuppressWarnings("unchecked")
  public <S> Literal<S> to(Type.PrimitiveType target) {
    Preconditions.checkArgument(target != null, "Invalid target type: null");
    if (type.equals(target)) {
      return (Literal<S>) this;
    }

    return switch (type.typeId()) {
      case INTEGER -> convertInteger(target);
      case LONG -> convertLong(target);
      case FLOAT -> convertFloat(target);
      case DOUBLE -> convertDouble(target);
      case TIMESTAMP -> convertTimestamp(target);
      case TIMESTAMP_NANO -> convertTimestampNano(target);
      case DECIMAL -> convertDecimal(target);
      case STRING -> convertString(target);
      case FIXED -> convertFixed(target);
      case BINARY -> convertBinary(target);
      default -> null;
    };
  }

  @Override
  public Operation op() {
    return Operation.LITERAL;
  }

  @Override
  public Literal<T> bind(Binder binder) {
    return this;
  }

  @Override
  public T eval(StructLike row) {
    return value();
  }

  @SuppressWarnings("unchecked")
  private <S> Literal<S> convertInteger(Type.PrimitiveType target) {
    int intValue = (Integer) value();
    return switch (target.typeId()) {
      case LONG -> (Literal<S>) of((long) intValue);
      case FLOAT -> longFitsFloat(intValue) ? (Literal<S>) of((float) intValue) : null;
      case DOUBLE -> (Literal<S>) of((double) intValue);
      case DECIMAL -> (Literal<S>) decimalLiteral(target, BigDecimal.valueOf(intValue));
      default -> null;
    };
  }

  @SuppressWarnings("unchecked")
  private <S> Literal<S> convertLong(Type.PrimitiveType target) {
    long longValue = (Long) value();
    return switch (target.typeId()) {
      case INTEGER -> inIntRange(longValue) ? (Literal<S>) of((int) longValue) : null;
      case FLOAT -> longFitsFloat(longValue) ? (Literal<S>) of((float) longValue) : null;
      case DOUBLE -> longFitsDouble(longValue) ? (Literal<S>) of((double) longValue) : null;
      case DECIMAL -> (Literal<S>) decimalLiteral(target, BigDecimal.valueOf(longValue));
      default -> null;
    };
  }

  @SuppressWarnings("unchecked")
  private <S> Literal<S> convertFloat(Type.PrimitiveType target) {
    float floatValue = (Float) value();
    return switch (target.typeId()) {
      case INTEGER -> (Literal<S>) intLiteral(floatValue);
      case LONG -> (Literal<S>) longLiteral(floatValue);
      case DOUBLE -> (Literal<S>) of((double) floatValue);
      case DECIMAL ->
          Float.isFinite(floatValue)
              ? (Literal<S>) decimalLiteral(target, new BigDecimal(Float.toString(floatValue)))
              : null;
      default -> null;
    };
  }

  @SuppressWarnings("unchecked")
  private <S> Literal<S> convertDouble(Type.PrimitiveType target) {
    double doubleValue = (Double) value();
    return switch (target.typeId()) {
      case INTEGER -> (Literal<S>) intLiteral(doubleValue);
      case LONG -> (Literal<S>) longLiteral(doubleValue);
      case FLOAT -> doubleFitsFloat(doubleValue) ? (Literal<S>) of((float) doubleValue) : null;
      case DECIMAL ->
          Double.isFinite(doubleValue)
              ? (Literal<S>) decimalLiteral(target, BigDecimal.valueOf(doubleValue))
              : null;
      default -> null;
    };
  }

  @SuppressWarnings("unchecked")
  private <S> Literal<S> convertTimestamp(Type.PrimitiveType target) {
    if (target.typeId() != Type.TypeID.TIMESTAMP_NANO || !sameZone(type, target)) {
      return null;
    }

    return (Literal<S>) nanosLiteral(target, (Long) value());
  }

  @SuppressWarnings("unchecked")
  private <S> Literal<S> convertTimestampNano(Type.PrimitiveType target) {
    long nanos = (Long) value();
    if (target.typeId() != Type.TypeID.TIMESTAMP
        || !sameZone(type, target)
        || nanos % NANOS_PER_MICRO != 0) {
      return null;
    }

    return (Literal<S>) of(target, nanos / NANOS_PER_MICRO);
  }

  @SuppressWarnings("unchecked")
  private <S> Literal<S> convertDecimal(Type.PrimitiveType target) {
    BigDecimal decimal = (BigDecimal) value();
    try {
      return switch (target.typeId()) {
        case INTEGER -> (Literal<S>) of(decimal.intValueExact());
        case LONG -> (Literal<S>) of(decimal.longValueExact());
        case DECIMAL -> (Literal<S>) decimalLiteral(target, decimal);
        default -> null;
      };
    } catch (ArithmeticException e) {
      return null;
    }
  }

  @SuppressWarnings("unchecked")
  private <S> Literal<S> convertString(Type.PrimitiveType target) {
    String stringValue = value().toString();
    try {
      return switch (target.typeId()) {
        case DATE -> (Literal<S>) of(Types.DateType.get(), daysFromIsoDate(stringValue));
        case TIME -> {
          LocalTime time = LocalTime.parse(stringValue, DateTimeFormatter.ISO_LOCAL_TIME);
          yield time.getNano() % NANOS_PER_MICRO == 0
              ? (Literal<S>) of(Types.TimeType.get(), time.toNanoOfDay() / NANOS_PER_MICRO)
              : null;
        }
        case TIMESTAMP -> {
          if (((Types.TimestampType) target).shouldAdjustToUTC()) {
            OffsetDateTime timestamp =
                OffsetDateTime.parse(stringValue, DateTimeFormatter.ISO_DATE_TIME);
            yield timestamp.getNano() % NANOS_PER_MICRO == 0
                ? (Literal<S>) of(target, DateTimeUtil.microsFromTimestamptz(timestamp))
                : null;
          } else {
            LocalDateTime timestamp =
                LocalDateTime.parse(stringValue, DateTimeFormatter.ISO_LOCAL_DATE_TIME);
            yield timestamp.getNano() % NANOS_PER_MICRO == 0
                ? (Literal<S>) of(target, DateTimeUtil.microsFromTimestamp(timestamp))
                : null;
          }
        }
        case TIMESTAMP_NANO ->
            (Literal<S>)
                of(
                    target,
                    ((Types.TimestampNanoType) target).shouldAdjustToUTC()
                        ? DateTimeUtil.isoTimestamptzToNanos(stringValue)
                        : DateTimeUtil.isoTimestampToNanos(stringValue));
        case UUID -> (Literal<S>) uuidLiteral(stringValue);
        case DECIMAL -> (Literal<S>) decimalLiteral(target, new BigDecimal(stringValue));
        default -> null;
      };
    } catch (DateTimeException | ArithmeticException | IllegalArgumentException e) {
      return null;
    }
  }

  @SuppressWarnings("unchecked")
  private <S> Literal<S> convertFixed(Type.PrimitiveType target) {
    return switch (target.typeId()) {
      case BINARY -> (Literal<S>) of((ByteBuffer) value());
      default -> null;
    };
  }

  @SuppressWarnings("unchecked")
  private <S> Literal<S> convertBinary(Type.PrimitiveType target) {
    return switch (target.typeId()) {
      case FIXED ->
          ((ByteBuffer) value()).remaining() == ((Types.FixedType) target).length()
              ? (Literal<S>) of(target, value())
              : null;
      default -> null;
    };
  }

  private static Literal<Integer> intLiteral(double value) {
    if (isIntegral(value) && value >= Integer.MIN_VALUE && value <= Integer.MAX_VALUE) {
      return of((int) value);
    }

    return null;
  }

  private static Literal<Long> longLiteral(double value) {
    if (isIntegral(value) && value >= -DOUBLE_LONG_LIMIT && value < DOUBLE_LONG_LIMIT) {
      return of((long) value);
    }

    return null;
  }

  private static Literal<Long> nanosLiteral(Type.PrimitiveType target, long micros) {
    if (micros > Long.MAX_VALUE / NANOS_PER_MICRO || micros < Long.MIN_VALUE / NANOS_PER_MICRO) {
      return null;
    }

    return of(target, micros * NANOS_PER_MICRO);
  }

  private static boolean sameZone(Type.PrimitiveType source, Type.PrimitiveType target) {
    return adjustsToUTC(source) == adjustsToUTC(target);
  }

  private static boolean adjustsToUTC(Type.PrimitiveType type) {
    return switch (type.typeId()) {
      case TIMESTAMP -> ((Types.TimestampType) type).shouldAdjustToUTC();
      case TIMESTAMP_NANO -> ((Types.TimestampNanoType) type).shouldAdjustToUTC();
      default -> false;
    };
  }

  private static Literal<BigDecimal> decimalLiteral(Type.PrimitiveType target, BigDecimal value) {
    if (target.typeId() != Type.TypeID.DECIMAL) {
      return null;
    }

    Types.DecimalType decimalType = (Types.DecimalType) target;
    if (value.signum() == 0) {
      return decimalType.precision() > 0
          ? of(decimalType, BigDecimal.ZERO.setScale(decimalType.scale()))
          : null;
    }

    // check the digit range before rescaling, which is expensive for values with an extreme scale
    long integerDigits = (long) value.precision() - value.scale();
    if (integerDigits > decimalType.precision() - decimalType.scale()
        || integerDigits < 1 - decimalType.scale()) {
      return null;
    }

    try {
      return of(decimalType, value.setScale(decimalType.scale(), RoundingMode.UNNECESSARY));
    } catch (ArithmeticException e) {
      return null;
    }
  }

  private static Literal<UUID> uuidLiteral(String value) {
    // UUID parsing accepts non-canonical forms and drops digits that do not fit
    UUID uuid = UUID.fromString(value);
    return uuid.toString().equalsIgnoreCase(value) ? of(uuid) : null;
  }

  private static int daysFromIsoDate(String value) {
    return Math.toIntExact(LocalDate.parse(value, DateTimeFormatter.ISO_LOCAL_DATE).toEpochDay());
  }

  private static boolean inIntRange(long value) {
    return value <= Integer.MAX_VALUE && value >= Integer.MIN_VALUE;
  }

  private static boolean isIntegral(double value) {
    return Double.isFinite(value) && value == Math.rint(value);
  }

  // rounding a long produces an integral value, so casting back is exact unless it reached 2^63
  private static boolean longFitsFloat(long value) {
    float rounded = (float) value;
    return rounded < FLOAT_LONG_LIMIT && (long) rounded == value;
  }

  private static boolean longFitsDouble(long value) {
    double rounded = (double) value;
    return rounded < DOUBLE_LONG_LIMIT && (long) rounded == value;
  }

  private static boolean doubleFitsFloat(double value) {
    if (!Double.isFinite(value)) {
      return true;
    } else if (value > Float.MAX_VALUE || value < -Float.MAX_VALUE) {
      return false;
    }

    return (double) ((float) value) == value;
  }

  private static void validate(Type.PrimitiveType type, Object value) {
    switch (type.typeId()) {
      case BOOLEAN -> checkClass(type, value, Boolean.class);
      case INTEGER, DATE -> checkClass(type, value, Integer.class);
      case LONG, TIME, TIMESTAMP, TIMESTAMP_NANO -> checkClass(type, value, Long.class);
      case FLOAT -> checkClass(type, value, Float.class);
      case DOUBLE -> checkClass(type, value, Double.class);
      case DECIMAL -> {
        checkClass(type, value, BigDecimal.class);
        Types.DecimalType decimalType = (Types.DecimalType) type;
        BigDecimal decimal = (BigDecimal) value;
        Preconditions.checkArgument(
            decimal.scale() == decimalType.scale(),
            "Invalid decimal scale: %s (expected %s)",
            decimal.scale(),
            decimalType.scale());
        Preconditions.checkArgument(
            decimal.precision() <= decimalType.precision(),
            "Invalid decimal precision: %s (expected %s or less)",
            decimal.precision(),
            decimalType.precision());
      }
      case STRING -> checkClass(type, value, CharSequence.class);
      case UUID -> checkClass(type, value, UUID.class);
      default ->
          throw new IllegalArgumentException(String.format("Unsupported literal type: %s", type));
    }
  }

  private static void checkClass(Type.PrimitiveType type, Object value, Class<?> expected) {
    Preconditions.checkArgument(
        expected.isInstance(value), "Invalid value for type %s: %s", type, value.getClass());
  }

  @Override
  public boolean equals(Object other) {
    if (this == other) {
      return true;
    } else if (!(other instanceof Literal)) {
      return false;
    }

    Literal<?> that = (Literal<?>) other;
    if (!type.equals(that.type)) {
      return false;
    }

    if (bytes != null) {
      return Arrays.equals(bytes, that.bytes);
    } else if (type.typeId() == Type.TypeID.STRING) {
      return Comparators.charSequences().compare((CharSequence) value, (CharSequence) that.value)
          == 0;
    }

    return Objects.equals(value, that.value);
  }

  @Override
  public int hashCode() {
    if (bytes != null) {
      return 31 * type.hashCode() + Arrays.hashCode(bytes);
    } else if (type.typeId() == Type.TypeID.STRING) {
      return 31 * type.hashCode() + JavaHashes.hashCode((CharSequence) value);
    }

    return 31 * type.hashCode() + Objects.hashCode(value);
  }

  @Override
  public String toString() {
    if (bytes != null) {
      return "X'" + BaseEncoding.base16().encode(bytes) + "'";
    } else if (type.typeId() == Type.TypeID.STRING) {
      return "\"" + value + "\"";
    }

    return String.valueOf(value);
  }
}
