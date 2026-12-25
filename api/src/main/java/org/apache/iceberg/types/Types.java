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
package org.apache.iceberg.types;

import java.io.ObjectStreamException;
import java.io.Serializable;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.function.Function;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.apache.iceberg.Schema;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.expressions.Literal;
import org.apache.iceberg.relocated.com.google.common.base.Joiner;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableList;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.types.Type.NestedType;
import org.apache.iceberg.types.Type.PrimitiveType;

public class Types {

  private Types() {}

  private static final ImmutableMap<String, Type> TYPES =
      ImmutableMap.<String, Type>builder()
          .put(BooleanType.get().toString(), BooleanType.get())
          .put(IntegerType.get().toString(), IntegerType.get())
          .put(LongType.get().toString(), LongType.get())
          .put(FloatType.get().toString(), FloatType.get())
          .put(DoubleType.get().toString(), DoubleType.get())
          .put(DateType.get().toString(), DateType.get())
          .put(TimeType.get().toString(), TimeType.get())
          .put(TimestampType.withZone().toString(), TimestampType.withZone())
          .put(TimestampType.withoutZone().toString(), TimestampType.withoutZone())
          .put(TimestampNanoType.withZone().toString(), TimestampNanoType.withZone())
          .put(TimestampNanoType.withoutZone().toString(), TimestampNanoType.withoutZone())
          .put(StringType.get().toString(), StringType.get())
          .put(UUIDType.get().toString(), UUIDType.get())
          .put(BinaryType.get().toString(), BinaryType.get())
          .put(UnknownType.get().toString(), UnknownType.get())
          .put(VariantType.get().toString(), VariantType.get())
          .put(GeometryType.NAME, GeometryType.crs84())
          .put(GeographyType.NAME, GeographyType.crs84())
          .buildOrThrow();

  private static final Pattern FIXED = Pattern.compile("fixed\\[\\s*(\\d+)\\s*\\]");
  private static final Pattern GEOMETRY_PARAMETERS =
      Pattern.compile("geometry\\s*(?:\\(\\s*([^)]*?)\\s*\\))?", Pattern.CASE_INSENSITIVE);
  private static final Pattern GEOGRAPHY_PARAMETERS =
      Pattern.compile(
          "geography\\s*(?:\\(\\s*([^,]*?)\\s*(?:,\\s*(\\w*)\\s*)?\\))?", Pattern.CASE_INSENSITIVE);
  private static final Pattern DECIMAL =
      Pattern.compile("decimal\\(\\s*(\\d+)\\s*,\\s*(\\d+)\\s*\\)");
  private static final Pattern VECTOR =
      Pattern.compile("vector\\(\\s*(\\w+)\\s*,\\s*(\\d+)\\s*\\)", Pattern.CASE_INSENSITIVE);

  public static Type fromTypeName(String typeString) {
    String lowerTypeString = typeString.toLowerCase(Locale.ROOT);
    if (TYPES.containsKey(lowerTypeString)) {
      return TYPES.get(lowerTypeString);
    }

    Matcher geometry = GEOMETRY_PARAMETERS.matcher(typeString);
    if (geometry.matches()) {
      String crs = geometry.group(1);
      return GeometryType.of(crs);
    }

    Matcher geography = GEOGRAPHY_PARAMETERS.matcher(typeString);
    if (geography.matches()) {
      String crs = geography.group(1);
      String algorithmName = geography.group(2);
      EdgeAlgorithm algorithm =
          algorithmName == null ? null : EdgeAlgorithm.fromName(algorithmName);
      return GeographyType.of(crs, algorithm);
    }

    Matcher fixed = FIXED.matcher(lowerTypeString);
    if (fixed.matches()) {
      return FixedType.ofLength(Integer.parseInt(fixed.group(1)));
    }

    Matcher decimal = DECIMAL.matcher(lowerTypeString);
    if (decimal.matches()) {
      return DecimalType.of(Integer.parseInt(decimal.group(1)), Integer.parseInt(decimal.group(2)));
    }

    Matcher vector = VECTOR.matcher(typeString);
    if (vector.matches()) {
      VectorType.ElementType elementType = VectorType.ElementType.fromName(vector.group(1));
      int dimension = Integer.parseInt(vector.group(2));
      return VectorType.of(elementType, dimension);
    }

    throw new IllegalArgumentException("Cannot parse type string to primitive: " + typeString);
  }

  public static PrimitiveType fromPrimitiveString(String typeString) {
    Type type = fromTypeName(typeString);
    if (type.isPrimitiveType()) {
      return type.asPrimitiveType();
    }

    throw new IllegalArgumentException("Cannot parse type string: variant is not a primitive type");
  }

  public static class BooleanType extends PrimitiveType {
    private static final BooleanType INSTANCE = new BooleanType();

    public static BooleanType get() {
      return INSTANCE;
    }

    @Override
    public TypeID typeId() {
      return TypeID.BOOLEAN;
    }

    @Override
    public String toString() {
      return "boolean";
    }
  }

  public static class IntegerType extends PrimitiveType {
    private static final IntegerType INSTANCE = new IntegerType();

    public static IntegerType get() {
      return INSTANCE;
    }

    @Override
    public TypeID typeId() {
      return TypeID.INTEGER;
    }

    @Override
    public String toString() {
      return "int";
    }
  }

  public static class LongType extends PrimitiveType {
    private static final LongType INSTANCE = new LongType();

    public static LongType get() {
      return INSTANCE;
    }

    @Override
    public TypeID typeId() {
      return TypeID.LONG;
    }

    @Override
    public String toString() {
      return "long";
    }
  }

  public static class FloatType extends PrimitiveType {
    private static final FloatType INSTANCE = new FloatType();

    public static FloatType get() {
      return INSTANCE;
    }

    @Override
    public TypeID typeId() {
      return TypeID.FLOAT;
    }

    @Override
    public String toString() {
      return "float";
    }
  }

  public static class DoubleType extends PrimitiveType {
    private static final DoubleType INSTANCE = new DoubleType();

    public static DoubleType get() {
      return INSTANCE;
    }

    @Override
    public TypeID typeId() {
      return TypeID.DOUBLE;
    }

    @Override
    public String toString() {
      return "double";
    }
  }

  public static class DateType extends PrimitiveType {
    private static final DateType INSTANCE = new DateType();

    public static DateType get() {
      return INSTANCE;
    }

    @Override
    public TypeID typeId() {
      return TypeID.DATE;
    }

    @Override
    public String toString() {
      return "date";
    }
  }

  public static class TimeType extends PrimitiveType {
    private static final TimeType INSTANCE = new TimeType();

    public static TimeType get() {
      return INSTANCE;
    }

    private TimeType() {}

    @Override
    public TypeID typeId() {
      return TypeID.TIME;
    }

    @Override
    public String toString() {
      return "time";
    }
  }

  public static class TimestampType extends PrimitiveType {
    private static final TimestampType INSTANCE_WITH_ZONE = new TimestampType(true);
    private static final TimestampType INSTANCE_WITHOUT_ZONE = new TimestampType(false);

    public static TimestampType withZone() {
      return INSTANCE_WITH_ZONE;
    }

    public static TimestampType withoutZone() {
      return INSTANCE_WITHOUT_ZONE;
    }

    private final boolean adjustToUTC;

    private TimestampType(boolean adjustToUTC) {
      this.adjustToUTC = adjustToUTC;
    }

    public boolean shouldAdjustToUTC() {
      return adjustToUTC;
    }

    @Override
    public TypeID typeId() {
      return TypeID.TIMESTAMP;
    }

    @Override
    public String toString() {
      if (shouldAdjustToUTC()) {
        return "timestamptz";
      } else {
        return "timestamp";
      }
    }

    @Override
    public boolean equals(Object o) {
      if (this == o) {
        return true;
      } else if (!(o instanceof TimestampType)) {
        return false;
      }

      TimestampType timestampType = (TimestampType) o;
      return adjustToUTC == timestampType.adjustToUTC;
    }

    @Override
    public int hashCode() {
      return Objects.hash(TimestampType.class, adjustToUTC);
    }
  }

  public static class TimestampNanoType extends PrimitiveType {
    private static final TimestampNanoType INSTANCE_WITH_ZONE = new TimestampNanoType(true);
    private static final TimestampNanoType INSTANCE_WITHOUT_ZONE = new TimestampNanoType(false);

    public static TimestampNanoType withZone() {
      return INSTANCE_WITH_ZONE;
    }

    public static TimestampNanoType withoutZone() {
      return INSTANCE_WITHOUT_ZONE;
    }

    private final boolean adjustToUTC;

    private TimestampNanoType(boolean adjustToUTC) {
      this.adjustToUTC = adjustToUTC;
    }

    public boolean shouldAdjustToUTC() {
      return adjustToUTC;
    }

    @Override
    public TypeID typeId() {
      return TypeID.TIMESTAMP_NANO;
    }

    @Override
    public String toString() {
      if (shouldAdjustToUTC()) {
        return "timestamptz_ns";
      } else {
        return "timestamp_ns";
      }
    }

    @Override
    public boolean equals(Object other) {
      if (this == other) {
        return true;
      } else if (!(other instanceof TimestampNanoType)) {
        return false;
      }

      return adjustToUTC == ((TimestampNanoType) other).adjustToUTC;
    }

    @Override
    public int hashCode() {
      return Objects.hash(TimestampNanoType.class, adjustToUTC);
    }
  }

  public static class StringType extends PrimitiveType {
    private static final StringType INSTANCE = new StringType();

    public static StringType get() {
      return INSTANCE;
    }

    @Override
    public TypeID typeId() {
      return TypeID.STRING;
    }

    @Override
    public String toString() {
      return "string";
    }
  }

  public static class UUIDType extends PrimitiveType {
    private static final UUIDType INSTANCE = new UUIDType();

    public static UUIDType get() {
      return INSTANCE;
    }

    @Override
    public TypeID typeId() {
      return TypeID.UUID;
    }

    @Override
    public String toString() {
      return "uuid";
    }
  }

  public static class FixedType extends PrimitiveType {
    public static FixedType ofLength(int length) {
      return new FixedType(length);
    }

    private final int length;

    private FixedType(int length) {
      this.length = length;
    }

    public int length() {
      return length;
    }

    @Override
    public TypeID typeId() {
      return TypeID.FIXED;
    }

    @Override
    public String toString() {
      return String.format(Locale.ROOT, "fixed[%d]", length);
    }

    @Override
    public boolean equals(Object o) {
      if (this == o) {
        return true;
      } else if (!(o instanceof FixedType)) {
        return false;
      }

      FixedType fixedType = (FixedType) o;
      return length == fixedType.length;
    }

    @Override
    public int hashCode() {
      return Objects.hash(FixedType.class, length);
    }
  }

  public static class BinaryType extends PrimitiveType {
    private static final BinaryType INSTANCE = new BinaryType();

    public static BinaryType get() {
      return INSTANCE;
    }

    @Override
    public TypeID typeId() {
      return TypeID.BINARY;
    }

    @Override
    public String toString() {
      return "binary";
    }
  }

  public static class VariantType implements Type {
    private static final VariantType INSTANCE = new VariantType();

    public static VariantType get() {
      return INSTANCE;
    }

    @Override
    public TypeID typeId() {
      return TypeID.VARIANT;
    }

    @Override
    public String toString() {
      return "variant";
    }

    @Override
    public boolean isVariantType() {
      return true;
    }

    @Override
    public VariantType asVariantType() {
      return this;
    }

    Object writeReplace() throws ObjectStreamException {
      return new PrimitiveLikeHolder(toString());
    }

    @Override
    public boolean equals(Object o) {
      if (this == o) {
        return true;
      } else if (!(o instanceof VariantType)) {
        return false;
      }

      VariantType that = (VariantType) o;
      return typeId() == that.typeId();
    }

    @Override
    public int hashCode() {
      return Objects.hash(VariantType.class, typeId());
    }
  }

  public static class UnknownType extends PrimitiveType {
    private static final UnknownType INSTANCE = new UnknownType();

    public static UnknownType get() {
      return INSTANCE;
    }

    @Override
    public TypeID typeId() {
      return TypeID.UNKNOWN;
    }

    @Override
    public String toString() {
      return "unknown";
    }
  }

  public static class DecimalType extends PrimitiveType {
    public static DecimalType of(int precision, int scale) {
      return new DecimalType(precision, scale);
    }

    private final int scale;
    private final int precision;

    private DecimalType(int precision, int scale) {
      Preconditions.checkArgument(
          precision <= 38,
          "Decimals with precision larger than 38 are not supported: %s",
          precision);
      this.scale = scale;
      this.precision = precision;
    }

    public int scale() {
      return scale;
    }

    public int precision() {
      return precision;
    }

    @Override
    public TypeID typeId() {
      return TypeID.DECIMAL;
    }

    @Override
    public String toString() {
      return String.format(Locale.ROOT, "decimal(%d, %d)", precision, scale);
    }

    @Override
    public boolean equals(Object o) {
      if (this == o) {
        return true;
      } else if (!(o instanceof DecimalType)) {
        return false;
      }

      DecimalType that = (DecimalType) o;
      if (scale != that.scale) {
        return false;
      }
      return precision == that.precision;
    }

    @Override
    public int hashCode() {
      return Objects.hash(DecimalType.class, scale, precision);
    }
  }

  /** A geometry type, optionally parameterized by a CRS. The default CRS is {@code OGC:CRS84}. */
  public static class GeometryType extends PrimitiveType {
    public static final String DEFAULT_CRS = "OGC:CRS84";
    private static final String NAME = "geometry";

    public static GeometryType crs84() {
      return new GeometryType();
    }

    public static GeometryType of(String crs) {
      return new GeometryType(crs);
    }

    private final String crs;

    private GeometryType() {
      this(null);
    }

    private GeometryType(String crs) {
      Preconditions.checkArgument(crs == null || !crs.isEmpty(), "Invalid CRS: (empty string)");
      // an omitted CRS canonicalizes to the default; a provided value is kept as-is (case
      // preserved)
      this.crs = crs == null ? DEFAULT_CRS : crs;
    }

    @Override
    public TypeID typeId() {
      return TypeID.GEOMETRY;
    }

    public String crs() {
      return crs;
    }

    /**
     * Two geometry types are equal when their CRS match case-insensitively, so {@code OGC:CRS84}
     * and {@code ogc:crs84} are equal.
     */
    @Override
    public boolean equals(Object o) {
      if (this == o) {
        return true;
      } else if (!(o instanceof GeometryType)) {
        return false;
      }

      GeometryType that = (GeometryType) o;
      return crs.equalsIgnoreCase(that.crs);
    }

    @Override
    public int hashCode() {
      // hash the upper-cased CRS so it stays consistent with the case-insensitive equals
      return Objects.hash(GeometryType.class, crs.toUpperCase(Locale.ROOT));
    }

    @Override
    public String toString() {
      return String.format("%s(%s)", NAME, crs());
    }
  }

  /**
   * A geography type, optionally parameterized by a CRS and an edge-interpolation algorithm. The
   * default CRS is {@code OGC:CRS84} and the default algorithm is {@code spherical}.
   */
  public static class GeographyType extends PrimitiveType {
    public static final String DEFAULT_CRS = "OGC:CRS84";
    public static final EdgeAlgorithm DEFAULT_ALGORITHM = EdgeAlgorithm.SPHERICAL;
    private static final String NAME = "geography";

    public static GeographyType crs84() {
      return new GeographyType();
    }

    public static GeographyType of(String crs) {
      return new GeographyType(crs, null);
    }

    public static GeographyType of(String crs, EdgeAlgorithm algorithm) {
      return new GeographyType(crs, algorithm);
    }

    private final String crs;
    private final EdgeAlgorithm algorithm;

    private GeographyType() {
      this(null, null);
    }

    private GeographyType(String crs, EdgeAlgorithm algorithm) {
      Preconditions.checkArgument(crs == null || !crs.isEmpty(), "Invalid CRS: (empty string)");
      // an omitted CRS/algorithm canonicalizes to the default; a provided CRS is kept as-is (case
      // preserved)
      this.crs = crs == null ? DEFAULT_CRS : crs;
      this.algorithm = algorithm == null ? DEFAULT_ALGORITHM : algorithm;
    }

    @Override
    public TypeID typeId() {
      return TypeID.GEOGRAPHY;
    }

    public String crs() {
      return crs;
    }

    public EdgeAlgorithm algorithm() {
      return algorithm;
    }

    /**
     * Two geography types are equal when their edge algorithms are equal and their CRS match
     * case-insensitively, so {@code OGC:CRS84} and {@code ogc:crs84} are equal.
     */
    @Override
    public boolean equals(Object o) {
      if (this == o) {
        return true;
      } else if (!(o instanceof GeographyType)) {
        return false;
      }

      GeographyType that = (GeographyType) o;
      return crs.equalsIgnoreCase(that.crs) && Objects.equals(algorithm, that.algorithm);
    }

    @Override
    public int hashCode() {
      // hash the upper-cased CRS so it stays consistent with the case-insensitive equals
      return Objects.hash(GeographyType.class, crs.toUpperCase(Locale.ROOT), algorithm);
    }

    @Override
    public String toString() {
      return String.format("%s(%s, %s)", NAME, crs(), algorithm());
    }
  }

  /**
   * A fixed-length vector type, parameterized by the type of its elements and its dimension (the
   * number of elements, at least 1). Serializes as {@code vector(<element-type>, <dimension>)},
   * e.g. {@code vector(int32, 768)}.
   */
  public static class VectorType extends PrimitiveType {
    private static final String NAME = "vector";

    /** The element types a vector may hold. */
    public enum ElementType {
      /** 8-bit signed integer */
      INT8,
      /** 16-bit signed integer */
      INT16,
      /** 32-bit signed integer */
      INT32,
      /** 64-bit signed integer */
      INT64,
      /** 16-bit IEEE 754 floating point */
      FLOAT16,
      /** 32-bit IEEE 754 floating point */
      FLOAT32,
      /** 64-bit IEEE 754 floating point */
      FLOAT64;

      public static ElementType fromName(String name) {
        Preconditions.checkNotNull(name, "Invalid vector element type: null");
        try {
          return ElementType.valueOf(name.toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException e) {
          throw new IllegalArgumentException(
              String.format("Invalid vector element type: %s", name), e);
        }
      }

      @Override
      public String toString() {
        return name().toLowerCase(Locale.ROOT);
      }
    }

    public static VectorType of(ElementType elementType, int dimension) {
      return new VectorType(elementType, dimension);
    }

    private final ElementType elementType;
    private final int dimension;

    private VectorType(ElementType elementType, int dimension) {
      Preconditions.checkArgument(elementType != null, "Vector element type cannot be null");
      Preconditions.checkArgument(
          dimension >= 1, "Vector dimension must be at least 1: %s", dimension);
      this.elementType = elementType;
      this.dimension = dimension;
    }

    public ElementType elementType() {
      return elementType;
    }

    public int dimension() {
      return dimension;
    }

    @Override
    public TypeID typeId() {
      return TypeID.VECTOR;
    }

    @Override
    public String toString() {
      return String.format(Locale.ROOT, "%s(%s, %d)", NAME, elementType, dimension);
    }

    @Override
    public boolean equals(Object o) {
      if (this == o) {
        return true;
      } else if (!(o instanceof VectorType)) {
        return false;
      }

      VectorType that = (VectorType) o;
      return elementType == that.elementType && dimension == that.dimension;
    }

    @Override
    public int hashCode() {
      return Objects.hash(VectorType.class, elementType, dimension);
    }
  }

  public static class NestedField implements Serializable {
    public static NestedField optional(int id, String name, Type type) {
      return new NestedField(true, id, name, type, null, null, null);
    }

    public static NestedField optional(int id, String name, Type type, String doc) {
      return new NestedField(true, id, name, type, doc, null, null);
    }

    public static NestedField required(int id, String name, Type type) {
      return new NestedField(false, id, name, type, null, null, null);
    }

    public static NestedField required(int id, String name, Type type, String doc) {
      return new NestedField(false, id, name, type, doc, null, null);
    }

    /**
     * Create a nested field.
     *
     * @deprecated will be removed in 2.0.0; use {@link #builder()} instead.
     */
    @Deprecated
    public static NestedField of(int id, boolean isOptional, String name, Type type) {
      return new NestedField(isOptional, id, name, type, null, null, null);
    }

    /**
     * Create a nested field.
     *
     * @deprecated will be removed in 2.0.0; use {@link #builder()} instead.
     */
    @Deprecated
    public static NestedField of(int id, boolean isOptional, String name, Type type, String doc) {
      return new NestedField(isOptional, id, name, type, doc, null, null);
    }

    public static Builder from(NestedField field) {
      return new Builder(field);
    }

    public static Builder required(String name) {
      return new Builder(false, name);
    }

    public static Builder optional(String name) {
      return new Builder(true, name);
    }

    public static Builder builder() {
      return new Builder();
    }

    public static class Builder {
      private boolean isOptional = true;
      private String name = null;
      private Integer id = null;
      private Type type = null;
      private String doc = null;
      private Literal<?> initialDefault = null;
      private Literal<?> writeDefault = null;

      private Builder() {}

      private Builder(boolean isFieldOptional, String fieldName) {
        isOptional = isFieldOptional;
        name = fieldName;
      }

      private Builder(NestedField toCopy) {
        this.isOptional = toCopy.isOptional;
        this.name = toCopy.name;
        this.id = toCopy.id;
        this.type = toCopy.type;
        this.doc = toCopy.doc;
        this.initialDefault = toCopy.initialDefault;
        this.writeDefault = toCopy.writeDefault;
      }

      public Builder asRequired() {
        this.isOptional = false;
        return this;
      }

      public Builder asOptional() {
        this.isOptional = true;
        return this;
      }

      public Builder isOptional(boolean fieldIsOptional) {
        this.isOptional = fieldIsOptional;
        return this;
      }

      public Builder withName(String fieldName) {
        this.name = fieldName;
        return this;
      }

      public Builder withId(int fieldId) {
        id = fieldId;
        return this;
      }

      public Builder ofType(Type fieldType) {
        type = fieldType;
        return this;
      }

      public Builder withDoc(String fieldDoc) {
        doc = fieldDoc;
        return this;
      }

      /**
       * Set the initial default using an Object.
       *
       * @deprecated will be removed in 2.0.0; use {@link #withInitialDefault(Literal)} instead.
       */
      @Deprecated
      public Builder withInitialDefault(Object fieldInitialDefault) {
        return withInitialDefault(Expressions.lit(fieldInitialDefault));
      }

      public Builder withInitialDefault(Literal<?> fieldInitialDefault) {
        initialDefault = fieldInitialDefault;
        return this;
      }

      /**
       * Set the write default using an Object.
       *
       * @deprecated will be removed in 2.0.0; use {@link #withWriteDefault(Literal)} instead.
       */
      @Deprecated
      public Builder withWriteDefault(Object fieldWriteDefault) {
        return withWriteDefault(Expressions.lit(fieldWriteDefault));
      }

      public Builder withWriteDefault(Literal<?> fieldWriteDefault) {
        writeDefault = fieldWriteDefault;
        return this;
      }

      public NestedField build() {
        Preconditions.checkNotNull(id, "Id cannot be null");
        // the constructor validates the other fields
        return new NestedField(isOptional, id, name, type, doc, initialDefault, writeDefault);
      }
    }

    private final boolean isOptional;
    private final int id;
    private final String name;
    private final Type type;
    private final String doc;
    private final Literal<?> initialDefault;
    private final Literal<?> writeDefault;

    private NestedField(
        boolean isOptional,
        int id,
        String name,
        Type type,
        String doc,
        Literal<?> initialDefault,
        Literal<?> writeDefault) {
      Preconditions.checkNotNull(name, "Name cannot be null");
      Preconditions.checkNotNull(type, "Type cannot be null");
      Preconditions.checkArgument(
          isOptional || !type.equals(UnknownType.get()),
          "Cannot create required field with unknown type: %s",
          name);
      this.isOptional = isOptional;
      this.id = id;
      this.name = name;
      this.type = type;
      this.doc = doc;
      this.initialDefault = castDefault(initialDefault, type, NestedField::initialDefaultLiteral);
      this.writeDefault = castDefault(writeDefault, type, NestedField::writeDefaultLiteral);
    }

    private static Literal<?> castDefault(
        Literal<?> defaultValue, Type type, Function<NestedField, Literal<?>> childDefault) {
      if (type.isStructType() && Literal.emptyStruct().equals(defaultValue)) {
        for (NestedField field : type.asStructType().fields()) {
          Preconditions.checkArgument(
              field.isOptional() || childDefault.apply(field) != null,
              "Missing default for required field: %s",
              field.name());
        }
        return defaultValue;
      } else if (type.isStructType() && defaultValue != null) {
        throw new IllegalArgumentException(
            String.format(
                "Invalid default value for %s: %s (must be null or empty struct)",
                type, defaultValue));
      } else if (defaultValue != null
          && (type.isNestedType() || type.typeId() == Type.TypeID.VECTOR)) {
        throw new IllegalArgumentException(
            String.format("Invalid default value for %s: %s (must be null)", type, defaultValue));
      } else if (defaultValue != null) {
        Literal<?> typedDefault = defaultValue.to(type);
        Preconditions.checkArgument(
            typedDefault != null, "Cannot cast default value to %s: %s", type, defaultValue);
        return typedDefault;
      }

      return null;
    }

    public boolean isOptional() {
      return isOptional;
    }

    public NestedField asOptional() {
      if (isOptional) {
        return this;
      }
      return new NestedField(true, id, name, type, doc, initialDefault, writeDefault);
    }

    public boolean isRequired() {
      return !isOptional;
    }

    public NestedField asRequired() {
      if (!isOptional) {
        return this;
      }
      return new NestedField(false, id, name, type, doc, initialDefault, writeDefault);
    }

    /**
     * @deprecated will be removed in 2.0.0; use {@link Builder#withId(int)} instead
     */
    @Deprecated
    public NestedField withFieldId(int newId) {
      return new NestedField(isOptional, newId, name, type, doc, initialDefault, writeDefault);
    }

    public int fieldId() {
      return id;
    }

    public String name() {
      return name;
    }

    public Type type() {
      return type;
    }

    public String doc() {
      return doc;
    }

    public Literal<?> initialDefaultLiteral() {
      return initialDefault;
    }

    /**
     * Returns the value used for this field in records written before the field was added.
     *
     * <p>A struct's non-null default is a struct of its fields' initial defaults.
     *
     * @return the initial default value, or null if it is not set
     */
    public Object initialDefault() {
      if (initialDefault != null && type.isStructType()) {
        return structDefault(type.asStructType(), NestedField::initialDefault);
      }

      return initialDefault != null ? initialDefault.value() : null;
    }

    public Literal<?> writeDefaultLiteral() {
      return writeDefault;
    }

    /**
     * Returns the value written for this field when a writer does not supply one.
     *
     * <p>A struct's non-null default is a struct of its fields' write defaults.
     *
     * @return the write default value, or null if it is not set
     */
    public Object writeDefault() {
      if (writeDefault != null && type.isStructType()) {
        return structDefault(type.asStructType(), NestedField::writeDefault);
      }

      return writeDefault != null ? writeDefault.value() : null;
    }

    private static StructLike structDefault(
        StructType struct, Function<NestedField, Object> fieldDefault) {
      List<NestedField> fields = struct.fields();
      Object[] values = new Object[fields.size()];
      for (int pos = 0; pos < values.length; pos += 1) {
        values[pos] = fieldDefault.apply(fields.get(pos));
      }

      return new DefaultStruct(values);
    }

    @Override
    public String toString() {
      return String.format(
              Locale.ROOT, "%d: %s: %s %s", id, name, isOptional ? "optional" : "required", type)
          + (doc != null ? " (" + doc + ")" : "");
    }

    @Override
    public boolean equals(Object o) {
      if (this == o) {
        return true;
      } else if (!(o instanceof NestedField)) {
        return false;
      }

      NestedField that = (NestedField) o;
      if (isOptional != that.isOptional) {
        return false;
      } else if (id != that.id) {
        return false;
      } else if (!name.equals(that.name)) {
        return false;
      } else if (!Objects.equals(doc, that.doc)) {
        return false;
      } else if (!type.equals(that.type)) {
        return false;
      } else if (!Objects.equals(initialDefault, that.initialDefault)) {
        return false;
      } else if (!Objects.equals(writeDefault, that.writeDefault)) {
        return false;
      }
      return true;
    }

    @Override
    public int hashCode() {
      return Objects.hash(NestedField.class, id, isOptional, name, type);
    }
  }

  private static class DefaultStruct implements StructLike {
    private final Object[] values;

    @Override
    public String toString() {
      return "{}";
    }

    private DefaultStruct(Object[] values) {
      this.values = values;
    }

    @Override
    public int size() {
      return values.length;
    }

    @Override
    public <T> T get(int pos, Class<T> javaClass) {
      return javaClass.cast(values[pos]);
    }

    @Override
    public <T> void set(int pos, T value) {
      throw new UnsupportedOperationException("Cannot modify a default value");
    }
  }

  public static class StructType extends NestedType {
    private static final Joiner FIELD_SEP = Joiner.on(", ");

    public static StructType of(NestedField... fields) {
      return of(Arrays.asList(fields));
    }

    public static StructType of(List<NestedField> fields) {
      return new StructType(fields);
    }

    private final NestedField[] fields;

    // lazy values
    private transient Schema schema = null;
    private transient List<NestedField> fieldList = null;
    private transient Map<String, NestedField> fieldsByName = null;
    private transient Map<String, NestedField> fieldsByLowerCaseName = null;
    private transient Map<Integer, NestedField> fieldsById = null;

    private StructType(List<NestedField> fields) {
      Preconditions.checkNotNull(fields, "Field list cannot be null");
      this.fields = new NestedField[fields.size()];
      for (int i = 0; i < this.fields.length; i += 1) {
        this.fields[i] = fields.get(i);
      }
    }

    @Override
    public List<NestedField> fields() {
      return lazyFieldList();
    }

    public NestedField field(String name) {
      return lazyFieldsByName().get(name);
    }

    @Override
    public NestedField field(int id) {
      return lazyFieldsById().get(id);
    }

    public NestedField caseInsensitiveField(String name) {
      return lazyFieldsByLowerCaseName().get(name.toLowerCase(Locale.ROOT));
    }

    @Override
    public Type fieldType(String name) {
      NestedField field = field(name);
      if (field != null) {
        return field.type();
      }
      return null;
    }

    @Override
    public TypeID typeId() {
      return TypeID.STRUCT;
    }

    @Override
    public boolean isStructType() {
      return true;
    }

    @Override
    public Types.StructType asStructType() {
      return this;
    }

    /**
     * Returns a schema which contains the columns inside struct type. This method can be used to
     * avoid expensive conversion of StructType containing large number of columns to Schema during
     * manifest evaluation.
     *
     * @return the schema containing columns of struct type.
     */
    public Schema asSchema() {
      if (this.schema == null) {
        this.schema = new Schema(Arrays.asList(this.fields));
      }
      return this.schema;
    }

    @Override
    public String toString() {
      return String.format("struct<%s>", FIELD_SEP.join(fields));
    }

    @Override
    public boolean equals(Object o) {
      if (this == o) {
        return true;
      } else if (!(o instanceof StructType)) {
        return false;
      }

      StructType that = (StructType) o;
      return Arrays.equals(fields, that.fields);
    }

    @Override
    public int hashCode() {
      return Objects.hash(NestedField.class, Arrays.hashCode(fields));
    }

    private List<NestedField> lazyFieldList() {
      if (fieldList == null) {
        this.fieldList = ImmutableList.copyOf(fields);
      }
      return fieldList;
    }

    private Map<String, NestedField> lazyFieldsByName() {
      if (fieldsByName == null) {
        ImmutableMap.Builder<String, NestedField> byNameBuilder = ImmutableMap.builder();
        for (NestedField field : fields) {
          byNameBuilder.put(field.name(), field);
        }
        fieldsByName = byNameBuilder.build();
      }
      return fieldsByName;
    }

    private Map<String, NestedField> lazyFieldsByLowerCaseName() {
      if (fieldsByLowerCaseName == null) {
        ImmutableMap.Builder<String, NestedField> byLowerCaseNameBuilder = ImmutableMap.builder();
        for (NestedField field : fields) {
          byLowerCaseNameBuilder.put(field.name().toLowerCase(Locale.ROOT), field);
        }
        fieldsByLowerCaseName = byLowerCaseNameBuilder.build();
      }
      return fieldsByLowerCaseName;
    }

    private Map<Integer, NestedField> lazyFieldsById() {
      if (fieldsById == null) {
        ImmutableMap.Builder<Integer, NestedField> byIdBuilder = ImmutableMap.builder();
        for (NestedField field : fields) {
          byIdBuilder.put(field.fieldId(), field);
        }
        this.fieldsById = byIdBuilder.build();
      }
      return fieldsById;
    }
  }

  public static final class FileType extends NestedType {
    public static final String NAME = "file";
    public static final int NUM_NESTED_FIELDS = 6;
    private static final int URI_ID_OFFSET = 1;
    private static final int OFFSET_ID_OFFSET = 2;
    private static final int SIZE_ID_OFFSET = 3;
    private static final int CONTENT_TYPE_ID_OFFSET = 4;
    private static final int CHECKSUM_ID_OFFSET = 5;
    private static final int INLINE_ID_OFFSET = 6;

    private static final String URI = "uri";
    private static final String OFFSET = "offset";
    private static final String SIZE = "size";
    private static final String CONTENT_TYPE = "content_type";
    private static final String CHECKSUM = "checksum";
    private static final String INLINE = "inline";

    /**
     * Returns a file type for the field with the given ID.
     *
     * <p>The nested fields of the file use the {@link #NUM_NESTED_FIELDS} IDs that follow {@code
     * baseId}. {@code baseId} must be the ID of the field that holds this type. UpdateSchema
     * assigns new IDs to each column that it adds. A file type for a new column can use any {@code
     * baseId}.
     *
     * @param baseId the ID of the field that holds this type
     * @return a file type with nested field IDs derived from baseId
     */
    public static FileType of(int baseId) {
      return new FileType(baseId);
    }

    private final int baseId;

    // Lazy and derived from baseId
    private transient List<NestedField> fieldList = null;

    private FileType(int baseId) {
      this.baseId = baseId;
    }

    /** Returns the ID of the field that holds this type. */
    public int baseId() {
      return baseId;
    }

    @Override
    public TypeID typeId() {
      return TypeID.FILE;
    }

    @Override
    public boolean isFileType() {
      return true;
    }

    @Override
    public FileType asFileType() {
      return this;
    }

    @Override
    public List<NestedField> fields() {
      return lazyFieldList();
    }

    public NestedField field(String name) {
      for (NestedField field : fields()) {
        if (field.name().equals(name)) {
          return field;
        }
      }

      return null;
    }

    @Override
    public NestedField field(int id) {
      int index = id - baseId - 1;
      if (index >= 0 && index < NUM_NESTED_FIELDS) {
        return fields().get(index);
      }

      return null;
    }

    public NestedField caseInsensitiveField(String name) {
      for (NestedField field : fields()) {
        if (field.name().equalsIgnoreCase(name)) {
          return field;
        }
      }

      return null;
    }

    @Override
    public Type fieldType(String name) {
      NestedField field = field(name);
      if (field != null) {
        return field.type();
      }
      return null;
    }

    /** Returns the nested fields of this type as a struct. */
    public StructType asStruct() {
      return StructType.of(fields());
    }

    @Override
    public String toString() {
      return NAME;
    }

    @Override
    public boolean equals(Object other) {
      if (this == other) {
        return true;
      } else if (!(other instanceof FileType)) {
        return false;
      }

      return baseId == ((FileType) other).baseId;
    }

    @Override
    public int hashCode() {
      return Objects.hash(FileType.class, baseId);
    }

    private List<NestedField> lazyFieldList() {
      if (fieldList == null) {
        this.fieldList =
            ImmutableList.of(
                NestedField.optional(baseId + URI_ID_OFFSET, URI, StringType.get()),
                NestedField.optional(baseId + OFFSET_ID_OFFSET, OFFSET, LongType.get()),
                NestedField.optional(baseId + SIZE_ID_OFFSET, SIZE, LongType.get()),
                NestedField.optional(
                    baseId + CONTENT_TYPE_ID_OFFSET, CONTENT_TYPE, StringType.get()),
                NestedField.optional(baseId + CHECKSUM_ID_OFFSET, CHECKSUM, StringType.get()),
                NestedField.optional(baseId + INLINE_ID_OFFSET, INLINE, BinaryType.get()));
      }

      return fieldList;
    }
  }

  public static class ListType extends NestedType {
    public static ListType ofOptional(int elementId, Type elementType) {
      Preconditions.checkNotNull(elementType, "Element type cannot be null");
      return new ListType(NestedField.optional(elementId, "element", elementType));
    }

    public static ListType ofRequired(int elementId, Type elementType) {
      Preconditions.checkNotNull(elementType, "Element type cannot be null");
      return new ListType(NestedField.required(elementId, "element", elementType));
    }

    private final NestedField elementField;
    private transient List<NestedField> fields = null;

    private ListType(NestedField elementField) {
      this.elementField = elementField;
    }

    public Type elementType() {
      return elementField.type();
    }

    @Override
    public Type fieldType(String name) {
      if ("element".equals(name)) {
        return elementType();
      }
      return null;
    }

    @Override
    public NestedField field(int id) {
      if (elementField.fieldId() == id) {
        return elementField;
      }
      return null;
    }

    @Override
    public List<NestedField> fields() {
      return lazyFieldList();
    }

    public int elementId() {
      return elementField.fieldId();
    }

    public boolean isElementRequired() {
      return !elementField.isOptional;
    }

    public boolean isElementOptional() {
      return elementField.isOptional;
    }

    @Override
    public TypeID typeId() {
      return TypeID.LIST;
    }

    @Override
    public boolean isListType() {
      return true;
    }

    @Override
    public Types.ListType asListType() {
      return this;
    }

    @Override
    public String toString() {
      return String.format("list<%s>", elementField.type());
    }

    @Override
    public boolean equals(Object o) {
      if (this == o) {
        return true;
      } else if (!(o instanceof ListType)) {
        return false;
      }

      ListType listType = (ListType) o;
      return elementField.equals(listType.elementField);
    }

    @Override
    public int hashCode() {
      return Objects.hash(ListType.class, elementField);
    }

    private List<NestedField> lazyFieldList() {
      if (fields == null) {
        this.fields = ImmutableList.of(elementField);
      }
      return fields;
    }
  }

  public static class MapType extends NestedType {
    public static MapType ofOptional(int keyId, int valueId, Type keyType, Type valueType) {
      Preconditions.checkNotNull(valueType, "Value type cannot be null");
      return new MapType(
          NestedField.required(keyId, "key", keyType),
          NestedField.optional(valueId, "value", valueType));
    }

    public static MapType ofRequired(int keyId, int valueId, Type keyType, Type valueType) {
      Preconditions.checkNotNull(valueType, "Value type cannot be null");
      return new MapType(
          NestedField.required(keyId, "key", keyType),
          NestedField.required(valueId, "value", valueType));
    }

    private final NestedField keyField;
    private final NestedField valueField;
    private transient List<NestedField> fields = null;

    private MapType(NestedField keyField, NestedField valueField) {
      this.keyField = keyField;
      this.valueField = valueField;
    }

    public Type keyType() {
      return keyField.type();
    }

    public Type valueType() {
      return valueField.type();
    }

    @Override
    public Type fieldType(String name) {
      if ("key".equals(name)) {
        return keyField.type();
      } else if ("value".equals(name)) {
        return valueField.type();
      }
      return null;
    }

    @Override
    public NestedField field(int id) {
      if (keyField.fieldId() == id) {
        return keyField;
      } else if (valueField.fieldId() == id) {
        return valueField;
      }
      return null;
    }

    @Override
    public List<NestedField> fields() {
      return lazyFieldList();
    }

    public int keyId() {
      return keyField.fieldId();
    }

    public int valueId() {
      return valueField.fieldId();
    }

    public boolean isValueRequired() {
      return !valueField.isOptional;
    }

    public boolean isValueOptional() {
      return valueField.isOptional;
    }

    @Override
    public TypeID typeId() {
      return TypeID.MAP;
    }

    @Override
    public boolean isMapType() {
      return true;
    }

    @Override
    public Types.MapType asMapType() {
      return this;
    }

    @Override
    public String toString() {
      return String.format("map<%s, %s>", keyField.type(), valueField.type());
    }

    @Override
    public boolean equals(Object o) {
      if (this == o) {
        return true;
      } else if (!(o instanceof MapType)) {
        return false;
      }

      MapType mapType = (MapType) o;
      if (!keyField.equals(mapType.keyField)) {
        return false;
      }
      return valueField.equals(mapType.valueField);
    }

    @Override
    public int hashCode() {
      return Objects.hash(MapType.class, keyField, valueField);
    }

    private List<NestedField> lazyFieldList() {
      if (fields == null) {
        this.fields = ImmutableList.of(keyField, valueField);
      }
      return fields;
    }
  }
}
