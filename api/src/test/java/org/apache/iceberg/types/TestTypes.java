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

import static org.apache.iceberg.types.Types.NestedField.optional;
import static org.apache.iceberg.types.Types.NestedField.required;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;

import org.apache.iceberg.StructLike;
import org.apache.iceberg.expressions.Literal;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

public class TestTypes {

  @Test
  public void fromTypeName() {
    assertThat(Types.fromTypeName("boolean")).isSameAs(Types.BooleanType.get());
    assertThat(Types.fromTypeName("BooLean")).isSameAs(Types.BooleanType.get());

    assertThat(Types.fromTypeName("timestamp")).isSameAs(Types.TimestampType.withoutZone());
    assertThat(Types.fromTypeName("timestamptz")).isSameAs(Types.TimestampType.withZone());
    assertThat(Types.fromTypeName("timestamp_ns")).isSameAs(Types.TimestampNanoType.withoutZone());
    assertThat(Types.fromTypeName("timestamptz_ns")).isSameAs(Types.TimestampNanoType.withZone());

    assertThat(Types.fromTypeName("Fixed[ 3 ]")).isEqualTo(Types.FixedType.ofLength(3));

    assertThat(Types.fromTypeName("Decimal( 2 , 3 )")).isEqualTo(Types.DecimalType.of(2, 3));

    assertThat(Types.fromTypeName("Decimal(2,3)")).isEqualTo(Types.DecimalType.of(2, 3));

    assertThat(Types.fromTypeName("variant")).isSameAs(Types.VariantType.get());
    assertThat(Types.fromTypeName("Variant")).isSameAs(Types.VariantType.get());

    assertThat(Types.fromTypeName("geometry")).isEqualTo(Types.GeometryType.crs84());
    assertThat(Types.fromTypeName("Geometry")).isEqualTo(Types.GeometryType.crs84());
    assertThat(Types.fromTypeName("geometry(srid:3857)"))
        .isEqualTo(Types.GeometryType.of("srid:3857"));
    assertThat(Types.fromTypeName("geometry ( srid:3857 )"))
        .isEqualTo(Types.GeometryType.of("srid:3857"));

    assertThat(Types.fromTypeName("geography")).isEqualTo(Types.GeographyType.crs84());
    assertThat(Types.fromTypeName("Geography")).isEqualTo(Types.GeographyType.crs84());
    assertThat(Types.fromTypeName("geography(srid:4269)"))
        .isEqualTo(Types.GeographyType.of("srid:4269"));
    assertThat(Types.fromTypeName("geography(srid:4269, karney)"))
        .isEqualTo(Types.GeographyType.of("srid:4269", EdgeAlgorithm.KARNEY));
    assertThat(Types.fromTypeName("geography ( srid:4269 , karney )"))
        .isEqualTo(Types.GeographyType.of("srid:4269", EdgeAlgorithm.KARNEY));

    // a file is not resolvable by name because its nested ids come from the field that holds it
    assertThatExceptionOfType(IllegalArgumentException.class)
        .isThrownBy(() -> Types.fromTypeName("file"))
        .withMessage("Cannot parse type string to primitive: file");

    assertThat(Types.fromTypeName("vector(int32, 768)"))
        .isEqualTo(Types.VectorType.of(Types.VectorType.ElementType.INT32, 768));
    assertThat(Types.fromTypeName("Vector(Float32, 3)"))
        .isEqualTo(Types.VectorType.of(Types.VectorType.ElementType.FLOAT32, 3));
    assertThat(Types.fromTypeName("vector(float32, 1)"))
        .isEqualTo(Types.VectorType.of(Types.VectorType.ElementType.FLOAT32, 1));
    assertThat(Types.fromTypeName("vector(INT8, 16)"))
        .isEqualTo(Types.VectorType.of(Types.VectorType.ElementType.INT8, 16));
    assertThat(Types.fromTypeName("vector(Int16, 64)"))
        .isEqualTo(Types.VectorType.of(Types.VectorType.ElementType.INT16, 64));
    assertThat(Types.fromTypeName("vector(Float16, 32)"))
        .isEqualTo(Types.VectorType.of(Types.VectorType.ElementType.FLOAT16, 32));
    assertThat(Types.fromTypeName("vector( float64 , 1536 )"))
        .isEqualTo(Types.VectorType.of(Types.VectorType.ElementType.FLOAT64, 1536));

    assertThatExceptionOfType(IllegalArgumentException.class)
        .isThrownBy(() -> Types.fromTypeName("abcdefghij"))
        .withMessage("Cannot parse type string to primitive: abcdefghij");
  }

  @Test
  public void fromPrimitiveString() {
    assertThat(Types.fromPrimitiveString("boolean")).isSameAs(Types.BooleanType.get());
    assertThat(Types.fromPrimitiveString("BooLean")).isSameAs(Types.BooleanType.get());

    assertThat(Types.fromPrimitiveString("timestamp")).isSameAs(Types.TimestampType.withoutZone());
    assertThat(Types.fromPrimitiveString("timestamptz")).isSameAs(Types.TimestampType.withZone());
    assertThat(Types.fromPrimitiveString("timestamp_ns"))
        .isSameAs(Types.TimestampNanoType.withoutZone());
    assertThat(Types.fromPrimitiveString("timestamptz_ns"))
        .isSameAs(Types.TimestampNanoType.withZone());

    assertThat(Types.fromPrimitiveString("Fixed[ 3 ]")).isEqualTo(Types.FixedType.ofLength(3));

    assertThat(Types.fromPrimitiveString("Decimal( 2 , 3 )")).isEqualTo(Types.DecimalType.of(2, 3));

    assertThat(Types.fromPrimitiveString("Decimal(2,3)")).isEqualTo(Types.DecimalType.of(2, 3));

    assertThat(Types.fromPrimitiveString("vector(int32, 768)"))
        .isEqualTo(Types.VectorType.of(Types.VectorType.ElementType.INT32, 768));
    assertThat(Types.fromPrimitiveString("Vector( Float32 , 3 )"))
        .isEqualTo(Types.VectorType.of(Types.VectorType.ElementType.FLOAT32, 3));

    assertThatExceptionOfType(IllegalArgumentException.class)
        .isThrownBy(() -> Types.fromPrimitiveString("variant"))
        .withMessage("Cannot parse type string: variant is not a primitive type");
    assertThatExceptionOfType(IllegalArgumentException.class)
        .isThrownBy(() -> Types.fromPrimitiveString("Variant"))
        .withMessage("Cannot parse type string: variant is not a primitive type");

    assertThatExceptionOfType(IllegalArgumentException.class)
        .isThrownBy(() -> Types.fromPrimitiveString("file"))
        .withMessage("Cannot parse type string to primitive: file");

    assertThatExceptionOfType(IllegalArgumentException.class)
        .isThrownBy(() -> Types.fromPrimitiveString("abcdefghij"))
        .withMessage("Cannot parse type string to primitive: abcdefghij");

    assertThat(Types.fromPrimitiveString("geometry")).isEqualTo(Types.GeometryType.crs84());
    assertThat(Types.fromPrimitiveString("Geometry")).isEqualTo(Types.GeometryType.crs84());
    assertThat(((Types.GeometryType) Types.fromPrimitiveString("geometry")).crs())
        .isEqualTo(Types.GeometryType.DEFAULT_CRS);
    assertThat(Types.fromPrimitiveString("geometry(srid:3857)"))
        .isEqualTo(Types.GeometryType.of("srid:3857"));
    assertThat(Types.fromPrimitiveString("geometry( srid:3857 )"))
        .isEqualTo(Types.GeometryType.of("srid:3857"));
    assertThat(Types.fromPrimitiveString("geometry( srid: 3857 )"))
        .isEqualTo(Types.GeometryType.of("srid: 3857"));
    assertThat(Types.fromPrimitiveString("Geometry( projjson:TestIdentifier )"))
        .isEqualTo(Types.GeometryType.of("projjson:TestIdentifier"));

    assertThatExceptionOfType(IllegalArgumentException.class)
        .isThrownBy(() -> Types.fromPrimitiveString("geometry()"))
        .withMessageContaining("Invalid CRS: (empty string)");
    assertThatExceptionOfType(IllegalArgumentException.class)
        .isThrownBy(() -> Types.fromPrimitiveString("geometry( )"))
        .withMessageContaining("Invalid CRS: (empty string)");

    assertThat(Types.fromPrimitiveString("geography")).isEqualTo(Types.GeographyType.crs84());
    assertThat(Types.fromPrimitiveString("Geography")).isEqualTo(Types.GeographyType.crs84());
    assertThat(((Types.GeographyType) Types.fromPrimitiveString("geography")).crs())
        .isEqualTo(Types.GeographyType.DEFAULT_CRS);
    assertThat(((Types.GeographyType) Types.fromPrimitiveString("geography")).algorithm())
        .isEqualTo(Types.GeographyType.DEFAULT_ALGORITHM);
    assertThat(Types.fromPrimitiveString("geography(srid:4269)"))
        .isEqualTo(Types.GeographyType.of("srid:4269"));
    assertThat(Types.fromPrimitiveString("geography(srid: 4269)"))
        .isEqualTo(Types.GeographyType.of("srid: 4269"));
    assertThat(Types.fromPrimitiveString("geography(srid:4269, spherical)"))
        .isEqualTo(Types.GeographyType.of("srid:4269", EdgeAlgorithm.SPHERICAL));
    assertThat(Types.fromPrimitiveString("geography(srid:4269, vincenty)"))
        .isEqualTo(Types.GeographyType.of("srid:4269", EdgeAlgorithm.VINCENTY));
    assertThat(Types.fromPrimitiveString("geography(srid:4269, thomas)"))
        .isEqualTo(Types.GeographyType.of("srid:4269", EdgeAlgorithm.THOMAS));
    assertThat(Types.fromPrimitiveString("geography(srid:4269, andoyer)"))
        .isEqualTo(Types.GeographyType.of("srid:4269", EdgeAlgorithm.ANDOYER));
    assertThat(Types.fromPrimitiveString("geography(srid:4269, karney)"))
        .isEqualTo(Types.GeographyType.of("srid:4269", EdgeAlgorithm.KARNEY));
    assertThat(Types.fromPrimitiveString("geography(srid: 4269, karney)"))
        .isEqualTo(Types.GeographyType.of("srid: 4269", EdgeAlgorithm.KARNEY));
    assertThat(Types.fromPrimitiveString("Geography(projjson: TestIdentifier, karney)"))
        .isEqualTo(Types.GeographyType.of("projjson: TestIdentifier", EdgeAlgorithm.KARNEY));

    assertThatExceptionOfType(IllegalArgumentException.class)
        .isThrownBy(() -> Types.fromPrimitiveString("geography()"))
        .withMessageContaining("Invalid CRS: (empty string)");
    assertThatExceptionOfType(IllegalArgumentException.class)
        .isThrownBy(() -> Types.fromPrimitiveString("geography( , spherical)"))
        .withMessageContaining("Invalid CRS: (empty string)");
    assertThatExceptionOfType(IllegalArgumentException.class)
        .isThrownBy(() -> Types.fromPrimitiveString("geography(srid:4269, BadAlgorithm)"))
        .withMessageContaining("Invalid edge interpolation algorithm")
        .withMessageContaining("BadAlgorithm");

    // Test geography type with various spacing
    assertThat(Types.fromPrimitiveString("geography( srid:4269 )"))
        .isEqualTo(Types.GeographyType.of("srid:4269"));
    assertThat(Types.fromPrimitiveString("geography( srid:4269 , spherical )"))
        .isEqualTo(Types.GeographyType.of("srid:4269", EdgeAlgorithm.SPHERICAL));
    assertThat(Types.fromPrimitiveString("geography(srid:4269,vincenty)"))
        .isEqualTo(Types.GeographyType.of("srid:4269", EdgeAlgorithm.VINCENTY));
    assertThat(Types.fromPrimitiveString("geography( srid:4269  ,  karney  )"))
        .isEqualTo(Types.GeographyType.of("srid:4269", EdgeAlgorithm.KARNEY));
  }

  @Test
  public void testGeospatialTypeToString() {
    assertThat(Types.GeometryType.crs84().toString()).isEqualTo("geometry(OGC:CRS84)");
    assertThat(Types.GeometryType.of(Types.GeometryType.DEFAULT_CRS).toString())
        .isEqualTo("geometry(OGC:CRS84)");
    assertThat(Types.GeometryType.of("srid:4326").toString()).isEqualTo("geometry(srid:4326)");
    assertThat(Types.GeographyType.crs84().toString()).isEqualTo("geography(OGC:CRS84, spherical)");
    assertThat(Types.GeographyType.of("srid:4326", EdgeAlgorithm.KARNEY).toString())
        .isEqualTo("geography(srid:4326, karney)");
    assertThat(Types.GeographyType.of(null, EdgeAlgorithm.KARNEY).toString())
        .isEqualTo("geography(OGC:CRS84, karney)");
    assertThat(
            Types.GeographyType.of(Types.GeographyType.DEFAULT_CRS, EdgeAlgorithm.SPHERICAL)
                .toString())
        .isEqualTo("geography(OGC:CRS84, spherical)");
    assertThat(Types.GeographyType.of("srid:4326", EdgeAlgorithm.SPHERICAL).toString())
        .isEqualTo("geography(srid:4326, spherical)");

    // the CRS keeps its original casing in toString even though comparison is case-insensitive
    assertThat(Types.GeometryType.of("ogc:crs84").toString()).isEqualTo("geometry(ogc:crs84)");
    assertThat(Types.GeographyType.of("ogc:crs84").toString())
        .isEqualTo("geography(ogc:crs84, spherical)");
  }

  @Test
  public void testGeospatialTypeDefaultNormalization() {
    // an omitted default and an explicit default (exact CRS / spherical algorithm) are equal
    assertThat(Types.GeometryType.of(Types.GeometryType.DEFAULT_CRS))
        .isEqualTo(Types.GeometryType.crs84());
    assertThat(Types.GeographyType.of(Types.GeographyType.DEFAULT_CRS))
        .isEqualTo(Types.GeographyType.crs84());
    assertThat(Types.GeographyType.of(Types.GeographyType.DEFAULT_CRS, EdgeAlgorithm.SPHERICAL))
        .isEqualTo(Types.GeographyType.crs84())
        .hasSameHashCodeAs(Types.GeographyType.crs84());
    assertThat(Types.GeographyType.of("srid:4326", EdgeAlgorithm.SPHERICAL))
        .isEqualTo(Types.GeographyType.of("srid:4326"))
        .hasSameHashCodeAs(Types.GeographyType.of("srid:4326"));
    assertThat(Types.GeographyType.of("srid:4326", EdgeAlgorithm.SPHERICAL).algorithm())
        .isEqualTo(EdgeAlgorithm.SPHERICAL);
    assertThat(Types.GeographyType.of("srid:4326", EdgeAlgorithm.KARNEY))
        .isNotEqualTo(Types.GeographyType.of("srid:4326"));
    assertThat(Types.GeographyType.of("srid:4326")).isNotEqualTo(Types.GeographyType.crs84());

    // CRS comparison is case-insensitive: any casing of a CRS is equal and hashes the same
    assertThat(Types.GeometryType.of("ogc:crs84"))
        .isEqualTo(Types.GeometryType.crs84())
        .hasSameHashCodeAs(Types.GeometryType.crs84());
    assertThat(Types.GeographyType.of("ogc:crs84"))
        .isEqualTo(Types.GeographyType.crs84())
        .hasSameHashCodeAs(Types.GeographyType.crs84());
  }

  @Test
  void vectorType() {
    Types.VectorType vector = Types.VectorType.of(Types.VectorType.ElementType.FLOAT32, 768);

    assertThat(vector.typeId()).isEqualTo(Type.TypeID.VECTOR);
    assertThat(vector.isPrimitiveType()).isTrue();
    assertThat(vector.elementType()).isEqualTo(Types.VectorType.ElementType.FLOAT32);
    assertThat(vector.dimension()).isEqualTo(768);
    assertThat(vector.toString()).isEqualTo("vector(float32, 768)");
  }

  @Test
  void vectorTypeEquality() {
    assertThat(Types.VectorType.of(Types.VectorType.ElementType.INT32, 8))
        .isEqualTo(Types.VectorType.of(Types.VectorType.ElementType.INT32, 8))
        .hasSameHashCodeAs(Types.VectorType.of(Types.VectorType.ElementType.INT32, 8));

    // different element type
    assertThat(Types.VectorType.of(Types.VectorType.ElementType.INT32, 8))
        .isNotEqualTo(Types.VectorType.of(Types.VectorType.ElementType.INT64, 8));

    // different dimension
    assertThat(Types.VectorType.of(Types.VectorType.ElementType.INT32, 8))
        .isNotEqualTo(Types.VectorType.of(Types.VectorType.ElementType.INT32, 16));
  }

  @ParameterizedTest
  @EnumSource(Types.VectorType.ElementType.class)
  void vectorTypeToStringRoundTrip(Types.VectorType.ElementType elementType) {
    Types.VectorType vector = Types.VectorType.of(elementType, 128);
    assertThat(Types.fromTypeName(vector.toString())).isEqualTo(vector);
  }

  @Test
  void vectorTypeInvalidDimension() {
    assertThatExceptionOfType(IllegalArgumentException.class)
        .isThrownBy(() -> Types.VectorType.of(Types.VectorType.ElementType.FLOAT32, 0))
        .withMessage("Vector dimension must be at least 1: 0");

    assertThatExceptionOfType(IllegalArgumentException.class)
        .isThrownBy(() -> Types.VectorType.of(Types.VectorType.ElementType.FLOAT32, -1))
        .withMessage("Vector dimension must be at least 1: -1");
  }

  @Test
  void vectorTypeInvalidElementType() {
    assertThatExceptionOfType(IllegalArgumentException.class)
        .isThrownBy(() -> Types.VectorType.ElementType.fromName("string"))
        .withMessage("Invalid vector element type: string");

    assertThatExceptionOfType(NullPointerException.class)
        .isThrownBy(() -> Types.VectorType.ElementType.fromName(null))
        .withMessage("Invalid vector element type: null");

    assertThatExceptionOfType(IllegalArgumentException.class)
        .isThrownBy(() -> Types.fromTypeName("vector(string, 8)"))
        .withMessage("Invalid vector element type: string");

    assertThatExceptionOfType(IllegalArgumentException.class)
        .isThrownBy(() -> Types.fromTypeName("vector(float, 8)"))
        .withMessage("Invalid vector element type: float");
  }

  @Test
  void vectorRejectsNonNullDefault() {
    Types.VectorType vector = Types.VectorType.of(Types.VectorType.ElementType.INT32, 3);
    Literal<?> defaultValue = Literal.of("unused");

    assertThatExceptionOfType(IllegalArgumentException.class)
        .isThrownBy(
            () -> required("emb").withId(1).ofType(vector).withInitialDefault(defaultValue).build())
        .withMessageStartingWith("Invalid default value for vector(int32, 3):")
        .withMessageContaining("must be null");
  }

  @Test
  public void testNestedFieldBuilderIdCheck() {
    assertThatExceptionOfType(NullPointerException.class)
        .isThrownBy(() -> optional("field").ofType(Types.StringType.get()).build())
        .withMessage("Id cannot be null");

    assertThatExceptionOfType(NullPointerException.class)
        .isThrownBy(() -> required("field").ofType(Types.StringType.get()).build())
        .withMessage("Id cannot be null");
  }

  @Test
  void emptyStructDefaultUsesFieldDefaults() {
    Types.NestedField withDefault =
        optional("x")
            .withId(2)
            .ofType(Types.IntegerType.get())
            .withInitialDefault(Literal.of(0))
            .withWriteDefault(Literal.of(1))
            .build();
    Types.NestedField withoutDefault = optional(3, "y", Types.IntegerType.get());
    Types.NestedField point =
        optional("point")
            .withId(1)
            .ofType(Types.StructType.of(withDefault, withoutDefault))
            .withInitialDefault(Literal.emptyStruct())
            .withWriteDefault(Literal.emptyStruct())
            .build();

    StructLike initialDefault = (StructLike) point.initialDefault();
    assertThat(initialDefault).hasToString("{}");
    assertThat(initialDefault.size()).isEqualTo(2);
    assertThat(initialDefault.get(0, Integer.class)).isEqualTo(withDefault.initialDefault());
    assertThat(initialDefault.get(1, Integer.class)).isNull();

    StructLike writeDefault = (StructLike) point.writeDefault();
    assertThat(writeDefault.size()).isEqualTo(2);
    assertThat(writeDefault.get(0, Integer.class)).isEqualTo(withDefault.writeDefault());
    assertThat(writeDefault.get(1, Integer.class)).isNull();
  }

  @Test
  void emptyStructRequiresMatchingChildDefaults() {
    Types.NestedField writeOnly =
        Types.NestedField.required("x")
            .withId(2)
            .ofType(Types.IntegerType.get())
            .withWriteDefault(Literal.of(1))
            .build();
    Types.NestedField initialOnly =
        Types.NestedField.required("y")
            .withId(3)
            .ofType(Types.IntegerType.get())
            .withInitialDefault(Literal.of(0))
            .build();
    assertThatExceptionOfType(IllegalArgumentException.class)
        .isThrownBy(
            () ->
                optional("point")
                    .withId(1)
                    .ofType(Types.StructType.of(writeOnly))
                    .withInitialDefault(Literal.emptyStruct())
                    .build())
        .withMessage("Missing default for required field: x");
    assertThatExceptionOfType(IllegalArgumentException.class)
        .isThrownBy(
            () ->
                optional("point")
                    .withId(1)
                    .ofType(Types.StructType.of(initialOnly))
                    .withWriteDefault(Literal.emptyStruct())
                    .build())
        .withMessage("Missing default for required field: y");
  }

  @Test
  void nonEmptyStructDefaultIsRejected() {
    Types.StructType struct = Types.StructType.of(optional(2, "x", Types.IntegerType.get()));

    assertThatExceptionOfType(IllegalArgumentException.class)
        .isThrownBy(
            () ->
                optional("point")
                    .withId(1)
                    .ofType(struct)
                    .withInitialDefault(Literal.of(0))
                    .build())
        .withMessage("Invalid default value for %s: 0 (must be null or empty struct)", struct);
  }

  @Test
  void emptyStructDefaultIncludesNestedStructDefaults() {
    Types.NestedField count =
        optional("count")
            .withId(4)
            .ofType(Types.IntegerType.get())
            .withInitialDefault(Literal.of(0))
            .build();
    Types.NestedField defaulted =
        optional("defaulted")
            .withId(2)
            .ofType(Types.StructType.of(count))
            .withInitialDefault(Literal.emptyStruct())
            .build();
    Types.NestedField undefaulted =
        optional(
            3, "undefaulted", Types.StructType.of(optional(5, "count", Types.IntegerType.get())));
    Types.NestedField outer =
        optional("outer")
            .withId(1)
            .ofType(Types.StructType.of(defaulted, undefaulted))
            .withInitialDefault(Literal.emptyStruct())
            .build();

    StructLike initialDefault = (StructLike) outer.initialDefault();
    StructLike nested = initialDefault.get(0, StructLike.class);
    assertThat(nested.get(0, Integer.class)).isEqualTo(count.initialDefault());
    assertThat(initialDefault.get(1, StructLike.class)).isNull();
  }
}
