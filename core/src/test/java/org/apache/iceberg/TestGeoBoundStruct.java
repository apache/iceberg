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
package org.apache.iceberg;

import static org.apache.iceberg.types.Types.NestedField.optional;
import static org.apache.iceberg.types.Types.NestedField.required;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.IOException;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

class TestGeoBoundStruct {
  private static final int BASE_ID = StatsUtil.toBaseId(1);

  private static final Types.StructType LOWER_BOUND =
      Types.StructType.of(
          required(BASE_ID + StatsUtil.GEO_LOWER_X_OFFSET, "x", Types.DoubleType.get()),
          required(BASE_ID + StatsUtil.GEO_LOWER_Y_OFFSET, "y", Types.DoubleType.get()),
          optional(BASE_ID + StatsUtil.GEO_LOWER_Z_OFFSET, "z", Types.DoubleType.get()),
          optional(BASE_ID + StatsUtil.GEO_LOWER_M_OFFSET, "m", Types.DoubleType.get()));

  private static final Types.StructType UPPER_BOUND =
      Types.StructType.of(
          required(BASE_ID + StatsUtil.GEO_UPPER_X_OFFSET, "x", Types.DoubleType.get()),
          required(BASE_ID + StatsUtil.GEO_UPPER_Y_OFFSET, "y", Types.DoubleType.get()),
          optional(BASE_ID + StatsUtil.GEO_UPPER_Z_OFFSET, "z", Types.DoubleType.get()),
          optional(BASE_ID + StatsUtil.GEO_UPPER_M_OFFSET, "m", Types.DoubleType.get()));

  @Test
  void fieldAccess() {
    GeoBoundStruct bound = new GeoBoundStruct(LOWER_BOUND, 1.5, -2.5, 10.0, 20.0);

    assertThat(bound.x()).isEqualTo(1.5);
    assertThat(bound.y()).isEqualTo(-2.5);
    assertThat(bound.z()).isEqualTo(10.0);
    assertThat(bound.m()).isEqualTo(20.0);
  }

  @Test
  void fieldAccessWithoutZAndM() {
    GeoBoundStruct bound = new GeoBoundStruct(UPPER_BOUND, 3.0, 4.0, null, null);

    assertThat(bound.x()).isEqualTo(3.0);
    assertThat(bound.y()).isEqualTo(4.0);
    assertThat(bound.z()).isNull();
    assertThat(bound.m()).isNull();
  }

  @Test
  void setByPosition() {
    GeoBoundStruct bound = new GeoBoundStruct(LOWER_BOUND);

    bound.set(0, 1.5);
    bound.set(1, -2.5);
    bound.set(2, 10.0);
    bound.set(3, 20.0);

    assertThat(bound.x()).isEqualTo(1.5);
    assertThat(bound.y()).isEqualTo(-2.5);
    assertThat(bound.z()).isEqualTo(10.0);
    assertThat(bound.m()).isEqualTo(20.0);
  }

  @Test
  void getByPosition() {
    GeoBoundStruct bound = new GeoBoundStruct(UPPER_BOUND, 1.5, -2.5, 10.0, 20.0);

    assertThat(bound.size()).isEqualTo(4);
    assertThat(bound.get(0, Double.class)).isEqualTo(1.5);
    assertThat(bound.get(1, Double.class)).isEqualTo(-2.5);
    assertThat(bound.get(2, Double.class)).isEqualTo(10.0);
    assertThat(bound.get(3, Double.class)).isEqualTo(20.0);
  }

  @Test
  void getByPositionNullZAndM() {
    GeoBoundStruct bound = new GeoBoundStruct(LOWER_BOUND, 1.5, -2.5, null, null);

    assertThat(bound.get(2, Double.class)).isNull();
    assertThat(bound.get(3, Double.class)).isNull();
  }

  @Test
  void projectedStructLike() {
    // project fields in a different order than x, y, z, m
    Types.StructType projection =
        Types.StructType.of(
            optional(BASE_ID + StatsUtil.GEO_LOWER_M_OFFSET, "m", Types.DoubleType.get()),
            required(BASE_ID + StatsUtil.GEO_LOWER_Y_OFFSET, "y", Types.DoubleType.get()),
            required(BASE_ID + StatsUtil.GEO_LOWER_X_OFFSET, "x", Types.DoubleType.get()));

    GeoBoundStruct bound = new GeoBoundStruct(projection);

    // projected position 0 maps to m, 1 maps to y, and 2 maps to x
    bound.set(0, 20.0);
    bound.set(1, -2.5);
    bound.set(2, 1.5);

    assertThat(bound.x()).isEqualTo(1.5);
    assertThat(bound.y()).isEqualTo(-2.5);
    assertThat(bound.z()).isNull();
    assertThat(bound.m()).isEqualTo(20.0);
    assertThat(bound.get(0, Double.class)).isEqualTo(20.0);
    assertThat(bound.get(1, Double.class)).isEqualTo(-2.5);
    assertThat(bound.get(2, Double.class)).isEqualTo(1.5);
  }

  @Test
  void unknownProjectedField() {
    Types.StructType projection =
        Types.StructType.of(
            optional(
                BASE_ID + StatsUtil.LOWER_BOUND_OFFSET, "lower_bound", Types.DoubleType.get()));

    assertThatThrownBy(() -> new GeoBoundStruct(projection))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageStartingWith("Cannot project unknown field");
  }

  @ParameterizedTest
  @MethodSource("org.apache.iceberg.TestHelpers#serializers")
  void serializationRoundTrip(TestHelpers.RoundTripSerializer<GeoBoundStruct> roundTripSerializer)
      throws IOException, ClassNotFoundException {
    GeoBoundStruct bound = new GeoBoundStruct(LOWER_BOUND, 1.5, -2.5, 10.0, 20.0);

    GeoBoundStruct deserialized = roundTripSerializer.apply(bound);

    assertThat(deserialized.x()).isEqualTo(1.5);
    assertThat(deserialized.y()).isEqualTo(-2.5);
    assertThat(deserialized.z()).isEqualTo(10.0);
    assertThat(deserialized.m()).isEqualTo(20.0);
    assertThat(deserialized.get(0, Double.class)).isEqualTo(1.5);
    assertThat(deserialized.get(1, Double.class)).isEqualTo(-2.5);
    assertThat(deserialized.get(2, Double.class)).isEqualTo(10.0);
    assertThat(deserialized.get(3, Double.class)).isEqualTo(20.0);
  }

  @ParameterizedTest
  @MethodSource("org.apache.iceberg.TestHelpers#serializers")
  void serializationRoundTripWithoutZAndM(
      TestHelpers.RoundTripSerializer<GeoBoundStruct> roundTripSerializer)
      throws IOException, ClassNotFoundException {
    GeoBoundStruct bound = new GeoBoundStruct(UPPER_BOUND, 3.0, 4.0, null, null);

    GeoBoundStruct deserialized = roundTripSerializer.apply(bound);

    assertThat(deserialized.x()).isEqualTo(3.0);
    assertThat(deserialized.y()).isEqualTo(4.0);
    assertThat(deserialized.z()).isNull();
    assertThat(deserialized.m()).isNull();
  }
}
