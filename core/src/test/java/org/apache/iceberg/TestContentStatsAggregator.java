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

import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.util.stream.Stream;
import org.apache.iceberg.geospatial.GeoBound;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

class TestContentStatsAggregator {
  private static final int LONG_ID = 1;
  private static final int STRING_ID = 2;
  private static final int DOUBLE_ID = 3;
  private static final int FLOAT_ID = 4;
  private static final int BINARY_ID = 5;
  private static final int FIXED_ID = 6;
  private static final int DECIMAL_ID = 7;
  private static final int GEOMETRY_ID = 8;
  private static final int GEOGRAPHY_ID = 9;

  private static final Schema SCHEMA =
      new Schema(
          required(LONG_ID, "id", Types.LongType.get()),
          optional(STRING_ID, "data", Types.StringType.get()),
          optional(DOUBLE_ID, "d", Types.DoubleType.get()),
          optional(FLOAT_ID, "f", Types.FloatType.get()),
          optional(BINARY_ID, "b", Types.BinaryType.get()),
          optional(FIXED_ID, "fixed", Types.FixedType.ofLength(4)),
          optional(DECIMAL_ID, "dec", Types.DecimalType.of(9, 2)),
          optional(GEOMETRY_ID, "geom", Types.GeometryType.crs84()),
          optional(GEOGRAPHY_ID, "geog", Types.GeographyType.crs84()));

  private static final Types.StructType STATS_TYPE =
      StatsUtil.statsWriteSchema(SCHEMA, MetricsTestUtil.from(ImmutableMap.of(), SCHEMA));

  private static final Types.StructType GEO_BOUND_TYPE =
      STATS_TYPE
          .field(StatsUtil.toBaseId(GEOMETRY_ID))
          .type()
          .asStructType()
          .fieldType(StatsUtil.LOWER_BOUND_NAME)
          .asStructType();

  private static Stream<Arguments> boundsCases() {
    return Stream.of(
        Arguments.of("long", LONG_ID, 12L, 15L, 14L, 19L),
        Arguments.of("string", STRING_ID, "m", "p", "o", "t"),
        Arguments.of("double", DOUBLE_ID, 12.0D, 15.0D, 14.0D, 19.0D),
        Arguments.of("float", FLOAT_ID, 12.0F, 15.0F, 14.0F, 19.0F),
        Arguments.of("binary", BINARY_ID, bytes(12), bytes(15), bytes(14), bytes(19)),
        Arguments.of(
            "fixed",
            FIXED_ID,
            bytes(0, 0, 0, 12),
            bytes(0, 0, 0, 15),
            bytes(0, 0, 0, 14),
            bytes(0, 0, 0, 19)),
        Arguments.of(
            "decimal",
            DECIMAL_ID,
            new BigDecimal("12.00"),
            new BigDecimal("15.00"),
            new BigDecimal("14.00"),
            new BigDecimal("19.00")));
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("boundsCases")
  public void bounds(
      String type, int id, Object lower1, Object upper1, Object lower2, Object upper2) {
    Long nanCount = tracksNaN(id) ? 0L : null;
    ContentStats first = file(stats(id, lower1, upper1, 10L, 0L, nanCount));
    ContentStats second = file(stats(id, lower2, upper2, 10L, 0L, nanCount));

    assertBounds(aggregate(first, second).statsFor(id), lower1, upper2);
    assertBounds(aggregate(second, first).statsFor(id), lower1, upper2);
  }

  @Test
  public void countsSummed() {
    ContentStats result =
        aggregate(
            file(stats(DOUBLE_ID, 12.0D, 15.0D, 10L, 2L, 1L)),
            file(stats(DOUBLE_ID, 14.0D, 19.0D, 20L, 3L, 4L)));

    FieldStats<?> stats = result.statsFor(DOUBLE_ID);
    assertThat(valueCount(stats)).isEqualTo(30L);
    assertThat(nullValueCount(stats)).isEqualTo(5L);
    assertThat(nanValueCount(stats)).isEqualTo(5L);
  }

  @Test
  public void missingCount() {
    ContentStats result =
        aggregate(
            file(stats(DOUBLE_ID, 12.0D, 15.0D, 10L, null, 1L)),
            file(stats(DOUBLE_ID, 14.0D, 19.0D, 20L, 3L, 4L)));

    FieldStats<?> stats = result.statsFor(DOUBLE_ID);
    assertThat(valueCount(stats)).isEqualTo(30L);
    assertThat(nullValueCount(stats)).as("Missing count should not be produced").isNull();
    assertThat(nanValueCount(stats)).isEqualTo(5L);
  }

  @Test
  public void missingLowerBound() {
    ContentStats result =
        aggregate(
            file(stats(LONG_ID, null, 15L, 10L, 0L, null)),
            file(stats(LONG_ID, 14L, 19L, 10L, 0L, null)));

    FieldStats<?> stats = result.statsFor(LONG_ID);
    assertThat(stats.lowerBound()).as("Missing lower bound should not be produced").isNull();
    assertThat(stats.upperBound()).isEqualTo(19L);
  }

  @Test
  public void missingUpperBound() {
    ContentStats result =
        aggregate(
            file(stats(LONG_ID, 12L, null, 10L, 0L, null)),
            file(stats(LONG_ID, 14L, 19L, 10L, 0L, null)));

    FieldStats<?> stats = result.statsFor(LONG_ID);
    assertThat(stats.lowerBound()).isEqualTo(12L);
    assertThat(stats.upperBound()).as("Missing upper bound should not be produced").isNull();
  }

  @Test
  public void allNullOrNaNAllNull() {
    ContentStats result =
        aggregate(
            file(stats(LONG_ID, null, null, 5L, 5L, null)),
            file(stats(LONG_ID, 12L, 19L, 10L, 0L, null)));

    assertBounds(result.statsFor(LONG_ID), 12L, 19L);
  }

  @Test
  public void allNullOrNaNAllNaN() {
    ContentStats result =
        aggregate(
            file(stats(DOUBLE_ID, null, null, 5L, 0L, 5L)),
            file(stats(DOUBLE_ID, 12.0D, 19.0D, 10L, 0L, 0L)));

    assertBounds(result.statsFor(DOUBLE_ID), 12.0D, 19.0D);
  }

  @Test
  public void allNullOrNaNMixed() {
    ContentStats result =
        aggregate(
            file(stats(DOUBLE_ID, null, null, 5L, 2L, 3L)),
            file(stats(DOUBLE_ID, 12.0D, 19.0D, 10L, 0L, 0L)));

    assertBounds(result.statsFor(DOUBLE_ID), 12.0D, 19.0D);
  }

  @Test
  public void allNullOrNaNWithValues() {
    ContentStats result =
        aggregate(
            file(stats(DOUBLE_ID, null, null, 5L, 2L, 2L)),
            file(stats(DOUBLE_ID, 12.0D, 19.0D, 10L, 0L, 0L)));

    assertNullBounds(result.statsFor(DOUBLE_ID));
  }

  @Test
  public void allNullOrNaNMissingValueCount() {
    ContentStats result =
        aggregate(
            file(stats(LONG_ID, null, null, null, 5L, null)),
            file(stats(LONG_ID, 12L, 19L, 10L, 0L, null)));

    assertNullBounds(result.statsFor(LONG_ID));
  }

  @Test
  public void allNullOrNaNMissingNullCount() {
    ContentStats result =
        aggregate(
            file(stats(LONG_ID, null, null, 5L, null, null)),
            file(stats(LONG_ID, 12L, 19L, 10L, 0L, null)));

    assertNullBounds(result.statsFor(LONG_ID));
  }

  @Test
  public void allNullOrNaNFloatMissingNaNCountWithValues() {
    ContentStats result =
        aggregate(
            file(stats(FLOAT_ID, null, null, 5L, 2L, null)),
            file(stats(FLOAT_ID, 12.0F, 19.0F, 10L, 0L, 0L)));

    assertNullBounds(result.statsFor(FLOAT_ID));
  }

  @Test
  public void allNullOrNaNFloatMissingNaNCountAllNull() {
    ContentStats result =
        aggregate(
            file(stats(FLOAT_ID, null, null, 5L, 5L, null)),
            file(stats(FLOAT_ID, 12.0F, 19.0F, 10L, 0L, 0L)));

    assertBounds(result.statsFor(FLOAT_ID), 12.0F, 19.0F);
  }

  @Test
  public void allNullOrNaNEveryFile() {
    ContentStats result =
        aggregate(
            file(stats(LONG_ID, null, null, 5L, 5L, null)),
            file(stats(LONG_ID, null, null, 3L, 3L, null)));

    FieldStats<?> stats = result.statsFor(LONG_ID);
    assertNullBounds(stats);
    assertThat(valueCount(stats)).isEqualTo(8L);
    assertThat(nullValueCount(stats)).isEqualTo(8L);
  }

  @ParameterizedTest
  @ValueSource(ints = {GEOMETRY_ID, GEOGRAPHY_ID})
  public void geoBounds(int id) {
    ContentStats result =
        aggregate(file(geoStats(id, xy(1, 2), xy(3, 4))), file(geoStats(id, xy(2, 1), xy(5, 3))));

    assertGeoBounds(result.statsFor(id), xy(1, 1), xy(5, 4));
  }

  @Test
  public void geoZAndM() {
    ContentStats result =
        aggregate(
            file(geoStats(GEOMETRY_ID, xyzm(1d, 2d, 10d, 15d), xyzm(3d, 4d, 11d, 21d))),
            file(geoStats(GEOMETRY_ID, xyzm(2d, 1d, 9d, 20d), xyzm(5d, 3d, 12d, 25d))));

    assertGeoBounds(result.statsFor(GEOMETRY_ID), xyzm(1d, 1d, 9d, 15d), xyzm(5d, 4d, 12d, 25d));
  }

  @Test
  public void geoMissingZ() {
    ContentStats result =
        aggregate(
            file(geoStats(GEOMETRY_ID, xyzm(1d, 2d, 10d, 20d), xyzm(3d, 4d, 11d, 21d))),
            file(geoStats(GEOMETRY_ID, xym(2d, 1d, 15d), xym(5d, 3d, 25d))));

    assertGeoBounds(result.statsFor(GEOMETRY_ID), xym(1d, 1d, 15d), xym(5d, 4d, 25d));
  }

  @Test
  public void geoMissingLowerBound() {
    ContentStats missing = file(geoStats(GEOMETRY_ID, null, xy(3, 4)));
    ContentStats present = file(geoStats(GEOMETRY_ID, xy(2, 1), xy(5, 3)));

    assertNullBounds(aggregate(missing, present).statsFor(GEOMETRY_ID));
    assertNullBounds(aggregate(present, missing).statsFor(GEOMETRY_ID));
  }

  @Test
  public void geoMissingUpperBound() {
    ContentStats missing = file(geoStats(GEOMETRY_ID, xy(1, 2), null));
    ContentStats present = file(geoStats(GEOMETRY_ID, xy(2, 1), xy(5, 3)));

    assertNullBounds(aggregate(missing, present).statsFor(GEOMETRY_ID));
    assertNullBounds(aggregate(present, missing).statsFor(GEOMETRY_ID));
  }

  @Test
  public void geoCrossesAntimeridian() {
    ContentStats result =
        aggregate(
            file(geoStats(GEOGRAPHY_ID, xy(170, 10), xy(-170, 20))),
            file(geoStats(GEOGRAPHY_ID, xy(2, 1), xy(5, 3))));

    assertNullBounds(result.statsFor(GEOGRAPHY_ID));
  }

  @Test
  public void geoSingleX() {
    ContentStats result =
        aggregate(
            file(geoStats(GEOGRAPHY_ID, xy(1, 2), xy(1, 2))),
            file(geoStats(GEOGRAPHY_ID, xy(2, 1), xy(5, 3))));

    assertGeoBounds(result.statsFor(GEOGRAPHY_ID), xy(1, 1), xy(5, 3));
  }

  @Test
  public void geoAllNull() {
    ContentStats result =
        aggregate(
            file(stats(GEOMETRY_ID, null, null, 5L, 5L, null)),
            file(geoStats(GEOMETRY_ID, xy(2, 1), xy(5, 3))));

    assertGeoBounds(result.statsFor(GEOMETRY_ID), xy(2, 1), xy(5, 3));
  }

  @Test
  public void edgeCaseMissingFieldStats() {
    ContentStats[] results =
        new ContentStats[] {
          aggregate(
              file(stats(STRING_ID, "m", "p", 10L, 0L, null)),
              file(
                  stats(LONG_ID, 14L, 19L, 10L, 0L, null),
                  stats(STRING_ID, "o", "t", 10L, 1L, null))),
          aggregate(
              file(
                  stats(LONG_ID, 14L, 19L, 10L, 0L, null),
                  stats(STRING_ID, "o", "t", 10L, 1L, null)),
              file(stats(STRING_ID, "m", "p", 10L, 0L, null)))
        };

    for (ContentStats result : results) {
      FieldStats<?> longStats = result.statsFor(LONG_ID);
      assertBounds(longStats, null, null);
      assertThat(valueCount(longStats)).isNull();
      assertThat(nullValueCount(longStats)).isNull();

      FieldStats<?> stringStats = result.statsFor(STRING_ID);
      assertBounds(stringStats, "m", "t");
      assertThat(valueCount(stringStats)).isEqualTo(20L);
      assertThat(nullValueCount(stringStats)).isEqualTo(1L);
    }
  }

  @Test
  public void edgeCaseEmptySchema() {
    Types.StructType emptyType = Types.StructType.of();
    ContentStatsAggregator aggregator = new ContentStatsAggregator(emptyType);
    aggregator.update(new ContentStatsStruct(emptyType));

    ContentStats result = aggregator.result();
    assertThat(result).isNotNull();
    assertThat(result.fieldStats()).isEmpty();
  }

  @Test
  public void edgeCaseNoUpdates() {
    assertThat(new ContentStatsAggregator(STATS_TYPE).result()).isNull();
  }

  private static void assertBounds(FieldStats<?> stats, Object lower, Object upper) {
    assertThat(stats.lowerBound()).as("Lower bound").isEqualTo(lower);
    assertThat(stats.upperBound()).as("Upper bound").isEqualTo(upper);
  }

  private static void assertNullBounds(FieldStats<?> stats) {
    assertThat(stats.lowerBound()).as("lower").isNull();
    assertThat(stats.upperBound()).as("upper").isNull();
  }

  private static void assertGeoBounds(FieldStats<?> stats, GeoBound lower, GeoBound upper) {
    assertGeoBound("Lower bound", (GeoBound) stats.lowerBound(), lower);
    assertGeoBound("Upper bound", (GeoBound) stats.upperBound(), upper);
  }

  private static void assertGeoBound(String name, GeoBound actual, GeoBound expected) {
    assertThat(actual).as(name).isNotNull();
    assertThat(actual.x()).as("%s x", name).isEqualTo(expected.x());
    assertThat(actual.y()).as("%s y", name).isEqualTo(expected.y());
    assertThat(actual.hasZ()).as("%s has z", name).isEqualTo(expected.hasZ());
    if (expected.hasZ()) {
      assertThat(actual.z()).as("%s z", name).isEqualTo(expected.z());
    }

    assertThat(actual.hasM()).as("%s has m", name).isEqualTo(expected.hasM());
    if (expected.hasM()) {
      assertThat(actual.m()).as("%s m", name).isEqualTo(expected.m());
    }
  }

  private static ContentStats aggregate(ContentStats... files) {
    ContentStatsAggregator aggregator = new ContentStatsAggregator(STATS_TYPE);
    for (ContentStats file : files) {
      aggregator.update(file);
    }

    return aggregator.result();
  }

  private static ContentStats file(FieldStats<?>... stats) {
    return StatsTestUtil.contentStats(STATS_TYPE, stats);
  }

  private static <T> FieldStats<T> stats(
      int id, T lower, T upper, Long valueCount, Long nullCount, Long nanCount) {
    return StatsTestUtil.fieldStats(STATS_TYPE, id, lower, upper, valueCount, nullCount, nanCount);
  }

  private static FieldStats<GeoBound> geoStats(int id, GeoBound lower, GeoBound upper) {
    return stats(id, lower, upper, 10L, 0L, null);
  }

  @SuppressWarnings("ParameterName")
  private static GeoBound xy(double x, double y) {
    return xyzm(x, y, null, null);
  }

  @SuppressWarnings("ParameterName")
  private static GeoBound xym(double x, double y, double m) {
    return xyzm(x, y, null, m);
  }

  @SuppressWarnings("ParameterName")
  private static GeoBound xyzm(double x, double y, Double z, Double m) {
    return new GeoBoundStruct(GEO_BOUND_TYPE, x, y, z, m);
  }

  private static boolean tracksNaN(int id) {
    Types.StructType fieldStatsType =
        STATS_TYPE.field(StatsUtil.toBaseId(id)).type().asStructType();
    return fieldStatsType.field("nan_value_count") != null;
  }

  private static Long valueCount(FieldStats<?> stats) {
    return stats.hasValueCount() ? stats.valueCount() : null;
  }

  private static Long nullValueCount(FieldStats<?> stats) {
    return stats.hasNullValueCount() ? stats.nullValueCount() : null;
  }

  private static Long nanValueCount(FieldStats<?> stats) {
    return stats.hasNanValueCount() ? stats.nanValueCount() : null;
  }

  private static ByteBuffer bytes(int... values) {
    byte[] bytes = new byte[values.length];
    for (int i = 0; i < values.length; i += 1) {
      bytes[i] = (byte) values[i];
    }

    return ByteBuffer.wrap(bytes);
  }
}
