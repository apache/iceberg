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
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Stream;
import org.apache.iceberg.TestHelpers.Row;
import org.apache.iceberg.geospatial.GeoBound;
import org.apache.iceberg.geospatial.GeospatialBound;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableList;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.transforms.Transforms;
import org.apache.iceberg.types.Comparators;
import org.apache.iceberg.types.Conversions;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.BinaryUtil;
import org.apache.iceberg.util.DateTimeUtil;
import org.apache.iceberg.util.UnicodeUtil;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

class TestMapBackedContentStats {

  private static final Schema SCHEMA =
      new Schema(
          Types.NestedField.required(1, "id", Types.IntegerType.get()),
          Types.NestedField.optional(2, "score", Types.FloatType.get()),
          Types.NestedField.optional(3, "ts", Types.LongType.get()),
          Types.NestedField.optional(4, "name", Types.StringType.get()),
          Types.NestedField.optional(5, "flag", Types.BooleanType.get()));

  private static final int ID_FIELD_ID = 1;
  private static final int SCORE_FIELD_ID = 2;
  private static final int TS_FIELD_ID = 4;
  private static final long RECORD_COUNT = 100L;
  private static final Schema PARTITIONED_SCHEMA =
      new Schema(
          optional(ID_FIELD_ID, "id", Types.IntegerType.get()),
          optional(SCORE_FIELD_ID, "score", Types.FloatType.get()),
          optional(TS_FIELD_ID, "ts", Types.TimestampType.withZone()));

  private static final PartitionData EMPTY_PARTITION =
      new PartitionData(PartitionSpec.unpartitioned().partitionType());

  private static final Map<Integer, PartitionSpec> UNPARTITIONED_SPECS =
      specsById(PartitionSpec.unpartitioned());

  /**
   * Stats on fields 1-4; field 5 is absent. Field 3 has no value-count entry, so valueCount()
   * throws on unboxing.
   */
  private static final DataFile FILE_WITH_STATS =
      dataFile(
          100L,
          ImmutableMap.of(1, 100L, 2, 100L, 4, 100L),
          ImmutableMap.of(2, 5L, 3, 1L, 4, 2L),
          ImmutableMap.of(2, 3L),
          ImmutableMap.of(
              1, buf(Types.IntegerType.get(), 1),
              2, buf(Types.FloatType.get(), 1.5f),
              3, buf(Types.LongType.get(), 100L),
              4, buf(Types.StringType.get(), "aaa")),
          ImmutableMap.of(
              1, buf(Types.IntegerType.get(), 1000),
              2, buf(Types.FloatType.get(), 9.5f),
              3, buf(Types.LongType.get(), 999L),
              4, buf(Types.StringType.get(), "zzz")));

  @Test
  void typeMatchesIdsPresentInMaps() {
    MapBackedContentStats stats = new MapBackedContentStats(SCHEMA, UNPARTITIONED_SPECS);

    assertThat(stats.type().fields()).isEmpty();

    stats.wrap(FILE_WITH_STATS);

    assertThat(stats.type().fields())
        .containsExactlyInAnyOrderElementsOf(
            StatsUtil.statsReadSchema(SCHEMA, List.of(1, 2, 3, 4)).fields());
  }

  @ParameterizedTest
  @MethodSource("typesAndBounds")
  void boundDecodingPerType(Type type, Object lower, Object upper) {
    int fieldId = 1;
    Schema schema = new Schema(Types.NestedField.optional(fieldId, "col", type));
    DataFile file =
        dataFile(
            100L,
            ImmutableMap.of(fieldId, 1L),
            ImmutableMap.of(),
            ImmutableMap.of(),
            bound(fieldId, Conversions.toByteBuffer(type, lower)),
            bound(fieldId, Conversions.toByteBuffer(type, upper)));
    FieldStats<?> stats =
        new MapBackedContentStats(schema, UNPARTITIONED_SPECS).wrap(file).statsFor(fieldId);

    Comparator<Object> comparator = Comparators.forType(type.asPrimitiveType());
    assertThat(stats.lowerBound()).usingComparator(comparator).isEqualTo(lower);
    assertThat(stats.upperBound()).usingComparator(comparator).isEqualTo(upper);
  }

  private static Stream<Arguments> typesAndBounds() {
    return Stream.of(
        Arguments.of(Types.BooleanType.get(), false, true),
        Arguments.of(Types.IntegerType.get(), -5, 100),
        Arguments.of(Types.LongType.get(), 0L, 1_000L),
        Arguments.of(Types.FloatType.get(), 1.5f, 9.5f),
        Arguments.of(Types.DoubleType.get(), 0.0d, 25.0d),
        Arguments.of(Types.DateType.get(), 100, 200),
        Arguments.of(Types.TimeType.get(), 1_000L, 2_000L),
        Arguments.of(Types.TimestampType.withZone(), 111L, 222L),
        Arguments.of(Types.TimestampNanoType.withZone(), 111L, 222L),
        Arguments.of(Types.StringType.get(), "a", "z"),
        Arguments.of(
            Types.UUIDType.get(),
            UUID.fromString("07ceab48-62b2-4219-9172-856e687c92ad"),
            UUID.fromString("a9a7c24d-2869-4c66-8803-b1f6a36256ed")),
        Arguments.of(
            Types.FixedType.ofLength(4),
            ByteBuffer.wrap(new byte[] {0, 1, 2, 3}),
            ByteBuffer.wrap(new byte[] {4, 5, 6, 7})),
        Arguments.of(
            Types.BinaryType.get(),
            ByteBuffer.wrap(new byte[] {1, 2}),
            ByteBuffer.wrap(new byte[] {3, 4, 5})),
        Arguments.of(Types.DecimalType.of(9, 2), new BigDecimal("1.23"), new BigDecimal("9.99")),
        Arguments.of(Types.UnknownType.get(), null, null));
  }

  @Test
  void geoBoundsDecode() {
    GeospatialBound lower = GeospatialBound.createXY(1.0, 2.0);
    GeospatialBound upper = GeospatialBound.createXYZM(3.0, 4.0, 5.0, 6.0);
    Schema schema = new Schema(Types.NestedField.optional(10, "geom", Types.GeometryType.crs84()));
    DataFile file =
        dataFile(
            100L,
            ImmutableMap.of(10, 26L),
            ImmutableMap.of(),
            ImmutableMap.of(),
            ImmutableMap.of(10, lower.toByteBuffer()),
            ImmutableMap.of(10, upper.toByteBuffer()));
    MapBackedContentStats stats = new MapBackedContentStats(schema, UNPARTITIONED_SPECS).wrap(file);

    FieldStats<?> geom = stats.statsFor(10);
    Types.StructType statsType = geom.type();
    assertThat((StructLike) geom.lowerBound())
        .isInstanceOf(GeoBound.class)
        .usingComparator(
            Comparators.forType(statsType.fieldType(StatsUtil.LOWER_BOUND_NAME).asStructType()))
        .isEqualTo(lower);
    assertThat((StructLike) geom.upperBound())
        .isInstanceOf(GeoBound.class)
        .usingComparator(
            Comparators.forType(statsType.fieldType(StatsUtil.UPPER_BOUND_NAME).asStructType()))
        .isEqualTo(upper);
  }

  @Test
  void missingBoundsDecodeToNull() {
    DataFile file =
        dataFile(
            100L,
            ImmutableMap.of(1, 100L),
            ImmutableMap.of(),
            ImmutableMap.of(),
            ImmutableMap.of(),
            ImmutableMap.of());
    MapBackedContentStats stats = new MapBackedContentStats(SCHEMA, UNPARTITIONED_SPECS).wrap(file);

    FieldStats<?> id = stats.statsFor(1);
    assertThat(id.lowerBound()).isNull();
    assertThat(id.upperBound()).isNull();
    assertThat(id.valueCount()).isEqualTo(100L);
  }

  @Test
  void counts() {
    MapBackedContentStats stats =
        new MapBackedContentStats(SCHEMA, UNPARTITIONED_SPECS).wrap(FILE_WITH_STATS);

    FieldStats<?> id = stats.statsFor(1);
    assertThat(id.hasValueCount()).isTrue();
    assertThat(id.valueCount()).isEqualTo(100L);
    assertThat(id.hasNullValueCount()).isFalse();
    assertThat(id.hasNanValueCount()).isFalse();
    assertThatThrownBy(id::nullValueCount)
        .isInstanceOf(NullPointerException.class)
        .hasMessageContaining("Long.longValue()");
    assertThatThrownBy(id::nanValueCount)
        .isInstanceOf(NullPointerException.class)
        .hasMessageContaining("Long.longValue()");

    FieldStats<?> score = stats.statsFor(2);
    assertThat(score.hasNullValueCount()).isTrue();
    assertThat(score.nullValueCount()).isEqualTo(5L);
    assertThat(score.hasNanValueCount()).isTrue();
    assertThat(score.nanValueCount()).isEqualTo(3L);

    FieldStats<?> ts = stats.statsFor(3);
    assertThat(ts.hasValueCount()).isFalse();
    assertThatThrownBy(ts::valueCount)
        .isInstanceOf(NullPointerException.class)
        .hasMessageContaining("Long.longValue()");
    assertThat(ts.hasNullValueCount()).isTrue();
    assertThat(ts.nullValueCount()).isEqualTo(1L);

    FieldStats<?> name = stats.statsFor(4);
    assertThat(name.hasValueCount()).isTrue();
    assertThat(name.valueCount()).isEqualTo(100L);
    assertThat(name.hasNullValueCount()).isTrue();
    assertThat(name.nullValueCount()).isEqualTo(2L);
    assertThat(name.hasNanValueCount()).isFalse();
    assertThatThrownBy(name::nanValueCount)
        .isInstanceOf(NullPointerException.class)
        .hasMessageContaining("Long.longValue()");
  }

  @Test
  void fieldWithoutStatsIsExcluded() {
    MapBackedContentStats stats =
        new MapBackedContentStats(SCHEMA, UNPARTITIONED_SPECS).wrap(FILE_WITH_STATS);
    assertThat(stats.type().field(StatsUtil.toBaseId(5))).isNull();
    assertThat(stats.statsFor(5)).isNull();
  }

  @Test
  void unknownFieldIdInMaps() {
    DataFile file =
        dataFile(
            100L,
            ImmutableMap.of(99, 1L),
            ImmutableMap.of(),
            ImmutableMap.of(),
            ImmutableMap.of(),
            ImmutableMap.of());
    MapBackedContentStats stats = new MapBackedContentStats(SCHEMA, UNPARTITIONED_SPECS).wrap(file);

    assertThat(stats.statsFor(99)).isNull();
    assertThat(stats.type().fields()).isEmpty();
    assertThat(stats.fieldStats()).isEmpty();
  }

  @Test
  void wrapInvalidatesType() {
    MapBackedContentStats stats =
        new MapBackedContentStats(SCHEMA, UNPARTITIONED_SPECS).wrap(FILE_WITH_STATS);
    Types.StructType firstType = stats.type();
    assertThat(firstType.fields())
        .containsExactlyInAnyOrderElementsOf(
            StatsUtil.statsReadSchema(SCHEMA, List.of(1, 2, 3, 4)).fields());

    DataFile file2 =
        dataFile(
            100L,
            ImmutableMap.of(1, 50L),
            ImmutableMap.of(),
            ImmutableMap.of(),
            ImmutableMap.of(1, buf(Types.IntegerType.get(), 500)),
            ImmutableMap.of(1, buf(Types.IntegerType.get(), 5000)));
    stats.wrap(file2);

    assertThat(stats.type().fields())
        .containsExactlyInAnyOrderElementsOf(
            StatsUtil.statsReadSchema(SCHEMA, List.of(1)).fields());
    assertThat(stats.type()).isNotEqualTo(firstType);
  }

  @Test
  void reuseRebindsFields() {
    MapBackedContentStats stats = new MapBackedContentStats(SCHEMA, UNPARTITIONED_SPECS);

    stats.wrap(FILE_WITH_STATS);
    assertThat(stats.statsFor(1).lowerBound()).isEqualTo(1);
    assertThat(stats.statsFor(1).upperBound()).isEqualTo(1000);
    assertThat(stats.statsFor(1).valueCount()).isEqualTo(100L);
    assertThat(stats.statsFor(2)).isNotNull();
    assertThat(stats.statsFor(5)).isNull();

    DataFile file2 =
        dataFile(
            100L,
            ImmutableMap.of(1, 50L, 5, 40L),
            ImmutableMap.of(),
            ImmutableMap.of(),
            ImmutableMap.of(
                1, buf(Types.IntegerType.get(), 500), 5, buf(Types.BooleanType.get(), false)),
            ImmutableMap.of(
                1, buf(Types.IntegerType.get(), 5000), 5, buf(Types.BooleanType.get(), true)));
    stats.wrap(file2);

    assertThat(stats.statsFor(1).lowerBound()).isEqualTo(500);
    assertThat(stats.statsFor(1).upperBound()).isEqualTo(5000);
    assertThat(stats.statsFor(1).valueCount()).isEqualTo(50L);
    assertThat(stats.statsFor(2)).isNull();
    FieldStats<?> flag = stats.statsFor(5);
    assertThat(flag).isNotNull();
    assertThat(flag.lowerBound()).isEqualTo(false);
    assertThat(flag.upperBound()).isEqualTo(true);
    assertThat(flag.valueCount()).isEqualTo(40L);
  }

  @Test
  void listElementFieldStats() {
    Schema schema =
        new Schema(
            Types.NestedField.required(
                1, "nums", Types.ListType.ofRequired(2, Types.IntegerType.get())));
    DataFile file =
        dataFile(
            100L,
            ImmutableMap.of(2, 4L),
            ImmutableMap.of(),
            ImmutableMap.of(),
            ImmutableMap.of(2, buf(Types.IntegerType.get(), 1)),
            ImmutableMap.of(2, buf(Types.IntegerType.get(), 9)));
    MapBackedContentStats stats = new MapBackedContentStats(schema, UNPARTITIONED_SPECS).wrap(file);

    FieldStats<?> element = stats.statsFor(2);
    assertThat(element.lowerBound()).isEqualTo(1);
    assertThat(element.upperBound()).isEqualTo(9);
    assertThat(stats.fieldStats()).extracting(FieldStats::fieldId).containsExactly(2);
  }

  @Test
  void fillsStatsFromIdentityPartition() {
    PartitionSpec spec = PartitionSpec.builderFor(PARTITIONED_SCHEMA).identity("id").build();
    DataFile file = dataFile(spec, Row.of(17), new Metrics(RECORD_COUNT));

    FieldStats<?> idStats = partitionSourceStats(PARTITIONED_SCHEMA, spec, file, ID_FIELD_ID);
    assertThat(idStats.valueCount()).isEqualTo(RECORD_COUNT);
    assertThat(idStats.nullValueCount()).isZero();
    assertThat(idStats.hasNanValueCount()).isFalse();
    assertBounds(idStats, 17, 17);
  }

  @Test
  void fillsStatsFromNullPartition() {
    PartitionSpec spec = PartitionSpec.builderFor(PARTITIONED_SCHEMA).identity("id").build();
    DataFile file = dataFile(spec, Row.of((Object) null), new Metrics(RECORD_COUNT));

    FieldStats<?> idStats = partitionSourceStats(PARTITIONED_SCHEMA, spec, file, ID_FIELD_ID);
    assertThat(idStats.valueCount()).isEqualTo(RECORD_COUNT);
    assertThat(idStats.nullValueCount()).isEqualTo(RECORD_COUNT);
    assertThat(idStats.hasNanValueCount()).isFalse();
    assertBounds(idStats, null, null);
  }

  @Test
  void doesNotInferCountsForNullPartitionWithColumnBounds() {
    PartitionSpec spec = PartitionSpec.builderFor(PARTITIONED_SCHEMA).identity("score").build();
    DataFile file =
        dataFile(
            spec,
            Row.of((Object) null),
            boundsMetrics(SCORE_FIELD_ID, Types.FloatType.get(), 1.0f, 2.0f));

    FieldStats<?> scoreStats = partitionSourceStats(PARTITIONED_SCHEMA, spec, file, SCORE_FIELD_ID);
    assertThat(scoreStats.valueCount()).isEqualTo(RECORD_COUNT);
    assertThat(scoreStats.hasNullValueCount()).isFalse();
    assertThat(scoreStats.hasNanValueCount()).isFalse();
    assertBounds(scoreStats, null, null);
  }

  private static Stream<Arguments> floatingPointPartitionValues() {
    return Stream.of(
        Arguments.of(Types.FloatType.get(), Float.NaN, RECORD_COUNT, null),
        Arguments.of(Types.FloatType.get(), 17.0f, 0L, 17.0f),
        Arguments.of(Types.DoubleType.get(), Double.NaN, RECORD_COUNT, null),
        Arguments.of(Types.DoubleType.get(), 17.0d, 0L, 17.0d));
  }

  @ParameterizedTest(name = "{0} partition value {1}")
  @MethodSource("floatingPointPartitionValues")
  void fillsStatsFromFloatingPointPartition(
      Type type, Object value, long nanValueCount, Object bound) {
    Schema schema = new Schema(optional(1, "value", type));
    PartitionSpec spec = PartitionSpec.builderFor(schema).identity("value").build();
    DataFile file = dataFile(spec, Row.of(value), new Metrics(RECORD_COUNT));

    FieldStats<?> valueStats = partitionSourceStats(schema, spec, file, 1);
    assertThat(valueStats.valueCount()).isEqualTo(RECORD_COUNT);
    assertThat(valueStats.nullValueCount()).isZero();
    assertThat(valueStats.nanValueCount()).isEqualTo(nanValueCount);
    assertBounds(valueStats, bound, bound);
  }

  @Test
  void doesNotInferCountsForNaNPartitionWithColumnBounds() {
    Schema schema = new Schema(optional(1, "value", Types.FloatType.get()));
    PartitionSpec spec = PartitionSpec.builderFor(schema).identity("value").build();
    DataFile file =
        dataFile(spec, Row.of(Float.NaN), boundsMetrics(1, Types.FloatType.get(), 1.0f, 2.0f));

    FieldStats<?> valueStats = partitionSourceStats(schema, spec, file, 1);
    assertThat(valueStats.valueCount()).isEqualTo(RECORD_COUNT);
    assertThat(valueStats.hasNullValueCount()).isFalse();
    assertThat(valueStats.hasNanValueCount()).isFalse();
    assertBounds(valueStats, null, null);
  }

  private static Stream<Arguments> truncatedColumnBounds() {
    String value = "books-and-magazines";
    ByteBuffer binaryValue = ByteBuffer.wrap(value.getBytes(StandardCharsets.UTF_8));
    return Stream.of(
        Arguments.of(
            Types.StringType.get(),
            value,
            UnicodeUtil.truncateStringMin(value, 16),
            UnicodeUtil.truncateStringMax(value, 16)),
        Arguments.of(
            Types.BinaryType.get(),
            binaryValue,
            BinaryUtil.truncateBinaryMin(binaryValue, 16),
            BinaryUtil.truncateBinaryMax(binaryValue, 16)));
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("truncatedColumnBounds")
  void fillsBoundsFromIdentityPartitionWhenColumnBoundsAreTruncated(
      Type type, Object value, Object truncatedLower, Object truncatedUpper) {
    Schema schema = new Schema(optional(1, "value", type));
    PartitionSpec spec = PartitionSpec.builderFor(schema).identity("value").build();
    DataFile file =
        dataFile(spec, Row.of(value), boundsMetrics(1, type, truncatedLower, truncatedUpper));

    FieldStats<?> valueStats = partitionSourceStats(schema, spec, file, 1);
    assertThat(valueStats.valueCount()).isEqualTo(RECORD_COUNT);
    assertThat(valueStats.nullValueCount()).isZero();
    assertThat(valueStats.hasNanValueCount()).isFalse();
    assertBounds(valueStats, value, value);
  }

  @Test
  void keepsColumnBounds() {
    PartitionSpec spec = PartitionSpec.builderFor(PARTITIONED_SCHEMA).truncate("id", 10).build();
    DataFile file =
        dataFile(spec, Row.of(10), boundsMetrics(ID_FIELD_ID, Types.IntegerType.get(), 12, 15));

    FieldStats<?> idStats = partitionSourceStats(PARTITIONED_SCHEMA, spec, file, ID_FIELD_ID);
    assertThat(idStats.valueCount()).isEqualTo(RECORD_COUNT);
    assertThat(idStats.nullValueCount()).isZero();
    assertThat(idStats.hasNanValueCount()).isFalse();
    assertBounds(idStats, 12, 15);
  }

  @Test
  void keepsNarrowerPartitionBoundsForLooseColumnBounds() {
    PartitionSpec spec = PartitionSpec.builderFor(PARTITIONED_SCHEMA).truncate("id", 10).build();
    // bounds don't have to be tight, so they can be wider than the partition's [10, 19]
    DataFile file =
        dataFile(spec, Row.of(10), boundsMetrics(ID_FIELD_ID, Types.IntegerType.get(), 5, 25));

    FieldStats<?> idStats = partitionSourceStats(PARTITIONED_SCHEMA, spec, file, ID_FIELD_ID);
    assertThat(idStats.valueCount()).isEqualTo(RECORD_COUNT);
    assertThat(idStats.nullValueCount()).isZero();
    assertThat(idStats.hasNanValueCount()).isFalse();
    assertBounds(idStats, 10, 19);
  }

  @Test
  void fillsMissingColumnBoundsFromPartition() {
    PartitionSpec spec = PartitionSpec.builderFor(PARTITIONED_SCHEMA).day("ts").build();
    DataFile file =
        dataFile(spec, Row.of(DateTimeUtil.isoDateToDays("2024-03-05")), new Metrics(RECORD_COUNT));

    FieldStats<?> tsStats = partitionSourceStats(PARTITIONED_SCHEMA, spec, file, TS_FIELD_ID);
    assertThat(tsStats.valueCount()).isEqualTo(RECORD_COUNT);
    assertThat(tsStats.nullValueCount()).isZero();
    assertThat(tsStats.hasNanValueCount()).isFalse();
    assertBounds(
        tsStats,
        DateTimeUtil.isoTimestamptzToMicros("2024-03-05T00:00:00.000000+00:00"),
        DateTimeUtil.isoTimestamptzToMicros("2024-03-05T23:59:59.999999+00:00"));
  }

  @Test
  void keepsNarrowerColumnBoundsForTruncatedString() {
    Schema schema = new Schema(optional(1, "name", Types.StringType.get()));
    PartitionSpec spec = PartitionSpec.builderFor(schema).truncate("name", 1).build();
    DataFile file =
        dataFile(spec, Row.of("a"), boundsMetrics(1, Types.StringType.get(), "apple", "avocado"));

    FieldStats<?> nameStats = partitionSourceStats(schema, spec, file, 1);
    assertThat(nameStats.valueCount()).isEqualTo(RECORD_COUNT);
    assertThat(nameStats.nullValueCount()).isZero();
    assertThat(nameStats.hasNanValueCount()).isFalse();
    assertBounds(nameStats, "apple", "avocado");
  }

  @Test
  void keepsNarrowerPartitionBoundsForTruncatedString() {
    Schema schema = new Schema(optional(1, "name", Types.StringType.get()));
    PartitionSpec spec = PartitionSpec.builderFor(schema).truncate("name", 20).build();
    String value = "books-and-magazines-and-comics";
    String partitionValue = UnicodeUtil.truncateStringMin(value, 20).toString();
    DataFile file =
        dataFile(
            spec,
            Row.of(partitionValue),
            boundsMetrics(
                1,
                Types.StringType.get(),
                UnicodeUtil.truncateStringMin(value, 16),
                UnicodeUtil.truncateStringMax(value, 16)));

    FieldStats<?> nameStats = partitionSourceStats(schema, spec, file, 1);
    assertThat(nameStats.valueCount()).isEqualTo(RECORD_COUNT);
    assertThat(nameStats.nullValueCount()).isZero();
    assertThat(nameStats.hasNanValueCount()).isFalse();
    assertBounds(nameStats, partitionValue, UnicodeUtil.truncateStringMax(value, 20));
  }

  @Test
  void narrowestBoundsFromMultipleTruncates() {
    PartitionSpec spec =
        PartitionSpec.builderFor(PARTITIONED_SCHEMA)
            .truncate("id", 10)
            .add(ID_FIELD_ID, 1001, "id_trunc_4", Transforms.truncate(4))
            .build();
    // partition values for id = 11
    DataFile file = dataFile(spec, Row.of(10, 8), new Metrics(RECORD_COUNT));

    FieldStats<?> idStats = partitionSourceStats(PARTITIONED_SCHEMA, spec, file, ID_FIELD_ID);
    assertThat(idStats.valueCount()).isEqualTo(RECORD_COUNT);
    assertThat(idStats.nullValueCount()).isZero();
    assertThat(idStats.hasNanValueCount()).isFalse();
    assertBounds(idStats, 10, 11);
  }

  @Test
  void identityBoundsTakePrecedenceOverDay() {
    PartitionSpec spec =
        PartitionSpec.builderFor(PARTITIONED_SCHEMA).identity("ts").day("ts").build();
    long ts = DateTimeUtil.isoTimestamptzToMicros("2024-03-05T10:15:30.000000+00:00");
    DataFile file =
        dataFile(
            spec, Row.of(ts, DateTimeUtil.isoDateToDays("2024-03-05")), new Metrics(RECORD_COUNT));

    FieldStats<?> tsStats = partitionSourceStats(PARTITIONED_SCHEMA, spec, file, TS_FIELD_ID);
    assertThat(tsStats.valueCount()).isEqualTo(RECORD_COUNT);
    assertThat(tsStats.nullValueCount()).isZero();
    assertThat(tsStats.hasNanValueCount()).isFalse();
    assertBounds(tsStats, ts, ts);
  }

  @Test
  void usesPartitionUpperBoundWhenColumnUpperBoundIsInEarlierDay() {
    PartitionSpec spec = PartitionSpec.builderFor(PARTITIONED_SCHEMA).day("ts").build();
    long lower = DateTimeUtil.isoTimestamptzToMicros("1969-12-31T10:00:00.000000+00:00");
    long upper = DateTimeUtil.isoTimestamptzToMicros("1969-12-31T20:00:00.000000+00:00");
    // 0.10.0 and earlier transformed these values to day 0 instead of -1
    DataFile file =
        dataFile(
            spec,
            Row.of(0),
            boundsMetrics(TS_FIELD_ID, Types.TimestampType.withZone(), lower, upper));

    FieldStats<?> tsStats = partitionSourceStats(PARTITIONED_SCHEMA, spec, file, TS_FIELD_ID);
    assertBounds(
        tsStats, lower, DateTimeUtil.isoTimestamptzToMicros("1970-01-01T23:59:59.999999+00:00"));
  }

  @Test
  void usesPartitionUpperBoundWhenColumnUpperBoundIsInLaterDay() {
    PartitionSpec spec = PartitionSpec.builderFor(PARTITIONED_SCHEMA).day("ts").build();
    long lower = DateTimeUtil.isoTimestamptzToMicros("2024-03-05T10:00:00.000000+00:00");
    // bounds don't have to be tight, so the upper bound can be in the next day
    long upper = DateTimeUtil.isoTimestamptzToMicros("2024-03-06T10:00:00.000000+00:00");
    DataFile file =
        dataFile(
            spec,
            Row.of(DateTimeUtil.isoDateToDays("2024-03-05")),
            boundsMetrics(TS_FIELD_ID, Types.TimestampType.withZone(), lower, upper));

    FieldStats<?> tsStats = partitionSourceStats(PARTITIONED_SCHEMA, spec, file, TS_FIELD_ID);
    assertBounds(
        tsStats, lower, DateTimeUtil.isoTimestamptzToMicros("2024-03-05T23:59:59.999999+00:00"));
  }

  @Test
  void keepsColumnUpperBoundBefore1970() {
    PartitionSpec spec = PartitionSpec.builderFor(PARTITIONED_SCHEMA).day("ts").build();
    long lower = DateTimeUtil.isoTimestamptzToMicros("1969-12-31T10:00:00.000000+00:00");
    long upper = DateTimeUtil.isoTimestamptzToMicros("1969-12-31T20:00:00.000000+00:00");
    DataFile file =
        dataFile(
            spec,
            Row.of(-1),
            boundsMetrics(TS_FIELD_ID, Types.TimestampType.withZone(), lower, upper));

    FieldStats<?> tsStats = partitionSourceStats(PARTITIONED_SCHEMA, spec, file, TS_FIELD_ID);
    assertBounds(tsStats, lower, upper);
  }

  @Test
  void usesPartitionUpperBoundWhenIdentityValueIsInEarlierDay() {
    PartitionSpec spec =
        PartitionSpec.builderFor(PARTITIONED_SCHEMA).identity("ts").day("ts").build();
    long ts = DateTimeUtil.isoTimestamptzToMicros("1969-12-31T10:00:00.000000+00:00");
    // 0.10.0 and earlier transformed this value to day 0 instead of -1
    DataFile file = dataFile(spec, Row.of(ts, 0), new Metrics(RECORD_COUNT));

    FieldStats<?> tsStats = partitionSourceStats(PARTITIONED_SCHEMA, spec, file, TS_FIELD_ID);
    assertBounds(
        tsStats, ts, DateTimeUtil.isoTimestamptzToMicros("1970-01-01T23:59:59.999999+00:00"));
  }

  @Test
  void narrowestBoundsSkipsMissingUpperBound() {
    Schema schema = new Schema(optional(1, "category", Types.StringType.get()));
    PartitionSpec spec =
        PartitionSpec.builderFor(schema)
            .truncate("category", 2, "category_trunc_2")
            .truncate("category", 1)
            .build();
    // truncate(2) bounds are the value itself, and truncate(1) of the max code point has no
    // upper bound because there is no higher prefix
    String maxCodePoint = new String(Character.toChars(Character.MAX_CODE_POINT));
    DataFile file = dataFile(spec, Row.of(maxCodePoint, maxCodePoint), new Metrics(RECORD_COUNT));

    FieldStats<?> categoryStats = partitionSourceStats(schema, spec, file, 1);
    assertThat(categoryStats.valueCount()).isEqualTo(RECORD_COUNT);
    assertThat(categoryStats.nullValueCount()).isZero();
    assertThat(categoryStats.hasNanValueCount()).isFalse();
    assertBounds(categoryStats, maxCodePoint, maxCodePoint);
  }

  @Test
  void typeIncludesPartitionSourceColumns() {
    PartitionSpec spec = PartitionSpec.builderFor(PARTITIONED_SCHEMA).identity("id").build();
    DataFile file = dataFile(spec, Row.of(17), new Metrics(RECORD_COUNT));

    MapBackedContentStats stats =
        new MapBackedContentStats(PARTITIONED_SCHEMA, specsById(spec)).wrap(file);

    assertThat(stats.type())
        .isEqualTo(StatsUtil.statsReadSchema(PARTITIONED_SCHEMA, ImmutableList.of(ID_FIELD_ID)));
  }

  @Test
  void keepsStatsForNonPartitionSourceColumns() {
    PartitionSpec spec = PartitionSpec.builderFor(PARTITIONED_SCHEMA).identity("id").build();
    Metrics scoreStats =
        new Metrics(
            RECORD_COUNT,
            null, // columnSizes
            ImmutableMap.of(SCORE_FIELD_ID, RECORD_COUNT),
            ImmutableMap.of(SCORE_FIELD_ID, 5L),
            ImmutableMap.of(SCORE_FIELD_ID, 3L),
            ImmutableMap.of(SCORE_FIELD_ID, Conversions.toByteBuffer(Types.FloatType.get(), 1.0f)),
            ImmutableMap.of(
                SCORE_FIELD_ID, Conversions.toByteBuffer(Types.FloatType.get(), 100.0f)));
    DataFile file = dataFile(spec, Row.of(17), scoreStats);

    FieldStats<?> adaptedScoreStats =
        new MapBackedContentStats(PARTITIONED_SCHEMA, specsById(spec))
            .wrap(file)
            .statsFor(SCORE_FIELD_ID);
    assertThat(adaptedScoreStats.valueCount()).isEqualTo(RECORD_COUNT);
    assertThat(adaptedScoreStats.nullValueCount()).isEqualTo(5L);
    assertThat(adaptedScoreStats.nanValueCount()).isEqualTo(3L);
    assertBounds(adaptedScoreStats, 1.0f, 100.0f);
  }

  @Test
  void reuseRebindsPartitionSourceStats() {
    PartitionSpec spec =
        PartitionSpec.builderFor(PARTITIONED_SCHEMA).withSpecId(1).identity("id").build();
    MapBackedContentStats stats =
        new MapBackedContentStats(
            PARTITIONED_SCHEMA, specsById(PartitionSpec.unpartitioned(), spec));

    stats.wrap(dataFile(spec, Row.of(17), new Metrics(RECORD_COUNT)));
    assertBounds(stats.statsFor(ID_FIELD_ID), 17, 17);

    stats.wrap(dataFile(spec, Row.of(18), new Metrics(RECORD_COUNT)));
    assertBounds(stats.statsFor(ID_FIELD_ID), 18, 18);

    stats.wrap(
        dataFile(
            PartitionSpec.unpartitioned(),
            Row.of(),
            boundsMetrics(ID_FIELD_ID, Types.IntegerType.get(), 5, 25)));
    assertBounds(stats.statsFor(ID_FIELD_ID), 5, 25);
  }

  @Test
  void ignoresVoidPartition() {
    PartitionSpec spec = PartitionSpec.builderFor(PARTITIONED_SCHEMA).alwaysNull("id").build();
    DataFile file = dataFile(spec, Row.of((Object) null), new Metrics(RECORD_COUNT));

    MapBackedContentStats stats =
        new MapBackedContentStats(PARTITIONED_SCHEMA, specsById(spec)).wrap(file);

    assertThat(stats.isEmpty()).isTrue();
    assertThat(stats.statsFor(ID_FIELD_ID)).isNull();
  }

  private static Map<Integer, PartitionSpec> specsById(PartitionSpec... specs) {
    ImmutableMap.Builder<Integer, PartitionSpec> builder = ImmutableMap.builder();
    for (PartitionSpec spec : specs) {
      builder.put(spec.specId(), spec);
    }

    return builder.build();
  }

  private static FieldStats<?> partitionSourceStats(
      Schema schema, PartitionSpec spec, DataFile file, int fieldId) {
    return new MapBackedContentStats(schema, specsById(spec)).wrap(file).statsFor(fieldId);
  }

  private static void assertBounds(FieldStats<?> stats, Object lowerBound, Object upperBound) {
    Comparator<Object> comparator =
        Comparator.nullsFirst(
            Comparators.forType(
                stats.type().fieldType(StatsUtil.LOWER_BOUND_NAME).asPrimitiveType()));
    assertThat((Object) stats.lowerBound()).usingComparator(comparator).isEqualTo(lowerBound);
    assertThat((Object) stats.upperBound()).usingComparator(comparator).isEqualTo(upperBound);
  }

  private static Metrics boundsMetrics(int fieldId, Type type, Object lower, Object upper) {
    return new Metrics(
        RECORD_COUNT,
        null, // columnSizes
        null, // valueCounts
        null, // nullValueCounts
        null, // nanValueCounts
        ImmutableMap.of(fieldId, Conversions.toByteBuffer(type, lower)),
        ImmutableMap.of(fieldId, Conversions.toByteBuffer(type, upper)));
  }

  private static DataFile dataFile(PartitionSpec spec, StructLike partition, Metrics metrics) {
    return DataFiles.builder(spec)
        .withPath("s3://bucket/data/file.parquet")
        .withFileSizeInBytes(1024L)
        .withPartition(partition)
        .withMetrics(metrics)
        .build();
  }

  private static ByteBuffer buf(Type type, Object value) {
    return Conversions.toByteBuffer(type, value);
  }

  private static Map<Integer, ByteBuffer> bound(int fieldId, ByteBuffer value) {
    return value == null ? ImmutableMap.of() : ImmutableMap.of(fieldId, value);
  }

  private static DataFile dataFile(
      long recordCount,
      Map<Integer, Long> valueCounts,
      Map<Integer, Long> nullValueCounts,
      Map<Integer, Long> nanValueCounts,
      Map<Integer, ByteBuffer> lowerBounds,
      Map<Integer, ByteBuffer> upperBounds) {
    Metrics metrics =
        new Metrics(
            recordCount,
            null,
            valueCounts,
            nullValueCounts,
            nanValueCounts,
            lowerBounds,
            upperBounds);
    return new GenericDataFile(
        PartitionSpec.unpartitioned().specId(),
        "s3://bucket/data/file.parquet",
        FileFormat.PARQUET,
        EMPTY_PARTITION,
        1024L,
        metrics,
        null,
        ImmutableList.of(0L),
        null,
        null);
  }
}
