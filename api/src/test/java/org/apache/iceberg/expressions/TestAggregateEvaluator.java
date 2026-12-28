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

import static org.apache.iceberg.types.Conversions.toByteBuffer;
import static org.apache.iceberg.types.Types.NestedField.optional;
import static org.assertj.core.api.Assertions.assertThat;

import java.nio.ByteBuffer;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.Schema;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.TestHelpers.Row;
import org.apache.iceberg.TestHelpers.TestDataFile;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableList;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types.BinaryType;
import org.apache.iceberg.types.Types.DoubleType;
import org.apache.iceberg.types.Types.IntegerType;
import org.apache.iceberg.types.Types.StringType;
import org.apache.iceberg.types.Types.UUIDType;
import org.apache.iceberg.types.Types.UnknownType;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.FieldSource;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;

public class TestAggregateEvaluator {
  private static final Schema SCHEMA =
      new Schema(
          optional(1, "id", IntegerType.get()),
          optional(2, "no_stats", IntegerType.get()),
          optional(3, "all_nulls", StringType.get()),
          optional(4, "some_nulls", StringType.get()));

  private static final DataFile FILE =
      tightFile(
          "file.avro",
          50,
          // any value counts, including nulls
          ImmutableMap.of(1, 50L, 3, 50L, 4, 50L),
          // null value counts
          ImmutableMap.of(1, 10L, 3, 50L, 4, 10L),
          // nan value counts
          null,
          // lower bounds
          ImmutableMap.of(1, toByteBuffer(IntegerType.get(), 33)),
          // upper bounds
          ImmutableMap.of(1, toByteBuffer(IntegerType.get(), 2345)));

  private static final DataFile MISSING_SOME_NULLS_STATS_1 =
      tightFile(
          "file_2.avro",
          20,
          // any value counts, including nulls
          ImmutableMap.of(1, 20L, 3, 20L),
          // null value counts
          ImmutableMap.of(1, 0L, 3, 20L),
          // nan value counts
          null,
          // lower bounds
          ImmutableMap.of(1, toByteBuffer(IntegerType.get(), -33)),
          // upper bounds
          ImmutableMap.of(1, toByteBuffer(IntegerType.get(), 100)));

  private static final DataFile MISSING_SOME_NULLS_STATS_2 =
      tightFile(
          "file_3.avro",
          20,
          // any value counts, including nulls
          ImmutableMap.of(1, 20L, 3, 20L),
          // null value counts
          ImmutableMap.of(1, 20L, 3, 20L),
          // nan value counts
          null,
          // lower bounds
          null,
          // upper bounds
          null);

  private static final DataFile MISSING_SOME_STATS =
      tightFile(
          "file_missing_stats.avro",
          20,
          // any value counts, including nulls
          ImmutableMap.of(1, 20L, 4, 10L),
          // null value counts
          null,
          // nan value counts
          null,
          // lower bounds
          ImmutableMap.of(1, toByteBuffer(IntegerType.get(), -3)),
          // upper bounds
          ImmutableMap.of(1, toByteBuffer(IntegerType.get(), 1333)));

  private static final DataFile[] DATA_FILES = {
    FILE, MISSING_SOME_NULLS_STATS_1, MISSING_SOME_NULLS_STATS_2
  };

  private static final DataFile MISSING_ALL_OPTIONAL_STATS =
      tightFile(
          "file_null_stats.avro",
          20,
          // any value counts, including nulls
          null,
          // null value counts
          null,
          // nan value counts
          null,
          // lower bounds
          null,
          // upper bounds
          null);

  private static final List<Type> TRUNCATABLE_TYPES = List.of(StringType.get(), BinaryType.get());

  @Test
  public void testIntAggregate() {
    List<Expression> list =
        ImmutableList.of(
            Expressions.countStar(),
            Expressions.count("id"),
            Expressions.countNull("id"),
            Expressions.max("id"),
            Expressions.min("id"));
    AggregateEvaluator aggregateEvaluator = AggregateEvaluator.create(SCHEMA, list);

    for (DataFile dataFile : DATA_FILES) {
      aggregateEvaluator.update(dataFile);
    }

    assertThat(aggregateEvaluator.allAggregatorsValid()).isTrue();
    StructLike result = aggregateEvaluator.result();
    Object[] expected = {90L, 60L, 30L, 2345, -33};
    assertEvaluatorResult(result, expected);
  }

  @Test
  public void testLooseIntBounds() {
    List<Expression> aggregates =
        List.of(Expressions.min("id"), Expressions.max("id"), Expressions.count("id"));
    AggregateEvaluator files = AggregateEvaluator.create(SCHEMA, aggregates);
    files.update(
        new TestDataFile(
            "loose.avro",
            Row.of(),
            1,
            Map.of(1, 1L),
            Map.of(1, 0L),
            null,
            Map.of(1, toByteBuffer(IntegerType.get(), 40)),
            Map.of(1, toByteBuffer(IntegerType.get(), 50))));

    assertThat(files.allAggregatorsValid()).isFalse();
    assertEvaluatorResult(files.result(), new Object[] {null, null, 1L});

    AggregateEvaluator rows = AggregateEvaluator.create(SCHEMA, aggregates);
    rows.update(Row.of(42));
    assertThat(rows.allAggregatorsValid()).isTrue();
    assertEvaluatorResult(rows.result(), new Object[] {42, 42, 1L});
  }

  @Test
  public void testLooseNullCounts() {
    AggregateEvaluator evaluator =
        AggregateEvaluator.create(SCHEMA, List.of(Expressions.min("id"), Expressions.max("id")));
    evaluator.update(
        new TestDataFile(
            "loose.avro", Row.of(), 1, Map.of(1, 1L), Map.of(1, 1L), null, null, null));

    assertThat(evaluator.allAggregatorsValid()).isFalse();
  }

  @Test
  public void testEmptyFileWithoutStats() {
    Schema schema = new Schema(optional(1, "always_null", UnknownType.get()));
    AggregateEvaluator evaluator =
        AggregateEvaluator.create(
            schema, List.of(Expressions.min("always_null"), Expressions.max("always_null")));
    evaluator.update(new TestDataFile("empty.avro", Row.of(), 0));

    assertThat(evaluator.allAggregatorsValid()).isTrue();
    assertEvaluatorResult(evaluator.result(), new Object[] {null, null});
  }

  @ParameterizedTest
  @FieldSource("TRUNCATABLE_TYPES")
  public void testTruncatableBoundsWithTightStats(Type type) {
    Schema schema = new Schema(optional(1, "value", type));
    AggregateEvaluator evaluator =
        AggregateEvaluator.create(
            schema, List.of(Expressions.min("value"), Expressions.max("value")));
    evaluator.update(
        tightFile(
            "truncated.avro",
            1,
            Map.of(1, 1L),
            Map.of(1, 0L),
            null,
            Map.of(1, toByteBuffer(StringType.get(), "ab")),
            Map.of(1, toByteBuffer(StringType.get(), "ac"))));

    assertThat(evaluator.allAggregatorsValid()).isFalse();
    assertEvaluatorResult(evaluator.result(), new Object[] {null, null});
  }

  @Test
  public void testUuidBoundOrdering() {
    Schema schema = new Schema(optional(1, "value", UUIDType.get()));
    AggregateEvaluator evaluator =
        AggregateEvaluator.create(
            schema, List.of(Expressions.min("value"), Expressions.max("value")));
    evaluator.update(
        tightFile(
            "uuids.avro",
            2,
            null,
            null,
            null,
            Map.of(1, toByteBuffer(UUIDType.get(), new UUID(0L, 0L))),
            Map.of(1, toByteBuffer(UUIDType.get(), new UUID(Long.MIN_VALUE, 0L)))));

    assertThat(evaluator.allAggregatorsValid()).isFalse();
    assertEvaluatorResult(evaluator.result(), new Object[] {null, null});
  }

  @ParameterizedTest
  @NullSource
  @ValueSource(longs = {0L, 1L})
  public void testTightFloatingPointBounds(Long nanCount) {
    Schema schema = new Schema(optional(1, "value", DoubleType.get()));
    AggregateEvaluator evaluator =
        AggregateEvaluator.create(
            schema, List.of(Expressions.min("value"), Expressions.max("value")));
    evaluator.update(
        tightFile(
            "floats.avro",
            3,
            null,
            null,
            nanCount == null ? null : Map.of(1, nanCount),
            Map.of(1, toByteBuffer(DoubleType.get(), -1D)),
            Map.of(1, toByteBuffer(DoubleType.get(), 2D))));

    boolean valid = Long.valueOf(0L).equals(nanCount);
    assertThat(evaluator.allAggregatorsValid()).isEqualTo(valid);
    assertEvaluatorResult(
        evaluator.result(), valid ? new Object[] {-1D, 2D} : new Object[] {null, null});
  }

  @Test
  public void testAllNulls() {
    List<Expression> list =
        ImmutableList.of(
            Expressions.countStar(),
            Expressions.count("all_nulls"),
            Expressions.countNull("all_nulls"),
            Expressions.max("all_nulls"),
            Expressions.min("all_nulls"));
    AggregateEvaluator aggregateEvaluator = AggregateEvaluator.create(SCHEMA, list);

    for (DataFile dataFile : DATA_FILES) {
      aggregateEvaluator.update(dataFile);
    }

    assertThat(aggregateEvaluator.allAggregatorsValid()).isTrue();
    StructLike result = aggregateEvaluator.result();
    Object[] expected = {90L, 0L, 90L, null, null};
    assertEvaluatorResult(result, expected);
  }

  @Test
  public void testSomeNulls() {
    List<Expression> list =
        ImmutableList.of(
            Expressions.countStar(),
            Expressions.count("some_nulls"),
            Expressions.countNull("some_nulls"),
            Expressions.max("some_nulls"),
            Expressions.min("some_nulls"));
    AggregateEvaluator aggregateEvaluator = AggregateEvaluator.create(SCHEMA, list);
    for (DataFile dataFile : DATA_FILES) {
      aggregateEvaluator.update(dataFile);
    }

    assertThat(aggregateEvaluator.allAggregatorsValid()).isFalse();
    StructLike result = aggregateEvaluator.result();
    Object[] expected = {90L, null, null, null, null};
    assertEvaluatorResult(result, expected);
  }

  @Test
  public void testNoStats() {
    List<Expression> list =
        ImmutableList.of(
            Expressions.countStar(),
            Expressions.count("no_stats"),
            Expressions.countNull("no_stats"),
            Expressions.max("no_stats"),
            Expressions.min("no_stats"));
    AggregateEvaluator aggregateEvaluator = AggregateEvaluator.create(SCHEMA, list);
    for (DataFile dataFile : DATA_FILES) {
      aggregateEvaluator.update(dataFile);
    }

    assertThat(aggregateEvaluator.allAggregatorsValid()).isFalse();
    StructLike result = aggregateEvaluator.result();
    Object[] expected = {90L, null, null, null, null};
    assertEvaluatorResult(result, expected);
  }

  @Test
  public void testIntAggregateAllMissingStats() {
    List<Expression> list =
        ImmutableList.of(
            Expressions.countStar(),
            Expressions.count("id"),
            Expressions.countNull("id"),
            Expressions.max("id"),
            Expressions.min("id"));
    AggregateEvaluator aggregateEvaluator = AggregateEvaluator.create(SCHEMA, list);

    aggregateEvaluator.update(MISSING_ALL_OPTIONAL_STATS);

    assertThat(aggregateEvaluator.allAggregatorsValid()).isFalse();
    StructLike result = aggregateEvaluator.result();
    Object[] expected = {20L, null, null, null, null};
    assertEvaluatorResult(result, expected);
  }

  @Test
  public void testOptionalColAllMissingStats() {
    List<Expression> list =
        ImmutableList.of(
            Expressions.countStar(),
            Expressions.count("no_stats"),
            Expressions.countNull("no_stats"),
            Expressions.max("no_stats"),
            Expressions.min("no_stats"));
    AggregateEvaluator aggregateEvaluator = AggregateEvaluator.create(SCHEMA, list);

    aggregateEvaluator.update(MISSING_ALL_OPTIONAL_STATS);

    assertThat(aggregateEvaluator.allAggregatorsValid()).isFalse();
    StructLike result = aggregateEvaluator.result();
    Object[] expected = {20L, null, null, null, null};
    assertEvaluatorResult(result, expected);
  }

  @Test
  public void testMissingSomeStats() {
    List<Expression> list =
        ImmutableList.of(
            Expressions.countStar(),
            Expressions.count("some_nulls"),
            Expressions.max("some_nulls"),
            Expressions.min("some_nulls"));
    AggregateEvaluator aggregateEvaluator = AggregateEvaluator.create(SCHEMA, list);

    aggregateEvaluator.update(MISSING_SOME_STATS);

    assertThat(aggregateEvaluator.allAggregatorsValid()).isFalse();
    StructLike result = aggregateEvaluator.result();
    Object[] expected = {20L, null, null, null};
    assertEvaluatorResult(result, expected);
  }

  private static DataFile tightFile(
      String path,
      long recordCount,
      Map<Integer, Long> valueCounts,
      Map<Integer, Long> nullCounts,
      Map<Integer, Long> nanCounts,
      Map<Integer, ByteBuffer> lowerBounds,
      Map<Integer, ByteBuffer> upperBounds) {
    return new TestDataFile(
        path, Row.of(), recordCount, valueCounts, nullCounts, nanCounts, lowerBounds, upperBounds) {
      @Override
      public boolean tightStats() {
        return true;
      }
    };
  }

  private void assertEvaluatorResult(StructLike result, Object[] expected) {
    Object[] actual = new Object[result.size()];
    for (int i = 0; i < result.size(); i++) {
      actual[i] = result.get(i, Object.class);
    }

    assertThat(actual).as("equals").isEqualTo(expected);
  }
}
