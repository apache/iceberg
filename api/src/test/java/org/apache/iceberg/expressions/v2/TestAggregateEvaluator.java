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

import static org.apache.iceberg.types.Conversions.toByteBuffer;
import static org.assertj.core.api.Assertions.assertThat;

import java.nio.ByteBuffer;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Stream;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.Schema;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.TestHelpers.Row;
import org.apache.iceberg.TestHelpers.TestDataFile;
import org.apache.iceberg.expressions.v2.Aggregate.Operation;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;

class TestAggregateEvaluator {
  private static final Schema SCHEMA =
      new Schema(Types.NestedField.optional(1, "id", Types.IntegerType.get()));
  private static final DataFile FILE =
      new TestDataFile(
          "file.avro",
          Row.of(),
          50,
          Map.of(1, 50L),
          Map.of(1, 10L),
          null,
          Map.of(1, toByteBuffer(Types.IntegerType.get(), 33)),
          Map.of(1, toByteBuffer(Types.IntegerType.get(), 2345)));

  @ParameterizedTest
  @MethodSource("rowAggregates")
  void evaluateRows(UnboundAggregate aggregate, Object expected) {
    AggregateEvaluator evaluator = AggregateEvaluator.create(SCHEMA, List.of(aggregate));
    evaluator.update(Row.of((Object) null));
    evaluator.update(Row.of(7));
    evaluator.update(Row.of(2));
    evaluator.update(Row.of((Object) null));
    evaluator.update(Row.of(9));

    assertThat(evaluator.allAggregatorsValid()).isTrue();
    assertThat(evaluator.result().get(0, Object.class)).isEqualTo(expected);
  }

  private static Stream<Arguments> rowAggregates() {
    return Stream.of(
        Arguments.of(Aggregates.countStar(), 5L),
        Arguments.of(Aggregates.count("id"), 3L),
        Arguments.of(Aggregates.countNull("id"), 2L),
        Arguments.of(Aggregates.min("id"), 2),
        Arguments.of(Aggregates.max("id"), 9));
  }

  @ParameterizedTest
  @MethodSource("emptyAggregates")
  void emptyInputResults(UnboundAggregate aggregate, Object expected) {
    AggregateEvaluator evaluator = AggregateEvaluator.create(SCHEMA, List.of(aggregate));

    assertThat(evaluator.allAggregatorsValid()).isTrue();
    assertThat(evaluator.result().get(0, Object.class)).isEqualTo(expected);
  }

  private static Stream<Arguments> emptyAggregates() {
    return Stream.of(
        Arguments.of(Aggregates.countStar(), 0L),
        Arguments.of(Aggregates.count("id"), 0L),
        Arguments.of(Aggregates.countNull("id"), 0L),
        Arguments.of(Aggregates.min("id"), null),
        Arguments.of(Aggregates.max("id"), null));
  }

  @ParameterizedTest
  @EnumSource(
      value = Operation.class,
      names = {"MIN", "MAX"})
  void allNullRowsHaveNullResult(Operation op) {
    UnboundAggregate aggregate = op == Operation.MIN ? Aggregates.min("id") : Aggregates.max("id");
    AggregateEvaluator evaluator = AggregateEvaluator.create(SCHEMA, List.of(aggregate));
    evaluator.update(Row.of((Object) null));

    assertThat(evaluator.allAggregatorsValid()).isTrue();
    assertThat(evaluator.result().get(0, Object.class)).isNull();
  }

  @ParameterizedTest
  @MethodSource("fileAggregates")
  void evaluateFileMetrics(UnboundAggregate aggregate, Object expected) {
    AggregateEvaluator evaluator = AggregateEvaluator.create(SCHEMA, List.of(aggregate));
    evaluator.update(FILE);
    evaluator.update(FILE);

    assertThat(evaluator.allAggregatorsValid()).isTrue();
    assertThat(evaluator.result().get(0, Object.class)).isEqualTo(expected);
  }

  private static Stream<Arguments> fileAggregates() {
    return Stream.of(
        Arguments.of(Aggregates.countStar(), 100L),
        Arguments.of(Aggregates.count("id"), 80L),
        Arguments.of(Aggregates.countNull("id"), 20L),
        Arguments.of(Aggregates.min("id"), 33),
        Arguments.of(Aggregates.max("id"), 2345));
  }

  @ParameterizedTest
  @MethodSource("nestedFileAggregates")
  void nestedFileMetricsUseChildFieldId(UnboundAggregate aggregate, Object expected) {
    Schema schema =
        new Schema(
            Types.NestedField.optional(
                1,
                "outer",
                Types.StructType.of(
                    Types.NestedField.optional(2, "inner", Types.IntegerType.get()))));
    DataFile file =
        new TestDataFile(
            "nested.avro",
            Row.of(),
            10,
            Map.of(2, 10L),
            Map.of(2, 2L),
            null,
            Map.of(2, toByteBuffer(Types.IntegerType.get(), 17)),
            Map.of(2, toByteBuffer(Types.IntegerType.get(), 54)));
    AggregateEvaluator evaluator = AggregateEvaluator.create(schema, List.of(aggregate));
    evaluator.update(file);

    assertThat(evaluator.allAggregatorsValid()).isTrue();
    assertThat(evaluator.result().get(0, Object.class)).isEqualTo(expected);
  }

  private static Stream<Arguments> nestedFileAggregates() {
    return Stream.of(
        Arguments.of(Aggregates.count("outer.inner"), 8L),
        Arguments.of(Aggregates.countNull("outer.inner"), 2L),
        Arguments.of(Aggregates.min("outer.inner"), 17),
        Arguments.of(Aggregates.max("outer.inner"), 54));
  }

  @ParameterizedTest
  @EnumSource(
      value = Operation.class,
      names = {"MIN", "MAX"})
  void fileBoundsAccumulateAcrossFiles(Operation op) {
    int lower = -100;
    int upper = 3000;
    DataFile other =
        new TestDataFile(
            "other.avro",
            Row.of(),
            10,
            Map.of(1, 10L),
            Map.of(1, 0L),
            null,
            Map.of(1, toByteBuffer(Types.IntegerType.get(), lower)),
            Map.of(1, toByteBuffer(Types.IntegerType.get(), upper)));
    UnboundAggregate aggregate = op == Operation.MIN ? Aggregates.min("id") : Aggregates.max("id");
    AggregateEvaluator evaluator = AggregateEvaluator.create(SCHEMA, List.of(aggregate));
    evaluator.update(FILE);
    evaluator.update(other);

    assertThat(evaluator.allAggregatorsValid()).isTrue();
    int expected = op == Operation.MIN ? Math.min(33, lower) : Math.max(2345, upper);
    assertThat(evaluator.result().get(0, Integer.class)).isEqualTo(expected);
  }

  @ParameterizedTest
  @MethodSource("aggregatesRequiringStats")
  void missingStatsInvalidateAggregate(UnboundAggregate aggregate) {
    AggregateEvaluator evaluator = AggregateEvaluator.create(SCHEMA, List.of(aggregate));
    evaluator.update(FILE);
    evaluator.update(new TestDataFile("missing.avro", Row.of(), 1));
    evaluator.update(FILE);

    assertThat(evaluator.allAggregatorsValid()).isFalse();
    assertThat(evaluator.result().get(0, Object.class)).isNull();
  }

  private static Stream<UnboundAggregate> aggregatesRequiringStats() {
    return Stream.of(
        Aggregates.count("id"),
        Aggregates.countNull("id"),
        Aggregates.min("id"),
        Aggregates.max("id"));
  }

  @Test
  void countNullRequiresOnlyNullCounts() {
    DataFile file =
        new TestDataFile("nulls.avro", Row.of(), 7, null, Map.of(1, 3L), null, null, null);
    AggregateEvaluator evaluator =
        AggregateEvaluator.create(SCHEMA, List.of(Aggregates.countNull("id")));
    evaluator.update(file);

    assertThat(evaluator.allAggregatorsValid()).isTrue();
    assertThat(evaluator.result().get(0, Long.class)).isEqualTo(3L);
  }

  @ParameterizedTest
  @EnumSource(
      value = Operation.class,
      names = {"MIN", "MAX"})
  void allNullFilesHaveNullResult(Operation op) {
    DataFile file =
        new TestDataFile(
            "all-null.avro", Row.of(), 7, Map.of(1, 7L), Map.of(1, 7L), null, null, null);
    UnboundAggregate aggregate = op == Operation.MIN ? Aggregates.min("id") : Aggregates.max("id");
    AggregateEvaluator evaluator = AggregateEvaluator.create(SCHEMA, List.of(aggregate));
    evaluator.update(file);

    assertThat(evaluator.allAggregatorsValid()).isTrue();
    assertThat(evaluator.result().get(0, Object.class)).isNull();
  }

  @ParameterizedTest
  @EnumSource(
      value = Operation.class,
      names = {"MIN", "MAX"})
  void nanStatsInvalidateMinMax(Operation op) {
    Schema schema = new Schema(Types.NestedField.optional(1, "value", Types.FloatType.get()));
    ByteBuffer bound = toByteBuffer(Types.FloatType.get(), 2.0F);
    DataFile file =
        new TestDataFile(
            "nan.avro",
            Row.of(),
            2,
            Map.of(1, 2L),
            Map.of(1, 0L),
            Map.of(1, 1L),
            Map.of(1, bound),
            Map.of(1, bound));
    UnboundAggregate aggregate =
        op == Operation.MIN ? Aggregates.min("value") : Aggregates.max("value");
    AggregateEvaluator evaluator = AggregateEvaluator.create(schema, List.of(aggregate));
    evaluator.update(file);

    assertThat(evaluator.allAggregatorsValid()).isFalse();
    assertThat(evaluator.result().get(0, Object.class)).isNull();
  }

  @ParameterizedTest
  @EnumSource(
      value = Operation.class,
      names = {"COUNT", "COUNT_NULL", "MIN", "MAX"})
  void appliedChildEvaluatesRows(Operation op) {
    UnboundValueExpression bucket = Expressions.bucket(16, Expressions.ref("id"));
    AggregateEvaluator evaluator =
        AggregateEvaluator.create(SCHEMA, List.of(aggregate(op, bucket)));
    evaluator.update(Row.of(34));
    evaluator.update(Row.of(78));
    evaluator.update(Row.of((Object) null));
    BoundValueExpression<?> boundBucket = bucket.bind(Binder.of(SCHEMA.asStruct()));
    int firstBucket = (Integer) boundBucket.eval(Row.of(34));
    int secondBucket = (Integer) boundBucket.eval(Row.of(78));
    Object expected =
        switch (op) {
          case COUNT -> 2L;
          case COUNT_NULL -> 1L;
          case MIN -> Math.min(firstBucket, secondBucket);
          case MAX -> Math.max(firstBucket, secondBucket);
          default -> throw new IllegalArgumentException("Unexpected operation: " + op);
        };

    assertThat(evaluator.allAggregatorsValid()).isTrue();
    assertThat(evaluator.result().get(0, Object.class)).isEqualTo(expected);
  }

  @ParameterizedTest
  @EnumSource(
      value = Operation.class,
      names = {"COUNT", "COUNT_NULL", "MIN", "MAX"})
  void appliedChildCannotUseFileMetrics(Operation op) {
    UnboundValueExpression bucket = Expressions.bucket(16, Expressions.ref("id"));
    AggregateEvaluator evaluator =
        AggregateEvaluator.create(SCHEMA, List.of(aggregate(op, bucket)));
    evaluator.update(FILE);

    assertThat(evaluator.allAggregatorsValid()).isFalse();
    assertThat(evaluator.result().get(0, Object.class)).isNull();
  }

  private static UnboundAggregate aggregate(Operation op, UnboundValueExpression child) {
    return switch (op) {
      case COUNT -> Aggregates.count(child);
      case COUNT_NULL -> Aggregates.countNull(child);
      case MIN -> Aggregates.min(child);
      case MAX -> Aggregates.max(child);
      default -> throw new IllegalArgumentException("Unexpected operation: " + op);
    };
  }

  @ParameterizedTest
  @MethodSource("orderedValues")
  void minAndMaxUseSpecOrdering(Type.PrimitiveType type, Object lower, Object upper) {
    Schema schema = new Schema(Types.NestedField.optional(1, "value", type));
    AggregateEvaluator evaluator =
        AggregateEvaluator.create(
            schema, List.of(Aggregates.min("value"), Aggregates.max("value")));
    evaluator.update(Row.of(upper));
    evaluator.update(Row.of(lower));

    StructLike result = evaluator.result();
    assertThat(result.get(0, Object.class)).isEqualTo(lower);
    assertThat(result.get(1, Object.class)).isEqualTo(upper);
  }

  private static Stream<Arguments> orderedValues() {
    return Stream.of(
        Arguments.of(Types.StringType.get(), "", "𐀀"),
        Arguments.of(Types.UUIDType.get(), new UUID(0, 0), new UUID(Long.MIN_VALUE, 0)),
        Arguments.of(
            Types.BinaryType.get(),
            ByteBuffer.wrap(new byte[] {0}),
            ByteBuffer.wrap(new byte[] {(byte) 0x80})));
  }

  @Test
  void invalidAggregateDoesNotInvalidateOtherResults() {
    AggregateEvaluator evaluator =
        AggregateEvaluator.create(SCHEMA, List.of(Aggregates.countStar(), Aggregates.count("id")));
    evaluator.update(new TestDataFile("missing.avro", Row.of(), 3));

    assertThat(evaluator.allAggregatorsValid()).isFalse();
    assertThat(evaluator.result().get(0, Long.class)).isEqualTo(3L);
    assertThat(evaluator.result().get(1, Long.class)).isNull();
  }

  @Test
  void unknownRecordCountInvalidatesCountStar() {
    AggregateEvaluator evaluator =
        AggregateEvaluator.create(SCHEMA, List.of(Aggregates.countStar()));
    evaluator.update(new TestDataFile("unknown.avro", Row.of(), -1));

    assertThat(evaluator.allAggregatorsValid()).isFalse();
    assertThat(evaluator.result().get(0, Long.class)).isNull();
  }

  @ParameterizedTest
  @MethodSource("nanRows")
  void rowMinMaxWithNaN(Operation op, float first, float second) {
    Schema schema = new Schema(Types.NestedField.optional(1, "value", Types.FloatType.get()));
    UnboundAggregate aggregate =
        op == Operation.MIN ? Aggregates.min("value") : Aggregates.max("value");
    AggregateEvaluator evaluator = AggregateEvaluator.create(schema, List.of(aggregate));
    evaluator.update(Row.of(first));
    evaluator.update(Row.of(second));

    Float result = evaluator.result().get(0, Float.class);
    if (op == Operation.MIN) {
      assertThat(result).isEqualTo(2.0F);
    } else {
      assertThat(result).isNaN();
    }
  }

  private static Stream<Arguments> nanRows() {
    return Stream.of(Operation.MIN, Operation.MAX)
        .flatMap(
            op -> Stream.of(Arguments.of(op, Float.NaN, 2.0F), Arguments.of(op, 2.0F, Float.NaN)));
  }

  @ParameterizedTest
  @MethodSource("signedZeros")
  void minAndMaxUseTotalOrderForSignedZeros(
      Operation op, Type.PrimitiveType type, Object first, Object second, Object expected) {
    Schema schema = new Schema(Types.NestedField.optional(1, "value", type));
    UnboundAggregate aggregate =
        op == Operation.MIN ? Aggregates.min("value") : Aggregates.max("value");
    AggregateEvaluator evaluator = AggregateEvaluator.create(schema, List.of(aggregate));
    evaluator.update(Row.of(first));
    evaluator.update(Row.of(second));

    // Float.equals and Double.equals distinguish -0.0 from 0.0
    assertThat(evaluator.result().get(0, Object.class)).isEqualTo(expected);
  }

  @ParameterizedTest
  @MethodSource("signedZeros")
  void minAndMaxUseTotalOrderForSignedZeroBounds(
      Operation op, Type.PrimitiveType type, Object first, Object second, Object expected) {
    Schema schema = new Schema(Types.NestedField.optional(1, "value", type));
    UnboundAggregate aggregate =
        op == Operation.MIN ? Aggregates.min("value") : Aggregates.max("value");
    AggregateEvaluator evaluator = AggregateEvaluator.create(schema, List.of(aggregate));
    evaluator.update(fileWithBounds(type, first, first));
    evaluator.update(fileWithBounds(type, second, second));

    // Float.equals and Double.equals distinguish -0.0 from 0.0
    assertThat(evaluator.result().get(0, Object.class)).isEqualTo(expected);
  }

  @ParameterizedTest
  @MethodSource("widenedZeroBounds")
  void minAndMaxKeepTheSignOfWidenedZeroBounds(
      Operation op, Type.PrimitiveType type, Object lower, Object upper, Object expected) {
    Schema schema = new Schema(Types.NestedField.optional(1, "value", type));
    UnboundAggregate aggregate =
        op == Operation.MIN ? Aggregates.min("value") : Aggregates.max("value");
    AggregateEvaluator evaluator = AggregateEvaluator.create(schema, List.of(aggregate));
    evaluator.update(fileWithBounds(type, lower, upper));

    // Float.equals and Double.equals distinguish -0.0 from 0.0
    assertThat(evaluator.result().get(0, Object.class)).isEqualTo(expected);
  }

  private static DataFile fileWithBounds(Type.PrimitiveType type, Object lower, Object upper) {
    return new TestDataFile(
        "zeros.avro",
        Row.of(),
        2,
        Map.of(1, 2L),
        Map.of(1, 0L),
        null,
        Map.of(1, toByteBuffer(type, lower)),
        Map.of(1, toByteBuffer(type, upper)));
  }

  private static Stream<Arguments> signedZeros() {
    return Stream.of(
        Arguments.of(Operation.MIN, Types.FloatType.get(), 0.0F, -0.0F, -0.0F),
        Arguments.of(Operation.MIN, Types.FloatType.get(), -0.0F, 0.0F, -0.0F),
        Arguments.of(Operation.MAX, Types.FloatType.get(), 0.0F, -0.0F, 0.0F),
        Arguments.of(Operation.MAX, Types.FloatType.get(), -0.0F, 0.0F, 0.0F),
        Arguments.of(Operation.MIN, Types.DoubleType.get(), 0.0D, -0.0D, -0.0D),
        Arguments.of(Operation.MIN, Types.DoubleType.get(), -0.0D, 0.0D, -0.0D),
        Arguments.of(Operation.MAX, Types.DoubleType.get(), 0.0D, -0.0D, 0.0D),
        Arguments.of(Operation.MAX, Types.DoubleType.get(), -0.0D, 0.0D, 0.0D));
  }

  private static Stream<Arguments> widenedZeroBounds() {
    return Stream.of(
        Arguments.of(Operation.MIN, Types.FloatType.get(), -0.0F, 1.0F, -0.0F),
        Arguments.of(Operation.MAX, Types.FloatType.get(), -1.0F, 0.0F, 0.0F),
        Arguments.of(Operation.MIN, Types.DoubleType.get(), -0.0D, 1.0D, -0.0D),
        Arguments.of(Operation.MAX, Types.DoubleType.get(), -1.0D, 0.0D, 0.0D));
  }

  @Test
  void resultFieldsDescribeAggregates() {
    AggregateEvaluator evaluator =
        AggregateEvaluator.create(
            SCHEMA,
            List.of(Aggregates.countStar(), Aggregates.min("id"), Aggregates.countNull("id")));

    assertThat(evaluator.resultType().fields())
        .extracting(Types.NestedField::name)
        .containsExactly("count(*)", "min(id)", "count_if(id is null)");
  }

  @Test
  void resultTypeMatchesAggregates() {
    AggregateEvaluator evaluator =
        AggregateEvaluator.create(SCHEMA, List.of(Aggregates.countStar(), Aggregates.min("id")));

    assertThat(evaluator.resultType().fields())
        .extracting(Types.NestedField::type)
        .containsExactly(Types.LongType.get(), Types.IntegerType.get());
  }
}
