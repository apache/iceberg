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
package org.apache.iceberg.connect.data;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.ByteBuffer;
import java.util.function.LongFunction;
import java.util.stream.Stream;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.Metrics;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.InclusiveMetricsEvaluator;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.types.Conversions;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.DateTimeUtil;
import org.apache.iceberg.util.StructLikeSet;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

public class TestKeyFilters {

  private static final Schema KEY_SCHEMA =
      new Schema(Types.NestedField.required(1, "id", Types.LongType.get()));

  @Test
  public void testListsSelectOnlyFilesHoldingKeys() {
    // 300 hot keys and 150 scattered keys, one every 50 ids
    StructLikeSet keys = StructLikeSet.create(KEY_SCHEMA.asStruct());
    for (long id = 9700; id < 10000; id++) {
      keys.add(key(id));
    }
    for (long file = 0; file < 150; file++) {
      keys.add(key(file * 50 + 7));
    }

    Expression lists = KeyFilters.keyFilter(KEY_SCHEMA, keys);
    assertThat(lists.toString()).contains(" in (").doesNotContain(" <= ");

    // a file between two scattered keys holds no key and is pruned by the lists
    assertThat(mightMatch(lists, 20, 39)).isFalse();
    // files holding a scattered key or the hot keys are kept
    assertThat(mightMatch(lists, 0, 49)).isTrue();
    assertThat(mightMatch(lists, 9750, 9799)).isTrue();
    // files past the last key are pruned
    assertThat(mightMatch(lists, 10000, 10049)).isFalse();
  }

  @Test
  public void testBoundsAboveTheListLimit() {
    // 1,000 hot keys and 150 scattered keys, one every 50 ids
    StructLikeSet keys = StructLikeSet.create(KEY_SCHEMA.asStruct());
    for (long id = 9000; id < 10000; id++) {
      keys.add(key(id));
    }
    for (long file = 0; file < 150; file++) {
      keys.add(key(file * 50 + 7));
    }

    Expression bounds = KeyFilters.keyFilter(KEY_SCHEMA, keys);
    assertThat(bounds.toString()).contains(" >= ").contains(" <= ").doesNotContain(" in (");

    // files past the last key are pruned
    assertThat(mightMatch(bounds, 10000, 10049)).isFalse();
    // but a file between two scattered keys is kept, unlike with lists
    assertThat(mightMatch(bounds, 20, 39)).isTrue();
  }

  private static Stream<Arguments> temporalKeys() {
    int days = DateTimeUtil.isoDateToDays("2026-01-01");
    long micros = DateTimeUtil.isoTimestampToMicros("2026-01-01T00:00:00.123456");
    long nanos = DateTimeUtil.isoTimestampToNanos("2026-01-01T00:00:00.123456789");
    LongFunction<Object> toDate = offset -> days + (int) offset;
    LongFunction<Object> toTimestamp = offset -> micros + offset;
    LongFunction<Object> toTimestampNano = offset -> nanos + offset;
    return Stream.of(
        Arguments.of(Types.DateType.get(), toDate),
        Arguments.of(Types.TimestampType.withoutZone(), toTimestamp),
        Arguments.of(Types.TimestampNanoType.withoutZone(), toTimestampNano));
  }

  @ParameterizedTest
  @MethodSource("temporalKeys")
  void listsMatchTemporalKeys(Type type, LongFunction<Object> value) {
    Schema schema = new Schema(Types.NestedField.required(1, "id", type));
    StructLikeSet keys = StructLikeSet.create(schema.asStruct());
    keys.add(key(schema, value.apply(10)));

    Expression lists = KeyFilters.keyFilter(schema, keys);

    assertThat(mightMatch(schema, lists, value.apply(0), value.apply(9))).isFalse();
    assertThat(mightMatch(schema, lists, value.apply(10), value.apply(19))).isTrue();
    assertThat(mightMatch(schema, lists, value.apply(11), value.apply(19))).isFalse();
  }

  @ParameterizedTest
  @MethodSource("temporalKeys")
  void boundsMatchTemporalKeys(Type type, LongFunction<Object> value) {
    Schema schema = new Schema(Types.NestedField.required(1, "id", type));
    StructLikeSet keys = StructLikeSet.create(schema.asStruct());
    int keyCount = KeyFilters.MAX_LISTED_KEYS + 1;
    for (long offset = 0; offset < keyCount; offset++) {
      keys.add(key(schema, value.apply(offset)));
    }

    Expression bounds = KeyFilters.keyFilter(schema, keys);

    assertThat(mightMatch(schema, bounds, value.apply(-10), value.apply(-1))).isFalse();
    assertThat(mightMatch(schema, bounds, value.apply(0), value.apply(9))).isTrue();
    assertThat(mightMatch(schema, bounds, value.apply(keyCount), value.apply(keyCount + 9)))
        .isFalse();
  }

  @ParameterizedTest
  @MethodSource("temporalKeys")
  void partitionFilterMatchesTemporalValues(Type type, LongFunction<Object> value) {
    Schema schema = new Schema(Types.NestedField.required(1, "id", type));
    PartitionSpec spec = PartitionSpec.builderFor(schema).identity("id").build();

    Expression filter = KeyFilters.partitionFilter(schema, spec, key(schema, value.apply(10)));

    assertThat(mightMatch(schema, filter, value.apply(10), value.apply(10))).isTrue();
    assertThat(mightMatch(schema, filter, value.apply(11), value.apply(11))).isFalse();
  }

  private static Record key(long id) {
    return key(KEY_SCHEMA, id);
  }

  private static Record key(Schema schema, Object id) {
    Record key = GenericRecord.create(schema);
    key.set(0, id);
    return key;
  }

  /** Evaluates the filter against a data file whose id column spans [lower, upper]. */
  private static boolean mightMatch(Expression filter, long lower, long upper) {
    return mightMatch(KEY_SCHEMA, filter, lower, upper);
  }

  private static boolean mightMatch(Schema schema, Expression filter, Object lower, Object upper) {
    ByteBuffer lowerBound = Conversions.toByteBuffer(schema.findType(1), lower);
    ByteBuffer upperBound = Conversions.toByteBuffer(schema.findType(1), upper);
    long rows = 10;
    DataFile file =
        DataFiles.builder(PartitionSpec.unpartitioned())
            .withPath("/data/" + lower + ".parquet")
            .withFormat(FileFormat.PARQUET)
            .withFileSizeInBytes(1)
            .withMetrics(
                new Metrics(
                    rows,
                    ImmutableMap.of(1, rows),
                    ImmutableMap.of(1, rows),
                    ImmutableMap.of(1, 0L),
                    null,
                    ImmutableMap.of(1, lowerBound),
                    ImmutableMap.of(1, upperBound)))
            .build();
    return new InclusiveMetricsEvaluator(schema, filter).eval(file);
  }
}
