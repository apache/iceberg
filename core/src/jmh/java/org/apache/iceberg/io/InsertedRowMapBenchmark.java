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
package org.apache.iceberg.io;

import java.util.Locale;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.TimeUnit;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.StructLikeMap;
import org.apache.iceberg.util.StructLikeUtil;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.Threads;
import org.openjdk.jmh.annotations.Timeout;
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.infra.Blackhole;

/**
 * A benchmark that compares the upsert path of an equality delta writer, a key removal followed by
 * a put, using {@link InsertedRowMap} against a {@link StructLikeMap} of copied keys.
 *
 * <p>To run this benchmark: <code>
 *   ./gradlew :iceberg-core:jmh
 *       -PjmhIncludeRegex=InsertedRowMapBenchmark
 *       -PjmhOutputPath=benchmark/inserted-row-map-benchmark.txt
 * </code>
 */
@Fork(
    value = 1,
    jvmArgs = {"-Xms8g", "-Xmx8g"})
@State(Scope.Benchmark)
@Warmup(iterations = 3)
@Measurement(iterations = 5)
@BenchmarkMode(Mode.SingleShotTime)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
@Timeout(time = 5, timeUnit = TimeUnit.MINUTES)
public class InsertedRowMapBenchmark {

  private static final int OPERATIONS = 4_000_000;
  private static final int ROWS_PER_FILE = 500_000;
  private static final long SEED = 1234L;
  private static final Types.StructType STRING_TIMESTAMP_KEY =
      Types.StructType.of(
          Types.NestedField.required(1, "id", Types.StringType.get()),
          Types.NestedField.required(2, "ts", Types.TimestampType.withoutZone()));
  private static final Types.StructType LONG_KEY =
      Types.StructType.of(Types.NestedField.required(1, "id", Types.LongType.get()));

  @Param({"string_timestamp", "long"})
  private String keyShape;

  /** Number of distinct keys among the upserted rows. */
  @Param({"4000000", "1000000"})
  private int distinctKeys;

  private Types.StructType keyType;
  private StructLike[] rows;
  private String[] paths;

  @Setup
  public void setupBenchmark() {
    Random random = new Random(SEED);
    this.keyType = keyShape.equals("long") ? LONG_KEY : STRING_TIMESTAMP_KEY;
    this.rows = new StructLike[OPERATIONS];
    for (int i = 0; i < OPERATIONS; i += 1) {
      int key = i < distinctKeys ? i : random.nextInt(distinctKeys);
      rows[i] =
          keyShape.equals("long")
              ? new Row(new Object[] {key * 0x9E3779B97F4A7C15L})
              : new Row(
                  new Object[] {
                    String.format(Locale.ROOT, "REQ%017d", key), 1_760_000_000_000L + key
                  });
    }

    this.paths = new String[OPERATIONS / ROWS_PER_FILE + 1];
    for (int i = 0; i < paths.length; i += 1) {
      paths[i] = "s3://bucket/warehouse/db/table/data/00000-" + i + "-0.parquet";
    }
  }

  @Benchmark
  @Threads(1)
  public void insertedRowMap(Blackhole blackhole) {
    InsertedRowMap map = new InsertedRowMap(keyType);
    for (int i = 0; i < OPERATIONS; i += 1) {
      blackhole.consume(map.remove(rows[i]));
      blackhole.consume(map.put(rows[i], paths[i / ROWS_PER_FILE], i % ROWS_PER_FILE));
    }

    blackhole.consume(map);
  }

  @Benchmark
  @Threads(1)
  public void structLikeMap(Blackhole blackhole) {
    Map<StructLike, PathOffset> map = StructLikeMap.create(keyType);
    for (int i = 0; i < OPERATIONS; i += 1) {
      blackhole.consume(map.remove(rows[i]));
      PathOffset offset = new PathOffset(paths[i / ROWS_PER_FILE], i % ROWS_PER_FILE);
      blackhole.consume(map.put(StructLikeUtil.copy(rows[i]), offset));
    }

    blackhole.consume(map);
  }

  private record PathOffset(CharSequence path, long rowOffset) {}

  private static class Row implements StructLike {
    private final Object[] values;

    private Row(Object[] values) {
      this.values = values;
    }

    @Override
    public int size() {
      return values.length;
    }

    @Override
    public <T> T get(int pos, Class<T> javaClass) {
      Object value = values[pos];
      // engine wrappers such as Flink's RowDataWrapper decode a new String on every call
      return javaClass.cast(value instanceof String str ? new String(str) : value);
    }

    @Override
    public <T> void set(int pos, T value) {
      throw new UnsupportedOperationException("Read-only row");
    }
  }
}
