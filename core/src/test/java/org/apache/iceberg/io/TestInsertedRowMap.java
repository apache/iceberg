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

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.ByteBuffer;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.stream.Stream;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.TestHelpers.Row;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.Pair;
import org.apache.iceberg.util.RandomUtil;
import org.apache.iceberg.util.StructLikeMap;
import org.apache.iceberg.util.UUIDUtil;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

class TestInsertedRowMap {
  private static final int KEY_COUNT = 5_000;
  private static final int OPERATION_COUNT = 100_000;
  private static final int ROWS_PER_FILE = 1_000;
  private static final int RECENT_KEY_COUNT = 4;

  private static Stream<Types.StructType> keyTypes() {
    Stream<Types.StructType> singleFields =
        Stream.of(
                Types.BooleanType.get(),
                Types.IntegerType.get(),
                Types.LongType.get(),
                Types.FloatType.get(),
                Types.DoubleType.get(),
                Types.DateType.get(),
                Types.TimeType.get(),
                Types.TimestampType.withZone(),
                Types.TimestampNanoType.withoutZone(),
                Types.StringType.get(),
                Types.UUIDType.get(),
                Types.FixedType.ofLength(7),
                Types.BinaryType.get(),
                Types.DecimalType.of(9, 2),
                Types.DecimalType.of(38, 10))
            .map(type -> Types.StructType.of(Types.NestedField.optional(1, "key", type)));
    Stream<Types.StructType> composites =
        Stream.of(
            Types.StructType.of(
                Types.NestedField.required(1, "id", Types.StringType.get()),
                Types.NestedField.required(2, "ts", Types.TimestampType.withoutZone())),
            Types.StructType.of(
                Types.NestedField.optional(1, "a", Types.StringType.get()),
                Types.NestedField.optional(2, "b", Types.StringType.get())),
            Types.StructType.of(
                Types.NestedField.required(1, "id", Types.LongType.get()),
                Types.NestedField.optional(
                    2,
                    "nested",
                    Types.StructType.of(
                        Types.NestedField.optional(3, "name", Types.StringType.get()),
                        Types.NestedField.required(4, "bin", Types.BinaryType.get())))));
    return Stream.concat(singleFields, composites);
  }

  @ParameterizedTest
  @MethodSource("keyTypes")
  void matchesStructLikeMap(Types.StructType keyType) {
    Random random = new Random(keyType.hashCode());
    List<StructLike> keys = Lists.newArrayList();
    for (int i = 0; i < KEY_COUNT; i += 1) {
      keys.add(randomStruct(keyType, random));
    }

    InsertedRowMap map = new InsertedRowMap(keyType);
    Map<StructLike, Pair<String, Long>> expected = StructLikeMap.create(keyType);
    List<StructLike> recentKeys = Lists.newArrayList(keys.subList(0, RECENT_KEY_COUNT));
    for (int op = 0; op < OPERATION_COUNT; op += 1) {
      // revisit recent keys often so that consecutive operations share keys
      StructLike key =
          random.nextBoolean()
              ? recentKeys.get(random.nextInt(RECENT_KEY_COUNT))
              : keys.get(random.nextInt(keys.size()));
      recentKeys.set(op % RECENT_KEY_COUNT, key);
      String path = "file-" + (op / ROWS_PER_FILE);
      long position = op % ROWS_PER_FILE;
      switch (random.nextInt(3)) {
        case 0 -> assertHandle(map, map.remove(key), expected.remove(key));
        case 1 ->
            assertHandle(
                map, map.put(key, path, position), expected.put(key, Pair.of(path, position)));
        default -> {
          assertHandle(map, map.remove(key), expected.remove(key));
          assertHandle(
              map, map.put(key, path, position), expected.put(key, Pair.of(path, position)));
        }
      }

      assertThat(map.size()).isEqualTo(expected.size());
    }
  }

  @Test
  void binaryKeysCompareByContent() {
    Types.StructType keyType =
        Types.StructType.of(Types.NestedField.required(1, "bin", Types.BinaryType.get()));
    InsertedRowMap map = new InsertedRowMap(keyType);
    ByteBuffer offsetBuffer = ByteBuffer.wrap(new byte[] {9, 1, 2, 3}, 1, 3).slice();

    map.put(Row.of(ByteBuffer.wrap(new byte[] {1, 2, 3})), "f", 7);
    long previous = map.put(Row.of(offsetBuffer), "f", 8);

    assertThat(map.size()).isEqualTo(1);
    assertThat(map.position(previous)).isEqualTo(7);
  }

  @Test
  void handlesSurviveFileRolls() {
    Types.StructType keyType =
        Types.StructType.of(Types.NestedField.required(1, "id", Types.LongType.get()));
    InsertedRowMap map = new InsertedRowMap(keyType);

    map.put(Row.of(1L), "first", 41);
    map.put(Row.of(2L), "second", 0);
    long handle = map.remove(Row.of(1L));

    assertThat(map.path(handle)).isEqualTo("first");
    assertThat(map.position(handle)).isEqualTo(41);
  }

  private static void assertHandle(InsertedRowMap map, long handle, Pair<String, Long> expected) {
    if (expected == null) {
      assertThat(handle).isEqualTo(InsertedRowMap.ABSENT);
    } else {
      assertThat(handle).isNotEqualTo(InsertedRowMap.ABSENT);
      assertThat(map.path(handle)).isEqualTo(expected.first());
      assertThat(map.position(handle)).isEqualTo(expected.second());
    }
  }

  private static StructLike randomStruct(Types.StructType struct, Random random) {
    List<Types.NestedField> fields = struct.fields();
    Object[] values = new Object[fields.size()];
    for (int i = 0; i < values.length; i += 1) {
      Types.NestedField field = fields.get(i);
      if (field.isOptional() && random.nextInt(10) == 0) {
        continue;
      }

      Type type = field.type();
      values[i] =
          type.isStructType()
              ? randomStruct(type.asStructType(), random)
              : randomValue(type.asPrimitiveType(), random);
    }

    return Row.of(values);
  }

  private static Object randomValue(Type.PrimitiveType type, Random random) {
    Object value = RandomUtil.generatePrimitive(type, random);
    return switch (type.typeId()) {
      case UUID -> UUIDUtil.convert((byte[]) value);
      case FIXED, BINARY -> ByteBuffer.wrap((byte[]) value);
      default -> value;
    };
  }
}
