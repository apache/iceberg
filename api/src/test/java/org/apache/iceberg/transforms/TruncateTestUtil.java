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
package org.apache.iceberg.transforms;

import java.util.List;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Stream;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.expressions.UnboundPredicate;
import org.apache.iceberg.relocated.com.google.common.collect.Sets;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.params.provider.Arguments;

final class TruncateTestUtil {
  static final int[] WIDTHS = {1, 2, 3, 4, 8, 10, 1000, 1 << 29, (1 << 30) - 1, 1 << 30};

  private TruncateTestUtil() {}

  static Stream<Arguments> integerTypeBounds() {
    return Stream.of(
        Arguments.of(Types.IntegerType.get(), (long) Integer.MIN_VALUE, (long) Integer.MAX_VALUE),
        Arguments.of(Types.LongType.get(), Long.MIN_VALUE, Long.MAX_VALUE));
  }

  static Object sourceValue(Type type, long value) {
    if (type.typeId() == Type.TypeID.INTEGER) {
      return (int) value;
    }

    return value;
  }

  @SuppressWarnings("unchecked")
  static Transform<Object, Object> unboundTransform(PartitionSpec spec) {
    return (Transform<Object, Object>) spec.fields().get(0).transform();
  }

  static Function<Object, Object> boundTransform(PartitionSpec spec, Type type) {
    return unboundTransform(spec).bind(type);
  }

  static long[] boundaryValues(long minimum, long maximum, int width) {
    long firstNormal = minimum + (width - Math.floorMod(minimum, width));
    Set<Long> values = Sets.newLinkedHashSet();
    add(values, minimum, minimum, maximum);
    add(values, addClamped(minimum, 1, minimum, maximum), minimum, maximum);
    add(values, addClamped(minimum, 2, minimum, maximum), minimum, maximum);
    add(values, addClamped(firstNormal, -2, minimum, maximum), minimum, maximum);
    add(values, addClamped(firstNormal, -1, minimum, maximum), minimum, maximum);
    add(values, firstNormal, minimum, maximum);
    add(values, addClamped(firstNormal, 1, minimum, maximum), minimum, maximum);
    add(values, -2, minimum, maximum);
    add(values, -1, minimum, maximum);
    add(values, 0, minimum, maximum);
    add(values, 1, minimum, maximum);
    add(values, 2, minimum, maximum);
    add(values, width - 1L, minimum, maximum);
    add(values, width, minimum, maximum);
    add(values, width + 1L, minimum, maximum);
    add(values, addClamped(maximum, -2, minimum, maximum), minimum, maximum);
    add(values, addClamped(maximum, -1, minimum, maximum), minimum, maximum);
    add(values, maximum, minimum, maximum);
    return toArray(values);
  }

  static long[] sampleValues(long[] boundaries, long minimum, long maximum) {
    Set<Long> values = Sets.newLinkedHashSet();
    for (long boundary : boundaries) {
      add(values, addClamped(boundary, -1, minimum, maximum), minimum, maximum);
      add(values, boundary, minimum, maximum);
      add(values, addClamped(boundary, 1, minimum, maximum), minimum, maximum);
    }

    return toArray(values);
  }

  static List<UnboundPredicate<?>> comparisonPredicates(Type type, long boundary) {
    Object literal = sourceValue(type, boundary);
    return List.<UnboundPredicate<?>>of(
        Expressions.lessThan("value", literal),
        Expressions.lessThanOrEqual("value", literal),
        Expressions.greaterThan("value", literal),
        Expressions.greaterThanOrEqual("value", literal));
  }

  private static long addClamped(long value, long delta, long minimum, long maximum) {
    if (delta > 0 && value > maximum - delta) {
      return maximum;
    } else if (delta < 0 && value < minimum - delta) {
      return minimum;
    }

    return value + delta;
  }

  private static void add(Set<Long> values, long value, long minimum, long maximum) {
    if (value >= minimum && value <= maximum) {
      values.add(value);
    }
  }

  private static long[] toArray(Set<Long> values) {
    return values.stream().mapToLong(Long::longValue).toArray();
  }
}
