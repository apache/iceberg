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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.function.Function;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;

public class TestTruncate {
  @Test
  public void testDeprecatedTruncateInteger() {
    Truncate<Object> trunc = Truncate.get(Types.IntegerType.get(), 10);
    assertThat((int) trunc.apply(0)).isZero();
    assertThat((int) trunc.apply(1)).isZero();
    assertThat((int) trunc.apply(5)).isZero();
    assertThat((int) trunc.apply(9)).isZero();
    assertThat((int) trunc.apply(10)).isEqualTo(10);
    assertThat((int) trunc.apply(11)).isEqualTo(10);
    assertThat((int) trunc.apply(-1)).isEqualTo(-10);
    assertThat((int) trunc.apply(-5)).isEqualTo(-10);
    assertThat((int) trunc.apply(-10)).isEqualTo(-10);
    assertThat((int) trunc.apply(-11)).isEqualTo(-20);
  }

  @Test
  public void testTruncateInteger() {
    Function<Object, Object> trunc = Truncate.get(10).bind(Types.IntegerType.get());
    assertThat((int) trunc.apply(0)).isZero();
    assertThat((int) trunc.apply(1)).isZero();
    assertThat((int) trunc.apply(5)).isZero();
    assertThat((int) trunc.apply(9)).isZero();
    assertThat((int) trunc.apply(10)).isEqualTo(10);
    assertThat((int) trunc.apply(11)).isEqualTo(10);
    assertThat((int) trunc.apply(-1)).isEqualTo(-10);
    assertThat((int) trunc.apply(-5)).isEqualTo(-10);
    assertThat((int) trunc.apply(-10)).isEqualTo(-10);
    assertThat((int) trunc.apply(-11)).isEqualTo(-20);
  }

  @Test
  public void testTruncateLong() {
    Function<Object, Object> trunc = Truncate.get(10).bind(Types.LongType.get());
    assertThat((long) trunc.apply(0L)).isZero();
    assertThat((long) trunc.apply(1L)).isZero();
    assertThat((long) trunc.apply(5L)).isZero();
    assertThat((long) trunc.apply(9L)).isZero();
    assertThat((long) trunc.apply(10L)).isEqualTo(10L);
    assertThat((long) trunc.apply(11L)).isEqualTo(10L);
    assertThat((long) trunc.apply(-1L)).isEqualTo(-10L);
    assertThat((long) trunc.apply(-5L)).isEqualTo(-10L);
    assertThat((long) trunc.apply(-10L)).isEqualTo(-10L);
    assertThat((long) trunc.apply(-11L)).isEqualTo(-20L);
  }

  @Test
  public void testTruncateDecimal() {
    // decimal truncation works by applying the decimal scale to the width: 10 scale 2 = 0.10
    Function<Object, Object> trunc = Truncate.get(10).bind(Types.DecimalType.of(9, 2));
    assertThat(trunc.apply(new BigDecimal("12.34"))).isEqualTo(new BigDecimal("12.30"));
    assertThat(trunc.apply(new BigDecimal("12.30"))).isEqualTo(new BigDecimal("12.30"));
    assertThat(trunc.apply(new BigDecimal("12.29"))).isEqualTo(new BigDecimal("12.20"));
    assertThat(trunc.apply(new BigDecimal("0.05"))).isEqualTo(new BigDecimal("0.00"));
    assertThat(trunc.apply(new BigDecimal("-0.05"))).isEqualTo(new BigDecimal("-0.10"));
  }

  @Test
  public void testNumericTruncateSatisfiesOrder() {
    Transform<Integer, Integer> truncate5 = Transforms.truncate(Types.IntegerType.get(), 5);
    Transform<Integer, Integer> truncate10 = Transforms.truncate(Types.IntegerType.get(), 10);
    Transform<Integer, Integer> truncate3 = Transforms.truncate(Types.IntegerType.get(), 3);

    assertThat(truncate5.satisfiesOrderOf(truncate5)).isTrue();
    assertThat(truncate5.satisfiesOrderOf(truncate10)).isTrue();
    assertThat(truncate10.satisfiesOrderOf(truncate5)).isFalse();
    assertThat(truncate5.satisfiesOrderOf(truncate3)).isFalse();
    assertThat(truncate3.satisfiesOrderOf(truncate5)).isFalse();

    Transform<Long, Long> longTruncate5 = Transforms.truncate(Types.LongType.get(), 5);
    Transform<Long, Long> longTruncate10 = Transforms.truncate(Types.LongType.get(), 10);
    assertThat(longTruncate5.satisfiesOrderOf(longTruncate10)).isTrue();
    assertThat(longTruncate10.satisfiesOrderOf(longTruncate5)).isFalse();

    Transform<BigDecimal, BigDecimal> decimalTruncate5 =
        Transforms.truncate(Types.DecimalType.of(9, 2), 5);
    Transform<BigDecimal, BigDecimal> decimalTruncate10 =
        Transforms.truncate(Types.DecimalType.of(9, 2), 10);
    assertThat(decimalTruncate5.satisfiesOrderOf(decimalTruncate10)).isTrue();
    assertThat(decimalTruncate10.satisfiesOrderOf(decimalTruncate5)).isFalse();
  }

  @Test
  public void testUnboundTruncateSatisfiesOrderOnlyForEqualWidths() {
    // an unbound transform cannot tell whether a wider width is finer (strings, binary) or coarser
    // (numbers), so it only claims to satisfy the order of a transform of the same width
    Transform<Integer, Integer> truncate5 = Transforms.truncate(5);
    Transform<Integer, Integer> truncate10 = Transforms.truncate(10);

    assertThat(truncate5.satisfiesOrderOf(truncate5)).isTrue();
    assertThat(truncate5.satisfiesOrderOf(Transforms.truncate(5))).isTrue();
    assertThat(truncate10.satisfiesOrderOf(truncate5)).isFalse();
    assertThat(truncate5.satisfiesOrderOf(truncate10)).isFalse();
    assertThat(truncate5.satisfiesOrderOf(Transforms.identity())).isFalse();
  }

  @Test
  public void testTypedStringAndBinaryTruncateSatisfyOrderByPrefix() {
    // strings and binary values are cut to a prefix, so a wider width is finer
    Transform<CharSequence, CharSequence> string5 = Transforms.truncate(Types.StringType.get(), 5);
    Transform<CharSequence, CharSequence> string10 =
        Transforms.truncate(Types.StringType.get(), 10);
    assertThat(string10.satisfiesOrderOf(string5)).isTrue();
    assertThat(string5.satisfiesOrderOf(string10)).isFalse();

    Transform<ByteBuffer, ByteBuffer> binary5 = Transforms.truncate(Types.BinaryType.get(), 5);
    Transform<ByteBuffer, ByteBuffer> binary10 = Transforms.truncate(Types.BinaryType.get(), 10);
    assertThat(binary10.satisfiesOrderOf(binary5)).isTrue();
    assertThat(binary5.satisfiesOrderOf(binary10)).isFalse();
    assertThat(binary5.satisfiesOrderOf(binary5)).isTrue();
  }

  @Test
  public void testTruncateString() {
    Function<Object, Object> trunc = Truncate.get(5).bind(Types.StringType.get());
    assertThat(trunc.apply("abcdefg"))
        .as("Should truncate strings longer than length")
        .isEqualTo("abcde");
    assertThat(trunc.apply("abc"))
        .as("Should not pad strings shorter than length")
        .isEqualTo("abc");
    assertThat(trunc.apply("abcde"))
        .as("Should not alter strings equal to length")
        .isEqualTo("abcde");
  }

  @Test
  public void testTruncateByteBuffer() {
    Function<Object, Object> trunc = Truncate.get(4).bind(Types.BinaryType.get());
    assertThat(trunc.apply(ByteBuffer.wrap("abcdefg".getBytes(StandardCharsets.UTF_8))))
        .as("Should truncate binary longer than length")
        .isEqualTo(ByteBuffer.wrap("abcd".getBytes(StandardCharsets.UTF_8)));
    assertThat(trunc.apply(ByteBuffer.wrap("abc".getBytes(StandardCharsets.UTF_8))))
        .as("Should not pad binary shorter than length")
        .isEqualTo(ByteBuffer.wrap("abc".getBytes(StandardCharsets.UTF_8)));
  }

  @Test
  public void testVerifiedIllegalWidth() {
    assertThatThrownBy(() -> Truncate.get(0))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Invalid truncate width: 0 (must be > 0)");
  }

  @Test
  public void testUnknownUnsupported() {
    assertThatThrownBy(() -> Transforms.truncate(Types.UnknownType.get(), 22))
        .isInstanceOf(UnsupportedOperationException.class)
        .hasMessage("Cannot truncate type: unknown");

    Transform<Object, Object> truncate = Transforms.truncate(22);
    assertThatThrownBy(() -> truncate.bind(Types.UnknownType.get()))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Cannot bind to unsupported type: unknown");

    assertThat(truncate.canTransform(Types.UnknownType.get())).isFalse();
  }
}
