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
package org.apache.iceberg.parquet;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

public class TestHalfFloat {
  @Test
  public void testKnownValues() {
    assertThat(HalfFloat.fromFloat(0.0f)).isEqualTo((short) 0x0000);
    assertThat(HalfFloat.fromFloat(-0.0f)).isEqualTo((short) 0x8000);
    assertThat(HalfFloat.fromFloat(1.0f)).isEqualTo((short) 0x3c00);
    assertThat(HalfFloat.fromFloat(-2.0f)).isEqualTo((short) 0xc000);
    assertThat(HalfFloat.fromFloat(0.5f)).isEqualTo((short) 0x3800);
    assertThat(HalfFloat.fromFloat(65504.0f)).isEqualTo((short) 0x7bff);
    assertThat(HalfFloat.fromFloat(0x1.0p-24f)).isEqualTo((short) 0x0001);
    assertThat(HalfFloat.fromFloat(0x1.0p-14f)).isEqualTo((short) 0x0400);
    assertThat(HalfFloat.fromFloat(Float.POSITIVE_INFINITY)).isEqualTo((short) 0x7c00);
    assertThat(HalfFloat.fromFloat(Float.NEGATIVE_INFINITY)).isEqualTo((short) 0xfc00);
  }

  @Test
  public void testOverflowBecomesInfinity() {
    // 65520 is halfway between the largest half (65504) and 2^16, and rounds to even (infinity)
    assertThat(HalfFloat.isFinite(HalfFloat.fromFloat(65519.0f))).isTrue();
    assertThat(HalfFloat.isFinite(HalfFloat.fromFloat(65520.0f))).isFalse();
    assertThat(HalfFloat.isFinite(HalfFloat.fromFloat(1.0e10f))).isFalse();
    assertThat(HalfFloat.isFinite(HalfFloat.fromFloat(-1.0e10f))).isFalse();
    assertThat(HalfFloat.isFinite(HalfFloat.fromFloat(Float.NaN))).isFalse();
  }

  @Test
  public void testRoundToNearestEven() {
    // 1 + 2^-11 is halfway between 1.0 (0x3c00) and 1 + 2^-10 (0x3c01): ties go to the even one
    assertThat(HalfFloat.fromFloat(1.0f + 0x1.0p-11f)).isEqualTo((short) 0x3c00);
    // 1 + 3 * 2^-11 is halfway between 0x3c01 and 0x3c02: ties go to the even one
    assertThat(HalfFloat.fromFloat(1.0f + 3 * 0x1.0p-11f)).isEqualTo((short) 0x3c02);
    // just above the tie rounds up
    assertThat(HalfFloat.fromFloat(Math.nextUp(1.0f + 0x1.0p-11f))).isEqualTo((short) 0x3c01);
  }

  @Test
  public void testEveryHalfValueRoundTrips() {
    for (int bits = 0; bits <= 0xffff; bits += 1) {
      short half = (short) bits;
      float value = HalfFloat.toFloat(half);
      if (Float.isNaN(value)) {
        assertThat(HalfFloat.isFinite(HalfFloat.fromFloat(value))).isFalse();
      } else {
        assertThat(HalfFloat.fromFloat(value)).as("bits %04x", bits).isEqualTo(half);
      }
    }
  }
}
