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

/**
 * IEEE 754 binary16 (half precision) conversions.
 *
 * <p>Parquet stores FLOAT16 as 2 little-endian bytes. The conversions in parquet-java are not
 * public and java.lang.Float only gained half-float support in Java 20, so they are implemented
 * here with integer arithmetic. Float to half conversion rounds to nearest, ties to even.
 */
public final class HalfFloat {
  private static final int EXPONENT_MASK = 0x7c00;

  private HalfFloat() {}

  /** Returns the half-precision bits for a float; values beyond the half range become infinity. */
  public static short fromFloat(float value) {
    int bits = Float.floatToRawIntBits(value);
    int sign = bits & 0x80000000;
    bits ^= sign;

    int half;
    if (bits >= (143 << 23)) {
      // infinity, NaN, or too large for half precision
      half = bits > (255 << 23) ? 0x7e00 : EXPONENT_MASK;
    } else if (bits < (113 << 23)) {
      // subnormal or zero in half precision: let the FPU align the mantissa and round
      float magic = Float.intBitsToFloat(126 << 23);
      half = Float.floatToRawIntBits(Float.intBitsToFloat(bits) + magic) - (126 << 23);
    } else {
      int mantissaOdd = (bits >>> 13) & 1;
      // rebias the exponent and add the rounding bias for round to nearest even
      bits += ((15 - 127) << 23) + 0xfff;
      bits += mantissaOdd;
      half = bits >>> 13;
    }

    return (short) (half | (sign >>> 16));
  }

  /** Returns the float value of half-precision bits. */
  public static float toFloat(short half) {
    int sign = (half & 0x8000) << 16;
    int exponent = (half >>> 10) & 0x1f;
    int mantissa = half & 0x3ff;

    if (exponent == 0) {
      // zero or subnormal: mantissa * 2^-24
      float magnitude = mantissa * 0x1.0p-24f;
      return sign == 0 ? magnitude : -magnitude;
    } else if (exponent == 0x1f) {
      return Float.intBitsToFloat(sign | 0x7f800000 | (mantissa << 13));
    } else {
      return Float.intBitsToFloat(sign | ((exponent + 112) << 23) | (mantissa << 13));
    }
  }

  /** Returns true if the half-precision bits are neither infinity nor NaN. */
  public static boolean isFinite(short half) {
    return (half & EXPONENT_MASK) != EXPONENT_MASK;
  }
}
