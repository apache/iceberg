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
package org.apache.iceberg.util;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import org.apache.iceberg.transforms.Transforms;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

public class TestDateTimeUtil {
  private static final long NANOS_PER_SECOND = 1_000_000_000L;

  @Test
  public void microsToMillis() {
    assertThat(DateTimeUtil.microsToMillis(1510871468000001L)).isEqualTo(1510871468000L);
    assertThat(DateTimeUtil.microsToMillis(-1510871468000001L)).isEqualTo(-1510871468001L);
  }

  @Test
  public void nanosToMicros() {
    assertThat(DateTimeUtil.nanosToMicros(1510871468000001001L)).isEqualTo(1510871468000001L);
    assertThat(DateTimeUtil.nanosToMicros(-1510871468000001001L)).isEqualTo(-1510871468000002L);
  }

  @Test
  public void microsToNanos() {
    assertThat(DateTimeUtil.microsToNanos(1510871468000001L)).isEqualTo(1510871468000001000L);
    assertThat(DateTimeUtil.microsToNanos(-1510871468000001L)).isEqualTo(-1510871468000001000L);
  }

  @Test
  public void isoTimestampToNanos() {
    assertThat(DateTimeUtil.isoTimestampToNanos("2017-11-16T22:31:08.000001001"))
        .isEqualTo(1510871468000001001L);
    assertThat(DateTimeUtil.isoTimestampToNanos("1922-02-15T01:28:51.999998999"))
        .isEqualTo(-1510871468000001001L);
  }

  @Test
  public void isoTimestamptzToNanos() {
    assertThat(DateTimeUtil.isoTimestamptzToNanos("2017-11-16T14:31:08.000001001-08:00"))
        .isEqualTo(1510871468000001001L);
    assertThat(DateTimeUtil.isoTimestamptzToNanos("1922-02-15T01:28:51.999998999+00:00"))
        .isEqualTo(-1510871468000001001L);
  }

  @Test
  public void convertNanos() {
    assertThat(
            Transforms.identity()
                .toHumanString(Types.TimestampNanoType.withoutZone(), 1510871468000001001L))
        .isEqualTo("2017-11-16T22:31:08.000001001");
    assertThat(DateTimeUtil.nanosToYears(1510871468000001001L)).isEqualTo(47);
    assertThat(Transforms.year().toHumanString(Types.IntegerType.get(), 47)).isEqualTo("2017");
    assertThat(DateTimeUtil.nanosToMonths(1510871468000001001L)).isEqualTo(574);
    assertThat(Transforms.month().toHumanString(Types.IntegerType.get(), 574)).isEqualTo("2017-11");
    assertThat(DateTimeUtil.nanosToDays(1510871468000001001L)).isEqualTo(17486);
    assertThat(Transforms.day().toHumanString(Types.IntegerType.get(), 17486))
        .isEqualTo("2017-11-16");
    assertThat(DateTimeUtil.nanosToHours(1510871468000001001L)).isEqualTo(419686);
    assertThat(Transforms.hour().toHumanString(Types.IntegerType.get(), 419686))
        .isEqualTo("2017-11-16-22");
  }

  @Test
  public void convertNanosNegative() {
    assertThat(
            Transforms.identity()
                .toHumanString(Types.TimestampNanoType.withZone(), -1510871468000001001L))
        .isEqualTo("1922-02-15T01:28:51.999998999+00:00");
    assertThat(DateTimeUtil.nanosToYears(-1510871468000001001L)).isEqualTo(-48);
    assertThat(Transforms.year().toHumanString(Types.IntegerType.get(), 47)).isEqualTo("2017");
    assertThat(DateTimeUtil.nanosToMonths(-1510871468000001001L)).isEqualTo(-575);
    assertThat(Transforms.month().toHumanString(Types.IntegerType.get(), 574)).isEqualTo("2017-11");
    assertThat(DateTimeUtil.nanosToDays(-1510871468000001001L)).isEqualTo(-17487);
    assertThat(Transforms.day().toHumanString(Types.IntegerType.get(), 17486))
        .isEqualTo("2017-11-16");
    assertThat(DateTimeUtil.nanosToHours(-1510871468000001001L)).isEqualTo(-419687);
    assertThat(Transforms.hour().toHumanString(Types.IntegerType.get(), 419686))
        .isEqualTo("2017-11-16-22");
  }

  @Test
  public void hourToDaysPositive() {
    long micros = DateTimeUtil.isoTimestampToMicros("2025-06-26T22:55:00.000001001");
    int expectedDays = DateTimeUtil.microsToDays(micros);
    assertThat(DateTimeUtil.hoursToDays(DateTimeUtil.microsToHours(micros)))
        .isEqualTo(expectedDays);
  }

  @Test
  public void timestampFromMillis() {
    assertThat(DateTimeUtil.timestampFromMillis(1510871468000L))
        .isEqualTo(LocalDateTime.parse("2017-11-16T22:31:08"));
    assertThat(DateTimeUtil.timestampFromMillis(-1510871468000L))
        .isEqualTo(LocalDateTime.parse("1922-02-15T01:28:52"));
    assertThat(DateTimeUtil.timestampFromMillis(0L))
        .isEqualTo(LocalDateTime.parse("1970-01-01T00:00"));
  }

  @Test
  public void millisFromTimestamp() {
    assertThat(DateTimeUtil.millisFromTimestamp(LocalDateTime.parse("2017-11-16T22:31:08")))
        .isEqualTo(1510871468000L);
    assertThat(DateTimeUtil.millisFromTimestamp(LocalDateTime.parse("1922-02-15T01:28:52")))
        .isEqualTo(-1510871468000L);
    assertThat(DateTimeUtil.millisFromTimestamp(LocalDateTime.parse("1970-01-01T00:00")))
        .isEqualTo(0L);
  }

  @Test
  public void formatTimestampMillis() {
    assertThat(DateTimeUtil.formatTimestampMillis(1510871468000L))
        .isEqualTo("2017-11-16T22:31:08+00:00");
    assertThat(DateTimeUtil.formatTimestampMillis(1510871468123L))
        .isEqualTo("2017-11-16T22:31:08.123+00:00");
    assertThat(DateTimeUtil.formatTimestampMillis(0L)).isEqualTo("1970-01-01T00:00:00+00:00");
    assertThat(DateTimeUtil.formatTimestampMillis(-1510871468000L))
        .isEqualTo("1922-02-15T01:28:52+00:00");
  }

  @ParameterizedTest
  @EnumSource(
      value = ChronoUnit.class,
      names = {"YEARS", "MONTHS", "DAYS", "HOURS"})
  public void preEpochMicrosAtStartOfUnit(ChronoUnit granularity) {
    long unitStart = microsAt(preEpochUnitStart(granularity));
    int expected = fromMicros(unitStart, granularity);

    assertThat(fromMicros(unitStart + 999_998, granularity))
        .as("Microsecond before the end of the first second of the %s", granularity)
        .isEqualTo(expected);
    assertThat(fromMicros(unitStart + 999_999, granularity))
        .as("Last microsecond of the first second of the %s", granularity)
        .isEqualTo(expected);
    assertThat(fromMicros(unitStart + 1_000_000, granularity))
        .as("First second after the start of the %s", granularity)
        .isEqualTo(expected);
  }

  @ParameterizedTest
  @EnumSource(
      value = ChronoUnit.class,
      names = {"YEARS", "MONTHS", "DAYS", "HOURS"})
  public void preEpochNanosAtStartOfUnit(ChronoUnit granularity) {
    long unitStart = nanosAt(preEpochUnitStart(granularity));
    int expected = fromNanos(unitStart, granularity);

    assertThat(fromNanos(unitStart + 999_999_998, granularity))
        .as("Nanosecond before the end of the first second of the %s", granularity)
        .isEqualTo(expected);
    assertThat(fromNanos(unitStart + 999_999_999, granularity))
        .as("Last nanosecond of the first second of the %s", granularity)
        .isEqualTo(expected);
    assertThat(fromNanos(unitStart + 1_000_000_000, granularity))
        .as("First second after the start of the %s", granularity)
        .isEqualTo(expected);
  }

  private static OffsetDateTime preEpochUnitStart(ChronoUnit granularity) {
    return switch (granularity) {
      case YEARS -> OffsetDateTime.of(1969, 1, 1, 0, 0, 0, 0, ZoneOffset.UTC);
      case MONTHS -> OffsetDateTime.of(1969, 12, 1, 0, 0, 0, 0, ZoneOffset.UTC);
      case DAYS -> OffsetDateTime.of(1969, 12, 31, 0, 0, 0, 0, ZoneOffset.UTC);
      case HOURS -> OffsetDateTime.of(1969, 12, 31, 23, 0, 0, 0, ZoneOffset.UTC);
      default -> throw new IllegalArgumentException("Unsupported granularity: " + granularity);
    };
  }

  private static long microsAt(OffsetDateTime timestamp) {
    return timestamp.toEpochSecond() * DateTimeUtil.MICROS_PER_SECOND;
  }

  private static long nanosAt(OffsetDateTime timestamp) {
    return timestamp.toEpochSecond() * NANOS_PER_SECOND;
  }

  private static int fromMicros(long micros, ChronoUnit granularity) {
    return switch (granularity) {
      case YEARS -> DateTimeUtil.microsToYears(micros);
      case MONTHS -> DateTimeUtil.microsToMonths(micros);
      case DAYS -> DateTimeUtil.microsToDays(micros);
      case HOURS -> DateTimeUtil.microsToHours(micros);
      default -> throw new IllegalArgumentException("Unsupported granularity: " + granularity);
    };
  }

  private static int fromNanos(long nanos, ChronoUnit granularity) {
    return switch (granularity) {
      case YEARS -> DateTimeUtil.nanosToYears(nanos);
      case MONTHS -> DateTimeUtil.nanosToMonths(nanos);
      case DAYS -> DateTimeUtil.nanosToDays(nanos);
      case HOURS -> DateTimeUtil.nanosToHours(nanos);
      default -> throw new IllegalArgumentException("Unsupported granularity: " + granularity);
    };
  }
}
