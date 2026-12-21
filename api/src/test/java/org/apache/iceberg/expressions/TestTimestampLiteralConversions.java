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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.format.DateTimeParseException;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

public class TestTimestampLiteralConversions {
  @ParameterizedTest
  @ValueSource(longs = {1510842668000000L, 0L, -1L})
  public void testTimestampToTimestampNanoConversion(long micros) {
    Literal<Long> timestamp = Expressions.micros(micros);
    assertThat(timestamp.to(Types.TimestampNanoType.withoutZone()).value())
        .isEqualTo(micros * 1000L);
  }

  @ParameterizedTest
  @ValueSource(longs = {-1L, 1L})
  public void testTimestampMicrosToDateConversion(long micros) {
    assertThat(Expressions.micros(micros).to(Types.DateType.get())).isNull();
  }

  @ParameterizedTest
  @ValueSource(longs = {-1L, 1L, -1000L})
  public void testTimestampNanosToDateConversion(long nanos) {
    assertThat(Expressions.nanos(nanos).to(Types.DateType.get())).isNull();
  }

  @ParameterizedTest
  @ValueSource(longs = {-1L, 1L, 1500L})
  public void rejectsInexactTimestampNanos(long nanos) {
    assertThat(Expressions.nanos(nanos).to(Types.TimestampType.withoutZone())).isNull();
  }

  @ParameterizedTest
  @ValueSource(longs = {-1000L, 0L, 1000L})
  public void testTimestampNanoToTimestampConversion(long nanos) {
    assertThat(Expressions.nanos(nanos).to(Types.TimestampType.withoutZone()).value())
        .isEqualTo(nanos / 1000L);
  }

  @Test
  public void testTimestampNanosWithZoneConversion() {
    Literal<CharSequence> isoTimestampNanosWithZoneOffset =
        Literal.of("2017-11-16T14:31:08.000000001+00:00");

    assertThatThrownBy(() -> isoTimestampNanosWithZoneOffset.to(Types.TimestampType.withoutZone()))
        .as("Should not convert timestamp with offset to a timestamp without zone")
        .isInstanceOf(DateTimeParseException.class)
        .hasMessageContaining("could not be parsed");

    assertThatThrownBy(
            () -> isoTimestampNanosWithZoneOffset.to(Types.TimestampNanoType.withoutZone()))
        .as("Should not convert timestamp with offset to a timestamp without zone")
        .isInstanceOf(DateTimeParseException.class)
        .hasMessageContaining("could not be parsed");

    assertThat(isoTimestampNanosWithZoneOffset.to(Types.TimestampType.withZone())).isNull();

    assertThat(isoTimestampNanosWithZoneOffset.to(Types.TimestampNanoType.withZone()).value())
        .isEqualTo(1510842668000000001L);
  }

  @Test
  public void testTimestampMicrosWithZoneConversion() {
    Literal<CharSequence> isoTimestampMicrosWithZoneOffset =
        Literal.of("2017-11-16T14:31:08.000001+00:00");

    assertThatThrownBy(() -> isoTimestampMicrosWithZoneOffset.to(Types.TimestampType.withoutZone()))
        .as("Should not convert timestamp with offset to a timestamp without zone")
        .isInstanceOf(DateTimeParseException.class)
        .hasMessageContaining("could not be parsed");

    assertThatThrownBy(
            () -> isoTimestampMicrosWithZoneOffset.to(Types.TimestampNanoType.withoutZone()))
        .as("Should not convert timestamp with offset to a timestamp without zone")
        .isInstanceOf(DateTimeParseException.class)
        .hasMessageContaining("could not be parsed");

    assertThat(isoTimestampMicrosWithZoneOffset.to(Types.TimestampType.withZone()).value())
        .isEqualTo(1510842668000001L);

    assertThat(isoTimestampMicrosWithZoneOffset.to(Types.TimestampNanoType.withZone()).value())
        .isEqualTo(1510842668000001000L);
  }

  @Test
  public void testTimestampNanosWithoutZoneConversion() {
    Literal<CharSequence> isoTimestampNanosWithoutZoneOffset =
        Literal.of("2017-11-16T14:31:08.000000001");

    assertThatThrownBy(() -> isoTimestampNanosWithoutZoneOffset.to(Types.TimestampType.withZone()))
        .as("Should not convert timestamp without offset to a timestamp with zone")
        .isInstanceOf(DateTimeParseException.class)
        .hasMessageContaining("could not be parsed");

    assertThatThrownBy(
            () -> isoTimestampNanosWithoutZoneOffset.to(Types.TimestampNanoType.withZone()))
        .as("Should not convert timestamp without offset to a timestamp with zone")
        .isInstanceOf(DateTimeParseException.class)
        .hasMessageContaining("could not be parsed");

    assertThat(isoTimestampNanosWithoutZoneOffset.to(Types.TimestampType.withoutZone())).isNull();

    assertThat(isoTimestampNanosWithoutZoneOffset.to(Types.TimestampNanoType.withoutZone()).value())
        .isEqualTo(1510842668000000001L);
  }

  @Test
  public void testTimestampMicrosWithoutZoneConversion() {
    Literal<CharSequence> isoTimestampMicrosWithoutZoneOffset =
        Literal.of("2017-11-16T14:31:08.000001");

    assertThatThrownBy(() -> isoTimestampMicrosWithoutZoneOffset.to(Types.TimestampType.withZone()))
        .as("Should not convert timestamp without offset to a timestamp with zone")
        .isInstanceOf(DateTimeParseException.class)
        .hasMessageContaining("could not be parsed");

    assertThatThrownBy(
            () -> isoTimestampMicrosWithoutZoneOffset.to(Types.TimestampNanoType.withZone()))
        .as("Should not convert timestamp without offset to a timestamp with zone")
        .isInstanceOf(DateTimeParseException.class)
        .hasMessageContaining("could not be parsed");

    assertThat(isoTimestampMicrosWithoutZoneOffset.to(Types.TimestampType.withoutZone()).value())
        .isEqualTo(1510842668000001L);

    assertThat(
            isoTimestampMicrosWithoutZoneOffset.to(Types.TimestampNanoType.withoutZone()).value())
        .isEqualTo(1510842668000001000L);
  }
}
