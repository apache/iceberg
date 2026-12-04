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

import org.apache.iceberg.TestHelpers;
import org.apache.iceberg.expressions.Expression.Operation;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.DateTimeUtil;
import org.junit.jupiter.api.Test;

/**
 * A timestamp bound to a date column is floored; the operator must keep the meaning of the
 * predicate.
 */
public class TestTimestampToDateBinding {
  private static final Types.StructType DATE_STRUCT =
      Types.StructType.of(Types.NestedField.required(1, "d", Types.DateType.get()));

  private static final Types.StructType TIMESTAMP_STRUCT =
      Types.StructType.of(Types.NestedField.required(2, "ts", Types.TimestampType.withoutZone()));

  private static final long NOON_MICROS = DateTimeUtil.isoTimestampToMicros("2023-01-05T12:00:00");
  private static final long MIDNIGHT_MICROS =
      DateTimeUtil.isoTimestampToMicros("2023-01-05T00:00:00");

  private static Expression bindMicros(Operation op, long micros) {
    return Expressions.predicate(op, "d", Expressions.micros(micros)).bind(DATE_STRUCT);
  }

  @Test
  public void ltOnATimestampInsideTheDayIncludesThatDay() {
    BoundPredicate<Integer> bound =
        TestHelpers.assertAndUnwrap(bindMicros(Operation.LT, NOON_MICROS));

    assertThat(bound.op())
        .as("The day is before the timestamp, so the floor of the timestamp is included")
        .isEqualTo(Operation.LT_EQ);
    assertThat(bound.asLiteralPredicate().literal().value())
        .isEqualTo(DateTimeUtil.isoDateToDays("2023-01-05"));
  }

  @Test
  public void gtEqOnATimestampInsideTheDayExcludesThatDay() {
    BoundPredicate<Integer> bound =
        TestHelpers.assertAndUnwrap(bindMicros(Operation.GT_EQ, NOON_MICROS));

    assertThat(bound.op()).isEqualTo(Operation.GT);
    assertThat(bound.asLiteralPredicate().literal().value())
        .isEqualTo(DateTimeUtil.isoDateToDays("2023-01-05"));
  }

  @Test
  public void ltEqAndGtKeepTheirOperator() {
    BoundPredicate<Integer> ltEq =
        TestHelpers.assertAndUnwrap(bindMicros(Operation.LT_EQ, NOON_MICROS));
    assertThat(ltEq.op()).isEqualTo(Operation.LT_EQ);

    BoundPredicate<Integer> gt = TestHelpers.assertAndUnwrap(bindMicros(Operation.GT, NOON_MICROS));
    assertThat(gt.op()).isEqualTo(Operation.GT);
  }

  @Test
  public void equalityOnATimestampInsideTheDayNeverMatches() {
    assertThat(bindMicros(Operation.EQ, NOON_MICROS)).isEqualTo(Expressions.alwaysFalse());
    assertThat(bindMicros(Operation.NOT_EQ, NOON_MICROS)).isEqualTo(Expressions.alwaysTrue());
  }

  @Test
  public void midnightTimestampsKeepTheOperator() {
    BoundPredicate<Integer> bound =
        TestHelpers.assertAndUnwrap(bindMicros(Operation.LT, MIDNIGHT_MICROS));

    assertThat(bound.op())
        .as("The timestamp is exactly a day, so no adjustment is needed")
        .isEqualTo(Operation.LT);
  }

  @Test
  public void nanosecondTimestampsBoundToMicrosecondsAreAdjusted() {
    long nanos = NOON_MICROS * 1_000L + 123L;
    BoundPredicate<Long> bound =
        TestHelpers.assertAndUnwrap(
            Expressions.predicate(Operation.LT, "ts", Expressions.nanos(nanos))
                .bind(TIMESTAMP_STRUCT));

    assertThat(bound.op())
        .as("The nanosecond value is floored to microseconds, so < becomes <=")
        .isEqualTo(Operation.LT_EQ);
    assertThat(bound.asLiteralPredicate().literal().value())
        .isEqualTo(DateTimeUtil.isoTimestampToMicros("2023-01-05T12:00:00"));
  }
}
