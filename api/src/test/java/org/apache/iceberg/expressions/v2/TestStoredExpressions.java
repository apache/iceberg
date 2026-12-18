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
package org.apache.iceberg.expressions.v2;

import static org.apache.iceberg.expressions.v2.Expressions.bucket;
import static org.apache.iceberg.expressions.v2.Expressions.equal;
import static org.apache.iceberg.expressions.v2.Expressions.greaterThan;
import static org.apache.iceberg.expressions.v2.Expressions.identity;
import static org.apache.iceberg.expressions.v2.Expressions.ifElse;
import static org.apache.iceberg.expressions.v2.Expressions.in;
import static org.apache.iceberg.expressions.v2.Expressions.isNull;
import static org.apache.iceberg.expressions.v2.Expressions.lit;
import static org.apache.iceberg.expressions.v2.Expressions.or;
import static org.apache.iceberg.expressions.v2.Expressions.ref;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.apache.iceberg.StructLike;
import org.apache.iceberg.TestHelpers;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.transforms.Transforms;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

class TestStoredExpressions {
  private static final Types.StructType EMPTY_STRUCT = Types.StructType.of();

  private static StructLike row(Object... values) {
    return TestHelpers.Row.of(values);
  }

  @Test
  void referenceFreeWriteDefaultBindsAgainstEmptyStruct() {
    UnboundApply writeDefault = ifElse(equal(lit(1), lit(1)), lit(5L), lit(6L));
    BoundValueExpression<?> bound = writeDefault.bind(Binder.of(EMPTY_STRUCT));
    assertThat(bound.type()).isEqualTo(Types.LongType.get());
    assertThat(bound.eval(row())).isEqualTo(5L);
  }

  @Test
  void referenceFreeBucketWriteDefaultBindsAgainstEmptyStruct() {
    BoundValueExpression<?> bound = bucket(16, lit(42)).bind(Binder.of(EMPTY_STRUCT));
    assertThat(bound.type()).isEqualTo(Types.IntegerType.get());
    assertThat(bound.eval(row()))
        .isEqualTo(Transforms.bucket(16).bind(Types.IntegerType.get()).apply(42));
  }

  @Test
  void referenceFreeIdentityWriteDefaultBindsAgainstEmptyStruct() {
    BoundValueExpression<?> bound = identity(lit("abc")).bind(Binder.of(EMPTY_STRUCT));
    assertThat(bound.type()).isEqualTo(Types.StringType.get());
    assertThat(bound.eval(row())).isEqualTo("abc");
  }

  @Test
  void writeDefaultWithReferenceFailsAgainstEmptyStruct() {
    assertThatThrownBy(() -> identity(ref("x")).bind(Binder.of(EMPTY_STRUCT)))
        .isInstanceOf(ValidationException.class)
        .hasMessage("Cannot find field 'x' in struct: struct<>");
  }

  @Test
  void checkConstraintSurvivesRename() {
    UnboundPredicate constraint = or(greaterThan(ref("x"), 10), isNull(ref("x")));
    UnboundPredicate stored = ExpressionUtil.unbind(constraint.bind(Binder.of(structWithX())));
    assertThat(stored).isEqualTo(or(greaterThan(ref(1), 10), isNull(ref(1))));
    assertThat(ExpressionUtil.referencedFieldIds(stored)).containsExactly(1);

    BoundPredicate rebound = Binder.of(structRenamed()).bind(stored);
    assertThat(rebound.test(row(5))).isFalse();
    assertThat(rebound.test(row(20))).isTrue();
    assertThat(rebound.test(row((Object) null))).isTrue();
  }

  @Test
  void identityRebindsAfterPromotion() {
    BoundApply<?> bound = identity(ref(1)).bind(Binder.of(structWithX()));
    assertThat(bound.type()).isEqualTo(Types.IntegerType.get());
    assertThat(bound.eval(row(5))).isEqualTo(5);

    UnboundValueExpression stored = ExpressionUtil.unbind(bound);
    BoundValueExpression<?> rebound = Binder.of(structPromoted()).bind(stored);
    assertThat(rebound.type()).isEqualTo(Types.LongType.get());
    assertThat(rebound.eval(row(5L))).isEqualTo(5L);
  }

  @Test
  void bucketRebindsAfterPromotion() {
    UnboundValueExpression stored =
        ExpressionUtil.unbind(bucket(16, ref(1)).bind(Binder.of(structWithX())));
    BoundValueExpression<?> rebound = Binder.of(structPromoted()).bind(stored);
    assertThat(rebound.type()).isEqualTo(Types.IntegerType.get());
    assertThat(rebound.eval(row(5L)))
        .isEqualTo(Transforms.bucket(16).bind(Types.LongType.get()).apply(5L));
  }

  static Object[][] stringLiteralsOnZonedTimestamps() {
    String micros34 = "1970-01-01T00:00:00.000034+00:00";
    String micros36 = "1970-01-01T00:00:00.000036+00:00";
    String nanos34 = "1970-01-01T00:00:00.000000034+00:00";
    String nanos36 = "1970-01-01T00:00:00.000000036+00:00";
    return new Object[][] {
      {Types.TimestampType.withZone(), equal(ref("ts"), micros34), 34L},
      {Types.TimestampType.withZone(), in(ref("ts"), micros34, micros36), 34L},
      {Types.TimestampNanoType.withZone(), equal(ref("ts"), nanos34), 34L},
      {Types.TimestampNanoType.withZone(), in(ref("ts"), nanos34, nanos36), 34L}
    };
  }

  @ParameterizedTest
  @MethodSource("stringLiteralsOnZonedTimestamps")
  void stringLiteralOnZonedTimestampRebinds(
      Type.PrimitiveType type, UnboundPredicate predicate, long matching) {
    Binder binder = Binder.of(Types.StructType.of(Types.NestedField.optional(1, "ts", type)));
    UnboundPredicate stored = ExpressionUtil.unbind(binder.bind(predicate));

    BoundPredicate rebound = binder.bind(stored);
    assertThat(rebound.test(row(matching))).isTrue();
    assertThat(rebound.test(row(matching + 1))).isFalse();
  }

  @Test
  void droppedFieldFailsToBind() {
    assertThatThrownBy(() -> ref(1).bind(Binder.of(EMPTY_STRUCT)))
        .isInstanceOf(ValidationException.class)
        .hasMessage("Cannot find field with ID 1 in struct: struct<>");
    assertThatThrownBy(() -> greaterThan(ref(1), 10).bind(Binder.of(EMPTY_STRUCT)))
        .isInstanceOf(ValidationException.class)
        .hasMessage("Cannot find field with ID 1 in struct: struct<>");
  }

  private static Types.StructType structWithX() {
    return Types.StructType.of(Types.NestedField.required(1, "x", Types.IntegerType.get()));
  }

  private static Types.StructType structRenamed() {
    return Types.StructType.of(Types.NestedField.required(1, "y", Types.IntegerType.get()));
  }

  private static Types.StructType structPromoted() {
    return Types.StructType.of(Types.NestedField.required(1, "x", Types.LongType.get()));
  }
}
