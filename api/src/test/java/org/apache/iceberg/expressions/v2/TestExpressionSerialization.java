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

import static org.apache.iceberg.expressions.v2.Expressions.alwaysFalse;
import static org.apache.iceberg.expressions.v2.Expressions.alwaysTrue;
import static org.apache.iceberg.expressions.v2.Expressions.and;
import static org.apache.iceberg.expressions.v2.Expressions.bucket;
import static org.apache.iceberg.expressions.v2.Expressions.equal;
import static org.apache.iceberg.expressions.v2.Expressions.greaterThan;
import static org.apache.iceberg.expressions.v2.Expressions.greaterThanOrEqual;
import static org.apache.iceberg.expressions.v2.Expressions.identity;
import static org.apache.iceberg.expressions.v2.Expressions.ifElse;
import static org.apache.iceberg.expressions.v2.Expressions.in;
import static org.apache.iceberg.expressions.v2.Expressions.isNaN;
import static org.apache.iceberg.expressions.v2.Expressions.isNull;
import static org.apache.iceberg.expressions.v2.Expressions.lessThan;
import static org.apache.iceberg.expressions.v2.Expressions.lessThanOrEqual;
import static org.apache.iceberg.expressions.v2.Expressions.not;
import static org.apache.iceberg.expressions.v2.Expressions.notEqual;
import static org.apache.iceberg.expressions.v2.Expressions.notIn;
import static org.apache.iceberg.expressions.v2.Expressions.notNull;
import static org.apache.iceberg.expressions.v2.Expressions.notStartsWith;
import static org.apache.iceberg.expressions.v2.Expressions.or;
import static org.apache.iceberg.expressions.v2.Expressions.ref;
import static org.apache.iceberg.expressions.v2.Expressions.startsWith;
import static org.apache.iceberg.expressions.v2.Expressions.truncate;
import static org.assertj.core.api.Assertions.assertThat;

import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.util.UUID;
import java.util.stream.Stream;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.TestHelpers;
import org.apache.iceberg.transforms.Transforms;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

class TestExpressionSerialization {
  private static final Types.StructType STRUCT =
      Types.StructType.of(
          Types.NestedField.optional(1, "x", Types.IntegerType.get()),
          Types.NestedField.optional(2, "s", Types.StringType.get()),
          Types.NestedField.optional(3, "bin", Types.BinaryType.get()),
          Types.NestedField.optional(4, "fx", Types.FixedType.ofLength(4)),
          Types.NestedField.optional(5, "d", Types.DecimalType.of(10, 2)),
          Types.NestedField.optional(6, "id", Types.LongType.get()));

  private static final Binder BINDER = Binder.of(STRUCT);

  private static StructLike row(Object... values) {
    Object[] padded = new Object[6];
    System.arraycopy(values, 0, padded, 0, values.length);
    return TestHelpers.Row.of(padded);
  }

  @ParameterizedTest(name = "{index}: {0}")
  @MethodSource("unboundExpressions")
  void unboundExpressionRoundTrip(UnboundPredicate expression) throws Exception {
    UnboundPredicate javaCopy = TestHelpers.roundTripSerialize(expression);
    assertThat(javaCopy).isEqualTo(expression);

    UnboundPredicate kryoCopy = TestHelpers.KryoHelpers.roundTripSerialize(expression);
    assertThat(kryoCopy).isEqualTo(expression);
  }

  static Object[] unboundExpressions() {
    return new Object[] {
      lessThan("x", 5),
      lessThanOrEqual("x", -3),
      greaterThan("x", 0L),
      equal("s", "data"),
      equal("d", new BigDecimal("1.23")),
      equal("bin", ByteBuffer.wrap(new byte[] {1, 2, 3})),
      notEqual("s", "abc"),
      notNull("x"),
      isNull("x"),
      isNaN("d"),
      notStartsWith("s", "abc"),
      startsWith("s", "abc"),
      in("x", 1, 2, 3),
      notIn("s", "abc", "xyz"),
      in("fx", ByteBuffer.wrap(new byte[] {1, 2, 3, 4})),
      not(greaterThan("x", 10)),
      and(greaterThanOrEqual("x", 0), lessThan("x", 3)),
      or(lessThan("x", 0), greaterThan("x", 10)),
      alwaysTrue(),
      alwaysFalse(),
      equal(bucket(16, ref("id")), 4),
      equal(ref(1), 5),
      and(
          or(equal("x", 1), equal("x", 2)),
          not(in("s", "a", "b")),
          equal("bin", ByteBuffer.wrap(new byte[] {9})))
    };
  }

  @ParameterizedTest(name = "{index}: {0}")
  @MethodSource("boundPredicates")
  void boundPredicateRoundTrip(
      UnboundPredicate predicate, StructLike matching, StructLike nonMatching) throws Exception {
    BoundPredicate bound = predicate.bind(BINDER);

    BoundPredicate javaCopy = TestHelpers.roundTripSerialize(bound);
    assertThat(javaCopy).isEqualTo(bound);
    assertThat(javaCopy.test(matching)).isTrue();
    assertThat(javaCopy.test(nonMatching)).isFalse();

    BoundPredicate kryoCopy = TestHelpers.KryoHelpers.roundTripSerialize(bound);
    assertThat(kryoCopy).isEqualTo(bound);
    assertThat(kryoCopy.test(matching)).isTrue();
    assertThat(kryoCopy.test(nonMatching)).isFalse();
  }

  static Stream<Arguments> boundPredicates() {
    Object bucketOfOne = Transforms.bucket(16).bind(Types.LongType.get()).apply(1L);
    return Stream.of(
        Arguments.of(equal("x", 5), row(5), row(6)),
        Arguments.of(in("x", 1, 2, 3), row(2), row(4)),
        Arguments.of(in("x", 1, 2.5), row(1), row(2)),
        Arguments.of(notIn("s", "abc", "xyz"), row(null, "def"), row(null, "abc")),
        Arguments.of(isNull("x"), row(), row(5)),
        Arguments.of(notNull("x"), row(5), row()),
        Arguments.of(startsWith("s", "abc"), row(null, "abcd"), row(null, "xabc")),
        Arguments.of(notStartsWith("s", "abc"), row(null, "xabc"), row(null, "abcd")),
        Arguments.of(
            equal("bin", ByteBuffer.wrap(new byte[] {1, 2, 3})),
            row(null, null, ByteBuffer.wrap(new byte[] {1, 2, 3})),
            row(null, null, ByteBuffer.wrap(new byte[] {9, 9, 9}))),
        Arguments.of(
            equal("fx", ByteBuffer.wrap(new byte[] {1, 2, 3, 4})),
            row(null, null, null, ByteBuffer.wrap(new byte[] {1, 2, 3, 4})),
            row(null, null, null, ByteBuffer.wrap(new byte[] {4, 3, 2, 1}))),
        Arguments.of(
            equal("d", new BigDecimal("1.23")),
            row(null, null, null, null, new BigDecimal("1.23")),
            row(null, null, null, null, new BigDecimal("1.24"))),
        Arguments.of(
            equal(bucket(16, ref("id")), bucketOfOne),
            row(null, null, null, null, null, 1L),
            row(null, null, null, null, null, 3L)),
        Arguments.of(and(greaterThanOrEqual("x", 0), lessThan("x", 3)), row(1), row(3)),
        Arguments.of(or(lessThan("x", 0), greaterThan("x", 10)), row(11), row(5)),
        Arguments.of(not(greaterThan("x", 10)), row(5), row(11)));
  }

  @ParameterizedTest(name = "{index}: {0}")
  @MethodSource("boundValueExpressions")
  void boundValueExpressionRoundTrip(
      UnboundValueExpression expression, StructLike struct, Object expected) throws Exception {
    BoundValueExpression<?> bound = expression.bind(BINDER);

    BoundValueExpression<?> javaCopy = TestHelpers.roundTripSerialize(bound);
    assertThat(javaCopy).isEqualTo(bound);
    assertThat(javaCopy.eval(struct)).isEqualTo(expected);

    BoundValueExpression<?> kryoCopy = TestHelpers.KryoHelpers.roundTripSerialize(bound);
    assertThat(kryoCopy).isEqualTo(bound);
    assertThat(kryoCopy.eval(struct)).isEqualTo(expected);
  }

  static Stream<Arguments> boundValueExpressions() {
    StructLike struct = row(5, "abcdefg", null, null, null, 1L);
    StructLike nullX = row(null, "abcdefg", null, null, null, 7L);
    UnboundValueExpression promoted = ifElse(isNull("x"), ref("id"), ref("x"));
    UnboundValueExpression constants =
        ifElse(isNull("x"), Literal.of("missing"), Literal.of("present"));
    UnboundValueExpression binaryConstants =
        ifElse(
            isNull("x"),
            Literal.of(ByteBuffer.wrap(new byte[] {1, 2, 3})),
            Literal.of(ByteBuffer.wrap(new byte[] {4, 5, 6})));
    UnboundValueExpression fixedConstants =
        ifElse(
            isNull("x"),
            Literal.of(Types.FixedType.ofLength(4), ByteBuffer.wrap(new byte[] {1, 2, 3, 4})),
            Literal.of(Types.FixedType.ofLength(4), ByteBuffer.wrap(new byte[] {5, 6, 7, 8})));
    return Stream.of(
        Arguments.of(ref("id"), struct, 1L),
        Arguments.of(
            Literal.of(ByteBuffer.wrap(new byte[] {1, 2, 3})),
            struct,
            ByteBuffer.wrap(new byte[] {1, 2, 3})),
        Arguments.of(Literal.of("abc"), struct, "abc"),
        Arguments.of(Literal.of(1.5D), struct, 1.5D),
        Arguments.of(
            bucket(16, ref("id")),
            struct,
            Transforms.bucket(16).bind(Types.LongType.get()).apply(1L)),
        Arguments.of(
            bucket(16, ref("s")),
            struct,
            Transforms.bucket(16).bind(Types.StringType.get()).apply("abcdefg")),
        Arguments.of(
            truncate(4, ref("s")),
            struct,
            Transforms.truncate(4).bind(Types.StringType.get()).apply("abcdefg")),
        Arguments.of(identity("s"), struct, "abcdefg"),
        Arguments.of(promoted, struct, 5L),
        Arguments.of(promoted, nullX, 7L),
        Arguments.of(constants, struct, "present"),
        Arguments.of(constants, nullX, "missing"),
        Arguments.of(binaryConstants, struct, ByteBuffer.wrap(new byte[] {4, 5, 6})),
        Arguments.of(binaryConstants, nullX, ByteBuffer.wrap(new byte[] {1, 2, 3})),
        Arguments.of(fixedConstants, struct, ByteBuffer.wrap(new byte[] {5, 6, 7, 8})),
        Arguments.of(fixedConstants, nullX, ByteBuffer.wrap(new byte[] {1, 2, 3, 4})));
  }

  @ParameterizedTest(name = "{index}: {0}")
  @MethodSource("literalCases")
  void literalRoundTrip(Literal<?> literal) throws Exception {
    Literal<?> javaCopy = TestHelpers.roundTripSerialize(literal);
    assertThat(javaCopy).isEqualTo(literal);
    assertThat(javaCopy.type()).isEqualTo(literal.type());
    assertThat(javaCopy.value()).isEqualTo(literal.value());

    Literal<?> kryoCopy = TestHelpers.KryoHelpers.roundTripSerialize(literal);
    assertThat(kryoCopy).isEqualTo(literal);
    assertThat(kryoCopy.value()).isEqualTo(literal.value());
  }

  static Object[] literalCases() {
    return new Object[] {
      Literal.of(34),
      Literal.of(34L),
      Literal.of("abc"),
      Literal.of(new BigDecimal("1.23")),
      Literal.of(UUID.fromString("106d3ab8-f9ef-4c34-969a-3cd5d6d3e63b")),
      Literal.of(ByteBuffer.wrap(new byte[] {1, 2, 3})),
      Literal.of(Types.FixedType.ofLength(3), ByteBuffer.wrap(new byte[] {1, 2, 3})),
      Literal.of(true),
      Literal.of(1.5F),
      Literal.of(1.5D)
    };
  }
}
