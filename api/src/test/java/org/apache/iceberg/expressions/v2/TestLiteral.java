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

import static org.apache.iceberg.expressions.v2.Expressions.ref;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.util.UUID;
import org.apache.avro.util.Utf8;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.assertj.core.api.InstanceOfAssertFactories;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

class TestLiteral {
  @ParameterizedTest
  @MethodSource("literalCases")
  void literalType(Literal<?> literal, Type.PrimitiveType expectedType) {
    assertThat(literal.type()).isEqualTo(expectedType);
  }

  static Object[][] literalCases() {
    return new Object[][] {
      {Literal.of(true), Types.BooleanType.get()},
      {Literal.of(34), Types.IntegerType.get()},
      {Literal.of(34L), Types.LongType.get()},
      {Literal.of(3.4F), Types.FloatType.get()},
      {Literal.of(3.4D), Types.DoubleType.get()},
      {Literal.of("abc"), Types.StringType.get()},
      {Literal.of(new BigDecimal("12.34")), Types.DecimalType.of(4, 2)},
      {Literal.of(UUID.fromString("106d3ab8-f9ef-4c34-969a-3cd5d6d3e63b")), Types.UUIDType.get()},
      {Literal.of(ByteBuffer.wrap(new byte[] {1, 2})), Types.BinaryType.get()},
      {Literal.from(new byte[] {1, 2, 3}), Types.FixedType.ofLength(3)}
    };
  }

  @Test
  void valueMatchesInternalRepresentation() {
    assertThat(Literal.of(34).value()).isEqualTo(34);
    assertThat(Literal.of(34L).value()).isEqualTo(34L);
    assertThat(Literal.of("abc").value()).isEqualTo("abc");
    assertThat(Literal.of(new BigDecimal("12.34")).value()).isEqualTo(new BigDecimal("12.34"));
    Literal<?> fixed = Literal.from(new byte[] {1, 2});
    assertThat(fixed.value()).isEqualTo(ByteBuffer.wrap(new byte[] {1, 2}));
  }

  @Test
  void bufferValueIsReadOnly() {
    Literal<ByteBuffer> literal = Literal.of(ByteBuffer.wrap(new byte[] {1, 2}));
    assertThat(literal.value().isReadOnly()).isTrue();
  }

  @Test
  void readingBufferValueDoesNotChangeLiteral() {
    Literal<ByteBuffer> literal = Literal.of(ByteBuffer.wrap(new byte[] {1, 2}));
    literal.value().get();
    assertThat(literal.value()).isEqualTo(ByteBuffer.wrap(new byte[] {1, 2}));
  }

  @Test
  void typedLiteralValidatesValueClass() {
    assertThatThrownBy(() -> Literal.of(Types.IntegerType.get(), 34L))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Invalid value for type int: class java.lang.Long");
    assertThatThrownBy(() -> Literal.of(Types.StringType.get(), 34))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Invalid value for type string: class java.lang.Integer");
  }

  @Test
  void typedLiteralValidatesFixedLength() {
    assertThatThrownBy(() -> Literal.of(Types.FixedType.ofLength(4), ByteBuffer.wrap(new byte[2])))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Invalid fixed value length: 2 (expected 4)");
  }

  @Test
  void typedLiteralValidatesDecimalScaleAndPrecision() {
    assertThatThrownBy(() -> Literal.of(Types.DecimalType.of(10, 2), new BigDecimal("1.234")))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Invalid decimal scale: 3 (expected 2)");
    assertThatThrownBy(() -> Literal.of(Types.DecimalType.of(3, 2), new BigDecimal("12.34")))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Invalid decimal precision: 4 (expected 3 or less)");
  }

  @Test
  void typedLiteralRejectsUnsupportedTypes() {
    assertThatThrownBy(() -> Literal.of(Types.UnknownType.get(), "x"))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Unsupported literal type: unknown");
  }

  @Test
  void nullValueRejected() {
    assertThatThrownBy(() -> Literal.from(null))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Cannot create a literal from null, use isNull or notNull");
    assertThatThrownBy(() -> Literal.of(Types.StringType.get(), null))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Literal values cannot be null");
  }

  @Test
  void nanValueAllowed() {
    assertThat(Literal.of(Double.NaN).value())
        .asInstanceOf(InstanceOfAssertFactories.DOUBLE)
        .isNaN();
    assertThat(Literal.of(Float.NaN).value()).asInstanceOf(InstanceOfAssertFactories.FLOAT).isNaN();
    assertThat(Literal.of(Types.DoubleType.get(), Double.NaN).value())
        .asInstanceOf(InstanceOfAssertFactories.DOUBLE)
        .isNaN();
  }

  @Test
  void literalFromLiteralReturnsSameInstance() {
    Literal<Integer> literal = Literal.of(34);
    assertThat(Literal.from(literal)).isSameAs(literal);
  }

  @Test
  void literalFromExpressionRejected() {
    assertThatThrownBy(() -> Literal.from(ref("x")))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Cannot create a literal from an expression: ref(name=\"x\")");
  }

  @Test
  void unsupportedClassRejected() {
    assertThatThrownBy(() -> Literal.from((short) 1))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Cannot create a literal from java.lang.Short: 1");
  }

  @Test
  void equalityUsesValueAndType() {
    assertThat(Literal.of(34)).isEqualTo(Literal.of(34));
    assertThat(Literal.of(34)).hasSameHashCodeAs(Literal.of(34));
    assertThat(Literal.of(34)).isNotEqualTo(Literal.of(34L));
    assertThat(Literal.of(34)).isNotEqualTo(Literal.of(35));
  }

  @Test
  void stringEqualityIgnoresCharSequenceClass() {
    assertThat(Literal.of("ab")).isEqualTo(Literal.of(new Utf8("ab")));
    assertThat(Literal.of(new Utf8("ab"))).isEqualTo(Literal.of("ab"));
    assertThat(Literal.of("ab")).hasSameHashCodeAs(Literal.of(new Utf8("ab")));
  }

  @Test
  void bufferEqualityUsesBytesAndType() {
    assertThat(Literal.of(ByteBuffer.wrap(new byte[] {1, 2})))
        .isEqualTo(Literal.of(ByteBuffer.wrap(new byte[] {1, 2})));
    assertThat(Literal.of(ByteBuffer.wrap(new byte[] {1, 2})))
        .hasSameHashCodeAs(Literal.of(ByteBuffer.wrap(new byte[] {1, 2})));
    assertThat(Literal.of(ByteBuffer.wrap(new byte[] {1, 2})))
        .isNotEqualTo(Literal.of(ByteBuffer.wrap(new byte[] {1, 3})));
    assertThat(Literal.from(new byte[] {1, 2}))
        .isNotEqualTo(Literal.of(ByteBuffer.wrap(new byte[] {1, 2})));
  }

  @Test
  void literalIsBoundAndUnbound() {
    Literal<Integer> literal = Literal.of(34);
    assertThat(literal.bind(Binder.of(Types.StructType.of()))).isSameAs(literal);
    assertThat(literal.eval(null)).isEqualTo(34);
    assertThat(literal.op()).isEqualTo(Expression.Operation.LITERAL);
  }
}
