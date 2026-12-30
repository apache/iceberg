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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.IOException;
import java.util.List;
import java.util.Locale;
import java.util.stream.Stream;
import org.apache.iceberg.TestHelpers;
import org.apache.iceberg.TestHelpers.KryoHelpers;
import org.apache.iceberg.TestHelpers.Row;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.expressions.v2.Aggregate.Operation;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;

class TestAggregateBinding {
  private static final Types.StructType STRUCT =
      Types.StructType.of(
          Types.NestedField.optional(10, "x", Types.IntegerType.get()),
          Types.NestedField.optional(
              11,
              "nested",
              Types.StructType.of(Types.NestedField.optional(12, "y", Types.IntegerType.get()))));

  @ParameterizedTest
  @MethodSource("fieldAggregates")
  void bindFieldAggregate(UnboundAggregate unbound, Operation expected, Type resultType) {
    Binder binder = Binder.of(STRUCT);
    BoundAggregate<?> bound = unbound.bind(binder);

    assertThat(bound.op()).isEqualTo(expected);
    assertThat(bound.child()).isEqualTo(Expressions.ref(10).bind(binder));
    assertThat(bound.type()).isEqualTo(resultType);
  }

  private static Stream<Arguments> fieldAggregates() {
    return Stream.of(
        Arguments.of(Aggregates.count("x"), Operation.COUNT, Types.LongType.get()),
        Arguments.of(Aggregates.countNull("x"), Operation.COUNT_NULL, Types.LongType.get()),
        Arguments.of(Aggregates.max("x"), Operation.MAX, Types.IntegerType.get()),
        Arguments.of(Aggregates.min("x"), Operation.MIN, Types.IntegerType.get()));
  }

  @Test
  void bindCountStar() {
    BoundAggregate<?> bound = Aggregates.countStar().bind(Binder.of(STRUCT));

    assertThat(bound.op()).isEqualTo(Operation.COUNT_STAR);
    assertThat(bound.child()).isNull();
    assertThat(bound.type()).isEqualTo(Types.LongType.get());
  }

  @Test
  void bindCaseInsensitiveReference() {
    Binder binder = Binder.builder(STRUCT).caseSensitive(false).build();
    BoundAggregate<?> bound = Aggregates.max("X").bind(binder);

    assertThat(bound.child()).isEqualTo(Expressions.ref(10).bind(binder));
  }

  @Test
  void caseSensitiveReferenceFails() {
    assertThatThrownBy(() -> Aggregates.max("X").bind(Binder.of(STRUCT)))
        .isInstanceOf(ValidationException.class)
        .hasMessage("Cannot find field 'X' in struct: %s", STRUCT);
  }

  @Test
  void missingReferenceFails() {
    assertThatThrownBy(() -> Aggregates.count("missing").bind(Binder.of(STRUCT)))
        .isInstanceOf(ValidationException.class)
        .hasMessage("Cannot find field 'missing' in struct: %s", STRUCT);
  }

  @ParameterizedTest
  @EnumSource(
      value = Operation.class,
      names = {"MIN", "MAX"})
  void minAndMaxRequirePrimitiveInput(Operation op) {
    UnboundAggregate aggregate =
        op == Operation.MIN ? Aggregates.min("nested") : Aggregates.max("nested");
    assertThatThrownBy(() -> aggregate.bind(Binder.of(STRUCT)))
        .isInstanceOf(ValidationException.class)
        .hasMessage(
            "Cannot bind %s: unsupported type %s",
            op.name().toLowerCase(Locale.ROOT), STRUCT.field("nested").type());
  }

  @ParameterizedTest
  @MethodSource("unorderableTypes")
  void minAndMaxRejectUnorderableTypes(Operation op, Type type) {
    Types.StructType struct = Types.StructType.of(Types.NestedField.optional(1, "value", type));
    UnboundAggregate aggregate =
        op == Operation.MIN ? Aggregates.min("value") : Aggregates.max("value");

    assertThatThrownBy(() -> aggregate.bind(Binder.of(struct)))
        .isInstanceOf(ValidationException.class)
        .hasMessage(
            "Cannot bind %s: unsupported type %s", op.name().toLowerCase(Locale.ROOT), type);
  }

  private static Stream<Arguments> unorderableTypes() {
    return Stream.of(Operation.MIN, Operation.MAX)
        .flatMap(op -> typesWithoutOrder().map(type -> Arguments.of(op, type)));
  }

  @ParameterizedTest
  @MethodSource("countableTypes")
  void countAcceptsUnorderableTypes(Operation op, Type type) {
    Types.StructType struct = Types.StructType.of(Types.NestedField.optional(1, "value", type));
    UnboundAggregate aggregate =
        op == Operation.COUNT ? Aggregates.count("value") : Aggregates.countNull("value");

    assertThat(aggregate.bind(Binder.of(struct)).type()).isEqualTo(Types.LongType.get());
  }

  private static Stream<Arguments> countableTypes() {
    return Stream.of(Operation.COUNT, Operation.COUNT_NULL)
        .flatMap(op -> typesWithoutOrder().map(type -> Arguments.of(op, type)));
  }

  private static Stream<Type> typesWithoutOrder() {
    return Stream.of(
        Types.GeometryType.crs84(),
        Types.GeographyType.crs84(),
        Types.UnknownType.get(),
        Types.VariantType.get());
  }

  @ParameterizedTest
  @EnumSource(Serialization.class)
  void serializeBoundAggregate(Serialization serialization) throws Exception {
    BoundAggregate<?> aggregate =
        Aggregates.max(Expressions.bucket(16, Expressions.ref("x"))).bind(Binder.of(STRUCT));
    BoundAggregate<?> copy = serialization.copy(aggregate);
    AggregateEvaluator evaluator = AggregateEvaluator.create(List.of(copy));
    evaluator.update(Row.of(34, null));

    assertThat(copy.op()).isEqualTo(Operation.MAX);
    assertThat(copy.type()).isEqualTo(aggregate.type());
    assertThat(evaluator.result().get(0, Integer.class))
        .isEqualTo(aggregate.child().eval(Row.of(34, null)));
  }

  @ParameterizedTest
  @EnumSource(Serialization.class)
  void serializeCountStar(Serialization serialization) throws Exception {
    BoundAggregate<?> aggregate = Aggregates.countStar().bind(Binder.of(STRUCT));
    BoundAggregate<?> copy = serialization.copy(aggregate);
    AggregateEvaluator evaluator = AggregateEvaluator.create(List.of(copy));
    evaluator.update(Row.of(34, null));

    assertThat(copy.child()).isNull();
    assertThat(copy.op()).isEqualTo(Operation.COUNT_STAR);
    assertThat(evaluator.result().get(0, Long.class)).isEqualTo(1L);
  }

  private enum Serialization {
    JAVA {
      @Override
      <T> T copy(T value) throws IOException, ClassNotFoundException {
        return TestHelpers.roundTripSerialize(value);
      }
    },
    KRYO {
      @Override
      <T> T copy(T value) throws IOException {
        return KryoHelpers.roundTripSerialize(value);
      }
    };

    abstract <T> T copy(T value) throws Exception;
  }
}
