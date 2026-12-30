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
import static org.apache.iceberg.expressions.v2.Expressions.apply;
import static org.apache.iceberg.expressions.v2.Expressions.bucket;
import static org.apache.iceberg.expressions.v2.Expressions.equal;
import static org.apache.iceberg.expressions.v2.Expressions.identity;
import static org.apache.iceberg.expressions.v2.Expressions.ifElse;
import static org.apache.iceberg.expressions.v2.Expressions.in;
import static org.apache.iceberg.expressions.v2.Expressions.isNaN;
import static org.apache.iceberg.expressions.v2.Expressions.isNull;
import static org.apache.iceberg.expressions.v2.Expressions.lessThan;
import static org.apache.iceberg.expressions.v2.Expressions.lit;
import static org.apache.iceberg.expressions.v2.Expressions.not;
import static org.apache.iceberg.expressions.v2.Expressions.notIn;
import static org.apache.iceberg.expressions.v2.Expressions.or;
import static org.apache.iceberg.expressions.v2.Expressions.ref;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.List;
import java.util.Set;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

class TestExpressionUtil {
  private static final Types.StructType STRUCT =
      Types.StructType.of(
          Types.NestedField.optional(1, "x", Types.IntegerType.get()),
          Types.NestedField.optional(2, "y", Types.StringType.get()),
          Types.NestedField.optional(3, "id", Types.LongType.get()),
          Types.NestedField.optional(4, "f", Types.DoubleType.get()));

  private static final Binder BINDER = Binder.of(STRUCT);

  private static final FunctionReference RAND = FunctionReference.of("f", List.of("rand"));

  static Object[][] expressions() {
    return new Object[][] {
      {alwaysTrue(), alwaysTrue(), Set.of()},
      {alwaysFalse(), alwaysFalse(), Set.of()},
      {lit(5), lit(5), Set.of()},
      {ref("y"), ref(2), Set.of(2)},
      {equal(lit(1), lit(2)), equal(lit(1), lit(2)), Set.of()},
      {isNull(ref("x")), isNull(ref(1)), Set.of(1)},
      {isNaN(ref("f")), isNaN(ref(4)), Set.of(4)},
      {equal(ref("x"), 5), equal(ref(1), 5), Set.of(1)},
      {lessThan(ref("x"), ref("id")), lessThan(ref(1), ref(3)), Set.of(1, 3)},
      {in(ref("y"), "a", "b"), in(ref(2), "a", "b"), Set.of(2)},
      {notIn(ref("x"), 1, 2), notIn(ref(1), 1, 2), Set.of(1)},
      {not(lessThan(ref("x"), 5)), not(lessThan(ref(1), 5)), Set.of(1)},
      {
        and(isNull(ref("x")), equal(ref("y"), "a")),
        and(isNull(ref(1)), equal(ref(2), "a")),
        Set.of(1, 2)
      },
      {
        or(lessThan(ref("x"), 10), isNull(ref("x"))),
        or(lessThan(ref(1), 10), isNull(ref(1))),
        Set.of(1)
      },
      {
        or(isNull(ref("x")), equal(ref("id"), 2L)),
        or(isNull(ref(1)), equal(ref(3), 2L)),
        Set.of(1, 3)
      },
      {identity(lit("abc")), identity(lit("abc")), Set.of()},
      {bucket(16, ref("id")), bucket(16, ref(3)), Set.of(3)},
      {equal(bucket(16, ref("id")), 4), equal(bucket(16, ref(3)), 4), Set.of(3)},
      {
        equal(ifElse(isNull(ref("x")), ref("id"), lit(0L)), 5L),
        equal(ifElse(isNull(ref(1)), ref(3), lit(0L)), 5L),
        Set.of(1, 3)
      }
    };
  }

  @ParameterizedTest
  @MethodSource("expressions")
  void referencedFieldIds(UnboundExpression byName, UnboundExpression byId, Set<Integer> ids) {
    assertThat(ExpressionUtil.referencedFieldIds(byId)).isEqualTo(ids);
    assertThat(ExpressionUtil.referencedFieldIds(BINDER.bind(byName))).isEqualTo(ids);
  }

  @Test
  void referencedFieldIdsFailsOnNamedReferences() {
    assertThatThrownBy(() -> ExpressionUtil.referencedFieldIds(equal(ref("x"), 5)))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Cannot determine the field ID of a named reference: ref(name=\"x\")");
  }

  @ParameterizedTest
  @MethodSource("expressions")
  void hasReferences(UnboundExpression byName, UnboundExpression byId, Set<Integer> ids) {
    boolean expected = !ids.isEmpty();
    assertThat(ExpressionUtil.hasReferences(byName)).isEqualTo(expected);
    assertThat(ExpressionUtil.hasReferences(byId)).isEqualTo(expected);
    assertThat(ExpressionUtil.hasReferences(BINDER.bind(byName))).isEqualTo(expected);
  }

  @ParameterizedTest
  @MethodSource("expressions")
  void hasNamedReferences(UnboundExpression byName, UnboundExpression byId, Set<Integer> ids) {
    assertThat(ExpressionUtil.hasNamedReferences(byName)).isEqualTo(!ids.isEmpty());
    assertThat(ExpressionUtil.hasNamedReferences(byId)).isFalse();
    assertThat(ExpressionUtil.hasNamedReferences(BINDER.bind(byName))).isFalse();
  }

  @ParameterizedTest
  @MethodSource("expressions")
  void builtInExpressionsAreDeterministic(
      UnboundExpression byName, UnboundExpression byId, Set<Integer> ids) {
    assertThat(ExpressionUtil.isDeterministic(BINDER.bind(byName))).isTrue();
  }

  static Object[][] nonDeterministicExpressions() {
    return new Object[][] {
      {apply(RAND)},
      {bucket(16, apply(RAND))},
      {isNull(apply(RAND))},
      {equal(apply(RAND), 5)},
      {in(apply(RAND), 1, 2)},
      {not(lessThan(apply(RAND), 5))},
      {and(isNull(ref("x")), equal(apply(RAND), 5))},
      {or(isNull(ref("x")), equal(apply(RAND), 5))},
      {ifElse(equal(apply(RAND), 5), ref("x"), lit(0))}
    };
  }

  @ParameterizedTest
  @MethodSource("nonDeterministicExpressions")
  void nonDeterministicFunctionMakesExpressionNonDeterministic(UnboundExpression expression) {
    BoundFunction<Integer> rand =
        new BoundFunction<>() {
          @Override
          public Type resultType() {
            return Types.IntegerType.get();
          }

          @Override
          public boolean isDeterministic() {
            return false;
          }

          @Override
          public Integer eval(List<BoundExpression> arguments, StructLike row) {
            return 4;
          }
        };

    Binder binder = Binder.builder(STRUCT).functions((function, arguments) -> rand).build();
    assertThat(ExpressionUtil.isDeterministic(binder.bind(expression))).isFalse();
  }

  @ParameterizedTest
  @MethodSource("expressions")
  void unbindProducesIdReferences(
      UnboundExpression byName, UnboundExpression byId, Set<Integer> ids) {
    assertThat(ExpressionUtil.unbind(BINDER.bind(byName))).isEqualTo(byId);
  }

  @ParameterizedTest
  @MethodSource("expressions")
  void unboundFormRebindsToEqualExpression(
      UnboundExpression byName, UnboundExpression byId, Set<Integer> ids) {
    BoundExpression bound = BINDER.bind(byName);
    assertThat(BINDER.bind(ExpressionUtil.unbind(bound))).isEqualTo(bound);
  }
}
