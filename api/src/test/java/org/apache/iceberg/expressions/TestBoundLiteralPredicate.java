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

import static org.apache.iceberg.expressions.Expressions.lessThan;
import static org.apache.iceberg.expressions.Expressions.lessThanOrEqual;
import static org.assertj.core.api.Assertions.assertThat;

import org.apache.iceberg.TestHelpers;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.types.Types.StructType;
import org.junit.jupiter.api.Test;

public class TestBoundLiteralPredicate {
  private static final StructType STRUCT =
      StructType.of(Types.NestedField.required(1, "x", Types.IntegerType.get()));

  @Test
  public void testNullValue() {
    BoundLiteralPredicate<Integer> lt =
        TestHelpers.<Integer>assertAndUnwrap(Binder.bind(STRUCT, lessThan("x", 7)))
            .asLiteralPredicate();
    assertThat(lt.test((Integer) null)).as("null < 7 => false").isFalse();
    assertThat(lt.test(6)).as("6 < 7 => true").isTrue();

    BoundLiteralPredicate<Integer> ltEq =
        TestHelpers.<Integer>assertAndUnwrap(Binder.bind(STRUCT, lessThanOrEqual("x", 7)))
            .asLiteralPredicate();
    assertThat(ltEq.test((Integer) null)).as("null <= 7 => false").isFalse();
    assertThat(ltEq.test(7)).as("7 <= 7 => true").isTrue();
  }
}
