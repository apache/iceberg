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

import java.nio.CharBuffer;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import org.apache.iceberg.PartitionData;
import org.apache.iceberg.TestHelpers;
import org.apache.iceberg.types.JavaHash;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;

public class TestStructLikeWrapper {
  @Test
  public void equalsTypeAndDataMismatch() {
    Types.StructType intType =
        Types.StructType.of(Types.NestedField.required(1, "a", Types.IntegerType.get()));
    Types.StructType stringType =
        Types.StructType.of(Types.NestedField.required(1, "a", Types.StringType.get()));

    PartitionData intData = new PartitionData(intType);
    intData.set(0, 1);

    PartitionData stringData = new PartitionData(stringType);
    stringData.set(0, "test");

    StructLikeWrapper integerStruct = StructLikeWrapper.forType(intType).set(intData);
    StructLikeWrapper stringStruct = StructLikeWrapper.forType(stringType).set(stringData);

    // StructLikeWrapper.equals previously threw an exception when the type and data mismatch
    assertThat(integerStruct).isNotEqualTo(stringStruct);
  }

  @Test
  public void hashCodeMapWithStructValues() {
    Types.StructType valueStructType =
        Types.StructType.of(Types.NestedField.required(2, "x", Types.IntegerType.get()));
    Types.StructType rowType =
        Types.StructType.of(
            Types.NestedField.optional(
                1, "m", Types.MapType.ofOptional(3, 4, Types.StringType.get(), valueStructType)));

    TestHelpers.Row inner1 = TestHelpers.Row.of(42);
    TestHelpers.Row inner2 = TestHelpers.Row.of(42);

    TestHelpers.Row row1 = TestHelpers.Row.of(Collections.singletonMap("k", inner1));
    TestHelpers.Row row2 = TestHelpers.Row.of(Collections.singletonMap("k", inner2));

    StructLikeWrapper wrapper1 = StructLikeWrapper.forType(rowType).set(row1);
    StructLikeWrapper wrapper2 = StructLikeWrapper.forType(rowType).set(row2);

    assertThat(wrapper1.hashCode()).isEqualTo(wrapper2.hashCode());
  }

  @Test
  public void hashCodeMapWithCharSequenceAndOrderIndependence() {
    Types.MapType mapType =
        Types.MapType.ofOptional(1, 2, Types.StringType.get(), Types.StringType.get());
    Types.StructType rowType = Types.StructType.of(Types.NestedField.optional(3, "m", mapType));

    Map<CharSequence, CharSequence> map1 = new LinkedHashMap<>();
    map1.put("a", "1");
    map1.put("b", "2");

    Map<CharSequence, CharSequence> map2 = new LinkedHashMap<>();
    map2.put(CharBuffer.wrap("b"), CharBuffer.wrap("2"));
    map2.put(CharBuffer.wrap("a"), CharBuffer.wrap("1"));

    TestHelpers.Row row1 = TestHelpers.Row.of(map1);
    TestHelpers.Row row2 = TestHelpers.Row.of(map2);

    StructLikeWrapper wrapper1 = StructLikeWrapper.forType(rowType).set(row1);
    StructLikeWrapper wrapper2 = StructLikeWrapper.forType(rowType).set(row2);

    assertThat(wrapper1.hashCode()).isEqualTo(wrapper2.hashCode());

    JavaHash<Map<CharSequence, CharSequence>> mapHash = JavaHash.forType(mapType);
    assertThat(mapHash.hash(null)).isZero();
    assertThat(mapHash.hash(Collections.singletonMap("k", null)))
        .isEqualTo(mapHash.hash(Collections.singletonMap(CharBuffer.wrap("k"), null)));
  }
}
