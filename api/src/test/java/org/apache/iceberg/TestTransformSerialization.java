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
package org.apache.iceberg;

import static org.apache.iceberg.types.Types.NestedField.required;
import static org.assertj.core.api.Assertions.assertThat;

import java.util.Arrays;
import java.util.stream.Stream;
import org.apache.iceberg.TestHelpers.RoundTripSerializer;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.transforms.Transforms;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

public class TestTransformSerialization extends PartitionSpecTestBase {
  // the source column of the partition field, ID 2, is not in the schema of the spec
  private static final PartitionSpec DROPPED_SOURCE_SPEC =
      PartitionSpec.builderFor(new Schema(required(1, "id", Types.IntegerType.get())))
          .add(2, 1000, "part", Transforms.identity())
          .build(true)
          .withDroppedSourceTypes(ImmutableMap.of(2, Types.LongType.get()));

  private static Stream<Arguments> serializersAndSpecs() {
    return TestHelpers.serializers()
        .flatMap(
            serializer ->
                Stream.concat(Arrays.stream(SPECS), Stream.of(DROPPED_SOURCE_SPEC))
                    .map(spec -> Arguments.of(serializer.get()[0], spec)));
  }

  @ParameterizedTest
  @MethodSource("serializersAndSpecs")
  public void transforms(RoundTripSerializer<PartitionSpec> serializer, PartitionSpec spec)
      throws Exception {
    PartitionSpec result = serializer.apply(spec);
    assertThat(result).as("Deserialization should produce equal partition spec").isEqualTo(spec);
    assertThat(result.partitionType()).isEqualTo(spec.partitionType());
  }
}
