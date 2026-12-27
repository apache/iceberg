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

import static org.apache.iceberg.types.Types.NestedField.optional;
import static org.apache.iceberg.types.Types.NestedField.required;
import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import java.util.stream.Collectors;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;

class TestMetricsUtil {

  @Test
  void readableMetricsSchemaOmitsVectorBounds() {
    Schema schema =
        new Schema(
            required(1, "id", Types.LongType.get()),
            optional(2, "emb", Types.VectorType.of(Types.VectorType.ElementType.FLOAT32, 2)));

    Types.StructType readableMetrics =
        MetricsUtil.readableMetricsSchema(schema, new Schema())
            .findField(MetricsUtil.READABLE_METRICS)
            .type()
            .asStructType();

    assertThat(fieldNames(readableMetrics.field("emb")))
        .doesNotContain("lower_bound", "upper_bound");
    assertThat(fieldNames(readableMetrics.field("id"))).contains("lower_bound", "upper_bound");
  }

  private static List<String> fieldNames(Types.NestedField field) {
    return field.type().asStructType().fields().stream()
        .map(Types.NestedField::name)
        .collect(Collectors.toList());
  }
}
