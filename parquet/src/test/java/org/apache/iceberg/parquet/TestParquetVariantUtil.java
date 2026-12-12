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
package org.apache.iceberg.parquet;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import java.util.Set;
import org.apache.iceberg.variants.ShreddedObject;
import org.apache.iceberg.variants.ValueArray;
import org.apache.iceberg.variants.VariantMetadata;
import org.apache.iceberg.variants.VariantTestUtil;
import org.apache.iceberg.variants.VariantValue;
import org.apache.iceberg.variants.Variants;
import org.apache.parquet.schema.GroupType;
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName;
import org.apache.parquet.schema.Type;
import org.apache.parquet.schema.Types;
import org.junit.jupiter.api.Test;

class TestParquetVariantUtil {
  private static final VariantMetadata METADATA =
      VariantMetadata.from(
          VariantTestUtil.createMetadata(Set.of("it's", "a.b", "user", "name", "list"), true));

  @Test
  void testShreddedFieldPath() {
    ShreddedObject user = Variants.object(METADATA);
    user.put("name", Variants.of("x"));
    ValueArray list = Variants.array();
    list.add(Variants.of(1));
    GroupType variant =
        variant(
            object("it's", Variants.of(1), "a.b", Variants.of("x"), "user", user, "list", list));

    assertThat(ParquetVariantUtil.shreddedFieldPath(variant, List.of())).isEmpty();
    assertThat(ParquetVariantUtil.shreddedFieldPath(variant, List.of("it's")))
        .containsExactly("typed_value", "it's");
    assertThat(ParquetVariantUtil.shreddedFieldPath(variant, List.of("a.b")))
        .containsExactly("typed_value", "a.b");
    assertThat(ParquetVariantUtil.shreddedFieldPath(variant, List.of("user", "name")))
        .containsExactly("typed_value", "user", "typed_value", "name");
  }

  @Test
  void testPathNotShredded() {
    GroupType variant = variant(object("it's", Variants.of(1), "list", array(Variants.of(1))));

    assertThat(ParquetVariantUtil.shreddedFieldPath(variant, List.of("user"))).isNull();
    assertThat(ParquetVariantUtil.shreddedFieldPath(variant, List.of("it's", "name"))).isNull();
    assertThat(ParquetVariantUtil.shreddedFieldPath(variant, List.of("list", "element"))).isNull();
    assertThat(ParquetVariantUtil.shreddedFieldPath(variant(null), List.of("user"))).isNull();
  }

  private static VariantValue object(Object... namesAndValues) {
    ShreddedObject object = Variants.object(METADATA);
    for (int i = 0; i < namesAndValues.length; i += 2) {
      object.put((String) namesAndValues[i], (VariantValue) namesAndValues[i + 1]);
    }

    return object;
  }

  private static VariantValue array(VariantValue element) {
    ValueArray array = Variants.array();
    array.add(element);
    return array;
  }

  private static GroupType variant(VariantValue example) {
    Types.GroupBuilder<GroupType> builder =
        Types.buildGroup(Type.Repetition.OPTIONAL)
            .required(PrimitiveTypeName.BINARY)
            .named("metadata")
            .optional(PrimitiveTypeName.BINARY)
            .named("value");
    if (example != null) {
      builder.addField(ParquetVariantUtil.toParquetSchema(example));
    }

    return builder.named("var");
  }
}
