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
package org.apache.iceberg.spark;

import java.util.List;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;

/**
 * Restores vector types in a schema converted from Spark.
 *
 * <p>Spark has no vector type, so a vector column arrives as an array and converts to an Iceberg
 * list. When the base schema has a vector at the same name, and the list element converts from the
 * vector's Spark element type, the list is replaced by the base vector. Validation of the write
 * then compares vectors with vectors, and the writer enforces the dimension.
 *
 * <p>Vectors nested in lists or maps are not restored and fail write validation.
 */
class SparkVectorTypes {
  private SparkVectorTypes() {}

  static Types.StructType restore(
      Types.StructType converted, Types.StructType base, boolean caseSensitive) {
    List<Types.NestedField> fields = Lists.newArrayListWithExpectedSize(converted.fields().size());
    boolean changed = false;
    for (Types.NestedField field : converted.fields()) {
      Types.NestedField baseField =
          caseSensitive ? base.field(field.name()) : base.caseInsensitiveField(field.name());
      Type restored =
          baseField != null ? restore(field.type(), baseField.type(), caseSensitive) : field.type();
      if (restored != field.type()) {
        changed = true;
        fields.add(Types.NestedField.from(field).ofType(restored).build());
      } else {
        fields.add(field);
      }
    }

    return changed ? Types.StructType.of(fields) : converted;
  }

  private static Type restore(Type converted, Type base, boolean caseSensitive) {
    if (base.typeId() == Type.TypeID.VECTOR && converted.isListType()) {
      Types.VectorType vector = (Types.VectorType) base;
      return isSparkElement(converted.asListType().elementType(), vector) ? vector : converted;
    } else if (base.isStructType() && converted.isStructType()) {
      return restore(converted.asStructType(), base.asStructType(), caseSensitive);
    }

    return converted;
  }

  /** Whether a list element is what Spark's representation of the vector's elements converts to. */
  private static boolean isSparkElement(Type element, Types.VectorType vector) {
    Type sparkElement =
        SparkSchemaUtil.convert(TypeToSparkType.vectorElementType(vector.elementType()));
    return element.equals(sparkElement);
  }
}
