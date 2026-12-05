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
package org.apache.iceberg.flink;

import org.apache.iceberg.Schema;
import org.apache.iceberg.types.FixupTypes;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.TypeUtil;
import org.apache.iceberg.types.Types;

/** Restores Iceberg UUID types and field metadata after a Flink schema round trip. */
class FlinkFixupTypes extends FixupTypes {
  private final Schema referenceSchema;

  private FlinkFixupTypes(Schema referenceSchema) {
    super(referenceSchema);
    this.referenceSchema = referenceSchema;
  }

  static Schema fixup(Schema schema, Schema referenceSchema) {
    return new Schema(
        TypeUtil.visit(schema, new FlinkFixupTypes(referenceSchema)).asStructType().fields());
  }

  @Override
  public Type struct(Types.StructType struct, Iterable<Type> fieldTypes) {
    // The parent returns either the original struct or a rebuilt struct.
    Types.StructType fixedStruct = super.struct(struct, fieldTypes).asStructType();
    return Types.StructType.of(
        fixedStruct.fields().stream().map(this::restoreFieldMetadata).toList());
  }

  private Types.NestedField restoreFieldMetadata(Types.NestedField field) {
    // FlinkSchemaUtil reassigns field IDs from the reference schema before fixup.
    Types.NestedField referenceField = referenceSchema.findField(field.fieldId());
    Types.NestedField.Builder builder = Types.NestedField.from(field).withDoc(referenceField.doc());
    // Nested types reject non-null default literals.
    if (field.type().isPrimitiveType()
        && TypeUtil.isPromotionAllowed(referenceField.type(), field.type().asPrimitiveType())) {
      builder
          .withInitialDefault(referenceField.initialDefaultLiteral())
          .withWriteDefault(referenceField.writeDefaultLiteral());
    }

    return builder.build();
  }

  @Override
  protected boolean fixupPrimitive(Type.PrimitiveType type, Type source) {
    if (type instanceof Types.FixedType) {
      int length = ((Types.FixedType) type).length();
      return source.typeId() == Type.TypeID.UUID && length == 16;
    }
    return false;
  }
}
