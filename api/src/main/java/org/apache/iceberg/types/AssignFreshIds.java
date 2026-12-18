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
package org.apache.iceberg.types;

import java.util.ArrayDeque;
import java.util.Deque;
import java.util.Iterator;
import java.util.List;
import java.util.function.Supplier;
import org.apache.iceberg.Schema;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;

class AssignFreshIds extends TypeUtil.CustomOrderSchemaVisitor<Type> {
  private final Schema visitingSchema;
  private final Schema baseSchema;
  private final TypeUtil.NextID nextId;
  private final Deque<Boolean> forceFreshIds = new ArrayDeque<>();

  AssignFreshIds(TypeUtil.NextID nextId) {
    this.visitingSchema = null;
    this.baseSchema = null;
    this.nextId = nextId;
  }

  /**
   * Replaces the ids in a schema with ids from a base schema, or uses nextId to assign a fresh ids.
   *
   * @param visitingSchema current schema that will have ids replaced (for id to name lookup)
   * @param baseSchema base schema to assign existing ids from
   * @param nextId new id assigner
   */
  AssignFreshIds(Schema visitingSchema, Schema baseSchema, TypeUtil.NextID nextId) {
    this.visitingSchema = visitingSchema;
    this.baseSchema = baseSchema;
    this.nextId = nextId;
  }

  private int idFor(int currentId, Type type) {
    if (forceFreshIds.contains(Boolean.TRUE)) {
      return nextId.get(type);
    }

    String fullName = name(currentId);
    if (baseSchema != null && fullName != null) {
      Types.NestedField baseField = baseSchema.findField(fullName);
      // a file derives its nested field IDs from its own ID, so reusing a base ID is only safe when
      // the base field was already a file and had reserved that block
      if (baseField != null
          && (!type.isFileType() || baseField.type().isFileType())
          && canReuseId(baseField.type(), type)) {
        return baseField.fieldId();
      }
    }

    return nextId.get(type);
  }

  private static boolean canReuseId(Type baseType, Type type) {
    if (baseType.equals(type)) {
      return true;
    }

    if (type.isFileType()) {
      return baseType.isFileType();
    }

    if (baseType.isPrimitiveType() && type.isPrimitiveType()) {
      return TypeUtil.isPromotionAllowed(baseType, type.asPrimitiveType());
    }

    if (baseType.typeId() != type.typeId()) {
      return false;
    }

    if (type.isListType()) {
      return canReuseId(baseType.asListType().elementType(), type.asListType().elementType());
    }

    if (type.isMapType()) {
      return canReuseId(baseType.asMapType().keyType(), type.asMapType().keyType())
          && canReuseId(baseType.asMapType().valueType(), type.asMapType().valueType());
    }

    return type.isStructType();
  }

  private boolean reusedBaseId(int newId, int currentId, Type type) {
    String fullName = name(currentId);
    if (baseSchema == null || fullName == null) {
      return false;
    }

    Types.NestedField baseField = baseSchema.findField(fullName);
    return baseField != null && baseField.fieldId() == newId && canReuseId(baseField.type(), type);
  }

  private String name(int id) {
    if (visitingSchema != null) {
      return visitingSchema.findColumnName(id);
    }

    return null;
  }

  @Override
  public Type schema(Schema schema, Supplier<Type> future) {
    return future.get();
  }

  @Override
  public Type struct(Types.StructType struct, Iterable<Type> futures) {
    List<Types.NestedField> fields = struct.fields();
    int length = struct.fields().size();

    // assign IDs for this struct's fields first
    List<Integer> newIds = Lists.newArrayListWithExpectedSize(length);
    for (int i = 0; i < length; i += 1) {
      Types.NestedField field = fields.get(i);
      newIds.add(idFor(field.fieldId(), field.type()));
    }

    List<Types.NestedField> newFields = Lists.newArrayListWithExpectedSize(length);
    Iterator<Type> types = futures.iterator();
    for (int i = 0; i < length; i += 1) {
      Types.NestedField field = fields.get(i);
      int newId = newIds.get(i);
      Type type;
      forceFreshIds.push(!reusedBaseId(newId, field.fieldId(), field.type()));
      try {
        type = TypeUtil.applyAssignedId(newId, types.next());
      } finally {
        forceFreshIds.pop();
      }
      newFields.add(Types.NestedField.from(field).withId(newId).ofType(type).build());
    }

    return Types.StructType.of(newFields);
  }

  @Override
  public Type field(Types.NestedField field, Supplier<Type> future) {
    return future.get();
  }

  @Override
  public Type list(Types.ListType list, Supplier<Type> future) {
    int newId = idFor(list.elementId(), list.elementType());
    Type elementType;
    forceFreshIds.push(!reusedBaseId(newId, list.elementId(), list.elementType()));
    try {
      elementType = TypeUtil.applyAssignedId(newId, future.get());
    } finally {
      forceFreshIds.pop();
    }
    if (list.isElementOptional()) {
      return Types.ListType.ofOptional(newId, elementType);
    } else {
      return Types.ListType.ofRequired(newId, elementType);
    }
  }

  @Override
  public Type map(Types.MapType map, Supplier<Type> keyFuture, Supplier<Type> valueFuture) {
    int newKeyId = idFor(map.keyId(), map.keyType());
    int newValueId = idFor(map.valueId(), map.valueType());
    Type keyType;
    forceFreshIds.push(!reusedBaseId(newKeyId, map.keyId(), map.keyType()));
    try {
      keyType = TypeUtil.applyAssignedId(newKeyId, keyFuture.get());
    } finally {
      forceFreshIds.pop();
    }
    Type valueType;
    forceFreshIds.push(!reusedBaseId(newValueId, map.valueId(), map.valueType()));
    try {
      valueType = TypeUtil.applyAssignedId(newValueId, valueFuture.get());
    } finally {
      forceFreshIds.pop();
    }
    if (map.isValueOptional()) {
      return Types.MapType.ofOptional(newKeyId, newValueId, keyType, valueType);
    } else {
      return Types.MapType.ofRequired(newKeyId, newValueId, keyType, valueType);
    }
  }

  @Override
  public Type variant(Types.VariantType variant) {
    return variant;
  }

  @Override
  public Type file(Types.FileType file, Iterable<Type> futures) {
    // nested fields are rebuilt from the new id assigned to the field that holds this type
    return file;
  }

  @Override
  public Type primitive(Type.PrimitiveType primitive) {
    return primitive;
  }
}
