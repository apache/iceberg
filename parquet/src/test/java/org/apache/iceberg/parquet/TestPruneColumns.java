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
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.apache.iceberg.Schema;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableList;
import org.apache.iceberg.types.EdgeAlgorithm;
import org.apache.iceberg.types.Types.DoubleType;
import org.apache.iceberg.types.Types.GeographyType;
import org.apache.iceberg.types.Types.GeometryType;
import org.apache.iceberg.types.Types.IntegerType;
import org.apache.iceberg.types.Types.ListType;
import org.apache.iceberg.types.Types.LongType;
import org.apache.iceberg.types.Types.MapType;
import org.apache.iceberg.types.Types.NestedField;
import org.apache.iceberg.types.Types.StringType;
import org.apache.iceberg.types.Types.StructType;
import org.apache.iceberg.types.Types.VariantType;
import org.apache.iceberg.variants.Variant;
import org.apache.parquet.column.schema.EdgeInterpolationAlgorithm;
import org.apache.parquet.schema.GroupType;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName;
import org.apache.parquet.schema.Type;
import org.apache.parquet.schema.Types;
import org.junit.jupiter.api.Test;

public class TestPruneColumns {
  @Test
  public void testMapKeyValueName() {
    MessageType fileSchema =
        Types.buildMessage()
            .addField(
                Types.buildGroup(Type.Repetition.OPTIONAL)
                    .addField(
                        Types.buildGroup(Type.Repetition.REPEATED)
                            .addField(
                                Types.primitive(PrimitiveTypeName.BINARY, Type.Repetition.REQUIRED)
                                    .as(LogicalTypeAnnotation.stringType())
                                    .id(2)
                                    .named("key"))
                            .addField(
                                Types.buildGroup(Type.Repetition.OPTIONAL)
                                    .addField(
                                        Types.primitive(
                                                PrimitiveTypeName.DOUBLE, Type.Repetition.REQUIRED)
                                            .id(4)
                                            .named("x"))
                                    .addField(
                                        Types.primitive(
                                                PrimitiveTypeName.DOUBLE, Type.Repetition.REQUIRED)
                                            .id(5)
                                            .named("y"))
                                    .addField(
                                        Types.primitive(
                                                PrimitiveTypeName.DOUBLE, Type.Repetition.REQUIRED)
                                            .id(6)
                                            .named("z"))
                                    .id(3)
                                    .named("value"))
                            .named("custom_key_value_name"))
                    .as(LogicalTypeAnnotation.mapType())
                    .id(1)
                    .named("m"))
            .named("table");

    // project map.value.x and map.value.y
    Schema projection =
        new Schema(
            NestedField.optional(
                1,
                "m",
                MapType.ofOptional(
                    2,
                    3,
                    StringType.get(),
                    StructType.of(
                        NestedField.required(4, "x", DoubleType.get()),
                        NestedField.required(5, "y", DoubleType.get())))));

    MessageType expected =
        Types.buildMessage()
            .addField(
                Types.buildGroup(Type.Repetition.OPTIONAL)
                    .addField(
                        Types.buildGroup(Type.Repetition.REPEATED)
                            .addField(
                                Types.primitive(PrimitiveTypeName.BINARY, Type.Repetition.REQUIRED)
                                    .as(LogicalTypeAnnotation.stringType())
                                    .id(2)
                                    .named("key"))
                            .addField(
                                Types.buildGroup(Type.Repetition.OPTIONAL)
                                    .addField(
                                        Types.primitive(
                                                PrimitiveTypeName.DOUBLE, Type.Repetition.REQUIRED)
                                            .id(4)
                                            .named("x"))
                                    .addField(
                                        Types.primitive(
                                                PrimitiveTypeName.DOUBLE, Type.Repetition.REQUIRED)
                                            .id(5)
                                            .named("y"))
                                    .id(3)
                                    .named("value"))
                            .named("custom_key_value_name"))
                    .as(LogicalTypeAnnotation.mapType())
                    .id(1)
                    .named("m"))
            .named("table");

    MessageType actual = ParquetSchemaUtil.pruneColumns(fileSchema, projection);
    assertThat(actual).as("Pruned schema should not rename repeated struct").isEqualTo(expected);
  }

  @Test
  public void testListElementName() {
    MessageType fileSchema =
        Types.buildMessage()
            .addField(
                Types.buildGroup(Type.Repetition.OPTIONAL)
                    .addField(
                        Types.buildGroup(Type.Repetition.REPEATED)
                            .addField(
                                Types.buildGroup(Type.Repetition.OPTIONAL)
                                    .addField(
                                        Types.primitive(
                                                PrimitiveTypeName.DOUBLE, Type.Repetition.REQUIRED)
                                            .id(4)
                                            .named("x"))
                                    .addField(
                                        Types.primitive(
                                                PrimitiveTypeName.DOUBLE, Type.Repetition.REQUIRED)
                                            .id(5)
                                            .named("y"))
                                    .addField(
                                        Types.primitive(
                                                PrimitiveTypeName.DOUBLE, Type.Repetition.REQUIRED)
                                            .id(6)
                                            .named("z"))
                                    .id(3)
                                    .named("custom_element_name"))
                            .named("custom_repeated_name"))
                    .as(LogicalTypeAnnotation.listType())
                    .id(1)
                    .named("m"))
            .named("table");

    // project map.value.x and map.value.y
    Schema projection =
        new Schema(
            NestedField.optional(
                1,
                "m",
                ListType.ofOptional(
                    3,
                    StructType.of(
                        NestedField.required(4, "x", DoubleType.get()),
                        NestedField.required(5, "y", DoubleType.get())))));

    MessageType expected =
        Types.buildMessage()
            .addField(
                Types.buildGroup(Type.Repetition.OPTIONAL)
                    .addField(
                        Types.buildGroup(Type.Repetition.REPEATED)
                            .addField(
                                Types.buildGroup(Type.Repetition.OPTIONAL)
                                    .addField(
                                        Types.primitive(
                                                PrimitiveTypeName.DOUBLE, Type.Repetition.REQUIRED)
                                            .id(4)
                                            .named("x"))
                                    .addField(
                                        Types.primitive(
                                                PrimitiveTypeName.DOUBLE, Type.Repetition.REQUIRED)
                                            .id(5)
                                            .named("y"))
                                    .id(3)
                                    .named("custom_element_name"))
                            .named("custom_repeated_name"))
                    .as(LogicalTypeAnnotation.listType())
                    .id(1)
                    .named("m"))
            .named("table");

    MessageType actual = ParquetSchemaUtil.pruneColumns(fileSchema, projection);
    assertThat(actual).as("Pruned schema should not rename repeated struct").isEqualTo(expected);
  }

  @Test
  public void testStructElementName() {
    MessageType fileSchema =
        Types.buildMessage()
            .addField(
                Types.primitive(PrimitiveTypeName.DOUBLE, Type.Repetition.REQUIRED)
                    .id(1)
                    .named("id"))
            .addField(
                Types.buildGroup(Type.Repetition.OPTIONAL)
                    .addField(
                        Types.primitive(PrimitiveTypeName.DOUBLE, Type.Repetition.REQUIRED)
                            .id(3)
                            .named("x"))
                    .addField(
                        Types.primitive(PrimitiveTypeName.DOUBLE, Type.Repetition.REQUIRED)
                            .id(4)
                            .named("y"))
                    .addField(
                        Types.primitive(PrimitiveTypeName.DOUBLE, Type.Repetition.REQUIRED)
                            .id(5)
                            .named("z"))
                    .id(2)
                    .named("struct_name_1"))
            .addField(
                Types.buildGroup(Type.Repetition.OPTIONAL)
                    .addField(
                        Types.primitive(PrimitiveTypeName.DOUBLE, Type.Repetition.REQUIRED)
                            .id(7)
                            .named("x"))
                    .addField(
                        Types.primitive(PrimitiveTypeName.DOUBLE, Type.Repetition.REQUIRED)
                            .id(8)
                            .named("y"))
                    .addField(
                        Types.primitive(PrimitiveTypeName.DOUBLE, Type.Repetition.REQUIRED)
                            .id(9)
                            .named("z"))
                    .id(6)
                    .named("struct_name_2"))
            .named("table");

    // project map.value.x and map.value.y
    Schema projection =
        new Schema(
            NestedField.optional(
                2,
                "struct_name_1",
                StructType.of(
                    NestedField.required(4, "y", DoubleType.get()),
                    NestedField.required(5, "z", DoubleType.get()))),
            NestedField.optional(6, "struct_name_2", StructType.of()));

    MessageType expected =
        Types.buildMessage()
            .addField(
                Types.buildGroup(Type.Repetition.OPTIONAL)
                    .addField(
                        Types.primitive(PrimitiveTypeName.DOUBLE, Type.Repetition.REQUIRED)
                            .id(4)
                            .named("y"))
                    .addField(
                        Types.primitive(PrimitiveTypeName.DOUBLE, Type.Repetition.REQUIRED)
                            .id(5)
                            .named("z"))
                    .id(2)
                    .named("struct_name_1"))
            // struct_name_2 projects no fields, so one leaf is kept to show whether it is null
            .addField(
                Types.buildGroup(Type.Repetition.OPTIONAL)
                    .addField(
                        Types.primitive(PrimitiveTypeName.DOUBLE, Type.Repetition.REQUIRED)
                            .id(7)
                            .named("x"))
                    .id(6)
                    .named("struct_name_2"))
            .named("table");

    MessageType actual = ParquetSchemaUtil.pruneColumns(fileSchema, projection);
    assertThat(actual).as("Pruned schema should be matched").isEqualTo(expected);
  }

  @Test
  public void testVariant() {
    MessageType fileSchema =
        Types.buildMessage()
            .addField(
                Types.primitive(PrimitiveTypeName.INT32, Type.Repetition.REQUIRED)
                    .id(1)
                    .named("id"))
            .addField(buildVariantType(2, "variant_1"))
            .addField(buildVariantType(3, "variant_2"))
            .named("table");

    Schema projection =
        new Schema(
            ImmutableList.of(
                NestedField.required(1, "id", IntegerType.get()),
                NestedField.required(2, "variant_1", VariantType.get())));
    MessageType expected =
        Types.buildMessage()
            .addField(
                Types.primitive(PrimitiveTypeName.INT32, Type.Repetition.REQUIRED)
                    .id(1)
                    .named("id"))
            .addField(buildVariantType(2, "variant_1"))
            .named("table");

    MessageType actual = ParquetSchemaUtil.pruneColumns(fileSchema, projection);
    assertThat(actual).as("Pruned schema should be matched").isEqualTo(expected);
  }

  @Test
  public void testNestedVariantDoesNotKeepSibling() {
    Type variant = buildVariantType(3, "data");
    Schema projection =
        new Schema(
            NestedField.optional(
                1, "s", StructType.of(NestedField.required(3, "data", VariantType.get()))));

    MessageType actual = ParquetSchemaUtil.pruneColumns(structWithPad(variant), projection);
    assertThat(actual).isEqualTo(struct(variant));
  }

  @Test
  public void testVariantInListDoesNotKeepSibling() {
    Type list =
        Types.optionalList().element(buildVariantType(4, "element")).id(3).named("variants");
    Schema projection =
        new Schema(
            NestedField.optional(
                1,
                "s",
                StructType.of(
                    NestedField.optional(
                        3, "variants", ListType.ofRequired(4, VariantType.get())))));

    MessageType actual = ParquetSchemaUtil.pruneColumns(structWithPad(list), projection);
    assertThat(actual).isEqualTo(struct(list));
  }

  @Test
  public void testStructVariantInMapDoesNotKeepSibling() {
    Type key = Types.required(PrimitiveTypeName.INT32).id(4).named("key");
    Type variant = buildVariantType(6, "data");
    Type map =
        Types.optionalMap()
            .key(key)
            .value(
                Types.optionalGroup()
                    .addField(Types.optional(PrimitiveTypeName.INT32).id(7).named("inner_pad"))
                    .addField(variant)
                    .id(5)
                    .named("value"))
            .id(3)
            .named("m");
    Type prunedMap =
        Types.optionalMap()
            .key(key)
            .value(Types.optionalGroup().addField(variant).id(5).named("value"))
            .id(3)
            .named("m");
    Schema projection =
        new Schema(
            NestedField.optional(
                1,
                "s",
                StructType.of(
                    NestedField.optional(
                        3,
                        "m",
                        MapType.ofOptional(
                            4,
                            5,
                            IntegerType.get(),
                            StructType.of(NestedField.required(6, "data", VariantType.get())))))));

    MessageType actual = ParquetSchemaUtil.pruneColumns(structWithPad(map), projection);
    assertThat(actual).isEqualTo(struct(prunedMap));
  }

  @Test
  public void testUnprojectedVariantKeepsPresenceColumn() {
    Schema projection =
        new Schema(
            NestedField.optional(
                1, "s", StructType.of(NestedField.optional(9, "added", IntegerType.get()))));

    MessageType actual =
        ParquetSchemaUtil.pruneColumns(structWithPad(buildVariantType(3, "data")), projection);
    assertThat(actual)
        .isEqualTo(struct(Types.optional(PrimitiveTypeName.INT32).id(2).named("pad")));
  }

  @Test
  public void testUnannotatedVariantDoesNotKeepSibling() {
    Type variant = buildUnannotatedVariantType(3, "data");
    Schema projection =
        new Schema(
            NestedField.optional(
                1, "s", StructType.of(NestedField.required(3, "data", VariantType.get()))));

    MessageType actual = ParquetSchemaUtil.pruneColumns(structWithPad(variant), projection);
    assertThat(actual).isEqualTo(struct(variant));
  }

  @Test
  public void testUnannotatedShreddedVariantDoesNotKeepSibling() {
    Type variant =
        Types.optionalGroup()
            .addField(Types.required(PrimitiveTypeName.BINARY).named("metadata"))
            .addField(Types.optional(PrimitiveTypeName.BINARY).named("value"))
            .addField(Types.optional(PrimitiveTypeName.INT32).named("typed_value"))
            .id(3)
            .named("data");
    Schema projection =
        new Schema(
            NestedField.optional(
                1, "s", StructType.of(NestedField.required(3, "data", VariantType.get()))));

    MessageType actual = ParquetSchemaUtil.pruneColumns(structWithPad(variant), projection);
    assertThat(actual).isEqualTo(struct(variant));
  }

  @Test
  public void testUnprojectedUnannotatedVariantKeepsPresenceColumn() {
    Schema projection =
        new Schema(
            NestedField.optional(
                1, "s", StructType.of(NestedField.optional(9, "added", IntegerType.get()))));

    MessageType actual =
        ParquetSchemaUtil.pruneColumns(
            structWithPad(buildUnannotatedVariantType(3, "data")), projection);
    assertThat(actual)
        .isEqualTo(struct(Types.optional(PrimitiveTypeName.INT32).id(2).named("pad")));
  }

  @Test
  public void testLeafWithoutIdIsNotPresenceColumn() {
    Type withoutId = Types.optional(PrimitiveTypeName.INT32).named("no_id");
    Type withId = Types.optional(PrimitiveTypeName.INT32).id(2).named("pad");
    Schema projection =
        new Schema(
            NestedField.optional(
                1, "s", StructType.of(NestedField.optional(9, "added", IntegerType.get()))));

    MessageType actual = ParquetSchemaUtil.pruneColumns(struct(withoutId, withId), projection);
    assertThat(actual).isEqualTo(struct(withId));
  }

  @Test
  public void testAddedFieldKeepsVariantMetadata() {
    Schema projection =
        new Schema(
            NestedField.optional(
                1, "s", StructType.of(NestedField.optional(9, "added", IntegerType.get()))));
    Type metadata = Types.required(PrimitiveTypeName.BINARY).named("metadata");
    Type value = Types.optional(PrimitiveTypeName.BINARY).named("value");
    Type typedValue = Types.optional(PrimitiveTypeName.INT32).named("typed_value");

    GroupType annotated = buildVariantType(3, "data").asGroupType();
    GroupType unannotated = buildUnannotatedVariantType(3, "data").asGroupType();
    for (GroupType variant : ImmutableList.of(annotated, unannotated)) {
      // the variant's fields are matched by name and can be in any order
      for (GroupType file :
          ImmutableList.of(
              variant.withNewFields(value, metadata),
              variant.withNewFields(typedValue, metadata),
              variant.withNewFields(typedValue, value, metadata))) {
        MessageType actual = ParquetSchemaUtil.pruneColumns(struct(file), projection);
        assertThat(actual).isEqualTo(struct(variant.withNewFields(metadata)));
      }
    }
  }

  @Test
  public void testAddedMapValueFieldKeepsKeyAndVariantMetadata() {
    Type sibling = buildVariantType(7, "sibling");
    Schema projection =
        new Schema(
            NestedField.optional(
                1,
                "s",
                StructType.of(
                    mapWithAddedValueField(),
                    NestedField.optional(7, "sibling", VariantType.get()))));

    // the map reader reads the key by position, so the key does not need an id
    for (Type key :
        ImmutableList.of(
            Types.required(PrimitiveTypeName.INT32).id(4).named("key"),
            Types.required(PrimitiveTypeName.INT32).named("key"))) {
      GroupType variant = buildVariantType(6, "data").asGroupType();
      Type metadataOnly = variant.withNewFields(variant.getType("metadata"));
      MessageType actual =
          ParquetSchemaUtil.pruneColumns(
              struct(
                  Types.optional(PrimitiveTypeName.INT32).id(2).named("pad"),
                  mapOfStruct(key, variant),
                  sibling),
              projection);
      assertThat(actual).isEqualTo(struct(mapOfStruct(key, metadataOnly), sibling));
    }
  }

  @Test
  public void testMapKeyIsPresenceColumn() {
    // the only leaf with an id is in the key, so the map is kept for it
    Type key =
        Types.requiredGroup()
            .addField(Types.optional(PrimitiveTypeName.INT32).id(8).named("k"))
            .id(4)
            .named("key");
    MessageType fileSchema = struct(mapOfStruct(key, buildVariantType(6, "data")));
    Schema projection =
        new Schema(
            NestedField.optional(
                1, "s", StructType.of(NestedField.optional(9, "added", IntegerType.get()))));

    MessageType actual = ParquetSchemaUtil.pruneColumns(fileSchema, projection);
    assertThat(actual).isEqualTo(fileSchema);
  }

  @Test
  public void testUnprojectedStructAndMapAreDropped() {
    Type projected = Types.optional(PrimitiveTypeName.INT32).id(2).named("x");
    Type unprojectedStruct =
        Types.optionalGroup()
            .addField(Types.optional(PrimitiveTypeName.INT32).id(8).named("y"))
            .id(7)
            .named("unprojected");
    Type unprojectedMap =
        mapOfStruct(
            Types.required(PrimitiveTypeName.INT32).id(4).named("key"),
            buildVariantType(6, "data"));
    Schema projection =
        new Schema(
            NestedField.optional(
                1, "s", StructType.of(NestedField.optional(2, "x", IntegerType.get()))));

    MessageType actual =
        ParquetSchemaUtil.pruneColumns(
            struct(projected, unprojectedStruct, unprojectedMap), projection);
    assertThat(actual).isEqualTo(struct(projected));
  }

  @Test
  public void testNestedPresenceColumnDoesNotKeepSibling() {
    Type inner =
        Types.optionalGroup()
            .addField(Types.optional(PrimitiveTypeName.INT32).id(4).named("x"))
            .id(3)
            .named("inner");
    Schema projection =
        new Schema(
            NestedField.optional(
                1,
                "s",
                StructType.of(
                    NestedField.optional(
                        3,
                        "inner",
                        StructType.of(NestedField.optional(9, "added", IntegerType.get()))))));

    MessageType actual = ParquetSchemaUtil.pruneColumns(structWithPad(inner), projection);
    assertThat(actual).isEqualTo(struct(inner));
  }

  @Test
  public void testLeafInGroupWithoutIdKeepsPresenceColumn() {
    // the readers match a field by its id, so they do not read the leaves under these groups
    Type list = Types.optionalList().element(buildVariantType(4, "element")).named("list");
    NestedField listField =
        NestedField.optional(3, "list", ListType.ofOptional(4, VariantType.get()));
    Type inner =
        Types.optionalGroup()
            .addField(Types.optional(PrimitiveTypeName.INT32).id(4).named("x"))
            .named("inner");
    NestedField innerField =
        NestedField.optional(
            3, "inner", StructType.of(NestedField.optional(4, "x", IntegerType.get())));

    Schema listProjection = new Schema(NestedField.optional(1, "s", StructType.of(listField)));
    assertThat(ParquetSchemaUtil.pruneColumns(structWithPad(list), listProjection))
        .isEqualTo(structWithPad(list));

    Schema innerProjection = new Schema(NestedField.optional(1, "s", StructType.of(innerField)));
    assertThat(ParquetSchemaUtil.pruneColumns(structWithPad(inner), innerProjection))
        .isEqualTo(structWithPad(inner));
  }

  @Test
  public void testMapValueWithoutIdDoesNotKeepSibling() {
    Type map =
        Types.optionalMap()
            .key(Types.required(PrimitiveTypeName.INT32).id(4).named("key"))
            .value(Types.optional(PrimitiveTypeName.INT32).named("value"))
            .id(3)
            .named("m");
    Schema projection =
        new Schema(
            NestedField.optional(
                1,
                "s",
                StructType.of(
                    NestedField.optional(
                        3, "m", MapType.ofOptional(4, 5, IntegerType.get(), IntegerType.get())))));

    MessageType actual = ParquetSchemaUtil.pruneColumns(structWithPad(map), projection);
    assertThat(actual).isEqualTo(struct(map));
  }

  @Test
  public void testPresenceColumnPrefersLeafWithId() {
    Type list =
        Types.optionalList()
            .element(Types.optional(PrimitiveTypeName.INT32).id(5).named("element"))
            .id(4)
            .named("l");
    Schema projection =
        new Schema(
            NestedField.optional(
                1, "s", StructType.of(NestedField.optional(9, "added", IntegerType.get()))));

    MessageType actual =
        ParquetSchemaUtil.pruneColumns(struct(buildVariantType(3, "data"), list), projection);
    assertThat(actual).isEqualTo(struct(list));
  }

  @Test
  public void testMetadataWithoutVariantIdIsNotPresenceColumn() {
    Type metadata = Types.optional(PrimitiveTypeName.BINARY).named("metadata");
    Type value = Types.optional(PrimitiveTypeName.BINARY).named("value");
    Type groupWithId = Types.optionalGroup().addField(metadata).id(3).named("inner");
    Type variantWithoutId = Types.optionalGroup().addField(metadata).addField(value).named("inner");
    ImmutableList<NestedField> expected =
        ImmutableList.of(NestedField.optional(9, "added", IntegerType.get()));

    for (MessageType fileSchema :
        ImmutableList.of(struct(metadata, value), struct(groupWithId), struct(variantWithoutId))) {
      assertThat(ParquetSchemaUtil.presenceColumn(fileSchema, new String[] {"s"}, expected))
          .isNull();
    }
  }

  private static NestedField mapWithAddedValueField() {
    return NestedField.optional(
        3,
        "m",
        MapType.ofOptional(
            4,
            5,
            IntegerType.get(),
            StructType.of(NestedField.optional(9, "added", IntegerType.get()))));
  }

  private static Type mapOfStruct(Type key, Type valueField) {
    return Types.optionalMap()
        .key(key)
        .value(Types.optionalGroup().addField(valueField).id(5).named("value"))
        .id(3)
        .named("m");
  }

  private static Type buildUnannotatedVariantType(int id, String name) {
    return Types.optionalGroup()
        .addField(Types.required(PrimitiveTypeName.BINARY).named("metadata"))
        .addField(Types.required(PrimitiveTypeName.BINARY).named("value"))
        .id(id)
        .named(name);
  }

  private static MessageType structWithPad(Type field) {
    return struct(Types.optional(PrimitiveTypeName.INT32).id(2).named("pad"), field);
  }

  private static MessageType struct(Type... fields) {
    return Types.buildMessage()
        .addField(Types.optionalGroup().addFields(fields).id(1).named("s"))
        .named("table");
  }

  private static MessageType deepNestedFileSchema() {
    return Types.buildMessage()
        .addField(
            Types.primitive(PrimitiveTypeName.INT64, Type.Repetition.REQUIRED).id(1).named("id"))
        .addField(
            Types.buildGroup(Type.Repetition.REQUIRED)
                .addField(
                    Types.primitive(PrimitiveTypeName.BINARY, Type.Repetition.REQUIRED)
                        .as(LogicalTypeAnnotation.stringType())
                        .id(3)
                        .named("own"))
                .addField(
                    Types.buildGroup(Type.Repetition.REQUIRED)
                        .addField(
                            Types.primitive(PrimitiveTypeName.BINARY, Type.Repetition.REQUIRED)
                                .as(LogicalTypeAnnotation.stringType())
                                .id(5)
                                .named("x"))
                        .addField(
                            Types.buildGroup(Type.Repetition.REQUIRED)
                                .addField(
                                    Types.primitive(
                                            PrimitiveTypeName.INT64, Type.Repetition.REQUIRED)
                                        .id(7)
                                        .named("leaf"))
                                .addField(
                                    Types.primitive(
                                            PrimitiveTypeName.BINARY, Type.Repetition.REQUIRED)
                                        .as(LogicalTypeAnnotation.stringType())
                                        .id(8)
                                        .named("big"))
                                .id(6)
                                .named("l3"))
                        .id(4)
                        .named("l2"))
                .id(2)
                .named("l1"))
        .named("table");
  }

  @Test
  public void testDeeplyNestedStructProjection() {
    MessageType fileSchema = deepNestedFileSchema();

    // project the deepest leaf only: intermediate structs must not widen back to their full type
    Schema leafProjection =
        new Schema(
            NestedField.required(
                2,
                "l1",
                StructType.of(
                    NestedField.required(
                        4,
                        "l2",
                        StructType.of(
                            NestedField.required(
                                6,
                                "l3",
                                StructType.of(
                                    NestedField.required(7, "leaf", LongType.get()))))))));

    MessageType leafExpected =
        Types.buildMessage()
            .addField(
                Types.buildGroup(Type.Repetition.REQUIRED)
                    .addField(
                        Types.buildGroup(Type.Repetition.REQUIRED)
                            .addField(
                                Types.buildGroup(Type.Repetition.REQUIRED)
                                    .addField(
                                        Types.primitive(
                                                PrimitiveTypeName.INT64, Type.Repetition.REQUIRED)
                                            .id(7)
                                            .named("leaf"))
                                    .id(6)
                                    .named("l3"))
                            .id(4)
                            .named("l2"))
                    .id(2)
                    .named("l1"))
            .named("table");

    MessageType leafActual = ParquetSchemaUtil.pruneColumns(fileSchema, leafProjection);
    assertThat(leafActual)
        .as("Deep projection should not widen intermediate structs")
        .isEqualTo(leafExpected);
  }

  @Test
  public void testDeeplyNestedStructWhole() {
    MessageType fileSchema = deepNestedFileSchema();

    // project a nested struct itself: the whole struct is still read
    Schema structProjection =
        new Schema(
            NestedField.required(
                2,
                "l1",
                StructType.of(
                    NestedField.required(
                        4,
                        "l2",
                        StructType.of(
                            NestedField.required(
                                6,
                                "l3",
                                StructType.of(
                                    NestedField.required(7, "leaf", LongType.get()),
                                    NestedField.required(8, "big", StringType.get()))),
                            NestedField.required(5, "x", StringType.get()))))));

    MessageType structExpected =
        Types.buildMessage()
            .addField(
                Types.buildGroup(Type.Repetition.REQUIRED)
                    .addField(
                        Types.buildGroup(Type.Repetition.REQUIRED)
                            .addField(
                                Types.primitive(PrimitiveTypeName.BINARY, Type.Repetition.REQUIRED)
                                    .as(LogicalTypeAnnotation.stringType())
                                    .id(5)
                                    .named("x"))
                            .addField(
                                Types.buildGroup(Type.Repetition.REQUIRED)
                                    .addField(
                                        Types.primitive(
                                                PrimitiveTypeName.INT64, Type.Repetition.REQUIRED)
                                            .id(7)
                                            .named("leaf"))
                                    .addField(
                                        Types.primitive(
                                                PrimitiveTypeName.BINARY, Type.Repetition.REQUIRED)
                                            .as(LogicalTypeAnnotation.stringType())
                                            .id(8)
                                            .named("big"))
                                    .id(6)
                                    .named("l3"))
                            .id(4)
                            .named("l2"))
                    .id(2)
                    .named("l1"))
            .named("table");

    MessageType structActual = ParquetSchemaUtil.pruneColumns(fileSchema, structProjection);
    assertThat(structActual)
        .as("Projecting a nested struct keeps the whole struct")
        .isEqualTo(structExpected);
  }

  @Test
  public void testDeeplyNestedStructMixed() {
    MessageType fileSchema = deepNestedFileSchema();

    // project two leaves from different branches: both are kept, siblings are dropped
    Schema mixedProjection =
        new Schema(
            NestedField.required(
                2,
                "l1",
                StructType.of(
                    NestedField.required(3, "own", StringType.get()),
                    NestedField.required(
                        4,
                        "l2",
                        StructType.of(
                            NestedField.required(
                                6,
                                "l3",
                                StructType.of(
                                    NestedField.required(7, "leaf", LongType.get()))))))));

    MessageType mixedExpected =
        Types.buildMessage()
            .addField(
                Types.buildGroup(Type.Repetition.REQUIRED)
                    .addField(
                        Types.primitive(PrimitiveTypeName.BINARY, Type.Repetition.REQUIRED)
                            .as(LogicalTypeAnnotation.stringType())
                            .id(3)
                            .named("own"))
                    .addField(
                        Types.buildGroup(Type.Repetition.REQUIRED)
                            .addField(
                                Types.buildGroup(Type.Repetition.REQUIRED)
                                    .addField(
                                        Types.primitive(
                                                PrimitiveTypeName.INT64, Type.Repetition.REQUIRED)
                                            .id(7)
                                            .named("leaf"))
                                    .id(6)
                                    .named("l3"))
                            .id(4)
                            .named("l2"))
                    .id(2)
                    .named("l1"))
            .named("table");

    MessageType mixedActual = ParquetSchemaUtil.pruneColumns(fileSchema, mixedProjection);
    assertThat(mixedActual)
        .as("Mixed projection keeps only the selected leaves")
        .isEqualTo(mixedExpected);
  }

  @Test
  public void testDeeplyNestedStructPartiallyProjectedBeforeFullyProjected() {
    // a fully projected sibling (name) must not undo pruning of an earlier sibling (contact)
    MessageType fileSchema =
        Types.buildMessage()
            .addField(
                Types.buildGroup(Type.Repetition.REQUIRED)
                    .addField(
                        Types.buildGroup(Type.Repetition.REQUIRED)
                            .addField(
                                Types.primitive(PrimitiveTypeName.BINARY, Type.Repetition.REQUIRED)
                                    .as(LogicalTypeAnnotation.stringType())
                                    .id(3)
                                    .named("email"))
                            .addField(
                                Types.primitive(PrimitiveTypeName.BINARY, Type.Repetition.REQUIRED)
                                    .as(LogicalTypeAnnotation.stringType())
                                    .id(4)
                                    .named("phone"))
                            .id(2)
                            .named("contact"))
                    .addField(
                        Types.buildGroup(Type.Repetition.REQUIRED)
                            .addField(
                                Types.primitive(PrimitiveTypeName.BINARY, Type.Repetition.REQUIRED)
                                    .as(LogicalTypeAnnotation.stringType())
                                    .id(6)
                                    .named("first"))
                            .addField(
                                Types.primitive(PrimitiveTypeName.BINARY, Type.Repetition.REQUIRED)
                                    .as(LogicalTypeAnnotation.stringType())
                                    .id(7)
                                    .named("last"))
                            .id(5)
                            .named("name"))
                    .id(1)
                    .named("event"))
            .named("table");

    Schema projection =
        new Schema(
            NestedField.required(
                1,
                "event",
                StructType.of(
                    NestedField.required(
                        2,
                        "contact",
                        StructType.of(NestedField.required(3, "email", StringType.get()))),
                    NestedField.required(
                        5,
                        "name",
                        StructType.of(
                            NestedField.required(6, "first", StringType.get()),
                            NestedField.required(7, "last", StringType.get()))))));

    MessageType expected =
        Types.buildMessage()
            .addField(
                Types.buildGroup(Type.Repetition.REQUIRED)
                    .addField(
                        Types.buildGroup(Type.Repetition.REQUIRED)
                            .addField(
                                Types.primitive(PrimitiveTypeName.BINARY, Type.Repetition.REQUIRED)
                                    .as(LogicalTypeAnnotation.stringType())
                                    .id(3)
                                    .named("email"))
                            .id(2)
                            .named("contact"))
                    .addField(
                        Types.buildGroup(Type.Repetition.REQUIRED)
                            .addField(
                                Types.primitive(PrimitiveTypeName.BINARY, Type.Repetition.REQUIRED)
                                    .as(LogicalTypeAnnotation.stringType())
                                    .id(6)
                                    .named("first"))
                            .addField(
                                Types.primitive(PrimitiveTypeName.BINARY, Type.Repetition.REQUIRED)
                                    .as(LogicalTypeAnnotation.stringType())
                                    .id(7)
                                    .named("last"))
                            .id(5)
                            .named("name"))
                    .id(1)
                    .named("event"))
            .named("table");

    MessageType actual = ParquetSchemaUtil.pruneColumns(fileSchema, projection);
    assertThat(actual)
        .as("Inner pruning of an earlier sibling must survive a fully-projected later sibling")
        .isEqualTo(expected);
  }

  @Test
  public void testDeeplyNestedStructInsideList() {
    Schema schema =
        new Schema(
            NestedField.optional(
                1,
                "events",
                ListType.ofOptional(
                    2,
                    StructType.of(
                        NestedField.optional(3, "id", LongType.get()),
                        NestedField.optional(
                            4,
                            "payload",
                            StructType.of(
                                NestedField.optional(5, "a", StringType.get()),
                                NestedField.optional(6, "b", StringType.get())))))));
    MessageType fileSchema = ParquetSchemaUtil.convert(schema, "table");

    // project events.payload.a: the element's id and payload.b are dropped
    Schema projection =
        new Schema(
            NestedField.optional(
                1,
                "events",
                ListType.ofOptional(
                    2,
                    StructType.of(
                        NestedField.optional(
                            4,
                            "payload",
                            StructType.of(NestedField.optional(5, "a", StringType.get())))))));
    MessageType expected = ParquetSchemaUtil.convert(projection, "table");

    MessageType actual = ParquetSchemaUtil.pruneColumns(fileSchema, projection);
    assertThat(actual).as("List element must prune to the projected subtree").isEqualTo(expected);

    // projecting the list itself keeps the whole element
    MessageType wholeActual = ParquetSchemaUtil.pruneColumns(fileSchema, schema);
    assertThat(wholeActual).as("Whole-list projection is unchanged").isEqualTo(fileSchema);
  }

  @Test
  public void testNestedStructInsideMap() {
    Schema schema =
        new Schema(
            NestedField.optional(
                1,
                "m",
                MapType.ofOptional(
                    2,
                    3,
                    StringType.get(),
                    StructType.of(
                        NestedField.optional(4, "va", StringType.get()),
                        NestedField.optional(5, "vb", StringType.get())))));
    MessageType fileSchema = ParquetSchemaUtil.convert(schema, "table");

    // project value.va inside the map value: value.vb must be dropped
    Schema projection =
        new Schema(
            NestedField.optional(
                1,
                "m",
                MapType.ofOptional(
                    2,
                    3,
                    StringType.get(),
                    StructType.of(NestedField.optional(4, "va", StringType.get())))));
    MessageType expected = ParquetSchemaUtil.convert(projection, "table");

    MessageType actual = ParquetSchemaUtil.pruneColumns(fileSchema, projection);
    assertThat(actual).as("Map value must prune to the projected subtree").isEqualTo(expected);

    // projecting the map itself keeps the whole value
    MessageType wholeActual = ParquetSchemaUtil.pruneColumns(fileSchema, schema);
    assertThat(wholeActual).as("Whole-map projection is unchanged").isEqualTo(fileSchema);
  }

  @Test
  public void acceptsMatchingGeospatialParameters() {
    MessageType fileSchema =
        Types.buildMessage()
            .optional(PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.geometryType(null))
            .id(1)
            .named("geom_default")
            .optional(PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.geometryType("EPSG:3857"))
            .id(2)
            .named("geom_projected")
            .optional(PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.geographyType(null, null))
            .id(3)
            .named("geog_default")
            .optional(PrimitiveTypeName.BINARY)
            .as(
                LogicalTypeAnnotation.geographyType(
                    "EPSG:4326", EdgeInterpolationAlgorithm.ANDOYER))
            .id(4)
            .named("geog_custom")
            .named("table");

    Schema projection =
        new Schema(
            NestedField.optional(1, "geom_default", GeometryType.crs84()),
            NestedField.optional(2, "geom_projected", GeometryType.of("epsg:3857")),
            NestedField.optional(3, "geog_default", GeographyType.crs84()),
            NestedField.optional(
                4, "geog_custom", GeographyType.of("epsg:4326", EdgeAlgorithm.ANDOYER)));

    assertThat(ParquetSchemaUtil.pruneColumns(fileSchema, projection)).isEqualTo(fileSchema);
  }

  @Test
  public void rejectsGeometryCrsMismatch() {
    MessageType fileSchema =
        Types.buildMessage()
            .optional(PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.geometryType("EPSG:3857"))
            .id(1)
            .named("geom")
            .named("table");
    Schema projection = new Schema(NestedField.optional(1, "geom", GeometryType.crs84()));

    assertThatThrownBy(() -> ParquetSchemaUtil.pruneColumns(fileSchema, projection))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("Cannot read Parquet type")
        .hasMessageContaining("field geom")
        .hasMessageContaining("geometry(OGC:CRS84)");
  }

  @Test
  public void rejectsGeometryCrsMismatchWithoutIds() {
    MessageType fileSchema =
        Types.buildMessage()
            .optional(PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.geometryType("EPSG:3857"))
            .named("geom")
            .named("table");
    Schema projection = new Schema(NestedField.optional(1, "geom", GeometryType.crs84()));

    assertThatThrownBy(() -> ParquetSchemaUtil.pruneColumnsFallback(fileSchema, projection))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("Cannot read Parquet type")
        .hasMessageContaining("field geom")
        .hasMessageContaining("geometry(OGC:CRS84)");
  }

  @Test
  public void rejectsProjectedNestedStructGeometryCrsMismatchWithoutIds() {
    MessageType fileSchema =
        Types.buildMessage()
            .addField(
                Types.buildGroup(Type.Repetition.OPTIONAL)
                    .optional(PrimitiveTypeName.BINARY)
                    .as(LogicalTypeAnnotation.geometryType(null))
                    .named("other_geom")
                    .optional(PrimitiveTypeName.BINARY)
                    .as(LogicalTypeAnnotation.geometryType("EPSG:3857"))
                    .named("geom")
                    .named("location"))
            .named("table");
    Schema projection =
        new Schema(
            NestedField.optional(
                1,
                "location",
                StructType.of(NestedField.optional(3, "geom", GeometryType.crs84()))));

    assertThatThrownBy(() -> ParquetSchemaUtil.pruneColumnsFallback(fileSchema, projection))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("Cannot read Parquet type")
        .hasMessageContaining("field location.geom")
        .hasMessageContaining("geometry(OGC:CRS84)");
  }

  @Test
  public void acceptsProjectedNestedStructGeometryParametersWithoutIds() {
    MessageType fileSchema =
        Types.buildMessage()
            .addField(
                Types.buildGroup(Type.Repetition.OPTIONAL)
                    .optional(PrimitiveTypeName.BINARY)
                    .as(LogicalTypeAnnotation.geometryType("EPSG:3857"))
                    .named("other_geom")
                    .optional(PrimitiveTypeName.BINARY)
                    .as(LogicalTypeAnnotation.geometryType(null))
                    .named("geom")
                    .named("location"))
            .named("table");
    Schema projection =
        new Schema(
            NestedField.optional(
                1,
                "location",
                StructType.of(NestedField.optional(3, "geom", GeometryType.crs84()))));

    assertThat(ParquetSchemaUtil.pruneColumnsFallback(fileSchema, projection)).isNotNull();
  }

  @Test
  public void rejectsListElementGeometryCrsMismatchWithoutIds() {
    MessageType fileSchema =
        Types.buildMessage()
            .addField(
                Types.buildGroup(Type.Repetition.OPTIONAL)
                    .addField(
                        Types.buildGroup(Type.Repetition.REPEATED)
                            .optional(PrimitiveTypeName.BINARY)
                            .as(LogicalTypeAnnotation.geometryType("EPSG:3857"))
                            .named("element")
                            .named("list"))
                    .as(LogicalTypeAnnotation.listType())
                    .named("locations"))
            .named("table");
    Schema projection =
        new Schema(
            NestedField.optional(1, "locations", ListType.ofOptional(2, GeometryType.crs84())));

    assertThatThrownBy(() -> ParquetSchemaUtil.pruneColumnsFallback(fileSchema, projection))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("Cannot read Parquet type")
        .hasMessageContaining("field locations.list.element")
        .hasMessageContaining("geometry(OGC:CRS84)");
  }

  @Test
  public void rejectsMapValueGeometryCrsMismatchWithoutIds() {
    MessageType fileSchema =
        Types.buildMessage()
            .addField(
                Types.buildGroup(Type.Repetition.OPTIONAL)
                    .addField(
                        Types.buildGroup(Type.Repetition.REPEATED)
                            .required(PrimitiveTypeName.BINARY)
                            .as(LogicalTypeAnnotation.stringType())
                            .named("key")
                            .optional(PrimitiveTypeName.BINARY)
                            .as(LogicalTypeAnnotation.geometryType("EPSG:3857"))
                            .named("value")
                            .named("key_value"))
                    .as(LogicalTypeAnnotation.mapType())
                    .named("locations"))
            .named("table");
    Schema projection =
        new Schema(
            NestedField.optional(
                1, "locations", MapType.ofOptional(2, 3, StringType.get(), GeometryType.crs84())));

    assertThatThrownBy(() -> ParquetSchemaUtil.pruneColumnsFallback(fileSchema, projection))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("Cannot read Parquet type")
        .hasMessageContaining("field locations.key_value.value")
        .hasMessageContaining("geometry(OGC:CRS84)");
  }

  @Test
  public void rejectsGeographyCrsMismatch() {
    MessageType fileSchema =
        Types.buildMessage()
            .optional(PrimitiveTypeName.BINARY)
            .as(
                LogicalTypeAnnotation.geographyType(
                    "EPSG:4326", EdgeInterpolationAlgorithm.SPHERICAL))
            .id(1)
            .named("geog")
            .named("table");
    Schema projection = new Schema(NestedField.optional(1, "geog", GeographyType.crs84()));

    assertThatThrownBy(() -> ParquetSchemaUtil.pruneColumns(fileSchema, projection))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("Cannot read Parquet type")
        .hasMessageContaining("geography(OGC:CRS84, spherical)");
  }

  @Test
  public void rejectsGeographyAlgorithmMismatch() {
    MessageType fileSchema =
        Types.buildMessage()
            .optional(PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.geographyType("OGC:CRS84", EdgeInterpolationAlgorithm.KARNEY))
            .id(1)
            .named("geog")
            .named("table");
    Schema projection = new Schema(NestedField.optional(1, "geog", GeographyType.crs84()));

    assertThatThrownBy(() -> ParquetSchemaUtil.pruneColumns(fileSchema, projection))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("Cannot read Parquet type")
        .hasMessageContaining("KARNEY")
        .hasMessageContaining("geography(OGC:CRS84, spherical)");
  }

  private static Type buildVariantType(int id, String name) {
    return Types.buildGroup(Type.Repetition.OPTIONAL)
        .as(LogicalTypeAnnotation.variantType(Variant.VARIANT_SPEC_VERSION))
        .addField(
            Types.primitive(PrimitiveTypeName.BINARY, Type.Repetition.REQUIRED).named("metadata"))
        .addField(
            Types.primitive(PrimitiveTypeName.BINARY, Type.Repetition.REQUIRED).named("value"))
        .id(id)
        .named(name);
  }
}
