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
package org.apache.iceberg.arrow.vectorized;

import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.stream.IntStream;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.iceberg.Schema;
import org.apache.iceberg.arrow.ArrowAllocation;
import org.apache.iceberg.arrow.vectorized.VectorizedArrowReader.ConstantVectorReader;
import org.apache.iceberg.parquet.ParquetSchemaUtil;
import org.apache.iceberg.parquet.ParquetValueReader;
import org.apache.iceberg.parquet.ParquetValueReaders;
import org.apache.iceberg.parquet.ParquetVariantVisitor;
import org.apache.iceberg.parquet.TypeWithSchemaVisitor;
import org.apache.iceberg.parquet.VariantReaderBuilder;
import org.apache.iceberg.parquet.VectorizedReader;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableList;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.variants.Variant;
import org.apache.parquet.column.ColumnDescriptor;
import org.apache.parquet.schema.GroupType;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.PrimitiveType;
import org.apache.parquet.schema.Type;

public class VectorizedReaderBuilder extends TypeWithSchemaVisitor<VectorizedReader<?>> {
  private static final String TYPED_VALUE = "typed_value";

  private final MessageType parquetSchema;
  private final Schema icebergSchema;
  private final BufferAllocator rootAllocator;
  private final Map<Integer, ?> idToConstant;
  private final boolean setArrowValidityVector;
  private final Function<List<VectorizedReader<?>>, VectorizedReader<?>> readerFactory;
  private final BiFunction<org.apache.iceberg.types.Type, Object, Object> convert;

  public VectorizedReaderBuilder(
      Schema expectedSchema,
      MessageType parquetSchema,
      boolean setArrowValidityVector,
      Map<Integer, ?> idToConstant,
      Function<List<VectorizedReader<?>>, VectorizedReader<?>> readerFactory) {
    this(
        expectedSchema,
        parquetSchema,
        setArrowValidityVector,
        idToConstant,
        readerFactory,
        (type, value) -> value);
  }

  protected VectorizedReaderBuilder(
      Schema expectedSchema,
      MessageType parquetSchema,
      boolean setArrowValidityVector,
      Map<Integer, ?> idToConstant,
      Function<List<VectorizedReader<?>>, VectorizedReader<?>> readerFactory,
      BiFunction<org.apache.iceberg.types.Type, Object, Object> convert) {
    this(
        expectedSchema,
        parquetSchema,
        setArrowValidityVector,
        idToConstant,
        readerFactory,
        convert,
        ArrowAllocation.rootAllocator());
  }

  protected VectorizedReaderBuilder(
      Schema expectedSchema,
      MessageType parquetSchema,
      boolean setArrowValidityVector,
      Map<Integer, ?> idToConstant,
      Function<List<VectorizedReader<?>>, VectorizedReader<?>> readerFactory,
      BiFunction<org.apache.iceberg.types.Type, Object, Object> convert,
      BufferAllocator bufferAllocator) {
    this.parquetSchema = parquetSchema;
    this.icebergSchema = expectedSchema;
    this.rootAllocator =
        bufferAllocator.newChildAllocator("VectorizedReadBuilder", 0, Long.MAX_VALUE);
    this.setArrowValidityVector = setArrowValidityVector;
    this.idToConstant = idToConstant;
    this.readerFactory = readerFactory;
    this.convert = convert;
  }

  @Override
  public VectorizedReader<?> message(
      Types.StructType expected, MessageType message, List<VectorizedReader<?>> fieldReaders) {
    List<Types.NestedField> icebergFields =
        expected != null ? expected.fields() : ImmutableList.of();
    return vectorizedReader(
        reorderFields(icebergFields, message.asGroupType().getFields(), fieldReaders));
  }

  private List<VectorizedReader<?>> reorderFields(
      List<Types.NestedField> expectedFields,
      List<Type> parquetFields,
      List<VectorizedReader<?>> fieldReaders) {
    Map<Integer, VectorizedReader<?>> readersById = Maps.newHashMap();
    IntStream.range(0, parquetFields.size())
        .filter(pos -> parquetFields.get(pos).getId() != null)
        .forEach(
            pos ->
                readersById.put(parquetFields.get(pos).getId().intValue(), fieldReaders.get(pos)));

    List<VectorizedReader<?>> reordered = Lists.newArrayListWithExpectedSize(expectedFields.size());
    for (Types.NestedField field : expectedFields) {
      VectorizedReader<?> reader =
          VectorizedArrowReader.replaceWithMetadataReader(
              field, readersById.get(field.fieldId()), idToConstant, setArrowValidityVector);
      reordered.add(defaultReader(field, reader));
    }

    return reordered;
  }

  private VectorizedReader<?> defaultReader(Types.NestedField field, VectorizedReader<?> reader) {
    if (reader != null) {
      return reader;
    } else if (field.initialDefault() != null) {
      return constantReader(field, convert.apply(field.type(), field.initialDefault()));
    } else if (field.isOptional()) {
      return VectorizedArrowReader.nulls();
    }

    throw new IllegalArgumentException(String.format("Missing required field: %s", field.name()));
  }

  private <T> ConstantVectorReader<T> constantReader(Types.NestedField field, T constant) {
    return new ConstantVectorReader<>(field, constant);
  }

  protected VectorizedReader<?> vectorizedReader(List<VectorizedReader<?>> reorderedFields) {
    return readerFactory.apply(reorderedFields);
  }

  /**
   * Returns whether projected structs are read by a vectorized struct reader. Engines that return
   * true must handle {@link VectorHolder.StructVectorHolder}.
   */
  protected boolean supportsStructs() {
    return false;
  }

  /**
   * Returns whether shredded variants are read by a vectorized reader instead of row by row.
   * Engines that return true must handle a dictionary-encoded metadata holder in {@link
   * VectorHolder.VariantVectorHolder}, as for unshredded variants.
   */
  protected boolean supportsShreddedVariants() {
    return false;
  }

  @Override
  public VectorizedReader<?> struct(
      Types.StructType expected, GroupType groupType, List<VectorizedReader<?>> fieldReaders) {
    if (expected == null) {
      return null;
    }

    if (!supportsStructs()) {
      throw new UnsupportedOperationException(
          "Vectorized reads are not supported yet for struct fields");
    }

    // structs inside lists and maps are not read vectorized, like primitive()
    if (parquetSchema.getMaxRepetitionLevel(currentPath()) > 0) {
      return null;
    }

    if (groupType.getId() == null) {
      return null;
    }

    Types.NestedField structField = icebergSchema.findField(groupType.getId().intValue());
    if (structField == null) {
      return null;
    }

    checkFieldsHaveReaders(expected, groupType, fieldReaders);

    List<VectorizedReader<?>> reorderedFields =
        reorderFields(expected.fields(), groupType.getFields(), fieldReaders);

    int structDefinitionLevel = parquetSchema.getMaxDefinitionLevel(currentPath());

    // PresenceColumnSelector keeps this column in the projection
    ColumnDescriptor presence =
        readsFileField(expected, groupType, fieldReaders)
            ? null
            : ParquetSchemaUtil.presenceColumn(parquetSchema, currentPath(), expected.fields());
    VectorizedArrowReader.PresenceReader presenceReader = null;
    if (presence != null) {
      presenceReader = new VectorizedArrowReader.PresenceReader(presence);
    } else if (groupType.isRepetition(Type.Repetition.OPTIONAL)
        && reorderedFields.stream().allMatch(reader -> reader == VectorizedArrowReader.nulls())) {
      // like the row reader, a struct with no presence column and only null fields reads as null
      return VectorizedArrowReader.nulls();
    }

    return new VectorizedArrowReader.VectorizedStructReader(
        structField,
        reorderedFields.stream()
            .map(VectorizedArrowReader.class::cast)
            .collect(ImmutableList.toImmutableList()),
        structDefinitionLevel,
        presenceReader);
  }

  private void checkFieldsHaveReaders(
      Types.StructType expected, GroupType struct, List<VectorizedReader<?>> fieldReaders) {
    for (int pos = 0; pos < struct.getFieldCount(); pos += 1) {
      Type field = struct.getType(pos);
      if (field.getId() != null
          && fieldReaders.get(pos) == null
          && expected.field(field.getId().intValue()) != null) {
        throw new UnsupportedOperationException(
            String.format(
                "Vectorized reads are not supported yet for list or map field %s in struct %s",
                field.getName(), Arrays.toString(currentPath())));
      }
    }
  }

  private static boolean readsFileField(
      Types.StructType expected, GroupType struct, List<VectorizedReader<?>> fieldReaders) {
    for (int pos = 0; pos < struct.getFieldCount(); pos += 1) {
      Type field = struct.getType(pos);
      if (field.getId() != null
          && fieldReaders.get(pos) != null
          && expected.field(field.getId().intValue()) != null) {
        return true;
      }
    }

    return false;
  }

  @Override
  public ParquetVariantVisitor<VectorizedReader<?>> variantVisitor() {
    // skip variants that are not projected, like primitives, so their shredded layout is not read
    Type variant = parquetSchema.getType(currentPath());
    if (variant.getId() == null || icebergSchema.findField(variant.getId().intValue()) == null) {
      return null;
    }

    if (isShredded(variant.asGroupType())) {
      // shredded variants are read by the reader built in variant()
      return null;
    }

    return new VectorizedVariantVisitor(
        currentPath(), parquetSchema, icebergSchema, rootAllocator, setArrowValidityVector);
  }

  @Override
  @SuppressWarnings("unchecked")
  public VectorizedReader<?> variant(
      Types.VariantType iVariant, GroupType variant, VectorizedReader<?> result) {
    // variants inside lists and maps are not read vectorized, like primitive()
    if (iVariant == null
        || parquetSchema.getMaxRepetitionLevel(currentPath()) > 0
        || !isShredded(variant)) {
      return result;
    }

    String[] path = currentPath();
    Types.NestedField variantField = icebergSchema.findField(variant.getId().intValue());
    if (supportsShreddedVariants()) {
      VectorizedArrowReader.VectorizedShreddedVariantReader shreddedReader =
          VectorizedArrowReader.VectorizedShreddedVariantReader.create(
              variantField, variant, parquetSchema, path, rootAllocator, setArrowValidityVector);
      if (shreddedReader != null) {
        return shreddedReader;
      }
    }

    ParquetValueReader<Variant> reader =
        (ParquetValueReader<Variant>)
            ParquetVariantVisitor.visit(
                variant, new VariantReaderBuilder(parquetSchema, Arrays.asList(path)));
    int definitionLevel = parquetSchema.getMaxDefinitionLevel(path) - 1;

    return new VectorizedArrowReader.RowBasedVariantReader(
        variantField, ParquetValueReaders.option(variant, definitionLevel, reader), rootAllocator);
  }

  private static boolean isShredded(GroupType variant) {
    return variant.containsField(TYPED_VALUE);
  }

  @Override
  public VectorizedReader<?> primitive(
      org.apache.iceberg.types.Type.PrimitiveType expected, PrimitiveType primitive) {

    // Create arrow vector for this field
    if (primitive.getId() == null) {
      return null;
    }
    int parquetFieldId = primitive.getId().intValue();
    ColumnDescriptor desc = parquetSchema.getColumnDescription(currentPath());
    // Nested types not yet supported for vectorized reads
    if (desc.getMaxRepetitionLevel() > 0) {
      return null;
    }
    Types.NestedField icebergField = icebergSchema.findField(parquetFieldId);
    if (icebergField == null) {
      return null;
    }
    // Set the validity buffer if null checking is enabled in arrow
    return new VectorizedArrowReader(desc, icebergField, rootAllocator, setArrowValidityVector);
  }
}
