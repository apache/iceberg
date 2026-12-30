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

import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import org.apache.iceberg.Schema;
import org.apache.iceberg.mapping.NameMapping;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.collect.Sets;
import org.apache.iceberg.types.TypeUtil;
import org.apache.iceberg.types.Types;
import org.apache.parquet.column.ColumnDescriptor;
import org.apache.parquet.hadoop.metadata.ColumnPath;
import org.apache.parquet.io.InvalidRecordException;
import org.apache.parquet.schema.GroupType;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.PrimitiveType;
import org.apache.parquet.schema.Type;
import org.apache.parquet.schema.Types.MessageTypeBuilder;

public class ParquetSchemaUtil {

  private ParquetSchemaUtil() {}

  /**
   * Convert an Iceberg schema to Parquet.
   *
   * @param schema an Iceberg {@link Schema}
   * @param name name for the Parquet schema
   * @return the schema converted to a Parquet {@link MessageType}
   */
  public static MessageType convert(Schema schema, String name) {
    return new TypeToMessageType().convert(schema, name);
  }

  /**
   * Convert an Iceberg schema to Parquet.
   *
   * <p>Variant fields are converted by calling the {@link VariantShreddingFunction} with the
   * variant's and field ID and name to produce the shredding type as a {@code typed_value} field.
   * This field is added to the variant struct alongside the {@code metadata} and {@code value}
   * fields.
   *
   * @param schema an Iceberg {@link Schema}
   * @param name name for the Parquet schema
   * @param variantShreddingFunc {@link VariantShreddingFunction} that produces a shredded type
   * @return the schema converted to a Parquet {@link MessageType}
   */
  public static MessageType convert(
      Schema schema, String name, VariantShreddingFunction variantShreddingFunc) {
    return new TypeToMessageType(variantShreddingFunc).convert(schema, name);
  }

  /**
   * Converts a Parquet schema to an Iceberg schema. Fields without IDs are kept and assigned
   * fallback IDs.
   *
   * @param parquetSchema a Parquet schema
   * @return a matching Iceberg schema for the provided Parquet schema
   */
  public static Schema convert(MessageType parquetSchema) {
    // if the Parquet schema does not contain ids, we assign fallback ids to top-level fields
    // all remaining fields will get ids >= 1000 to avoid pruning columns without ids
    MessageType parquetSchemaWithIds =
        hasIds(parquetSchema) ? parquetSchema : addFallbackIds(parquetSchema);
    AtomicInteger nextId = new AtomicInteger(1000);
    return convertInternal(parquetSchemaWithIds, name -> nextId.getAndIncrement());
  }

  /**
   * Converts a Parquet schema to an Iceberg schema and prunes fields without IDs.
   *
   * @param parquetSchema a Parquet schema
   * @return a matching Iceberg schema for the provided Parquet schema
   */
  public static Schema convertAndPrune(MessageType parquetSchema) {
    return convertInternal(parquetSchema, name -> null);
  }

  private static Schema convertInternal(
      MessageType parquetSchema, Function<String[], Integer> nameToIdFunc) {
    MessageTypeToType converter = new MessageTypeToType(nameToIdFunc);
    return new Schema(
        ParquetTypeVisitor.visit(parquetSchema, converter).asNestedType().fields(),
        converter.getAliases());
  }

  /**
   * Returns true if the name identifies a field in the struct/group.
   *
   * @param group a GroupType
   * @param name a String name
   * @return true if the group contains a field with the given name
   */
  public static boolean hasField(GroupType group, String name) {
    return fieldType(group, name) != null;
  }

  /**
   * Returns the Type of the named field in the struct/group, or null.
   *
   * @param group a GroupType
   * @param name a String name
   * @return the Type of the field in the group, or null if it is not present.
   */
  public static Type fieldType(GroupType group, String name) {
    try {
      return group.getType(name);
    } catch (InvalidRecordException ignored) {
      return null;
    }
  }

  /**
   * Prunes columns from the file schema to match the expected schema.
   *
   * <p>Like {@link TypeUtil#project(Schema, Set)}, structs that are partially projected are read as
   * their projected subtrees rather than widened back to the full struct.
   *
   * @param fileSchema schema from a Parquet file
   * @param expectedSchema expected schema
   * @return a parquet schema pruned using the expected schema
   */
  public static MessageType pruneColumns(MessageType fileSchema, Schema expectedSchema) {
    // column order must match the incoming type, so it doesn't matter that the ids are unordered
    Set<Integer> selectedIds = TypeUtil.getProjectedIds(expectedSchema);
    // retain one real leaf under each struct that projects no file columns, only constants like
    // default values or no fields at all, so its definition level still shows whether the struct
    // is present
    PresenceColumnSelector presenceColumns = new PresenceColumnSelector(fileSchema, selectedIds);
    TypeWithSchemaVisitor.visit(expectedSchema.asStruct(), fileSchema, presenceColumns);
    return (MessageType)
        TypeWithSchemaVisitor.visit(
            expectedSchema.asStruct(),
            fileSchema,
            new PruneColumns(selectedIds, presenceColumns.paths()));
  }

  /**
   * Selects one leaf under each projected struct that would otherwise retain no file leaf, because
   * its fields are all constants or it has no fields. That leaf's definition level is what still
   * shows whether the struct is present.
   *
   * <p>Each method returns whether a leaf under the type is read. The readers do not read a type
   * without an expected type, even if its id is selected.
   */
  private static class PresenceColumnSelector extends TypeWithSchemaVisitor<Boolean> {
    private final MessageType fileSchema;
    private final Set<Integer> selectedIds;
    // paths, not ids, because a variant's leaves have no ids
    private final Set<ColumnPath> paths = Sets.newHashSet();

    private PresenceColumnSelector(MessageType fileSchema, Set<Integer> selectedIds) {
      this.fileSchema = fileSchema;
      this.selectedIds = selectedIds;
    }

    private Set<ColumnPath> paths() {
      return paths;
    }

    @Override
    public Boolean struct(Types.StructType expected, GroupType struct, List<Boolean> fields) {
      boolean readsLeaf = fields.contains(true);
      if (expected == null || readsLeaf) {
        return readsLeaf;
      }

      ColumnDescriptor presence = selectPresenceColumn(fileSchema, currentPath());
      if (presence == null) {
        return false;
      }

      paths.add(ColumnPath.get(presence.getPath()));
      return true;
    }

    @Override
    public Boolean list(Types.ListType expected, GroupType list, Boolean element) {
      return element;
    }

    @Override
    public Boolean map(Types.MapType expected, GroupType map, Boolean key, Boolean value) {
      return Boolean.TRUE.equals(key) || Boolean.TRUE.equals(value);
    }

    @Override
    public Boolean variant(Types.VariantType expected, GroupType variantGroup, Boolean result) {
      // a variant's leaves have no ids, so its group's id shows whether they are read
      return expected != null && isSelected(variantGroup);
    }

    @Override
    public Boolean primitive(
        org.apache.iceberg.types.Type.PrimitiveType expected, PrimitiveType primitive) {
      return expected != null && isSelected(primitive);
    }

    private boolean isSelected(Type type) {
      return type.getId() != null && selectedIds.contains(type.getId().intValue());
    }
  }

  /**
   * Returns the leaf column whose definition level shows whether the struct at a path is present.
   * Call it only when none of the struct's projected fields is read from the file.
   *
   * <p>The column can be under a nested struct, list, or map. Under a list or map it can hold
   * several values for one struct value, and the first value's definition level gives the struct's
   * presence. Under a variant it is the {@code metadata} column, which is always required.
   *
   * @param fileSchema a Parquet file schema
   * @param path the path of the struct in the file schema
   * @param expectedFields the struct's projected fields
   * @return the presence column, or null if the struct and every group above it are required, or if
   *     no leaf column under it has a field ID or is a variant's metadata
   * @throws IllegalStateException if the struct can be null, there is no presence column, and a
   *     field has an initial default
   */
  public static ColumnDescriptor presenceColumn(
      MessageType fileSchema, String[] path, List<Types.NestedField> expectedFields) {
    if (fileSchema.getMaxDefinitionLevel(path) <= 0) {
      return null;
    }

    ColumnDescriptor presence = selectPresenceColumn(fileSchema, path);
    Preconditions.checkState(
        presence != null
            || expectedFields.stream().noneMatch(field -> field.initialDefault() != null),
        "Cannot apply initial default, no leaf column tracks whether struct at %s is present",
        Arrays.toString(path));
    return presence;
  }

  private static ColumnDescriptor selectPresenceColumn(MessageType fileSchema, String[] path) {
    if (fileSchema.getMaxDefinitionLevel(path) <= 0) {
      return null;
    }

    return leafColumns(fileSchema, path).stream()
        .min(
            Comparator.comparing(
                    (ColumnDescriptor column) -> column.getPrimitiveType().getId() == null)
                .thenComparingInt(ColumnDescriptor::getMaxRepetitionLevel))
        .orElse(null);
  }

  /** Returns the leaf columns with ids, and the metadata of variants, under the given path. */
  private static List<ColumnDescriptor> leafColumns(MessageType fileSchema, String[] path) {
    List<ColumnDescriptor> columns = Lists.newArrayList();
    for (ColumnDescriptor column : fileSchema.getColumns()) {
      String[] columnPath = column.getPath();
      if (columnPath.length <= path.length) {
        continue;
      }

      if (column.getPrimitiveType().getId() == null
          && !isVariantMetadata(fileSchema, path, columnPath)) {
        continue;
      }

      boolean under = true;
      for (int i = 0; i < path.length; i += 1) {
        if (!path[i].equals(columnPath[i])) {
          under = false;
          break;
        }
      }

      if (under) {
        columns.add(column);
      }
    }

    return columns;
  }

  /**
   * Returns whether a column without an id is the metadata of a variant under the struct at a path.
   *
   * <p>Iceberg 1.9 wrote variants without the VARIANT annotation, so this relies on the ids. The
   * spec requires an id on a variant's group and forbids ids on its metadata and value.
   */
  private static boolean isVariantMetadata(
      MessageType fileSchema, String[] structPath, String[] columnPath) {
    int parentLength = columnPath.length - 1;
    if (parentLength <= structPath.length
        || !ParquetVariantVisitor.METADATA.equals(columnPath[parentLength])) {
      return false;
    }

    GroupType parent = fileSchema.getType(Arrays.copyOf(columnPath, parentLength)).asGroupType();
    return parent.getId() != null
        && (parent.containsField(ParquetVariantVisitor.VALUE)
            || parent.containsField(ParquetVariantVisitor.TYPED_VALUE));
  }

  /**
   * Prunes columns from a Parquet file schema that was written without field ids.
   *
   * <p>Files that were written without field ids are read assuming that schema evolution preserved
   * column order. Deleting columns was not allowed.
   *
   * <p>The order of columns in the resulting Parquet schema matches the Parquet file.
   *
   * @param fileSchema schema from a Parquet file that does not have field ids.
   * @param expectedSchema expected schema
   * @return a parquet schema pruned using the expected schema
   */
  public static MessageType pruneColumnsFallback(MessageType fileSchema, Schema expectedSchema) {
    Set<Integer> selectedIds = Sets.newHashSet();

    for (Types.NestedField field : expectedSchema.columns()) {
      selectedIds.add(field.fieldId());
    }

    MessageTypeBuilder builder = org.apache.parquet.schema.Types.buildMessage();

    int ordinal = 1;
    for (Type type : fileSchema.getFields()) {
      if (selectedIds.contains(ordinal)) {
        Types.NestedField expectedField = expectedSchema.findField(ordinal);
        PruneColumns.validateFallbackType(expectedField.type(), type, type.getName());

        builder.addField(type.withId(ordinal));
      }
      ordinal += 1;
    }

    return builder.named(fileSchema.getName());
  }

  public static boolean hasIds(MessageType fileSchema) {
    return ParquetTypeVisitor.visit(fileSchema, new HasIds());
  }

  public static MessageType addFallbackIds(MessageType fileSchema) {
    MessageTypeBuilder builder = org.apache.parquet.schema.Types.buildMessage();

    int ordinal = 1; // ids are assigned starting at 1
    for (Type type : fileSchema.getFields()) {
      builder.addField(type.withId(ordinal));
      ordinal += 1;
    }

    return builder.named(fileSchema.getName());
  }

  public static MessageType applyNameMapping(MessageType fileSchema, NameMapping nameMapping) {
    return (MessageType) ParquetTypeVisitor.visit(fileSchema, new ApplyNameMapping(nameMapping));
  }

  public static class HasIds extends ParquetTypeVisitor<Boolean> {
    @Override
    public Boolean message(MessageType message, List<Boolean> fields) {
      return struct(message, fields);
    }

    @Override
    public Boolean struct(GroupType struct, List<Boolean> hasIds) {
      for (Boolean hasId : hasIds) {
        if (hasId) {
          return true;
        }
      }
      return struct.getId() != null;
    }

    @Override
    public Boolean list(GroupType array, Boolean hasId) {
      return hasId || array.getId() != null;
    }

    @Override
    public Boolean map(GroupType map, Boolean keyHasId, Boolean valueHasId) {
      return keyHasId || valueHasId || map.getId() != null;
    }

    @Override
    public Boolean primitive(PrimitiveType primitive) {
      return primitive.getId() != null;
    }

    @Override
    public Boolean variant(GroupType variant) {
      return variant.getId() != null;
    }
  }

  public static Type determineListElementType(GroupType array) {
    Type repeated = array.getFields().get(0);
    boolean isOldListElementType = isOldListElementType(array);

    return isOldListElementType ? repeated : repeated.asGroupType().getType(0);
  }

  // Parquet LIST backwards-compatibility rules.
  // https://github.com/apache/parquet-format/blob/master/LogicalTypes.md#backward-compatibility-rules
  static boolean isOldListElementType(GroupType list) {
    Type repeatedType = list.getFields().get(0);
    String parentName = list.getName();

    return
    // For legacy 2-level list types with primitive element type, e.g.:
    //
    //    // ARRAY<INT> (nullable list, non-null elements)
    //    optional group my_list (LIST) {
    //      repeated int32 element;
    //    }
    //
    repeatedType.isPrimitive()
        ||
        // For legacy 2-level list types whose element type is a group type with 2 or more fields,
        // e.g.:
        //
        //    // ARRAY<STRUCT<str: STRING, num: INT>> (nullable list, non-null elements)
        //    optional group my_list (LIST) {
        //      repeated group element {
        //        required binary str (UTF8);
        //        required int32 num;
        //      };
        //    }
        //
        repeatedType.asGroupType().getFieldCount() > 1
        ||
        // For legacy 2-level list types generated by parquet-avro (Parquet version < 1.6.0), e.g.:
        //
        //    // ARRAY<STRUCT<str: STRING>> (nullable list, non-null elements)
        //    optional group my_list (LIST) {
        //      repeated group array {
        //        required binary str (UTF8);
        //      };
        //    }
        repeatedType.getName().equals("array")
        ||
        // For Parquet data generated by parquet-thrift, e.g.:
        //
        //    // ARRAY<STRUCT<str: STRING>> (nullable list, non-null elements)
        //    optional group my_list (LIST) {
        //      repeated group my_list_tuple {
        //        required binary str (UTF8);
        //      };
        //    }
        //
        repeatedType.getName().equals(parentName + "_tuple");
  }
}
