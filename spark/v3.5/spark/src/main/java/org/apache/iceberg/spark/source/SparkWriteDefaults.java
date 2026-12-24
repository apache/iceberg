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
package org.apache.iceberg.spark.source;

import java.math.BigDecimal;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import org.apache.iceberg.MetadataColumns;
import org.apache.iceberg.Schema;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.spark.SparkSchemaUtil;
import org.apache.iceberg.spark.SparkUtil;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.catalyst.expressions.GenericInternalRow;
import org.apache.spark.sql.catalyst.util.ArrayBasedMapData;
import org.apache.spark.sql.catalyst.util.ArrayData;
import org.apache.spark.sql.catalyst.util.GenericArrayData;
import org.apache.spark.sql.catalyst.util.MapData;
import org.apache.spark.sql.types.ArrayType;
import org.apache.spark.sql.types.DataType;
import org.apache.spark.sql.types.Decimal;
import org.apache.spark.sql.types.MapType;
import org.apache.spark.sql.types.Metadata;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.unsafe.types.CalendarInterval;
import org.apache.spark.unsafe.types.UTF8String;

/**
 * Materializes omitted table fields and their write defaults into Spark write schemas and rows.
 *
 * <p>Per the Iceberg specification, all known fields must be written into new data files and any
 * omitted field must be populated with its current {@code write-default} (or {@code null} for
 * optional fields without a write default).
 */
class SparkWriteDefaults {
  private SparkWriteDefaults() {}

  static final class MaterializedSchema {
    private final Schema inputSchema;
    private final StructType inputSparkSchema;
    private final Schema writeSchema;
    private final StructType writeSparkSchema;
    private final boolean hasOmittedFields;

    private MaterializedSchema(
        Schema inputSchema,
        StructType inputSparkSchema,
        Schema writeSchema,
        StructType writeSparkSchema,
        boolean hasOmittedFields) {
      this.inputSchema = inputSchema;
      this.inputSparkSchema = inputSparkSchema;
      this.writeSchema = writeSchema;
      this.writeSparkSchema = writeSparkSchema;
      this.hasOmittedFields = hasOmittedFields;
    }

    Schema inputSchema() {
      return inputSchema;
    }

    StructType inputSparkSchema() {
      return inputSparkSchema;
    }

    Schema writeSchema() {
      return writeSchema;
    }

    StructType writeSparkSchema() {
      return writeSparkSchema;
    }

    boolean hasOmittedFields() {
      return hasOmittedFields;
    }
  }

  private static final class MaterializedType {
    private final Type icebergType;
    private final DataType sparkType;
    private final boolean changed;

    private MaterializedType(Type icebergType, DataType sparkType, boolean changed) {
      this.icebergType = icebergType;
      this.sparkType = sparkType;
      this.changed = changed;
    }
  }

  static MaterializedSchema materializeOmittedFields(
      Schema targetSchema, Schema inputSchema, StructType inputSparkSchema) {
    MaterializedType result =
        materializeStruct(targetSchema.asStruct(), inputSchema.asStruct(), inputSparkSchema);
    if (!result.changed) {
      return new MaterializedSchema(
          inputSchema, inputSparkSchema, inputSchema, inputSparkSchema, false);
    }

    Schema writeSchema =
        new Schema(result.icebergType.asStructType().fields(), targetSchema.identifierFieldIds());
    return new MaterializedSchema(
        inputSchema, inputSparkSchema, writeSchema, (StructType) result.sparkType, true);
  }

  private static MaterializedType materializeType(
      Type targetType, Type inputType, DataType inputSparkType) {
    if (targetType.isStructType()
        && inputType.isStructType()
        && inputSparkType instanceof StructType) {
      return materializeStruct(
          targetType.asStructType(), inputType.asStructType(), (StructType) inputSparkType);
    } else if (targetType.isListType()
        && inputType.isListType()
        && inputSparkType instanceof ArrayType) {
      Types.ListType targetList = targetType.asListType();
      Types.ListType inputList = inputType.asListType();
      ArrayType inputArrayType = (ArrayType) inputSparkType;
      MaterializedType elementResult =
          materializeType(
              targetList.elementType(), inputList.elementType(), inputArrayType.elementType());
      if (!elementResult.changed) {
        return new MaterializedType(inputType, inputSparkType, false);
      }

      Types.ListType newList =
          inputList.isElementRequired()
              ? Types.ListType.ofRequired(inputList.elementId(), elementResult.icebergType)
              : Types.ListType.ofOptional(inputList.elementId(), elementResult.icebergType);
      ArrayType newArrayType =
          new ArrayType(elementResult.sparkType, inputArrayType.containsNull());
      return new MaterializedType(newList, newArrayType, true);
    } else if (targetType.isMapType()
        && inputType.isMapType()
        && inputSparkType instanceof MapType) {
      Types.MapType targetMap = targetType.asMapType();
      Types.MapType inputMap = inputType.asMapType();
      MapType inputMapType = (MapType) inputSparkType;
      MaterializedType keyResult =
          materializeType(targetMap.keyType(), inputMap.keyType(), inputMapType.keyType());
      MaterializedType valueResult =
          materializeType(targetMap.valueType(), inputMap.valueType(), inputMapType.valueType());
      if (!keyResult.changed && !valueResult.changed) {
        return new MaterializedType(inputType, inputSparkType, false);
      }

      Types.MapType newMap =
          inputMap.isValueRequired()
              ? Types.MapType.ofRequired(
                  inputMap.keyId(),
                  inputMap.valueId(),
                  keyResult.icebergType,
                  valueResult.icebergType)
              : Types.MapType.ofOptional(
                  inputMap.keyId(),
                  inputMap.valueId(),
                  keyResult.icebergType,
                  valueResult.icebergType);
      MapType newMapType =
          new MapType(keyResult.sparkType, valueResult.sparkType, inputMapType.valueContainsNull());
      return new MaterializedType(newMap, newMapType, true);
    }

    return new MaterializedType(inputType, inputSparkType, false);
  }

  private static MaterializedType materializeStruct(
      Types.StructType targetStruct, Types.StructType inputStruct, StructType inputSparkStruct) {
    List<Types.NestedField> inputFields = inputStruct.fields();
    StructField[] inputSparkFields = inputSparkStruct.fields();
    List<Types.NestedField> targetFields = targetStruct.fields();

    Map<Integer, Integer> inputOrdinalById = Maps.newHashMapWithExpectedSize(inputFields.size());
    for (int i = 0; i < inputFields.size(); i++) {
      inputOrdinalById.put(inputFields.get(i).fieldId(), i);
    }

    Map<Integer, Integer> targetOrdinalById = Maps.newHashMapWithExpectedSize(targetFields.size());
    for (int i = 0; i < targetFields.size(); i++) {
      targetOrdinalById.put(targetFields.get(i).fieldId(), i);
    }

    boolean inTargetOrder = true;
    int lastTargetOrdinal = -1;
    for (Types.NestedField inputField : inputFields) {
      Integer targetOrdinal = targetOrdinalById.get(inputField.fieldId());
      if (targetOrdinal != null) {
        if (targetOrdinal <= lastTargetOrdinal) {
          inTargetOrder = false;
          break;
        }
        lastTargetOrdinal = targetOrdinal;
      }
    }

    boolean changed = false;
    Types.NestedField[] updatedInputFields = new Types.NestedField[inputFields.size()];
    StructField[] updatedInputSparkFields = new StructField[inputFields.size()];
    for (int i = 0; i < inputFields.size(); i++) {
      Types.NestedField inputField = inputFields.get(i);
      StructField inputSparkField = inputSparkFields[i];
      Types.NestedField targetField = targetStruct.field(inputField.fieldId());
      if (targetField != null) {
        MaterializedType childResult =
            materializeType(targetField.type(), inputField.type(), inputSparkField.dataType());
        if (childResult.changed) {
          changed = true;
          updatedInputFields[i] =
              Types.NestedField.from(inputField).ofType(childResult.icebergType).build();
          updatedInputSparkFields[i] =
              new StructField(
                  inputSparkField.name(),
                  childResult.sparkType,
                  inputSparkField.nullable(),
                  inputSparkField.metadata());
        } else {
          updatedInputFields[i] = inputField;
          updatedInputSparkFields[i] = inputSparkField;
        }
      } else {
        updatedInputFields[i] = inputField;
        updatedInputSparkFields[i] = inputSparkField;
      }
    }

    List<Types.NestedField> omittedFields = Lists.newArrayList();
    for (Types.NestedField targetField : targetFields) {
      if (MetadataColumns.isMetadataColumn(targetField.fieldId())) {
        continue;
      }
      if (!inputOrdinalById.containsKey(targetField.fieldId()) && canMaterialize(targetField)) {
        omittedFields.add(targetField);
        changed = true;
      }
    }

    if (!changed) {
      return new MaterializedType(inputStruct, inputSparkStruct, false);
    }

    int totalSize = inputFields.size() + omittedFields.size();
    List<Types.NestedField> outFields = Lists.newArrayListWithCapacity(totalSize);
    List<StructField> outSparkFields = Lists.newArrayListWithCapacity(totalSize);

    if (inTargetOrder) {
      for (Types.NestedField targetField : targetFields) {
        Integer inputOrd = inputOrdinalById.get(targetField.fieldId());
        if (inputOrd != null) {
          outFields.add(updatedInputFields[inputOrd]);
          outSparkFields.add(updatedInputSparkFields[inputOrd]);
        } else if (!MetadataColumns.isMetadataColumn(targetField.fieldId())
            && canMaterialize(targetField)) {
          outFields.add(targetField);
          outSparkFields.add(toSparkField(targetField));
        }
      }
      for (int i = 0; i < inputFields.size(); i++) {
        if (!targetOrdinalById.containsKey(inputFields.get(i).fieldId())) {
          outFields.add(updatedInputFields[i]);
          outSparkFields.add(updatedInputSparkFields[i]);
        }
      }
    } else {
      for (int i = 0; i < inputFields.size(); i++) {
        outFields.add(updatedInputFields[i]);
        outSparkFields.add(updatedInputSparkFields[i]);
      }
      for (Types.NestedField omittedField : omittedFields) {
        outFields.add(omittedField);
        outSparkFields.add(toSparkField(omittedField));
      }
    }

    return new MaterializedType(
        Types.StructType.of(outFields),
        new StructType(outSparkFields.toArray(new StructField[0])),
        true);
  }

  private static boolean canMaterialize(Types.NestedField field) {
    return field.isOptional() || field.writeDefault() != null;
  }

  private static StructField toSparkField(Types.NestedField field) {
    return new StructField(
        field.name(), SparkSchemaUtil.convert(field.type()), field.isOptional(), Metadata.empty());
  }

  static Function<InternalRow, InternalRow> rowAdapter(
      Schema inputSchema,
      StructType inputSparkSchema,
      Schema writeSchema,
      StructType writeSparkSchema) {
    StructRowAdapter adapter =
        new StructRowAdapter(
            inputSchema.asStruct(), inputSparkSchema, writeSchema.asStruct(), writeSparkSchema);
    return adapter::adapt;
  }

  private interface ValueAdapter {
    Object adaptValue(Object value);
  }

  private static ValueAdapter createChildAdapter(
      Type inputType, DataType inputSparkType, Type writeType, DataType writeSparkType) {
    if (inputType.isStructType() && writeType.isStructType()) {
      Types.StructType inputStruct = inputType.asStructType();
      Types.StructType writeStruct = writeType.asStructType();
      if (structNeedsAdaptation(inputStruct, writeStruct)) {
        return new StructRowAdapter(
            inputStruct, (StructType) inputSparkType, writeStruct, (StructType) writeSparkType);
      }
      return null;
    } else if (inputType.isListType() && writeType.isListType()) {
      Types.ListType inputList = inputType.asListType();
      Types.ListType writeList = writeType.asListType();
      ArrayType inputArrayType = (ArrayType) inputSparkType;
      ArrayType writeArrayType = (ArrayType) writeSparkType;
      ValueAdapter elementAdapter =
          createChildAdapter(
              inputList.elementType(),
              inputArrayType.elementType(),
              writeList.elementType(),
              writeArrayType.elementType());
      if (elementAdapter != null) {
        return new ArrayValueAdapter(inputArrayType.elementType(), elementAdapter);
      }
      return null;
    } else if (inputType.isMapType() && writeType.isMapType()) {
      Types.MapType inputMap = inputType.asMapType();
      Types.MapType writeMap = writeType.asMapType();
      MapType inputMapType = (MapType) inputSparkType;
      MapType writeMapType = (MapType) writeSparkType;
      ValueAdapter keyAdapter =
          createChildAdapter(
              inputMap.keyType(),
              inputMapType.keyType(),
              writeMap.keyType(),
              writeMapType.keyType());
      ValueAdapter valueAdapter =
          createChildAdapter(
              inputMap.valueType(),
              inputMapType.valueType(),
              writeMap.valueType(),
              writeMapType.valueType());
      if (keyAdapter != null || valueAdapter != null) {
        return new MapValueAdapter(
            inputMapType.keyType(), inputMapType.valueType(), keyAdapter, valueAdapter);
      }
      return null;
    }
    return null;
  }

  private static boolean structNeedsAdaptation(
      Types.StructType inputStruct, Types.StructType writeStruct) {
    List<Types.NestedField> inputFields = inputStruct.fields();
    List<Types.NestedField> writeFields = writeStruct.fields();
    if (inputFields.size() != writeFields.size()) {
      return true;
    }
    for (int i = 0; i < writeFields.size(); i++) {
      Types.NestedField inField = inputFields.get(i);
      Types.NestedField outField = writeFields.get(i);
      if (inField.fieldId() != outField.fieldId()) {
        return true;
      }
      if (typeNeedsAdaptation(inField.type(), outField.type())) {
        return true;
      }
    }
    return false;
  }

  private static boolean typeNeedsAdaptation(Type inputType, Type writeType) {
    if (inputType.isStructType() && writeType.isStructType()) {
      return structNeedsAdaptation(inputType.asStructType(), writeType.asStructType());
    } else if (inputType.isListType() && writeType.isListType()) {
      return typeNeedsAdaptation(
          inputType.asListType().elementType(), writeType.asListType().elementType());
    } else if (inputType.isMapType() && writeType.isMapType()) {
      return typeNeedsAdaptation(inputType.asMapType().keyType(), writeType.asMapType().keyType())
          || typeNeedsAdaptation(
              inputType.asMapType().valueType(), writeType.asMapType().valueType());
    }
    return false;
  }

  private static Object sparkWriteDefault(Types.NestedField field) {
    Object writeDefault = field.writeDefault();
    if (writeDefault == null) {
      return null;
    }

    Type type = field.type();
    if (type.typeId() == Type.TypeID.DECIMAL) {
      Types.DecimalType decimalType = (Types.DecimalType) type;
      return Decimal.apply((BigDecimal) writeDefault, decimalType.precision(), decimalType.scale());
    }

    if (type.isStructType()) {
      Types.StructType structType = type.asStructType();
      List<Types.NestedField> fields = structType.fields();
      Object[] values = new Object[fields.size()];
      StructLike struct = (StructLike) writeDefault;
      for (int i = 0; i < fields.size(); i++) {
        Types.NestedField subField = fields.get(i);
        if (i < struct.size()) {
          Object subValue = struct.get(i, subField.type().typeId().javaClass());
          values[i] =
              subValue != null
                  ? SparkUtil.internalToSpark(subField.type(), subValue)
                  : sparkWriteDefault(subField);
        } else {
          values[i] = sparkWriteDefault(subField);
        }
      }
      return new GenericInternalRow(values);
    }

    return SparkUtil.internalToSpark(type, writeDefault);
  }

  private static final class ArrayValueAdapter implements ValueAdapter {
    private final DataType inputElementType;
    private final ValueAdapter elementAdapter;

    private ArrayValueAdapter(DataType inputElementType, ValueAdapter elementAdapter) {
      this.inputElementType = inputElementType;
      this.elementAdapter = elementAdapter;
    }

    @Override
    public Object adaptValue(Object value) {
      ArrayData array = (ArrayData) value;
      int len = array.numElements();
      Object[] adapted = new Object[len];
      for (int i = 0; i < len; i++) {
        if (!array.isNullAt(i)) {
          Object elem = array.get(i, inputElementType);
          adapted[i] = elementAdapter.adaptValue(elem);
        }
      }
      return new GenericArrayData(adapted);
    }
  }

  private static final class MapValueAdapter implements ValueAdapter {
    private final DataType inputKeyType;
    private final DataType inputValueType;
    private final ValueAdapter keyAdapter;
    private final ValueAdapter valueAdapter;

    private MapValueAdapter(
        DataType inputKeyType,
        DataType inputValueType,
        ValueAdapter keyAdapter,
        ValueAdapter valueAdapter) {
      this.inputKeyType = inputKeyType;
      this.inputValueType = inputValueType;
      this.keyAdapter = keyAdapter;
      this.valueAdapter = valueAdapter;
    }

    @Override
    public Object adaptValue(Object value) {
      MapData map = (MapData) value;
      ArrayData keys = map.keyArray();
      ArrayData values = map.valueArray();
      int len = map.numElements();

      ArrayData adaptedKeys;
      if (keyAdapter != null) {
        Object[] newKeys = new Object[len];
        for (int i = 0; i < len; i++) {
          if (!keys.isNullAt(i)) {
            newKeys[i] = keyAdapter.adaptValue(keys.get(i, inputKeyType));
          }
        }
        adaptedKeys = new GenericArrayData(newKeys);
      } else {
        adaptedKeys = keys;
      }

      ArrayData adaptedValues;
      if (valueAdapter != null) {
        Object[] newValues = new Object[len];
        for (int i = 0; i < len; i++) {
          if (!values.isNullAt(i)) {
            newValues[i] = valueAdapter.adaptValue(values.get(i, inputValueType));
          }
        }
        adaptedValues = new GenericArrayData(newValues);
      } else {
        adaptedValues = values;
      }

      return new ArrayBasedMapData(adaptedKeys, adaptedValues);
    }
  }

  private static final class StructRowAdapter implements ValueAdapter {
    private final OmittedFieldsInternalRow reusableRow;

    private StructRowAdapter(
        Types.StructType inputStruct,
        StructType inputSparkStruct,
        Types.StructType writeStruct,
        StructType writeSparkStruct) {
      List<Types.NestedField> inputFields = inputStruct.fields();
      List<Types.NestedField> writeFields = writeStruct.fields();
      StructField[] inputSparkFields = inputSparkStruct.fields();
      StructField[] writeSparkFields = writeSparkStruct.fields();

      Map<Integer, Integer> inputOrdinalById = Maps.newHashMapWithExpectedSize(inputFields.size());
      for (int i = 0; i < inputFields.size(); i++) {
        inputOrdinalById.put(inputFields.get(i).fieldId(), i);
      }

      int numOutFields = writeFields.size();
      int[] inputOrdinals = new int[numOutFields];
      int[] inputStructSizes = new int[numOutFields];
      DataType[] inputDataTypes = new DataType[numOutFields];
      DataType[] writeDataTypes = new DataType[numOutFields];
      ValueAdapter[] childAdapters = new ValueAdapter[numOutFields];
      Object[] defaultValues = new Object[numOutFields];

      for (int outOrd = 0; outOrd < numOutFields; outOrd++) {
        Types.NestedField outField = writeFields.get(outOrd);
        writeDataTypes[outOrd] = writeSparkFields[outOrd].dataType();
        Integer inOrd = inputOrdinalById.get(outField.fieldId());
        if (inOrd == null) {
          inputOrdinals[outOrd] = -1;
          defaultValues[outOrd] = sparkWriteDefault(outField);
        } else {
          inputOrdinals[outOrd] = inOrd;
          Types.NestedField inField = inputFields.get(inOrd);
          DataType inSparkType = inputSparkFields[inOrd].dataType();
          inputDataTypes[outOrd] = inSparkType;
          if (inField.type().isStructType()) {
            inputStructSizes[outOrd] = inField.type().asStructType().fields().size();
          }
          childAdapters[outOrd] =
              createChildAdapter(
                  inField.type(),
                  inSparkType,
                  outField.type(),
                  writeSparkFields[outOrd].dataType());
        }
      }

      this.reusableRow =
          new OmittedFieldsInternalRow(
              inputOrdinals,
              inputStructSizes,
              inputDataTypes,
              writeDataTypes,
              childAdapters,
              new GenericInternalRow(defaultValues));
    }

    InternalRow adapt(InternalRow inputRow) {
      return reusableRow.wrap(inputRow);
    }

    @Override
    public Object adaptValue(Object value) {
      return adapt((InternalRow) value).copy();
    }
  }

  private static final class OmittedFieldsInternalRow extends InternalRow {
    private final int[] inputOrdinals;
    private final int[] inputStructSizes;
    private final DataType[] inputDataTypes;
    private final DataType[] writeDataTypes;
    private final ValueAdapter[] childAdapters;
    private final GenericInternalRow defaultRow;
    private InternalRow inputRow;

    private OmittedFieldsInternalRow(
        int[] inputOrdinals,
        int[] inputStructSizes,
        DataType[] inputDataTypes,
        DataType[] writeDataTypes,
        ValueAdapter[] childAdapters,
        GenericInternalRow defaultRow) {
      this.inputOrdinals = inputOrdinals;
      this.inputStructSizes = inputStructSizes;
      this.inputDataTypes = inputDataTypes;
      this.writeDataTypes = writeDataTypes;
      this.childAdapters = childAdapters;
      this.defaultRow = defaultRow;
    }

    private OmittedFieldsInternalRow wrap(InternalRow row) {
      this.inputRow = row;
      return this;
    }

    @Override
    public int numFields() {
      return inputOrdinals.length;
    }

    @Override
    public void setNullAt(int i) {
      throw new UnsupportedOperationException("OmittedFieldsInternalRow is read-only");
    }

    @Override
    public void update(int i, Object value) {
      throw new UnsupportedOperationException("OmittedFieldsInternalRow is read-only");
    }

    @Override
    public InternalRow copy() {
      Object[] values = new Object[inputOrdinals.length];
      for (int i = 0; i < inputOrdinals.length; i++) {
        if (!isNullAt(i)) {
          Object val = get(i, writeDataTypes[i]);
          if (val instanceof InternalRow) {
            val = ((InternalRow) val).copy();
          } else if (val instanceof ArrayData) {
            val = ((ArrayData) val).copy();
          } else if (val instanceof MapData) {
            val = ((MapData) val).copy();
          }
          values[i] = val;
        }
      }
      return new GenericInternalRow(values);
    }

    @Override
    public boolean anyNull() {
      for (int i = 0; i < inputOrdinals.length; i++) {
        if (isNullAt(i)) {
          return true;
        }
      }
      return false;
    }

    @Override
    public boolean isNullAt(int ordinal) {
      int srcOrd = inputOrdinals[ordinal];
      return srcOrd < 0 ? defaultRow.isNullAt(ordinal) : inputRow.isNullAt(srcOrd);
    }

    @Override
    public boolean getBoolean(int ordinal) {
      int srcOrd = inputOrdinals[ordinal];
      return srcOrd < 0 ? defaultRow.getBoolean(ordinal) : inputRow.getBoolean(srcOrd);
    }

    @Override
    public byte getByte(int ordinal) {
      int srcOrd = inputOrdinals[ordinal];
      return srcOrd < 0 ? defaultRow.getByte(ordinal) : inputRow.getByte(srcOrd);
    }

    @Override
    public short getShort(int ordinal) {
      int srcOrd = inputOrdinals[ordinal];
      return srcOrd < 0 ? defaultRow.getShort(ordinal) : inputRow.getShort(srcOrd);
    }

    @Override
    public int getInt(int ordinal) {
      int srcOrd = inputOrdinals[ordinal];
      return srcOrd < 0 ? defaultRow.getInt(ordinal) : inputRow.getInt(srcOrd);
    }

    @Override
    public long getLong(int ordinal) {
      int srcOrd = inputOrdinals[ordinal];
      return srcOrd < 0 ? defaultRow.getLong(ordinal) : inputRow.getLong(srcOrd);
    }

    @Override
    public float getFloat(int ordinal) {
      int srcOrd = inputOrdinals[ordinal];
      return srcOrd < 0 ? defaultRow.getFloat(ordinal) : inputRow.getFloat(srcOrd);
    }

    @Override
    public double getDouble(int ordinal) {
      int srcOrd = inputOrdinals[ordinal];
      return srcOrd < 0 ? defaultRow.getDouble(ordinal) : inputRow.getDouble(srcOrd);
    }

    @Override
    public Decimal getDecimal(int ordinal, int precision, int scale) {
      int srcOrd = inputOrdinals[ordinal];
      return srcOrd < 0
          ? defaultRow.getDecimal(ordinal, precision, scale)
          : inputRow.getDecimal(srcOrd, precision, scale);
    }

    @Override
    public UTF8String getUTF8String(int ordinal) {
      int srcOrd = inputOrdinals[ordinal];
      return srcOrd < 0 ? defaultRow.getUTF8String(ordinal) : inputRow.getUTF8String(srcOrd);
    }

    @Override
    public byte[] getBinary(int ordinal) {
      int srcOrd = inputOrdinals[ordinal];
      return srcOrd < 0 ? defaultRow.getBinary(ordinal) : inputRow.getBinary(srcOrd);
    }

    @Override
    public CalendarInterval getInterval(int ordinal) {
      int srcOrd = inputOrdinals[ordinal];
      return srcOrd < 0 ? defaultRow.getInterval(ordinal) : inputRow.getInterval(srcOrd);
    }

    @Override
    public InternalRow getStruct(int ordinal, int numFields) {
      int srcOrd = inputOrdinals[ordinal];
      if (srcOrd < 0) {
        return defaultRow.getStruct(ordinal, numFields);
      }
      if (childAdapters[ordinal] != null) {
        InternalRow nested = inputRow.getStruct(srcOrd, inputStructSizes[ordinal]);
        return nested == null ? null : ((StructRowAdapter) childAdapters[ordinal]).adapt(nested);
      }
      return inputRow.getStruct(srcOrd, numFields);
    }

    @Override
    public ArrayData getArray(int ordinal) {
      int srcOrd = inputOrdinals[ordinal];
      if (srcOrd < 0) {
        return defaultRow.getArray(ordinal);
      }
      if (childAdapters[ordinal] != null) {
        ArrayData array = inputRow.getArray(srcOrd);
        return array == null ? null : (ArrayData) childAdapters[ordinal].adaptValue(array);
      }
      return inputRow.getArray(srcOrd);
    }

    @Override
    public MapData getMap(int ordinal) {
      int srcOrd = inputOrdinals[ordinal];
      if (srcOrd < 0) {
        return defaultRow.getMap(ordinal);
      }
      if (childAdapters[ordinal] != null) {
        MapData map = inputRow.getMap(srcOrd);
        return map == null ? null : (MapData) childAdapters[ordinal].adaptValue(map);
      }
      return inputRow.getMap(srcOrd);
    }

    @Override
    public Object get(int ordinal, DataType dataType) {
      int srcOrd = inputOrdinals[ordinal];
      if (srcOrd < 0) {
        return defaultRow.get(ordinal, dataType);
      }
      if (childAdapters[ordinal] != null) {
        Object value = inputRow.get(srcOrd, inputDataTypes[ordinal]);
        return value == null ? null : childAdapters[ordinal].adaptValue(value);
      }
      return inputRow.get(srcOrd, dataType);
    }
  }
}
