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

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.apache.arrow.memory.ArrowBuf;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.vector.BaseFixedWidthVector;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.BitVector;
import org.apache.arrow.vector.BitVectorHelper;
import org.apache.arrow.vector.DateDayVector;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.FixedSizeBinaryVector;
import org.apache.arrow.vector.Float4Vector;
import org.apache.arrow.vector.Float8Vector;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.TimeMicroVector;
import org.apache.arrow.vector.TimeStampMicroTZVector;
import org.apache.arrow.vector.TimeStampMicroVector;
import org.apache.arrow.vector.TimeStampNanoTZVector;
import org.apache.arrow.vector.TimeStampNanoVector;
import org.apache.arrow.vector.VarBinaryVector;
import org.apache.arrow.vector.types.FloatingPointPrecision;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.iceberg.MetadataColumns;
import org.apache.iceberg.arrow.ArrowAllocation;
import org.apache.iceberg.arrow.ArrowSchemaUtil;
import org.apache.iceberg.arrow.vectorized.parquet.VectorizedColumnIterator;
import org.apache.iceberg.parquet.ColumnIterator;
import org.apache.iceberg.parquet.ParquetUtil;
import org.apache.iceberg.parquet.ParquetValueReader;
import org.apache.iceberg.parquet.VectorizedReader;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.variants.Variant;
import org.apache.parquet.column.ColumnDescriptor;
import org.apache.parquet.column.Dictionary;
import org.apache.parquet.column.page.PageReadStore;
import org.apache.parquet.hadoop.metadata.ColumnChunkMetaData;
import org.apache.parquet.hadoop.metadata.ColumnPath;
import org.apache.parquet.schema.GroupType;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.PrimitiveType;

/**
 * {@link VectorizedReader VectorReader(s)} that read in a batch of values into Arrow vectors. It
 * also takes care of allocating the right kind of Arrow vectors depending on the corresponding
 * Iceberg/Parquet data types.
 */
public class VectorizedArrowReader implements VectorizedReader<VectorHolder> {
  public static final int DEFAULT_BATCH_SIZE = 5000;
  private static final Integer UNKNOWN_WIDTH = null;
  private static final int AVERAGE_VARIABLE_WIDTH_RECORD_SIZE = 10;

  private final ColumnDescriptor columnDescriptor;
  private final VectorizedColumnIterator vectorizedColumnIterator;
  private final Types.NestedField icebergField;
  private final BufferAllocator rootAlloc;

  private int batchSize;
  private FieldVector vec;
  private Integer typeWidth;
  private ReadType readType;
  private NullabilityHolder nullabilityHolder;

  // In cases when Parquet employs fall back to plain encoding, we eagerly decode the dictionary
  // encoded pages
  // before storing the values in the Arrow vector. This means even if the dictionary is present,
  // data
  // present in the vector may not necessarily be dictionary encoded.
  private Dictionary dictionary;

  public VectorizedArrowReader(
      ColumnDescriptor desc,
      Types.NestedField icebergField,
      BufferAllocator ra,
      boolean setArrowValidityVector) {
    this.icebergField = icebergField;
    this.columnDescriptor = desc;
    this.rootAlloc = ra;
    this.vectorizedColumnIterator = new VectorizedColumnIterator(desc, "", setArrowValidityVector);
  }

  private VectorizedArrowReader() {
    this(null);
  }

  private VectorizedArrowReader(Types.NestedField icebergField) {
    this.icebergField = icebergField;
    this.batchSize = DEFAULT_BATCH_SIZE;
    this.columnDescriptor = null;
    this.rootAlloc = null;
    this.vectorizedColumnIterator = null;
  }

  private enum ReadType {
    FIXED_LENGTH_DECIMAL,
    INT_BACKED_DECIMAL,
    LONG_BACKED_DECIMAL,
    VARCHAR,
    VARBINARY,
    FIXED_WIDTH_BINARY,
    BOOLEAN,
    INT,
    LONG,
    FLOAT,
    DOUBLE,
    TIMESTAMP_MILLIS,
    TIMESTAMP_INT96,
    TIME_MICROS,
    UUID,
    DICTIONARY
  }

  protected Types.NestedField icebergField() {
    return icebergField;
  }

  @Override
  public void setBatchSize(int batchSize) {
    this.batchSize = (batchSize == 0) ? DEFAULT_BATCH_SIZE : batchSize;
    this.vectorizedColumnIterator.setBatchSize(batchSize);
  }

  void registerStructPresence(NullabilityHolder structNulls, int structDefinitionLevel) {
    vectorizedColumnIterator.addStructPresence(structNulls, structDefinitionLevel);
  }

  VectorizedArrowReader fileBackedLeaf() {
    return vectorizedColumnIterator != null ? this : null;
  }

  @Override
  public VectorHolder read(VectorHolder reuse, int numValsToRead) {
    boolean dictEncoded = vectorizedColumnIterator.producesDictionaryEncodedVector();
    if (reuse == null
        || (!dictEncoded && readType == ReadType.DICTIONARY)
        || (dictEncoded && readType != ReadType.DICTIONARY)) {
      // The vector may already exist but be of a different type, clear it
      if (vec != null) {
        vec.close();
        vec = null;
      }

      allocateFieldVector(dictEncoded);
      nullabilityHolder = new NullabilityHolder(batchSize);
    } else {
      vec.setValueCount(0);
      nullabilityHolder.reset();
    }
    if (vectorizedColumnIterator.hasNext()) {
      if (dictEncoded) {
        vectorizedColumnIterator.dictionaryBatchReader().nextBatch(vec, -1, nullabilityHolder);
      } else {
        switch (readType) {
          case VARBINARY:
          case VARCHAR:
            vectorizedColumnIterator
                .varWidthTypeBatchReader()
                .nextBatch(vec, -1, nullabilityHolder);
            break;
          case BOOLEAN:
            vectorizedColumnIterator.booleanBatchReader().nextBatch(vec, -1, nullabilityHolder);
            break;
          case INT:
          case INT_BACKED_DECIMAL:
            vectorizedColumnIterator
                .integerBatchReader()
                .nextBatch(vec, typeWidth, nullabilityHolder);
            break;
          case LONG:
          case LONG_BACKED_DECIMAL:
            vectorizedColumnIterator.longBatchReader().nextBatch(vec, typeWidth, nullabilityHolder);
            break;
          case FLOAT:
            vectorizedColumnIterator
                .floatBatchReader()
                .nextBatch(vec, typeWidth, nullabilityHolder);
            break;
          case DOUBLE:
            vectorizedColumnIterator
                .doubleBatchReader()
                .nextBatch(vec, typeWidth, nullabilityHolder);
            break;
          case TIMESTAMP_MILLIS:
            vectorizedColumnIterator
                .timestampMillisBatchReader()
                .nextBatch(vec, typeWidth, nullabilityHolder);
            break;
          case TIMESTAMP_INT96:
            vectorizedColumnIterator
                .timestampInt96BatchReader()
                .nextBatch(vec, typeWidth, nullabilityHolder);
            break;
          case UUID:
          case FIXED_WIDTH_BINARY:
          case FIXED_LENGTH_DECIMAL:
            vectorizedColumnIterator
                .fixedSizeBinaryBatchReader()
                .nextBatch(vec, typeWidth, nullabilityHolder);
            break;
        }
      }
    }
    Preconditions.checkState(
        vec.getValueCount() == numValsToRead,
        "Number of values read, %s, does not equal expected, %s",
        vec.getValueCount(),
        numValsToRead);
    return new VectorHolder(
        columnDescriptor, vec, dictEncoded, dictionary, nullabilityHolder, icebergField);
  }

  private void allocateFieldVector(boolean dictionaryEncodedVector) {
    // Allocate-only: caller must ensure there is no active vector in use.
    Preconditions.checkState(
        vec == null,
        "Allocation must be called only when the previous vector instance was released");
    if (dictionaryEncodedVector) {
      allocateDictEncodedVector();
    } else {
      Field arrowField = ArrowSchemaUtil.convert(getPhysicalType(columnDescriptor, icebergField));
      if (columnDescriptor.getPrimitiveType().getLogicalTypeAnnotation() != null) {
        allocateVectorBasedOnLogicalType(columnDescriptor.getPrimitiveType(), arrowField);
      } else {
        allocateVectorBasedOnTypeName(columnDescriptor.getPrimitiveType(), arrowField);
      }
    }
  }

  private static Types.NestedField getPhysicalType(
      ColumnDescriptor desc, Types.NestedField logicalType) {
    PrimitiveType primitive = desc.getPrimitiveType();
    PrimitiveType.PrimitiveTypeName typeName = primitive.getPrimitiveTypeName();
    Types.NestedField physicalType = logicalType;
    if (primitive.getLogicalTypeAnnotation()
        instanceof LogicalTypeAnnotation.DecimalLogicalTypeAnnotation) {
      org.apache.iceberg.types.Type type;
      if (PrimitiveType.PrimitiveTypeName.INT64.equals(typeName)) {
        // Use BigIntVector for long backed decimal
        type = Types.LongType.get();
      } else if (PrimitiveType.PrimitiveTypeName.INT32.equals(typeName)) {
        // Use IntVector for int backed decimal
        type = Types.IntegerType.get();
      } else {
        // Use FixedSizeBinaryVector for binary backed decimal
        type = Types.FixedType.ofLength(primitive.getTypeLength());
      }
      // drop initialDefault/writeDefault: they are typed for the logical (decimal) type and
      // cannot be cast to the underlying physical type
      physicalType =
          Types.NestedField.from(logicalType)
              .ofType(type)
              .withInitialDefault(null)
              .withWriteDefault(null)
              .build();
    }

    return physicalType;
  }

  private void allocateDictEncodedVector() {
    Field field =
        new Field(
            icebergField.name(),
            new FieldType(
                icebergField.isOptional(), new ArrowType.Int(Integer.SIZE, true), null, null),
            null);
    this.vec = field.createVector(rootAlloc);
    ((IntVector) vec).allocateNew(batchSize);
    this.typeWidth = (int) IntVector.TYPE_WIDTH;
    this.readType = ReadType.DICTIONARY;
  }

  private void allocateVectorBasedOnLogicalType(PrimitiveType primitive, Field arrowField) {
    LogicalTypeVisitorResult logicalTypeVisitorResult =
        primitive
            .getLogicalTypeAnnotation()
            .accept(new LogicalTypeVisitor(arrowField, primitive))
            .orElseThrow(
                () ->
                    new UnsupportedOperationException(
                        "Unsupported logical type: " + primitive.getOriginalType()));
    this.readType = logicalTypeVisitorResult.readType;
    this.typeWidth = logicalTypeVisitorResult.typeWidth;
    this.vec = logicalTypeVisitorResult.vec;
  }

  private void allocateVectorBasedOnTypeName(PrimitiveType primitive, Field arrowField) {
    switch (primitive.getPrimitiveTypeName()) {
      case FIXED_LEN_BYTE_ARRAY:
        int len;
        if (icebergField.type() instanceof Types.UUIDType) {
          len = 16;
          this.readType = ReadType.UUID;
        } else {
          len = ((Types.FixedType) icebergField.type()).length();
          this.readType = ReadType.FIXED_WIDTH_BINARY;
        }
        this.vec = arrowField.createVector(rootAlloc);
        vec.setInitialCapacity(batchSize * len);
        vec.allocateNew();
        this.typeWidth = len;
        break;
      case BINARY:
        this.vec = arrowField.createVector(rootAlloc);
        // TODO: Possibly use the uncompressed page size info to set the initial capacity
        vec.setInitialCapacity(batchSize * AVERAGE_VARIABLE_WIDTH_RECORD_SIZE);
        vec.allocateNewSafe();
        this.readType = ReadType.VARBINARY;
        this.typeWidth = UNKNOWN_WIDTH;
        break;
      case INT32:
        Field intField =
            new Field(
                icebergField.name(),
                new FieldType(
                    icebergField.isOptional(), new ArrowType.Int(Integer.SIZE, true), null, null),
                null);
        this.vec = intField.createVector(rootAlloc);
        ((IntVector) vec).allocateNew(batchSize);
        this.readType = ReadType.INT;
        this.typeWidth = (int) IntVector.TYPE_WIDTH;
        break;
      case INT96:
        // Impala & Spark used to write timestamps as INT96 by default. For backwards
        // compatibility we try to read INT96 as timestamps. But INT96 is not recommended
        // and deprecated (see https://issues.apache.org/jira/browse/PARQUET-323)
        int length = BigIntVector.TYPE_WIDTH;
        this.readType = ReadType.TIMESTAMP_INT96;
        this.vec = arrowField.createVector(rootAlloc);
        vec.setInitialCapacity(batchSize * length);
        vec.allocateNew();
        this.typeWidth = length;
        break;
      case FLOAT:
        Field floatField =
            new Field(
                icebergField.name(),
                new FieldType(
                    icebergField.isOptional(),
                    new ArrowType.FloatingPoint(FloatingPointPrecision.SINGLE),
                    null,
                    null),
                null);
        this.vec = floatField.createVector(rootAlloc);
        ((Float4Vector) vec).allocateNew(batchSize);
        this.readType = ReadType.FLOAT;
        this.typeWidth = (int) Float4Vector.TYPE_WIDTH;
        break;
      case BOOLEAN:
        this.vec = arrowField.createVector(rootAlloc);
        ((BitVector) vec).allocateNew(batchSize);
        this.readType = ReadType.BOOLEAN;
        this.typeWidth = UNKNOWN_WIDTH;
        break;
      case INT64:
        this.vec = arrowField.createVector(rootAlloc);
        ((BigIntVector) vec).allocateNew(batchSize);
        this.readType = ReadType.LONG;
        this.typeWidth = (int) BigIntVector.TYPE_WIDTH;
        break;
      case DOUBLE:
        this.vec = arrowField.createVector(rootAlloc);
        ((Float8Vector) vec).allocateNew(batchSize);
        this.readType = ReadType.DOUBLE;
        this.typeWidth = (int) Float8Vector.TYPE_WIDTH;
        break;
      default:
        throw new UnsupportedOperationException("Unsupported type: " + primitive);
    }
  }

  @Override
  public void setRowGroupInfo(PageReadStore source, Map<ColumnPath, ColumnChunkMetaData> metadata) {
    ColumnChunkMetaData chunkMetaData = metadata.get(ColumnPath.get(columnDescriptor.getPath()));
    this.dictionary =
        vectorizedColumnIterator.setRowGroupInfo(
            source.getPageReader(columnDescriptor),
            !ParquetUtil.hasNonDictionaryPages(chunkMetaData));
  }

  @Override
  public void close() {
    if (vec != null) {
      vec.close();
    }
  }

  @Override
  public String toString() {
    return columnDescriptor.toString();
  }

  public static VectorizedArrowReader nulls() {
    return NullVectorReader.INSTANCE;
  }

  public static VectorizedArrowReader positions() {
    return new PositionVectorReader(false);
  }

  public static VectorizedArrowReader positionsWithSetArrowValidityVector() {
    return new PositionVectorReader(true);
  }

  public static VectorizedArrowReader rowIds(Long baseRowId, VectorizedArrowReader idReader) {
    if (baseRowId != null) {
      return new RowIdVectorReader(baseRowId, idReader);
    } else {
      return nulls();
    }
  }

  public static VectorizedArrowReader lastUpdated(
      Long baseRowId, Long fileLastUpdated, VectorizedArrowReader seqReader) {
    if (fileLastUpdated != null && baseRowId != null) {
      return new LastUpdatedVectorReader(
          MetadataColumns.LAST_UPDATED_SEQUENCE_NUMBER, fileLastUpdated, seqReader);
    } else {
      return nulls();
    }
  }

  public static VectorizedReader<?> replaceWithMetadataReader(
      Types.NestedField icebergField,
      VectorizedReader<?> reader,
      Map<Integer, ?> idToConstant,
      boolean setArrowValidityVector) {
    int id = icebergField.fieldId();
    if (id == MetadataColumns.ROW_ID.fieldId()) {
      Long baseRowId = (Long) idToConstant.get(id);
      Preconditions.checkArgument(
          baseRowId != null || reader == null,
          "Cannot read %s: the file stores the column but has no first row ID to inherit",
          MetadataColumns.ROW_ID.name());
      return rowIds(baseRowId, (VectorizedArrowReader) reader);
    } else if (id == MetadataColumns.LAST_UPDATED_SEQUENCE_NUMBER.fieldId()) {
      Long baseRowId = (Long) idToConstant.get(MetadataColumns.ROW_ID.fieldId());
      Long fileSeqNumber = (Long) idToConstant.get(id);
      Preconditions.checkArgument(
          fileSeqNumber != null || reader == null,
          "Cannot read %s: the file stores the column but has no data sequence number to inherit",
          MetadataColumns.LAST_UPDATED_SEQUENCE_NUMBER.name());
      Preconditions.checkArgument(
          baseRowId != null || reader == null,
          "Cannot read %s: the file stores the column but has no first row ID, so null values cannot be inherited",
          MetadataColumns.LAST_UPDATED_SEQUENCE_NUMBER.name());
      return VectorizedArrowReader.lastUpdated(
          baseRowId, fileSeqNumber, (VectorizedArrowReader) reader);
    } else if (id == MetadataColumns.LAST_UPDATED_TIMESTAMP.fieldId()) {
      Long fileTimestamp = (Long) idToConstant.get(id);
      if (fileTimestamp != null) {
        return new LastUpdatedVectorReader(
            MetadataColumns.LAST_UPDATED_TIMESTAMP, fileTimestamp, (VectorizedArrowReader) reader);
      }

      Preconditions.checkArgument(
          reader == null,
          "Cannot read %s: the file stores the column but has no snapshot timestamp to inherit",
          MetadataColumns.LAST_UPDATED_TIMESTAMP.name());
      return nulls();
    } else if (idToConstant.containsKey(id)) {
      // containsKey is used because the constant may be null
      return new ConstantVectorReader<>(icebergField, idToConstant.get(id));
    } else if (id == MetadataColumns.ROW_POSITION.fieldId()) {
      if (setArrowValidityVector) {
        return positionsWithSetArrowValidityVector();
      } else {
        return VectorizedArrowReader.positions();
      }
    } else if (id == MetadataColumns.IS_DELETED.fieldId()) {
      return new DeletedVectorReader();
    }

    return reader;
  }

  private static final class LogicalTypeVisitorResult {
    private final FieldVector vec;
    private final Integer typeWidth;
    private final ReadType readType;

    LogicalTypeVisitorResult(FieldVector vec, ReadType readType, Integer typeWidth) {
      this.vec = vec;
      this.typeWidth = typeWidth;
      this.readType = readType;
    }
  }

  private final class LogicalTypeVisitor
      implements LogicalTypeAnnotation.LogicalTypeAnnotationVisitor<LogicalTypeVisitorResult> {
    private final Field arrowField;
    private final PrimitiveType primitive;

    LogicalTypeVisitor(Field arrowField, PrimitiveType primitive) {
      this.arrowField = arrowField;
      this.primitive = primitive;
    }

    @Override
    public Optional<LogicalTypeVisitorResult> visit(
        LogicalTypeAnnotation.StringLogicalTypeAnnotation stringLogicalType) {
      return allocateVectorForEnumJsonBsonString();
    }

    @Override
    public Optional<LogicalTypeVisitorResult> visit(
        LogicalTypeAnnotation.EnumLogicalTypeAnnotation enumLogicalType) {
      return allocateVectorForEnumJsonBsonString();
    }

    @Override
    public Optional<LogicalTypeVisitorResult> visit(
        LogicalTypeAnnotation.UUIDLogicalTypeAnnotation uuidLogicalType) {
      FieldVector vector = arrowField.createVector(rootAlloc);
      ((FixedSizeBinaryVector) vector).allocateNew(batchSize);
      return Optional.of(
          new LogicalTypeVisitorResult(vector, ReadType.UUID, primitive.getTypeLength()));
    }

    @Override
    public Optional<LogicalTypeVisitorResult> visit(
        LogicalTypeAnnotation.DecimalLogicalTypeAnnotation decimalLogicalType) {
      FieldVector vector = arrowField.createVector(rootAlloc);
      switch (primitive.getPrimitiveTypeName()) {
        case BINARY:
        case FIXED_LEN_BYTE_ARRAY:
          ((FixedSizeBinaryVector) vector).allocateNew(batchSize);
          return Optional.of(
              new LogicalTypeVisitorResult(
                  vector, ReadType.FIXED_LENGTH_DECIMAL, primitive.getTypeLength()));
        case INT64:
          ((BigIntVector) vector).allocateNew(batchSize);
          return Optional.of(
              new LogicalTypeVisitorResult(
                  vector, ReadType.LONG_BACKED_DECIMAL, (int) BigIntVector.TYPE_WIDTH));
        case INT32:
          ((IntVector) vector).allocateNew(batchSize);
          return Optional.of(
              new LogicalTypeVisitorResult(
                  vector, ReadType.INT_BACKED_DECIMAL, (int) IntVector.TYPE_WIDTH));
        default:
          throw new UnsupportedOperationException(
              "Unsupported base type for decimal: " + primitive.getPrimitiveTypeName());
      }
    }

    @Override
    public Optional<LogicalTypeVisitorResult> visit(
        LogicalTypeAnnotation.DateLogicalTypeAnnotation dateLogicalType) {
      FieldVector vector = arrowField.createVector(rootAlloc);
      ((DateDayVector) vector).allocateNew(batchSize);
      return Optional.of(
          new LogicalTypeVisitorResult(vector, ReadType.INT, (int) IntVector.TYPE_WIDTH));
    }

    @Override
    public Optional<LogicalTypeVisitorResult> visit(
        LogicalTypeAnnotation.TimeLogicalTypeAnnotation timeLogicalType) {
      FieldVector vector = arrowField.createVector(rootAlloc);
      ((TimeMicroVector) vector).allocateNew(batchSize);
      return Optional.of(
          new LogicalTypeVisitorResult(vector, ReadType.LONG, (int) TimeMicroVector.TYPE_WIDTH));
    }

    @Override
    public Optional<LogicalTypeVisitorResult> visit(
        LogicalTypeAnnotation.TimestampLogicalTypeAnnotation timestampLogicalType) {
      switch (timestampLogicalType.getUnit()) {
        case MILLIS:
          Field bigIntField =
              new Field(
                  icebergField.name(),
                  new FieldType(
                      icebergField.isOptional(), new ArrowType.Int(Long.SIZE, true), null, null),
                  null);
          FieldVector millisVector = bigIntField.createVector(rootAlloc);
          ((BigIntVector) millisVector).allocateNew(batchSize);
          return Optional.of(
              new LogicalTypeVisitorResult(
                  millisVector, ReadType.TIMESTAMP_MILLIS, (int) BigIntVector.TYPE_WIDTH));
        case MICROS:
          FieldVector microsVector = arrowField.createVector(rootAlloc);
          if (((Types.TimestampType) icebergField.type()).shouldAdjustToUTC()) {
            ((TimeStampMicroTZVector) microsVector).allocateNew(batchSize);
          } else {
            ((TimeStampMicroVector) microsVector).allocateNew(batchSize);
          }

          return Optional.of(
              new LogicalTypeVisitorResult(
                  microsVector, ReadType.LONG, (int) BigIntVector.TYPE_WIDTH));
        case NANOS:
          FieldVector nanosVector = arrowField.createVector(rootAlloc);
          if (((Types.TimestampNanoType) icebergField.type()).shouldAdjustToUTC()) {
            ((TimeStampNanoTZVector) nanosVector).allocateNew(batchSize);
          } else {
            ((TimeStampNanoVector) nanosVector).allocateNew(batchSize);
          }

          return Optional.of(
              new LogicalTypeVisitorResult(
                  nanosVector, ReadType.LONG, (int) BigIntVector.TYPE_WIDTH));
      }

      return Optional.empty();
    }

    @Override
    public Optional<LogicalTypeVisitorResult> visit(
        LogicalTypeAnnotation.IntLogicalTypeAnnotation intLogicalType) {
      int bitWidth = intLogicalType.getBitWidth();

      if (bitWidth == 8 || bitWidth == 16 || bitWidth == 32) {
        // Iceberg has no unsigned integer type. Reading UINT32 into a 32-bit signed value would
        // silently produce negative results for inputs above Integer.MAX_VALUE. UINT8 and UINT16
        // both fit losslessly in a signed int32 and are allowed, matching the policy in
        // BaseParquetReaders for the non-vectorized path.
        Preconditions.checkArgument(
            intLogicalType.isSigned() || bitWidth < 32, "Cannot read UINT32 as an int value");
        Field intField =
            new Field(
                icebergField.name(),
                new FieldType(
                    icebergField.isOptional(), new ArrowType.Int(Integer.SIZE, true), null, null),
                null);
        FieldVector vector = intField.createVector(rootAlloc);
        ((IntVector) vector).allocateNew(batchSize);
        return Optional.of(
            new LogicalTypeVisitorResult(vector, ReadType.INT, (int) IntVector.TYPE_WIDTH));
      } else if (bitWidth == 64) {
        Preconditions.checkArgument(
            intLogicalType.isSigned(), "Cannot read UINT64 as a long value");
        Field longField =
            new Field(
                icebergField.name(),
                new FieldType(
                    icebergField.isOptional(), new ArrowType.Int(Long.SIZE, true), null, null),
                null);
        FieldVector vector = longField.createVector(rootAlloc);
        ((BigIntVector) vector).allocateNew(batchSize);
        return Optional.of(
            new LogicalTypeVisitorResult(vector, ReadType.LONG, (int) BigIntVector.TYPE_WIDTH));
      }

      return Optional.empty();
    }

    private Optional<LogicalTypeVisitorResult> allocateVectorForEnumJsonBsonString() {
      FieldVector vector = arrowField.createVector(rootAlloc);
      // TODO: Possibly use the uncompressed page size info to set the initial capacity
      vector.setInitialCapacity(batchSize * AVERAGE_VARIABLE_WIDTH_RECORD_SIZE);
      vector.allocateNewSafe();
      return Optional.of(new LogicalTypeVisitorResult(vector, ReadType.VARCHAR, UNKNOWN_WIDTH));
    }

    @Override
    public Optional<LogicalTypeVisitorResult> visit(
        LogicalTypeAnnotation.JsonLogicalTypeAnnotation jsonLogicalType) {
      return allocateVectorForEnumJsonBsonString();
    }

    @Override
    public Optional<LogicalTypeVisitorResult> visit(
        LogicalTypeAnnotation.BsonLogicalTypeAnnotation bsonLogicalType) {
      return allocateVectorForEnumJsonBsonString();
    }
  }

  private static final class NullVectorReader extends VectorizedArrowReader {
    private static final NullVectorReader INSTANCE = new NullVectorReader();

    @Override
    public VectorHolder read(VectorHolder reuse, int numValsToRead) {
      return VectorHolder.dummyHolder(numValsToRead);
    }

    @Override
    public void setRowGroupInfo(
        PageReadStore source, Map<ColumnPath, ColumnChunkMetaData> metadata) {}

    @Override
    public String toString() {
      return "NullReader";
    }

    @Override
    public void setBatchSize(int batchSize) {}
  }

  private static final class PositionVectorReader extends VectorizedArrowReader {
    private static final Field ROW_POSITION_ARROW_FIELD =
        ArrowSchemaUtil.convert(MetadataColumns.ROW_POSITION);
    private final boolean setArrowValidityVector;
    private long rowStart;
    private int batchSize;
    private NullabilityHolder nulls;

    PositionVectorReader(boolean setArrowValidityVector) {
      super(MetadataColumns.ROW_POSITION);
      this.setArrowValidityVector = setArrowValidityVector;
    }

    @Override
    public VectorHolder read(VectorHolder reuse, int numValsToRead) {
      FieldVector vec;
      if (reuse == null) {
        vec = newVector(batchSize);
      } else {
        vec = reuse.vector();
        vec.setValueCount(0);
      }

      ArrowBuf dataBuffer = vec.getDataBuffer();
      for (int i = 0; i < numValsToRead; i += 1) {
        dataBuffer.setLong((long) i * Long.BYTES, rowStart + i);
      }

      if (setArrowValidityVector) {
        ArrowBuf validityBuffer = vec.getValidityBuffer();
        for (int i = 0; i < numValsToRead; i += 1) {
          BitVectorHelper.setBit(validityBuffer, i);
        }
      }

      rowStart += numValsToRead;
      vec.setValueCount(numValsToRead);

      return new VectorHolder.PositionVectorHolder(vec, MetadataColumns.ROW_POSITION, nulls);
    }

    private static BigIntVector newVector(int valueCount) {
      BigIntVector vector =
          (BigIntVector) ROW_POSITION_ARROW_FIELD.createVector(ArrowAllocation.rootAllocator());
      vector.allocateNew(valueCount);
      return vector;
    }

    @Override
    public void setRowGroupInfo(
        PageReadStore source, Map<ColumnPath, ColumnChunkMetaData> metadata) {
      this.rowStart =
          source
              .getRowIndexOffset()
              .orElseThrow(
                  () ->
                      new IllegalArgumentException(
                          "PageReadStore does not contain row index offset"));
    }

    @Override
    public String toString() {
      return getClass().toString();
    }

    @Override
    public void setBatchSize(int batchSize) {
      // resolve the batch size first: the vector and the nullability holder must be sized
      // consistently, otherwise a zero batch size pairs a full sized vector with an empty holder
      // and every null check on the returned holder fails
      this.batchSize = (batchSize == 0) ? DEFAULT_BATCH_SIZE : batchSize;
      if (nulls == null || nulls.size() < this.batchSize) {
        this.nulls = newNullabilityHolder(this.batchSize);
      }
    }

    @Override
    public void close() {
      // don't close vectors as they are not owned by readers
    }
  }

  private static final class RowIdVectorReader extends VectorizedArrowReader {
    private static final Field ROW_ID_ARROW_FIELD = ArrowSchemaUtil.convert(MetadataColumns.ROW_ID);

    private final long firstRowId;
    private final VectorizedReader<VectorHolder> idReader;
    private final VectorizedReader<VectorHolder> posReader;
    private NullabilityHolder nulls;
    private BigIntVector vec;
    private int batchSize = DEFAULT_BATCH_SIZE;

    private RowIdVectorReader(long firstRowId, VectorizedArrowReader idReader) {
      this.firstRowId = firstRowId;
      this.idReader = idReader != null ? idReader : nulls();
      this.posReader = new PositionVectorReader(true);
    }

    @Override
    public VectorHolder read(VectorHolder reuse, int numValsToRead) {
      FieldVector positions = null;
      FieldVector ids = null;

      try {
        positions = posReader.read(null, numValsToRead).vector();
        VectorHolder idsHolder = idReader.read(null, numValsToRead);
        ids = idsHolder.vector();
        ArrowVectorAccessor<?, String, ?, ?> idsAccessor =
            ids == null ? null : ArrowVectorAccessors.getVectorAccessor(idsHolder);

        BigIntVector rowIds = resultVector(reuse);
        ArrowBuf dataBuffer = rowIds.getDataBuffer();
        for (int i = 0; i < numValsToRead; i += 1) {
          long bufferOffset = (long) i * Long.BYTES;
          if (idsAccessor == null || isNull(idsHolder, i)) {
            long rowId = firstRowId + (Long) positions.getObject(i);
            dataBuffer.setLong(bufferOffset, rowId);
          } else {
            long materializedRowId = idsAccessor.getLong(i);
            dataBuffer.setLong(bufferOffset, materializedRowId);
          }
        }

        rowIds.setValueCount(numValsToRead);
        return VectorHolder.vectorHolder(rowIds, MetadataColumns.ROW_ID, nulls);
      } finally {
        if (positions != null) {
          positions.close();
        }

        if (ids != null) {
          ids.close();
        }
      }
    }

    @Override
    public void setRowGroupInfo(
        PageReadStore source, Map<ColumnPath, ColumnChunkMetaData> metadata) {
      idReader.setRowGroupInfo(source, metadata);
      posReader.setRowGroupInfo(source, metadata);
    }

    @Override
    public void setBatchSize(int batchSize) {
      this.batchSize = (batchSize == 0) ? DEFAULT_BATCH_SIZE : batchSize;
      if (nulls == null || nulls.size() < this.batchSize) {
        this.nulls = newNullabilityHolder(this.batchSize);
      }

      // release the result vector when the batch grows, so the next read allocates one that fits
      if (vec != null && vec.getValueCapacity() < this.batchSize) {
        vec.close();
        this.vec = null;
      }

      idReader.setBatchSize(this.batchSize);
      posReader.setBatchSize(this.batchSize);
    }

    /**
     * Returns the vector this batch is written into, which the reader owns and closes.
     *
     * <p>{@code reuse} is used the same way the parent reader uses it: a null holder means the
     * caller does not want the previous vector reused, so it is released and reallocated, while a
     * non-null holder keeps the current vector. Vectors are allocated for a full batch, so a batch
     * always fits.
     */
    private BigIntVector resultVector(VectorHolder reuse) {
      if (reuse != null && vec != null) {
        vec.setValueCount(0);
      } else {
        if (vec != null) {
          vec.close();
        }

        this.vec = allocateBigIntVector(ROW_ID_ARROW_FIELD, batchSize);
      }

      return vec;
    }

    @Override
    public void close() {
      if (vec != null) {
        vec.close();
        this.vec = null;
      }

      idReader.close();
      posReader.close();
    }
  }

  private static final class LastUpdatedVectorReader extends VectorizedArrowReader {
    private final Types.NestedField field;
    private final Field arrowField;
    private final long fileLastUpdated;
    private final VectorizedReader<VectorHolder> storedReader;
    private NullabilityHolder nulls;
    private BaseFixedWidthVector vec;
    private int batchSize = DEFAULT_BATCH_SIZE;

    private LastUpdatedVectorReader(
        Types.NestedField field,
        long fileLastUpdated,
        VectorizedReader<VectorHolder> storedReader) {
      this.field = field;
      this.arrowField = ArrowSchemaUtil.convert(field);
      this.fileLastUpdated = fileLastUpdated;
      this.storedReader = storedReader == null ? nulls() : storedReader;
    }

    @Override
    public VectorHolder read(VectorHolder reuse, int numValsToRead) {
      FieldVector storedValues = null;
      try {
        VectorHolder storedHolder = storedReader.read(null, numValsToRead);
        storedValues = storedHolder.vector();
        ArrowVectorAccessor<?, String, ?, ?> storedAccessor =
            storedValues == null ? null : ArrowVectorAccessors.getVectorAccessor(storedHolder);

        BaseFixedWidthVector lastUpdated = resultVector(reuse);
        ArrowBuf dataBuffer = lastUpdated.getDataBuffer();
        for (int i = 0; i < numValsToRead; i += 1) {
          long bufferOffset = (long) i * Long.BYTES;
          if (storedAccessor == null || isNull(storedHolder, i)) {
            dataBuffer.setLong(bufferOffset, fileLastUpdated);
          } else {
            dataBuffer.setLong(bufferOffset, storedAccessor.getLong(i));
          }
        }

        lastUpdated.setValueCount(numValsToRead);
        return VectorHolder.vectorHolder(lastUpdated, field, nulls);
      } finally {
        if (storedValues != null) {
          storedValues.close();
        }
      }
    }

    @Override
    public void setRowGroupInfo(
        PageReadStore source, Map<ColumnPath, ColumnChunkMetaData> metadata) {
      storedReader.setRowGroupInfo(source, metadata);
    }

    @Override
    public void setBatchSize(int batchSize) {
      this.batchSize = (batchSize == 0) ? DEFAULT_BATCH_SIZE : batchSize;
      if (nulls == null || nulls.size() < this.batchSize) {
        this.nulls = newNullabilityHolder(this.batchSize);
      }

      // release the result vector when the batch grows, so the next read allocates one that fits
      if (vec != null && vec.getValueCapacity() < this.batchSize) {
        vec.close();
        this.vec = null;
      }

      storedReader.setBatchSize(this.batchSize);
    }

    /**
     * Returns the vector this batch is written into, which the reader owns and closes.
     *
     * <p>{@code reuse} is used the same way the parent reader uses it: a null holder means the
     * caller does not want the previous vector reused, so it is released and reallocated, while a
     * non-null holder keeps the current vector. Vectors are allocated for a full batch, so a batch
     * always fits.
     */
    private BaseFixedWidthVector resultVector(VectorHolder reuse) {
      if (reuse != null && vec != null) {
        vec.setValueCount(0);
      } else {
        if (vec != null) {
          vec.close();
        }

        // a BigIntVector or a TimeStampMicroTZVector, both of which store the value as a long
        this.vec = (BaseFixedWidthVector) arrowField.createVector(ArrowAllocation.rootAllocator());
        vec.allocateNew(batchSize);
      }

      return vec;
    }

    @Override
    public void close() {
      if (vec != null) {
        vec.close();
        this.vec = null;
      }

      storedReader.close();
    }
  }

  private static boolean isNull(VectorHolder holder, int index) {
    return holder.nullabilityHolder().isNullAt(index) == 1;
  }

  private static BigIntVector allocateBigIntVector(Field field, int valueCount) {
    BigIntVector vector = (BigIntVector) field.createVector(ArrowAllocation.rootAllocator());
    vector.allocateNew(valueCount);
    return vector;
  }

  private static NullabilityHolder newNullabilityHolder(int size) {
    NullabilityHolder nullabilityHolder = new NullabilityHolder(size);
    nullabilityHolder.setNotNulls(0, size);
    return nullabilityHolder;
  }

  /**
   * A Dummy Vector Reader which doesn't actually read files, instead it returns a dummy
   * VectorHolder which indicates the constant value which should be used for this column.
   *
   * @param <T> The constant value to use
   */
  public static class ConstantVectorReader<T> extends VectorizedArrowReader {
    private final T value;

    public ConstantVectorReader(Types.NestedField icebergField, T value) {
      super(icebergField);
      this.value = value;
    }

    @Override
    public VectorHolder read(VectorHolder reuse, int numValsToRead) {
      return VectorHolder.constantHolder(icebergField(), numValsToRead, value);
    }

    @Override
    public void setRowGroupInfo(
        PageReadStore source, Map<ColumnPath, ColumnChunkMetaData> metadata) {}

    @Override
    public String toString() {
      return String.format("ConstantReader: %s", value);
    }

    @Override
    public void setBatchSize(int batchSize) {}
  }

  /**
   * A Dummy Vector Reader which doesn't actually read files. Instead, it returns a Deleted Vector
   * Holder which indicates whether a given row is deleted.
   */
  public static class DeletedVectorReader extends VectorizedArrowReader {
    public DeletedVectorReader() {
      super(MetadataColumns.IS_DELETED);
    }

    @Override
    public VectorHolder read(VectorHolder reuse, int numValsToRead) {
      return VectorHolder.deletedVectorHolder(numValsToRead);
    }

    @Override
    public void setRowGroupInfo(
        PageReadStore source, Map<ColumnPath, ColumnChunkMetaData> metadata) {}

    @Override
    public String toString() {
      return "DeletedVectorReader";
    }

    @Override
    public void setBatchSize(int batchSize) {}
  }

  public static class VectorizedVariantReader extends VectorizedArrowReader {
    private final VectorizedArrowReader metadataReader;
    private final VectorizedArrowReader valueReader;

    public VectorizedVariantReader(
        Types.NestedField icebergField,
        VectorizedArrowReader metadataReader,
        VectorizedArrowReader valueReader) {
      super(icebergField);
      this.metadataReader = metadataReader;
      this.valueReader = valueReader;
    }

    @Override
    public VectorHolder read(VectorHolder reuse, int numValsToRead) {
      VectorHolder reuseMetadata = null;
      VectorHolder reuseValue = null;
      if (reuse instanceof VectorHolder.VariantVectorHolder) {
        VectorHolder.VariantVectorHolder variantReuse = (VectorHolder.VariantVectorHolder) reuse;
        reuseMetadata = variantReuse.metadataHolder();
        reuseValue = variantReuse.valueHolder();
      }
      VectorHolder metadataHolder = metadataReader.read(reuseMetadata, numValsToRead);
      VectorHolder valueHolder = valueReader.read(reuseValue, numValsToRead);
      return new VectorHolder.VariantVectorHolder(
          icebergField(), numValsToRead, metadataHolder, valueHolder);
    }

    @Override
    public void setRowGroupInfo(
        PageReadStore source, Map<ColumnPath, ColumnChunkMetaData> metadata) {
      metadataReader.setRowGroupInfo(source, metadata);
      valueReader.setRowGroupInfo(source, metadata);
    }

    @Override
    public void setBatchSize(int batchSize) {
      metadataReader.setBatchSize(batchSize);
      valueReader.setBatchSize(batchSize);
    }

    @Override
    public void close() {
      metadataReader.close();
      valueReader.close();
    }

    @Override
    public String toString() {
      return "VectorizedVariantReader";
    }
  }

  static final class RowBasedVariantReader extends VectorizedArrowReader {
    private static final Types.NestedField METADATA_FIELD =
        Types.NestedField.required(
            VectorizedVariantVisitor.UNUSED_FIELD_ID, "metadata", Types.BinaryType.get());
    private static final Types.NestedField VALUE_FIELD =
        Types.NestedField.optional(
            VectorizedVariantVisitor.UNUSED_FIELD_ID, "value", Types.BinaryType.get());

    private final ParquetValueReader<Variant> reader;
    private final BufferAllocator allocator;
    private int batchSize = DEFAULT_BATCH_SIZE;
    private VarBinaryVector metadataVector;
    private VarBinaryVector valueVector;
    private NullabilityHolder nulls;
    private ByteBuffer metadataBuffer = ByteBuffer.allocate(0).order(ByteOrder.LITTLE_ENDIAN);
    private ByteBuffer valueBuffer = ByteBuffer.allocate(0).order(ByteOrder.LITTLE_ENDIAN);

    RowBasedVariantReader(
        Types.NestedField icebergField,
        ParquetValueReader<Variant> reader,
        BufferAllocator allocator) {
      super(icebergField);
      this.reader = reader;
      this.allocator = allocator;
    }

    @Override
    public VectorHolder read(VectorHolder reuse, int numValsToRead) {
      if (metadataVector == null) {
        this.metadataVector = newVector(icebergField().name() + ".metadata", allocator, batchSize);
        this.valueVector = newVector(icebergField().name() + ".value", allocator, batchSize);
      } else {
        metadataVector.setValueCount(0);
        valueVector.setValueCount(0);
      }

      if (nulls == null || nulls.size() < numValsToRead) {
        this.nulls = new NullabilityHolder(Math.max(batchSize, numValsToRead));
      } else {
        nulls.reset();
      }

      for (int i = 0; i < numValsToRead; i += 1) {
        Variant variant = reader.read(null);
        if (variant == null) {
          metadataVector.setNull(i);
          valueVector.setNull(i);
          nulls.setNull(i);
        } else {
          int metadataSize = variant.metadata().sizeInBytes();
          this.metadataBuffer = ensureCapacity(metadataBuffer, metadataSize);
          variant.metadata().writeTo(metadataBuffer, 0);
          metadataVector.setSafe(i, metadataBuffer.array(), 0, metadataSize);

          int valueSize = variant.value().sizeInBytes();
          this.valueBuffer = ensureCapacity(valueBuffer, valueSize);
          variant.value().writeTo(valueBuffer, 0);
          valueVector.setSafe(i, valueBuffer.array(), 0, valueSize);

          nulls.setNotNull(i);
        }
      }

      metadataVector.setValueCount(numValsToRead);
      valueVector.setValueCount(numValsToRead);

      return new VectorHolder.VariantVectorHolder(
          icebergField(),
          numValsToRead,
          VectorHolder.vectorHolder(metadataVector, METADATA_FIELD, nulls),
          VectorHolder.vectorHolder(valueVector, VALUE_FIELD, nulls));
    }

    private static ByteBuffer ensureCapacity(ByteBuffer buffer, int size) {
      if (buffer.capacity() >= size) {
        return buffer;
      }

      return ByteBuffer.allocate(Math.max(size, 2 * buffer.capacity()))
          .order(ByteOrder.LITTLE_ENDIAN);
    }

    private static VarBinaryVector newVector(
        String name, BufferAllocator allocator, int batchSize) {
      VarBinaryVector vector = new VarBinaryVector(name, allocator);
      vector.setInitialCapacity(batchSize * AVERAGE_VARIABLE_WIDTH_RECORD_SIZE);
      vector.allocateNewSafe();
      return vector;
    }

    @Override
    public void setRowGroupInfo(
        PageReadStore source, Map<ColumnPath, ColumnChunkMetaData> metadata) {
      reader.setPageSource(source);
    }

    @Override
    public void setBatchSize(int batchSize) {
      this.batchSize = (batchSize == 0) ? DEFAULT_BATCH_SIZE : batchSize;
    }

    @Override
    public void close() {
      if (metadataVector != null) {
        metadataVector.close();
      }

      if (valueVector != null) {
        valueVector.close();
      }
    }

    @Override
    public String toString() {
      return "RowBasedVariantReader";
    }
  }

  static final class VectorizedShreddedVariantReader extends VectorizedArrowReader {
    private final ShreddedVariantAssembler assembler;
    private final BufferAllocator allocator;
    private int batchSize = DEFAULT_BATCH_SIZE;
    private VarBinaryVector valueVector;

    private VectorizedShreddedVariantReader(
        Types.NestedField icebergField,
        ShreddedVariantAssembler assembler,
        BufferAllocator allocator) {
      super(icebergField);
      this.assembler = assembler;
      this.allocator = allocator;
    }

    /** Returns a reader for a shredded variant, or null if it must be read row by row. */
    static VectorizedShreddedVariantReader create(
        Types.NestedField icebergField,
        GroupType variant,
        MessageType fileSchema,
        String[] path,
        BufferAllocator allocator,
        boolean setArrowValidityVector) {
      ShreddedVariantAssembler assembler =
          ShreddedVariantAssembler.create(
              variant, fileSchema, path, allocator, setArrowValidityVector);
      return assembler != null
          ? new VectorizedShreddedVariantReader(icebergField, assembler, allocator)
          : null;
    }

    @Override
    public VectorHolder read(VectorHolder reuse, int numValsToRead) {
      if (valueVector == null) {
        this.valueVector =
            RowBasedVariantReader.newVector(icebergField().name() + ".value", allocator, batchSize);
      }

      VectorHolder metadataHolder = assembler.read(numValsToRead, valueVector);
      return new VectorHolder.VariantVectorHolder(
          icebergField(),
          numValsToRead,
          metadataHolder,
          VectorHolder.vectorHolder(
              valueVector, RowBasedVariantReader.VALUE_FIELD, metadataHolder.nullabilityHolder()));
    }

    @Override
    VectorizedArrowReader fileBackedLeaf() {
      return assembler.metadataReader();
    }

    @Override
    public void setRowGroupInfo(
        PageReadStore source, Map<ColumnPath, ColumnChunkMetaData> metadata) {
      assembler.setRowGroupInfo(source, metadata);
    }

    @Override
    public void setBatchSize(int batchSize) {
      this.batchSize = (batchSize == 0) ? DEFAULT_BATCH_SIZE : batchSize;
      assembler.setBatchSize(this.batchSize);
    }

    @Override
    public void close() {
      assembler.close();
      if (valueVector != null) {
        valueVector.close();
      }
    }

    @Override
    public String toString() {
      return "VectorizedShreddedVariantReader";
    }
  }

  static class PresenceReader extends VectorizedArrowReader {
    private final ColumnDescriptor presenceColumn;
    private final ColumnIterator<?> levels;
    private final List<StructPresence> structPresences = Lists.newArrayList();

    PresenceReader(ColumnDescriptor presenceColumn) {
      this.presenceColumn = presenceColumn;
      this.levels = ColumnIterator.newIterator(presenceColumn, "");
    }

    @Override
    public void setBatchSize(int batchSize) {
      structPresences.clear();
    }

    @Override
    void registerStructPresence(NullabilityHolder nulls, int structDefinitionLevel) {
      structPresences.add(new StructPresence(nulls, structDefinitionLevel));
    }

    @Override
    VectorizedArrowReader fileBackedLeaf() {
      return this;
    }

    @Override
    public void setRowGroupInfo(
        PageReadStore source, Map<ColumnPath, ColumnChunkMetaData> metadata) {
      levels.setPageSource(source.getPageReader(presenceColumn));
    }

    @Override
    public VectorHolder read(VectorHolder reuse, int numValsToRead) {
      for (int row = 0; row < numValsToRead; row++) {
        // a row starts at repetition level 0; its first entry's definition level gives presence
        int definitionLevel = levels.currentDefinitionLevel();
        for (StructPresence presence : structPresences) {
          presence.set(row, definitionLevel);
        }

        do {
          levels.nextNull();
        } while (levels.currentRepetitionLevel() > 0);
      }

      return null;
    }

    @Override
    public void close() {}

    @Override
    public String toString() {
      return "PresenceReader";
    }
  }

  static final class StructPresence {
    private final NullabilityHolder structNulls;
    private final int structDefinitionLevel;

    StructPresence(NullabilityHolder structNulls, int structDefinitionLevel) {
      this.structNulls = structNulls;
      this.structDefinitionLevel = structDefinitionLevel;
    }

    void set(int row, int definitionLevel) {
      if (definitionLevel >= structDefinitionLevel) {
        structNulls.setNotNull(row);
      } else {
        structNulls.setNull(row);
      }
    }
  }

  static class VectorizedStructReader extends VectorizedArrowReader {
    private final List<VectorizedArrowReader> childReaders;
    private final int structDefinitionLevel;
    private final PresenceReader presenceReader;
    private NullabilityHolder structNulls;

    VectorizedStructReader(
        Types.NestedField icebergField,
        List<VectorizedArrowReader> childReaders,
        int structDefinitionLevel,
        PresenceReader presenceReader) {
      super(icebergField);
      this.childReaders = childReaders;
      this.structDefinitionLevel = structDefinitionLevel;
      this.presenceReader = presenceReader;
    }

    @Override
    VectorizedArrowReader fileBackedLeaf() {
      for (VectorizedArrowReader child : childReaders) {
        VectorizedArrowReader leaf = child.fileBackedLeaf();
        if (leaf != null) {
          return leaf;
        }
      }

      // expose the presence leaf so an ancestor reuses it instead of double-reading the column
      return presenceReader;
    }

    @Override
    public VectorHolder read(VectorHolder reuse, int numValsToRead) {
      // without a presence leaf the struct is present on every row
      structNulls.reset();
      if (presenceReader != null) {
        // fills structNulls and returns no values
        presenceReader.read(null, numValsToRead);
      }

      List<VectorHolder> reuseChildren = null;
      if (reuse instanceof VectorHolder.StructVectorHolder) {
        reuseChildren = ((VectorHolder.StructVectorHolder) reuse).childHolders();
      }

      List<VectorHolder> childHolders = Lists.newArrayListWithExpectedSize(childReaders.size());
      for (int idx = 0; idx < childReaders.size(); idx++) {
        VectorHolder reuseChild = reuseChildren == null ? null : reuseChildren.get(idx);
        childHolders.add(childReaders.get(idx).read(reuseChild, numValsToRead));
      }

      return new VectorHolder.StructVectorHolder(
          icebergField(), numValsToRead, childHolders, structNulls);
    }

    @Override
    public void setRowGroupInfo(
        PageReadStore source, Map<ColumnPath, ColumnChunkMetaData> metadata) {
      for (VectorizedArrowReader child : childReaders) {
        child.setRowGroupInfo(source, metadata);
      }

      if (presenceReader != null) {
        presenceReader.setRowGroupInfo(source, metadata);
      }
    }

    @Override
    public void setBatchSize(int batchSize) {
      int resolvedBatchSize = (batchSize == 0) ? DEFAULT_BATCH_SIZE : batchSize;
      for (VectorizedArrowReader child : childReaders) {
        child.setBatchSize(resolvedBatchSize);
      }

      if (presenceReader != null) {
        presenceReader.setBatchSize(resolvedBatchSize);
      }

      this.structNulls = new NullabilityHolder(resolvedBatchSize);
      if (structDefinitionLevel > 0) {
        VectorizedArrowReader presenceLeaf = fileBackedLeaf();
        if (presenceLeaf != null) {
          presenceLeaf.registerStructPresence(structNulls, structDefinitionLevel);
        }
      }
    }

    @Override
    public void close() {
      for (VectorizedArrowReader child : childReaders) {
        child.close();
      }

      if (presenceReader != null) {
        presenceReader.close();
      }
    }

    @Override
    public String toString() {
      return "VectorizedStructReader(" + childReaders.size() + ")";
    }
  }
}
