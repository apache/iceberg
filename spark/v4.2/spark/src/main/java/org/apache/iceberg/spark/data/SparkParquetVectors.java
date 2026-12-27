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
package org.apache.iceberg.spark.data;

import org.apache.iceberg.parquet.HalfFloat;
import org.apache.iceberg.parquet.ParquetSchemaUtil;
import org.apache.iceberg.parquet.ParquetValueReader;
import org.apache.iceberg.parquet.ParquetValueReaders.PrimitiveReader;
import org.apache.iceberg.parquet.ParquetValueWriter;
import org.apache.iceberg.parquet.ParquetValueWriters.PrimitiveWriter;
import org.apache.iceberg.parquet.VectorReaders;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.spark.SparkSchemaUtil;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.types.Types.VectorType.ElementType;
import org.apache.parquet.column.ColumnDescriptor;
import org.apache.parquet.io.api.Binary;
import org.apache.parquet.schema.GroupType;
import org.apache.parquet.schema.LogicalTypeAnnotation.FiniteVectorLogicalTypeAnnotation;
import org.apache.parquet.schema.MessageType;
import org.apache.spark.sql.catalyst.expressions.UnsafeArrayData;
import org.apache.spark.sql.catalyst.util.ArrayData;
import org.apache.spark.sql.types.ArrayType;

/**
 * Reads and writes Iceberg vectors as Spark arrays.
 *
 * <p>A vector is a FINITE_VECTOR group with a single required element column. Because every present
 * vector has exactly the declared number of elements, values are copied straight between that
 * column and a primitive array, without the per-element boxing of the list reader and writer.
 */
class SparkParquetVectors {
  private SparkParquetVectors() {}

  static ParquetValueReader<ArrayData> reader(
      Types.VectorType expected, MessageType fileSchema, GroupType vector, String[] vectorPath) {
    VectorReaders.validate(expected, vector);
    ColumnDescriptor element = fileSchema.getColumnDescription(elementPath(vector, vectorPath));
    int dimension = expected.dimension();
    switch (expected.elementType()) {
      case INT8:
        return new ByteVectorReader(element, dimension);
      case INT16:
        return new ShortVectorReader(element, dimension);
      case INT32:
        return new IntVectorReader(element, dimension);
      case INT64:
        return new LongVectorReader(element, dimension);
      case FLOAT16:
        return new Float16VectorReader(element, dimension);
      case FLOAT32:
        return new FloatVectorReader(element, dimension);
      case FLOAT64:
        return new DoubleVectorReader(element, dimension);
      default:
        throw new UnsupportedOperationException("Unsupported vector type: " + expected);
    }
  }

  static ParquetValueWriter<ArrayData> writer(
      ArrayType sparkType, MessageType fileSchema, GroupType vector, String[] vectorPath) {
    Types.VectorType vectorType = vectorType(vector);
    Preconditions.checkArgument(
        SparkSchemaUtil.convert(vectorType).sameType(sparkType),
        "Cannot write %s as %s",
        sparkType.simpleString(),
        vectorType);
    ColumnDescriptor element = fileSchema.getColumnDescription(elementPath(vector, vectorPath));
    switch (vectorType.elementType()) {
      case INT8:
        return new ByteVectorWriter(element, vectorType.dimension());
      case INT16:
        return new ShortVectorWriter(element, vectorType.dimension());
      case INT32:
        return new IntVectorWriter(element, vectorType.dimension());
      case INT64:
        return new LongVectorWriter(element, vectorType.dimension());
      case FLOAT16:
        return new Float16VectorWriter(element, vectorType.dimension());
      case FLOAT32:
        return new FloatVectorWriter(element, vectorType.dimension());
      case FLOAT64:
        return new DoubleVectorWriter(element, vectorType.dimension());
      default:
        throw new UnsupportedOperationException("Unsupported vector type: " + vectorType);
    }
  }

  private static Types.VectorType vectorType(GroupType vector) {
    int dimension =
        ((FiniteVectorLogicalTypeAnnotation) vector.getLogicalTypeAnnotation()).getNumElements();
    ElementType elementType =
        ParquetSchemaUtil.vectorElementType(
            vector.getType(0).asGroupType().getType(0).asPrimitiveType());
    return Types.VectorType.of(elementType, dimension);
  }

  private static String[] elementPath(GroupType vector, String[] vectorPath) {
    GroupType list = vector.getType(0).asGroupType();
    String[] path = new String[vectorPath.length + 2];
    System.arraycopy(vectorPath, 0, path, 0, vectorPath.length);
    path[vectorPath.length] = list.getName();
    path[vectorPath.length + 1] = list.getType(0).getName();
    return path;
  }

  /** Reads exactly D present elements per vector; the vector itself is null-checked by option(). */
  private abstract static class VectorReader extends PrimitiveReader<ArrayData> {
    private final int dimension;
    private final int elementD;
    private final int elementR;

    VectorReader(ColumnDescriptor desc, int dimension) {
      super(desc);
      this.dimension = dimension;
      this.elementD = desc.getMaxDefinitionLevel();
      this.elementR = desc.getMaxRepetitionLevel();
    }

    @Override
    public ArrayData read(ArrayData ignored) {
      for (int pos = 0; pos < dimension; pos += 1) {
        boolean sameVector = pos == 0 || nextIsSameVector();
        Preconditions.checkState(
            sameVector && column.currentDefinitionLevel() == elementD,
            "Invalid vector: expected %s elements but read %s",
            dimension,
            pos);
        readElement(pos);
      }

      Preconditions.checkState(
          !nextIsSameVector(), "Invalid vector: read more than %s elements", dimension);
      return toArrayData();
    }

    private boolean nextIsSameVector() {
      return column.hasNext() && column.currentRepetitionLevel() == elementR;
    }

    protected abstract void readElement(int pos);

    protected abstract ArrayData toArrayData();
  }

  private static class ByteVectorReader extends VectorReader {
    private final byte[] values;

    ByteVectorReader(ColumnDescriptor desc, int dimension) {
      super(desc, dimension);
      this.values = new byte[dimension];
    }

    @Override
    protected void readElement(int pos) {
      values[pos] = (byte) column.nextInteger();
    }

    @Override
    protected ArrayData toArrayData() {
      return UnsafeArrayData.fromPrimitiveArray(values);
    }
  }

  private static class ShortVectorReader extends VectorReader {
    private final short[] values;

    ShortVectorReader(ColumnDescriptor desc, int dimension) {
      super(desc, dimension);
      this.values = new short[dimension];
    }

    @Override
    protected void readElement(int pos) {
      values[pos] = (short) column.nextInteger();
    }

    @Override
    protected ArrayData toArrayData() {
      return UnsafeArrayData.fromPrimitiveArray(values);
    }
  }

  private static class IntVectorReader extends VectorReader {
    private final int[] values;

    IntVectorReader(ColumnDescriptor desc, int dimension) {
      super(desc, dimension);
      this.values = new int[dimension];
    }

    @Override
    protected void readElement(int pos) {
      values[pos] = column.nextInteger();
    }

    @Override
    protected ArrayData toArrayData() {
      return UnsafeArrayData.fromPrimitiveArray(values);
    }
  }

  private static class LongVectorReader extends VectorReader {
    private final long[] values;

    LongVectorReader(ColumnDescriptor desc, int dimension) {
      super(desc, dimension);
      this.values = new long[dimension];
    }

    @Override
    protected void readElement(int pos) {
      values[pos] = column.nextLong();
    }

    @Override
    protected ArrayData toArrayData() {
      return UnsafeArrayData.fromPrimitiveArray(values);
    }
  }

  private static class FloatVectorReader extends VectorReader {
    private final float[] values;

    FloatVectorReader(ColumnDescriptor desc, int dimension) {
      super(desc, dimension);
      this.values = new float[dimension];
    }

    @Override
    protected void readElement(int pos) {
      values[pos] = column.nextFloat();
    }

    @Override
    protected ArrayData toArrayData() {
      return UnsafeArrayData.fromPrimitiveArray(values);
    }
  }

  /** Reads float16 elements, which are 2 little-endian bytes, and widens them to float. */
  private static class Float16VectorReader extends VectorReader {
    private final float[] values;

    Float16VectorReader(ColumnDescriptor desc, int dimension) {
      super(desc, dimension);
      this.values = new float[dimension];
    }

    @Override
    protected void readElement(int pos) {
      Binary binary = column.nextBinary();
      Preconditions.checkState(
          binary.length() == 2, "Invalid float16 length: %s bytes", binary.length());
      byte[] bytes = binary.getBytesUnsafe();
      values[pos] = HalfFloat.toFloat((short) ((bytes[0] & 0xff) | (bytes[1] << 8)));
    }

    @Override
    protected ArrayData toArrayData() {
      return UnsafeArrayData.fromPrimitiveArray(values);
    }
  }

  private static class DoubleVectorReader extends VectorReader {
    private final double[] values;

    DoubleVectorReader(ColumnDescriptor desc, int dimension) {
      super(desc, dimension);
      this.values = new double[dimension];
    }

    @Override
    protected void readElement(int pos) {
      values[pos] = column.nextDouble();
    }

    @Override
    protected ArrayData toArrayData() {
      return UnsafeArrayData.fromPrimitiveArray(values);
    }
  }

  /** Writes exactly D non-null elements per vector; null vectors are handled by option(). */
  private abstract static class VectorWriter extends PrimitiveWriter<ArrayData> {
    private final int dimension;
    private final int elementR;

    VectorWriter(ColumnDescriptor desc, int dimension) {
      super(desc);
      this.dimension = dimension;
      this.elementR = desc.getMaxRepetitionLevel();
    }

    @Override
    public void write(int repetitionLevel, ArrayData value) {
      Preconditions.checkArgument(
          value.numElements() == dimension,
          "Invalid vector: expected %s elements but got %s",
          dimension,
          value.numElements());
      for (int pos = 0; pos < dimension; pos += 1) {
        Preconditions.checkArgument(
            !value.isNullAt(pos), "Invalid vector: elements cannot be null");
        writeElement(pos == 0 ? repetitionLevel : elementR, value, pos);
      }
    }

    protected abstract void writeElement(int repetitionLevel, ArrayData value, int pos);
  }

  private static class ByteVectorWriter extends VectorWriter {
    ByteVectorWriter(ColumnDescriptor desc, int dimension) {
      super(desc, dimension);
    }

    @Override
    protected void writeElement(int repetitionLevel, ArrayData value, int pos) {
      column.writeInteger(repetitionLevel, value.getByte(pos));
    }
  }

  private static class ShortVectorWriter extends VectorWriter {
    ShortVectorWriter(ColumnDescriptor desc, int dimension) {
      super(desc, dimension);
    }

    @Override
    protected void writeElement(int repetitionLevel, ArrayData value, int pos) {
      column.writeInteger(repetitionLevel, value.getShort(pos));
    }
  }

  private static class IntVectorWriter extends VectorWriter {
    IntVectorWriter(ColumnDescriptor desc, int dimension) {
      super(desc, dimension);
    }

    @Override
    protected void writeElement(int repetitionLevel, ArrayData value, int pos) {
      column.writeInteger(repetitionLevel, value.getInt(pos));
    }
  }

  private static class LongVectorWriter extends VectorWriter {
    LongVectorWriter(ColumnDescriptor desc, int dimension) {
      super(desc, dimension);
    }

    @Override
    protected void writeElement(int repetitionLevel, ArrayData value, int pos) {
      column.writeLong(repetitionLevel, value.getLong(pos));
    }
  }

  private static class FloatVectorWriter extends VectorWriter {
    FloatVectorWriter(ColumnDescriptor desc, int dimension) {
      super(desc, dimension);
    }

    @Override
    protected void writeElement(int repetitionLevel, ArrayData value, int pos) {
      float element = value.getFloat(pos);
      Preconditions.checkArgument(
          Float.isFinite(element), "Invalid float32 vector element: %s", element);
      column.writeFloat(repetitionLevel, element);
    }
  }

  /** Writes float16 elements: rounds to half precision, which must stay finite. */
  private static class Float16VectorWriter extends VectorWriter {
    Float16VectorWriter(ColumnDescriptor desc, int dimension) {
      super(desc, dimension);
    }

    @Override
    protected void writeElement(int repetitionLevel, ArrayData value, int pos) {
      float element = value.getFloat(pos);
      short half = HalfFloat.fromFloat(element);
      Preconditions.checkArgument(
          HalfFloat.isFinite(half), "Invalid float16 vector element: %s", element);
      column.writeBinary(
          repetitionLevel,
          Binary.fromConstantByteArray(new byte[] {(byte) half, (byte) (half >> 8)}));
    }
  }

  private static class DoubleVectorWriter extends VectorWriter {
    DoubleVectorWriter(ColumnDescriptor desc, int dimension) {
      super(desc, dimension);
    }

    @Override
    protected void writeElement(int repetitionLevel, ArrayData value, int pos) {
      double element = value.getDouble(pos);
      Preconditions.checkArgument(
          Double.isFinite(element), "Invalid float64 vector element: %s", element);
      column.writeDouble(repetitionLevel, element);
    }
  }
}
