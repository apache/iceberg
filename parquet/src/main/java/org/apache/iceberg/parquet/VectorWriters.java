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

import java.util.Collection;
import java.util.List;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.types.Types.VectorType;
import org.apache.iceberg.types.Types.VectorType.ElementType;
import org.apache.parquet.column.ColumnDescriptor;
import org.apache.parquet.column.ColumnWriteStore;
import org.apache.parquet.io.api.Binary;

/**
 * Writers for {@link VectorType} values, which are written as a FINITE_VECTOR group.
 *
 * <p>Vector elements have no field id, so these writers do not collect field metrics.
 */
public class VectorWriters {
  private VectorWriters() {}

  /**
   * Returns a writer for vector values.
   *
   * @param vector the Iceberg vector type
   * @param element the column descriptor of the vector's element column
   * @param repeatedDefinitionLevel the definition level of the repeated list group
   * @param repeatedRepetitionLevel the repetition level of the repeated list group
   */
  @SuppressWarnings("unchecked")
  public static <E> ParquetValueWriter<List<E>> vector(
      VectorType vector,
      ColumnDescriptor element,
      int repeatedDefinitionLevel,
      int repeatedRepetitionLevel) {
    ParquetValueWriter<E> elementWriter =
        (ParquetValueWriter<E>) elementWriter(vector.elementType(), element);
    return new VectorWriter<>(
        vector.dimension(),
        ParquetValueWriters.collections(
            repeatedDefinitionLevel, repeatedRepetitionLevel, elementWriter));
  }

  private static ParquetValueWriter<?> elementWriter(
      ElementType elementType, ColumnDescriptor element) {
    switch (elementType) {
      case INT8:
        return new BoundedIntWriter(element, Byte.MIN_VALUE, Byte.MAX_VALUE, "int8");
      case INT16:
        return new BoundedIntWriter(element, Short.MIN_VALUE, Short.MAX_VALUE, "int16");
      case INT32:
        return ParquetValueWriters.ints(element);
      case INT64:
        return ParquetValueWriters.longs(element);
      case FLOAT16:
        return new Float16Writer(element);
      case FLOAT32:
        return new FiniteFloatWriter(element);
      case FLOAT64:
        return new FiniteDoubleWriter(element);
      default:
        throw new UnsupportedOperationException("Unsupported vector element type: " + elementType);
    }
  }

  private static class VectorWriter<E> implements ParquetValueWriter<List<E>> {
    private final int dimension;
    private final ParquetValueWriter<Collection<E>> writer;

    private VectorWriter(int dimension, ParquetValueWriter<Collection<E>> writer) {
      this.dimension = dimension;
      this.writer = writer;
    }

    @Override
    public void write(int repetitionLevel, List<E> value) {
      Preconditions.checkArgument(
          value.size() == dimension,
          "Invalid vector: expected %s elements but got %s",
          dimension,
          value.size());
      for (E element : value) {
        Preconditions.checkArgument(element != null, "Invalid vector: elements cannot be null");
      }

      writer.write(repetitionLevel, value);
    }

    @Override
    public List<TripleWriter<?>> columns() {
      return writer.columns();
    }

    @Override
    public void setColumnStore(ColumnWriteStore columnStore) {
      writer.setColumnStore(columnStore);
    }
  }

  private static class BoundedIntWriter extends ParquetValueWriters.PrimitiveWriter<Integer> {
    private final int min;
    private final int max;
    private final String typeName;

    private BoundedIntWriter(ColumnDescriptor desc, int min, int max, String typeName) {
      super(desc);
      this.min = min;
      this.max = max;
      this.typeName = typeName;
    }

    @Override
    public void write(int repetitionLevel, Integer value) {
      Preconditions.checkArgument(
          value >= min && value <= max, "Invalid %s vector element: %s", typeName, value);
      column.writeInteger(repetitionLevel, value);
    }
  }

  private static class FiniteFloatWriter extends ParquetValueWriters.PrimitiveWriter<Float> {
    private FiniteFloatWriter(ColumnDescriptor desc) {
      super(desc);
    }

    @Override
    public void write(int repetitionLevel, Float value) {
      Preconditions.checkArgument(
          Float.isFinite(value), "Invalid float32 vector element: %s", value);
      column.writeFloat(repetitionLevel, value);
    }
  }

  private static class FiniteDoubleWriter extends ParquetValueWriters.PrimitiveWriter<Double> {
    private FiniteDoubleWriter(ColumnDescriptor desc) {
      super(desc);
    }

    @Override
    public void write(int repetitionLevel, Double value) {
      Preconditions.checkArgument(
          Double.isFinite(value), "Invalid float64 vector element: %s", value);
      column.writeDouble(repetitionLevel, value);
    }
  }

  /** Writes float16 elements: the value is rounded to half precision and must stay finite. */
  private static class Float16Writer extends ParquetValueWriters.PrimitiveWriter<Float> {
    private Float16Writer(ColumnDescriptor desc) {
      super(desc);
    }

    @Override
    public void write(int repetitionLevel, Float value) {
      short half = HalfFloat.fromFloat(value);
      Preconditions.checkArgument(
          HalfFloat.isFinite(half), "Invalid float16 vector element: %s", value);
      // FLOAT16 is stored as 2 little-endian bytes
      column.writeBinary(
          repetitionLevel,
          Binary.fromConstantByteArray(new byte[] {(byte) half, (byte) (half >> 8)}));
    }
  }
}
