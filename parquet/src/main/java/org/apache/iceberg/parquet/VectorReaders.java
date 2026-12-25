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

import java.util.List;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.types.Types.VectorType;
import org.apache.iceberg.types.Types.VectorType.ElementType;
import org.apache.parquet.column.ColumnDescriptor;
import org.apache.parquet.column.page.PageReadStore;
import org.apache.parquet.io.api.Binary;
import org.apache.parquet.schema.GroupType;
import org.apache.parquet.schema.LogicalTypeAnnotation.FiniteVectorLogicalTypeAnnotation;

/** Readers for {@link VectorType} values, which are stored as a FINITE_VECTOR group. */
public class VectorReaders {
  private VectorReaders() {}

  /**
   * Returns a reader for vector values.
   *
   * @param expected the Iceberg vector type to read
   * @param fileVector the FINITE_VECTOR group in the file
   * @param element the column descriptor of the vector's element column
   * @param repeatedDefinitionLevel the definition level of the repeated list group
   * @param repeatedRepetitionLevel the repetition level of the repeated list group
   */
  @SuppressWarnings("unchecked")
  public static <E> ParquetValueReader<List<E>> vector(
      VectorType expected,
      GroupType fileVector,
      ColumnDescriptor element,
      int repeatedDefinitionLevel,
      int repeatedRepetitionLevel) {
    validate(expected, fileVector);

    ParquetValueReader<E> elementReader =
        (ParquetValueReader<E>) elementReader(expected.elementType(), element);
    return new VectorReader<>(
        expected.dimension(),
        new ParquetValueReaders.ListReader<>(
            repeatedDefinitionLevel, repeatedRepetitionLevel, elementReader));
  }

  /**
   * Checks that a FINITE_VECTOR group in a file can be read as the expected vector type.
   *
   * @throws IllegalArgumentException if the dimension or element type differs; there is no vector
   *     promotion
   */
  public static void validate(VectorType expected, GroupType fileVector) {
    FiniteVectorLogicalTypeAnnotation annotation =
        (FiniteVectorLogicalTypeAnnotation) fileVector.getLogicalTypeAnnotation();
    ElementType fileElementType =
        ParquetSchemaUtil.vectorElementType(
            fileVector.getType(0).asGroupType().getType(0).asPrimitiveType());

    // there is no vector promotion: dimension and element type must match exactly
    Preconditions.checkArgument(
        annotation.getNumElements() == expected.dimension()
            && fileElementType == expected.elementType(),
        "Cannot read Parquet vector(%s, %s) as %s",
        fileElementType,
        annotation.getNumElements(),
        expected);
  }

  private static ParquetValueReader<?> elementReader(
      ElementType elementType, ColumnDescriptor element) {
    switch (elementType) {
      case FLOAT16:
        return new Float16Reader(element);
      case INT8:
      case INT16:
      case INT32:
      case INT64:
      case FLOAT32:
      case FLOAT64:
        return new ParquetValueReaders.UnboxedReader<>(element);
      default:
        throw new UnsupportedOperationException("Unsupported vector element type: " + elementType);
    }
  }

  private static class VectorReader<E> implements ParquetValueReader<List<E>> {
    private final int dimension;
    private final ParquetValueReader<List<E>> reader;

    private VectorReader(int dimension, ParquetValueReader<List<E>> reader) {
      this.dimension = dimension;
      this.reader = reader;
    }

    @Override
    public List<E> read(List<E> reuse) {
      List<E> vector = reader.read(reuse);
      Preconditions.checkState(
          vector.size() == dimension,
          "Invalid vector: expected %s elements but read %s",
          dimension,
          vector.size());
      return vector;
    }

    @Override
    public TripleIterator<?> column() {
      return reader.column();
    }

    @Override
    public List<TripleIterator<?>> columns() {
      return reader.columns();
    }

    @Override
    public void setPageSource(PageReadStore pageStore) {
      reader.setPageSource(pageStore);
    }
  }

  /** Reads float16 elements, widening them to float. */
  private static class Float16Reader extends ParquetValueReaders.PrimitiveReader<Float> {
    private Float16Reader(ColumnDescriptor desc) {
      super(desc);
    }

    @Override
    public Float read(Float ignored) {
      Binary binary = column.nextBinary();
      Preconditions.checkState(
          binary.length() == 2, "Invalid float16 length: %s bytes", binary.length());
      byte[] bytes = binary.getBytesUnsafe();
      // FLOAT16 is stored as 2 little-endian bytes
      return HalfFloat.toFloat((short) ((bytes[0] & 0xff) | (bytes[1] << 8)));
    }
  }
}
