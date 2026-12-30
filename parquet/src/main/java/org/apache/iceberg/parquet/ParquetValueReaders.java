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

import static java.util.Collections.emptyIterator;

import java.lang.reflect.Array;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.function.BiFunction;
import java.util.function.Function;
import org.apache.iceberg.MetadataColumns;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.common.DynConstructors;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableList;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.UUIDUtil;
import org.apache.parquet.column.ColumnDescriptor;
import org.apache.parquet.column.page.PageReadStore;
import org.apache.parquet.io.api.Binary;
import org.apache.parquet.schema.GroupType;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.LogicalTypeAnnotation.DecimalLogicalTypeAnnotation;
import org.apache.parquet.schema.LogicalTypeAnnotation.TimeLogicalTypeAnnotation;
import org.apache.parquet.schema.LogicalTypeAnnotation.TimeUnit;
import org.apache.parquet.schema.LogicalTypeAnnotation.TimestampLogicalTypeAnnotation;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.PrimitiveType;
import org.apache.parquet.schema.Type;

public class ParquetValueReaders {
  private ParquetValueReaders() {}

  public static <T> ParquetValueReader<T> option(
      Type type, int definitionLevel, ParquetValueReader<T> reader) {
    if (type.isRepetition(Type.Repetition.OPTIONAL)) {
      return new OptionReader<>(definitionLevel, reader);
    }
    return reader;
  }

  /**
   * Resolves def/rep levels and element reader for a list, handling 2-level and 3-level encodings.
   */
  public static <E> ResolvedList<E> resolveList(
      MessageType fileType,
      GroupType array,
      String[] repeatedPath,
      String[] elementPath,
      ParquetValueReader<E> elementReader) {
    Type elementType = ParquetSchemaUtil.determineListElementType(array);
    int elementD = fileType.getMaxDefinitionLevel(elementPath) - 1;

    if (ParquetSchemaUtil.isOldListElementType(array)) {
      // 2-level list: use element path for levels and skip OptionReader (elements are non-null)
      int elementR = fileType.getMaxRepetitionLevel(elementPath) - 1;
      return new ResolvedList<>(elementD, elementR, elementReader);
    } else {
      int repeatedD = fileType.getMaxDefinitionLevel(repeatedPath) - 1;
      int repeatedR = fileType.getMaxRepetitionLevel(repeatedPath) - 1;
      return new ResolvedList<>(repeatedD, repeatedR, option(elementType, elementD, elementReader));
    }
  }

  /** Holds the resolved definition level, repetition level, and reader for a list column. */
  public static class ResolvedList<E> {
    private final int definitionLevel;
    private final int repetitionLevel;
    private final ParquetValueReader<E> reader;

    ResolvedList(int definitionLevel, int repetitionLevel, ParquetValueReader<E> reader) {
      this.definitionLevel = definitionLevel;
      this.repetitionLevel = repetitionLevel;
      this.reader = reader;
    }

    public int definitionLevel() {
      return definitionLevel;
    }

    public int repetitionLevel() {
      return repetitionLevel;
    }

    public ParquetValueReader<E> reader() {
      return reader;
    }
  }

  public static ParquetValueReader<Integer> unboxed(ColumnDescriptor desc) {
    return new UnboxedReader<>(desc);
  }

  public static ParquetValueReader<Byte> intsAsByte(ColumnDescriptor desc) {
    return new IntAsByteReader(desc);
  }

  public static ParquetValueReader<Short> intsAsShort(ColumnDescriptor desc) {
    return new IntAsShortReader(desc);
  }

  public static ParquetValueReader<String> strings(ColumnDescriptor desc) {
    return new StringReader(desc);
  }

  public static ParquetValueReader<ByteBuffer> byteBuffers(ColumnDescriptor desc) {
    return new BytesReader(desc);
  }

  public static ParquetValueReader<Long> intsAsLongs(ColumnDescriptor desc) {
    return new IntAsLongReader(desc);
  }

  public static ParquetValueReader<Double> floatsAsDoubles(ColumnDescriptor desc) {
    return new FloatAsDoubleReader(desc);
  }

  public static ParquetValueReader<BigDecimal> bigDecimals(ColumnDescriptor desc) {
    LogicalTypeAnnotation decimal = desc.getPrimitiveType().getLogicalTypeAnnotation();
    Preconditions.checkArgument(
        decimal instanceof DecimalLogicalTypeAnnotation,
        "Invalid timestamp logical type: " + decimal);

    int scale = ((DecimalLogicalTypeAnnotation) decimal).getScale();

    switch (desc.getPrimitiveType().getPrimitiveTypeName()) {
      case FIXED_LEN_BYTE_ARRAY:
      case BINARY:
        return new BinaryAsDecimalReader(desc, scale);
      case INT64:
        return new LongAsDecimalReader(desc, scale);
      case INT32:
        return new IntegerAsDecimalReader(desc, scale);
    }

    throw new IllegalArgumentException(
        "Invalid primitive type for decimal: " + desc.getPrimitiveType());
  }

  public static ParquetValueReader<Long> times(ColumnDescriptor desc) {
    LogicalTypeAnnotation time = desc.getPrimitiveType().getLogicalTypeAnnotation();
    Preconditions.checkArgument(
        time instanceof TimeLogicalTypeAnnotation, "Invalid time logical type: " + time);

    TimeUnit unit = ((TimeLogicalTypeAnnotation) time).getUnit();
    if (unit == LogicalTypeAnnotation.TimeUnit.MILLIS) {
      return new TimeMillisReader(desc);
    }

    return new UnboxedReader<>(desc);
  }

  public static ParquetValueReader<Long> timestamps(ColumnDescriptor desc) {
    if (desc.getPrimitiveType().getPrimitiveTypeName() == PrimitiveType.PrimitiveTypeName.INT96) {
      return new TimestampInt96Reader(desc);
    }

    LogicalTypeAnnotation timestamp = desc.getPrimitiveType().getLogicalTypeAnnotation();
    Preconditions.checkArgument(
        timestamp instanceof TimestampLogicalTypeAnnotation,
        "Invalid timestamp logical type: " + timestamp);

    TimeUnit unit = ((TimestampLogicalTypeAnnotation) timestamp).getUnit();
    switch (unit) {
      case MILLIS:
        return new TimestampMillisReader(desc);
      case MICROS:
      case NANOS:
        return new UnboxedReader<>(desc);
    }

    throw new IllegalArgumentException("Unsupported timestamp unit: " + unit);
  }

  @SuppressWarnings("unchecked")
  public static <T> ParquetValueReader<T> nulls() {
    return (ParquetValueReader<T>) NullReader.INSTANCE;
  }

  public static <C> ParquetValueReader<C> constant(C value) {
    return new ConstantReader<>(value);
  }

  public static <C> ParquetValueReader<C> constant(C value, int definitionLevel) {
    return new ConstantReader<>(value, definitionLevel);
  }

  public static ParquetValueReader<Long> position() {
    return new PositionReader();
  }

  @SuppressWarnings("unchecked")
  public static ParquetValueReader<Long> rowIds(Long baseRowId, ParquetValueReader<?> idReader) {
    if (baseRowId != null) {
      return new RowIdReader(baseRowId, (ParquetValueReader<Long>) idReader);
    } else {
      return ParquetValueReaders.nulls();
    }
  }

  @SuppressWarnings("unchecked")
  public static ParquetValueReader<Long> lastUpdated(
      Long baseRowId, Long fileLastUpdated, ParquetValueReader<?> seqReader) {
    if (fileLastUpdated != null && baseRowId != null) {
      return new LastUpdatedReader<>(fileLastUpdated, (ParquetValueReader<Long>) seqReader);
    } else {
      return ParquetValueReaders.nulls();
    }
  }

  public static ParquetValueReader<UUID> uuids(ColumnDescriptor desc) {
    return new UUIDReader(desc);
  }

  public static ParquetValueReader<Long> int96Timestamps(ColumnDescriptor desc) {
    return new TimestampInt96Reader(desc);
  }

  @SuppressWarnings("unchecked")
  public static <T extends StructLike> ParquetValueReader<T> structLikeReader(
      List<ParquetValueReader<?>> readers, Types.StructType struct, Class<T> structClass) {
    if (structClass.equals(Record.class)) {
      return ((ParquetValueReader<T>) recordReader(readers, struct));
    } else {
      return new StructLikeReader<>(readers, struct, structClass);
    }
  }

  public static ParquetValueReader<Record> recordReader(
      List<ParquetValueReader<?>> readers, Types.StructType struct) {
    return new RecordReader(readers, struct);
  }

  @SuppressWarnings("unchecked")
  public static ParquetValueReader<?> replaceWithMetadataReader(
      int id, ParquetValueReader<?> reader, Map<Integer, ?> idToConstant, int constantDL) {
    if (id == MetadataColumns.ROW_ID.fieldId()) {
      Long baseRowId = (Long) idToConstant.get(id);
      Preconditions.checkArgument(
          baseRowId != null || reader == null,
          "Cannot read %s: the file stores the column but has no first row ID to inherit",
          MetadataColumns.ROW_ID.name());
      return ParquetValueReaders.rowIds(baseRowId, reader);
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
      return ParquetValueReaders.lastUpdated(baseRowId, fileSeqNumber, reader);
    } else if (id == MetadataColumns.LAST_UPDATED_TIMESTAMP.fieldId()) {
      Object fileTimestamp = idToConstant.get(id);
      if (fileTimestamp != null) {
        return new LastUpdatedReader<>(fileTimestamp, (ParquetValueReader<Object>) reader);
      }

      Preconditions.checkArgument(
          reader == null,
          "Cannot read %s: the file stores the column but has no snapshot timestamp to inherit",
          MetadataColumns.LAST_UPDATED_TIMESTAMP.name());
      return ParquetValueReaders.nulls();
    } else if (idToConstant.containsKey(id)) {
      // containsKey is used because the constant may be null
      return ParquetValueReaders.constant(idToConstant.get(id), constantDL);
    } else if (id == MetadataColumns.ROW_POSITION.fieldId()) {
      return ParquetValueReaders.position();
    } else if (id == MetadataColumns.IS_DELETED.fieldId()) {
      return ParquetValueReaders.constant(false, constantDL);
    }

    return reader;
  }

  /**
   * Builds a struct reader from the expected fields, in field order. A field present in the file
   * uses its column reader; a field missing from the file uses a metadata or partition constant, or
   * its initial default. When no expected field reads a file column, the struct reader is wrapped
   * so a presence column supplies the definition level.
   */
  public static <T> ParquetValueReader<T> structReader(
      MessageType fileSchema,
      String[] structPath,
      List<Types.NestedField> expectedFields,
      Map<Integer, ParquetValueReader<?>> readersById,
      Map<Integer, ?> idToConstant,
      BiFunction<org.apache.iceberg.types.Type, Object, Object> convertConstant,
      Function<List<ParquetValueReader<?>>, ParquetValueReader<T>> newStructReader) {
    int constantDefinitionLevel = fileSchema.getMaxDefinitionLevel(structPath);

    List<ParquetValueReader<?>> readers = Lists.newArrayListWithExpectedSize(expectedFields.size());
    for (Types.NestedField field : expectedFields) {
      int id = field.fieldId();
      ParquetValueReader<?> reader =
          replaceWithMetadataReader(id, readersById.get(id), idToConstant, constantDefinitionLevel);
      readers.add(defaultReader(field, reader, constantDefinitionLevel, convertConstant));
    }

    ParquetValueReader<T> reader = newStructReader.apply(readers);
    if (expectedFields.stream().anyMatch(field -> readersById.containsKey(field.fieldId()))) {
      return reader;
    }

    ColumnDescriptor presence =
        ParquetSchemaUtil.presenceColumn(fileSchema, structPath, expectedFields);
    return presence == null
        ? reader
        : new PresenceReader<>(reader, presence, fileSchema.getMaxRepetitionLevel(structPath));
  }

  private static ParquetValueReader<?> defaultReader(
      Types.NestedField field,
      ParquetValueReader<?> reader,
      int constantDefinitionLevel,
      BiFunction<org.apache.iceberg.types.Type, Object, Object> convertConstant) {
    if (reader != null) {
      return reader;
    } else if (field.initialDefault() != null) {
      Object value = convertConstant.apply(field.type(), field.initialDefault());
      return constant(value, constantDefinitionLevel);
    } else if (field.isOptional()) {
      return nulls();
    }

    throw new IllegalArgumentException(String.format("Missing required field: %s", field.name()));
  }

  private static class NullReader<T> implements ParquetValueReader<T> {
    private static final NullReader<Void> INSTANCE = new NullReader<>();
    private static final ImmutableList<TripleIterator<?>> COLUMNS = ImmutableList.of();
    private static final TripleIterator<?> NULL_COLUMN =
        new TripleIterator<Object>() {
          @Override
          public int currentDefinitionLevel() {
            return 0;
          }

          @Override
          public int currentRepetitionLevel() {
            return 0;
          }

          @Override
          public <N> N nextNull() {
            return null;
          }

          @Override
          public boolean hasNext() {
            return false;
          }

          @Override
          public Object next() {
            return null;
          }
        };

    private NullReader() {}

    @Override
    public T read(T reuse) {
      return null;
    }

    @Override
    public TripleIterator<?> column() {
      return NULL_COLUMN;
    }

    @Override
    public List<TripleIterator<?>> columns() {
      return COLUMNS;
    }

    @Override
    public void setPageSource(PageReadStore pageStore) {}
  }

  /**
   * Wraps a struct reader whose fields all read constants or that has no fields, so the struct
   * still has a real column to report its definition level from. Values come from the wrapped
   * reader.
   */
  private static class PresenceReader<T> implements ParquetValueReader<T> {
    private final ParquetValueReader<T> reader;
    private final ColumnDescriptor desc;
    private final ColumnIterator<?> presence;
    private final int repetitionLevel;
    private final List<TripleIterator<?>> children;

    private PresenceReader(
        ParquetValueReader<T> reader, ColumnDescriptor desc, int repetitionLevel) {
      this.reader = reader;
      this.desc = desc;
      this.repetitionLevel = repetitionLevel;
      this.presence = ColumnIterator.newIterator(desc, "");
      this.children =
          ImmutableList.<TripleIterator<?>>builder().add(presence).addAll(reader.columns()).build();
    }

    @Override
    public T read(T reuse) {
      // drain the row's repeated values; only the definition level is used
      do {
        presence.nextNull();
      } while (presence.currentRepetitionLevel() > repetitionLevel);
      return reader.read(reuse);
    }

    @Override
    public TripleIterator<?> column() {
      return presence;
    }

    @Override
    public List<TripleIterator<?>> columns() {
      return children;
    }

    @Override
    public void setPageSource(PageReadStore pageStore) {
      presence.setPageSource(pageStore.getPageReader(desc));
      reader.setPageSource(pageStore);
    }
  }

  private static class ConstantReader<C> implements ParquetValueReader<C> {
    private final C constantValue;
    private final TripleIterator<?> column;
    private final List<TripleIterator<?>> children;

    ConstantReader(C constantValue) {
      this.constantValue = constantValue;
      this.column = NullReader.NULL_COLUMN;
      this.children = NullReader.COLUMNS;
    }

    ConstantReader(C constantValue, int parentDl) {
      this.constantValue = constantValue;
      this.column = new ConstantDLColumn<>(parentDl);
      this.children = ImmutableList.of(column);
    }

    @Override
    public C read(C reuse) {
      return constantValue;
    }

    @Override
    public TripleIterator<?> column() {
      return column;
    }

    @Override
    public List<TripleIterator<?>> columns() {
      return children;
    }

    @Override
    public void setPageSource(PageReadStore pageStore) {}

    private static class ConstantDLColumn<T> implements TripleIterator<T> {
      private final int definitionLevel;

      private ConstantDLColumn(int definitionLevel) {
        this.definitionLevel = definitionLevel;
      }

      @Override
      public int currentDefinitionLevel() {
        return definitionLevel;
      }

      @Override
      public int currentRepetitionLevel() {
        return 0;
      }

      @Override
      public <N> N nextNull() {
        return null;
      }

      @Override
      public boolean hasNext() {
        return false;
      }

      @Override
      public T next() {
        return null;
      }
    }
  }

  private static class PositionReader implements ParquetValueReader<Long> {
    private long rowOffset = -1;
    private long rowGroupStart;

    @Override
    public Long read(Long reuse) {
      rowOffset = rowOffset + 1;
      return rowGroupStart + rowOffset;
    }

    @Override
    public TripleIterator<?> column() {
      return NullReader.NULL_COLUMN;
    }

    @Override
    public List<TripleIterator<?>> columns() {
      return NullReader.COLUMNS;
    }

    @Override
    public void setPageSource(PageReadStore pageStore) {
      this.rowGroupStart =
          pageStore
              .getRowIndexOffset()
              .orElseThrow(
                  () ->
                      new IllegalArgumentException(
                          "PageReadStore does not contain row index offset"));
      this.rowOffset = -1;
    }
  }

  private static class RowIdReader implements ParquetValueReader<Long> {
    private final long firstRowId;
    private final ParquetValueReader<Long> idReader;
    private final ParquetValueReader<Long> posReader;

    private RowIdReader(long firstRowId, ParquetValueReader<Long> idReader) {
      this.firstRowId = firstRowId;
      this.idReader = idReader != null ? idReader : nulls();
      this.posReader = position();
    }

    @Override
    public Long read(Long reuse) {
      // always call the position reader to keep the position accurate
      long pos = posReader.read(null);
      Long idFromFile = idReader.read(null);
      if (idFromFile != null) {
        return idFromFile;
      }

      return firstRowId + pos;
    }

    @Override
    public TripleIterator<?> column() {
      return idReader.column();
    }

    @Override
    public List<TripleIterator<?>> columns() {
      return idReader.columns();
    }

    @Override
    public void setPageSource(PageReadStore pageStore) {
      idReader.setPageSource(pageStore);
      posReader.setPageSource(pageStore);
    }
  }

  private static class LastUpdatedReader<T> implements ParquetValueReader<T> {
    private final T fileLastUpdated;
    private final ParquetValueReader<T> reader;

    private LastUpdatedReader(T fileLastUpdated, ParquetValueReader<T> reader) {
      this.fileLastUpdated = fileLastUpdated;
      this.reader = reader != null ? reader : nulls();
    }

    @Override
    public T read(T reuse) {
      T rowLastUpdated = reader.read(null);
      if (rowLastUpdated != null) {
        return rowLastUpdated;
      }

      return fileLastUpdated;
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

  public abstract static class PrimitiveReader<T> implements ParquetValueReader<T> {
    private final ColumnDescriptor desc;

    @SuppressWarnings("checkstyle:VisibilityModifier")
    protected final ColumnIterator<?> column;

    private final List<TripleIterator<?>> children;

    protected PrimitiveReader(ColumnDescriptor desc) {
      this.desc = desc;
      this.column = ColumnIterator.newIterator(desc, "");
      this.children = ImmutableList.of(column);
    }

    @Override
    public void setPageSource(PageReadStore pageStore) {
      column.setPageSource(pageStore.getPageReader(desc));
    }

    @Override
    public TripleIterator<?> column() {
      return column;
    }

    @Override
    public List<TripleIterator<?>> columns() {
      return children;
    }
  }

  public static class UnboxedReader<T> extends PrimitiveReader<T> {
    public UnboxedReader(ColumnDescriptor desc) {
      super(desc);
    }

    @Override
    @SuppressWarnings("unchecked")
    public T read(T ignored) {
      return (T) column.next();
    }

    public boolean readBoolean() {
      return column.nextBoolean();
    }

    public int readInteger() {
      return column.nextInteger();
    }

    public long readLong() {
      return column.nextLong();
    }

    public float readFloat() {
      return column.nextFloat();
    }

    public double readDouble() {
      return column.nextDouble();
    }

    public Binary readBinary() {
      return column.nextBinary();
    }
  }

  public static class StringReader extends PrimitiveReader<String> {
    public StringReader(ColumnDescriptor desc) {
      super(desc);
    }

    @Override
    public String read(String reuse) {
      return column.nextBinary().toStringUsingUTF8();
    }
  }

  private static class IntAsByteReader extends UnboxedReader<Byte> {
    private IntAsByteReader(ColumnDescriptor desc) {
      super(desc);
    }

    @Override
    public Byte read(Byte ignored) {
      return (byte) readInteger();
    }
  }

  private static class IntAsShortReader extends UnboxedReader<Short> {
    private IntAsShortReader(ColumnDescriptor desc) {
      super(desc);
    }

    @Override
    public Short read(Short ignored) {
      return (short) readInteger();
    }
  }

  public static class IntAsLongReader extends UnboxedReader<Long> {
    public IntAsLongReader(ColumnDescriptor desc) {
      super(desc);
    }

    @Override
    public Long read(Long ignored) {
      return readLong();
    }

    @Override
    public long readLong() {
      return super.readInteger();
    }
  }

  public static class FloatAsDoubleReader extends UnboxedReader<Double> {
    public FloatAsDoubleReader(ColumnDescriptor desc) {
      super(desc);
    }

    @Override
    public Double read(Double ignored) {
      return readDouble();
    }

    @Override
    public double readDouble() {
      return super.readFloat();
    }
  }

  public static class IntegerAsDecimalReader extends PrimitiveReader<BigDecimal> {
    private final int scale;

    public IntegerAsDecimalReader(ColumnDescriptor desc, int scale) {
      super(desc);
      this.scale = scale;
    }

    @Override
    public BigDecimal read(BigDecimal ignored) {
      return BigDecimal.valueOf(column.nextInteger(), scale);
    }
  }

  public static class LongAsDecimalReader extends PrimitiveReader<BigDecimal> {
    private final int scale;

    public LongAsDecimalReader(ColumnDescriptor desc, int scale) {
      super(desc);
      this.scale = scale;
    }

    @Override
    public BigDecimal read(BigDecimal ignored) {
      return BigDecimal.valueOf(column.nextLong(), scale);
    }
  }

  public static class BinaryAsDecimalReader extends PrimitiveReader<BigDecimal> {
    private final int scale;

    public BinaryAsDecimalReader(ColumnDescriptor desc, int scale) {
      super(desc);
      this.scale = scale;
    }

    @Override
    public BigDecimal read(BigDecimal reuse) {
      byte[] bytes = column.nextBinary().getBytesUnsafe();
      return new BigDecimal(new BigInteger(bytes), scale);
    }
  }

  public static class BytesReader extends PrimitiveReader<ByteBuffer> {
    public BytesReader(ColumnDescriptor desc) {
      super(desc);
    }

    @Override
    public ByteBuffer read(ByteBuffer reuse) {
      Binary binary = column.nextBinary();
      ByteBuffer data = binary.toByteBuffer();
      if (reuse != null && reuse.hasArray() && reuse.capacity() >= data.remaining()) {
        data.get(reuse.array(), reuse.arrayOffset(), data.remaining());
        reuse.position(0);
        reuse.limit(binary.length());
        return reuse;
      } else {
        byte[] array = new byte[data.remaining()];
        data.get(array, 0, data.remaining());
        return ByteBuffer.wrap(array);
      }
    }
  }

  private static class UUIDReader extends PrimitiveReader<UUID> {
    private UUIDReader(ColumnDescriptor desc) {
      super(desc);
    }

    @Override
    public UUID read(UUID reuse) {
      return UUIDUtil.convert(column.nextBinary().toByteBuffer());
    }
  }

  public static class ByteArrayReader extends PrimitiveReader<byte[]> {
    public ByteArrayReader(ColumnDescriptor desc) {
      super(desc);
    }

    @Override
    public byte[] read(byte[] ignored) {
      return column.nextBinary().getBytes();
    }
  }

  private static class TimestampInt96Reader extends UnboxedReader<Long> {

    private TimestampInt96Reader(ColumnDescriptor desc) {
      super(desc);
    }

    @Override
    public Long read(Long ignored) {
      return readLong();
    }

    @Override
    public long readLong() {
      final ByteBuffer byteBuffer =
          column.nextBinary().toByteBuffer().order(ByteOrder.LITTLE_ENDIAN);
      return ParquetUtil.extractTimestampInt96(byteBuffer);
    }
  }

  private static class TimeMillisReader extends UnboxedReader<Long> {
    private TimeMillisReader(ColumnDescriptor desc) {
      super(desc);
    }

    @Override
    public Long read(Long ignored) {
      return readLong();
    }

    @Override
    public long readLong() {
      return 1000L * column.nextInteger();
    }
  }

  private static class TimestampMillisReader extends UnboxedReader<Long> {
    private TimestampMillisReader(ColumnDescriptor desc) {
      super(desc);
    }

    @Override
    public Long read(Long ignored) {
      return readLong();
    }

    @Override
    public long readLong() {
      return 1000L * column.nextLong();
    }
  }

  private static class OptionReader<T> implements ParquetValueReader<T> {
    private final int definitionLevel;
    private final ParquetValueReader<T> reader;
    private final TripleIterator<?> column;
    private final List<TripleIterator<?>> children;

    OptionReader(int definitionLevel, ParquetValueReader<T> reader) {
      this.definitionLevel = definitionLevel;
      this.reader = reader;
      this.column = reader.column();
      this.children = reader.columns();
    }

    @Override
    public void setPageSource(PageReadStore pageStore) {
      reader.setPageSource(pageStore);
    }

    @Override
    public TripleIterator<?> column() {
      return column;
    }

    @Override
    public T read(T reuse) {
      if (column.currentDefinitionLevel() > definitionLevel) {
        return reader.read(reuse);
      }

      for (TripleIterator<?> child : children) {
        child.nextNull();
      }

      return null;
    }

    @Override
    public List<TripleIterator<?>> columns() {
      return children;
    }
  }

  public abstract static class RepeatedReader<T, I, E> implements ParquetValueReader<T> {
    private final int definitionLevel;
    private final int repetitionLevel;
    private final ParquetValueReader<E> reader;
    private final TripleIterator<?> column;
    private final List<TripleIterator<?>> children;

    protected RepeatedReader(
        int definitionLevel, int repetitionLevel, ParquetValueReader<E> reader) {
      this.definitionLevel = definitionLevel;
      this.repetitionLevel = repetitionLevel;
      this.reader = reader;
      this.column = reader.column();
      this.children = reader.columns();
    }

    @Override
    public void setPageSource(PageReadStore pageStore) {
      reader.setPageSource(pageStore);
    }

    @Override
    public TripleIterator<?> column() {
      return column;
    }

    @Override
    public T read(T reuse) {
      I intermediate = newListData(reuse);

      do {
        if (column.currentDefinitionLevel() > definitionLevel) {
          addElement(intermediate, reader.read(getElement(intermediate)));
        } else {
          // consume the empty list triple
          for (TripleIterator<?> child : children) {
            child.nextNull();
          }
          // if the current definition level is equal to the definition level of this repeated type,
          // then the result is an empty list and the repetition level will always be <= rl.
          break;
        }
      } while (column.currentRepetitionLevel() > repetitionLevel);

      return buildList(intermediate);
    }

    @Override
    public List<TripleIterator<?>> columns() {
      return children;
    }

    protected abstract I newListData(T reuse);

    protected abstract E getElement(I list);

    protected abstract void addElement(I list, E element);

    protected abstract T buildList(I list);
  }

  // Only recycle known growable JDK collections as scratch buffers. Reuse may be an unmodifiable
  // view, Guava immutable type, List.of / Map.of, etc.; those are not these concrete classes.
  private static boolean canReuseListAsReadBuffer(List<?> list) {
    return list instanceof ArrayList || list instanceof LinkedList;
  }

  private static boolean canReuseMapAsReadBuffer(Map<?, ?> map) {
    return map instanceof LinkedHashMap || map instanceof HashMap;
  }

  public static class ListReader<E> extends RepeatedReader<List<E>, List<E>, E> {
    private List<E> lastList = null;
    private Iterator<E> elements = null;

    public ListReader(int definitionLevel, int repetitionLevel, ParquetValueReader<E> reader) {
      super(definitionLevel, repetitionLevel, reader);
    }

    @Override
    protected List<E> newListData(List<E> reuse) {
      List<E> list;
      if (lastList != null) {
        lastList.clear();
        list = lastList;
      } else {
        list = Lists.newArrayList();
      }

      if (reuse != null) {
        this.lastList = canReuseListAsReadBuffer(reuse) ? reuse : null;
        this.elements = reuse.iterator();
      } else {
        this.lastList = null;
        this.elements = emptyIterator();
      }

      return list;
    }

    @Override
    protected E getElement(List<E> reuse) {
      if (elements.hasNext()) {
        return elements.next();
      }

      return null;
    }

    @Override
    protected void addElement(List<E> list, E element) {
      list.add(element);
    }

    @Override
    protected List<E> buildList(List<E> list) {
      return list;
    }
  }

  public abstract static class RepeatedKeyValueReader<M, I, K, V> implements ParquetValueReader<M> {
    private final int definitionLevel;
    private final int repetitionLevel;
    private final ParquetValueReader<K> keyReader;
    private final ParquetValueReader<V> valueReader;
    private final TripleIterator<?> column;
    private final List<TripleIterator<?>> children;

    protected RepeatedKeyValueReader(
        int definitionLevel,
        int repetitionLevel,
        ParquetValueReader<K> keyReader,
        ParquetValueReader<V> valueReader) {
      this.definitionLevel = definitionLevel;
      this.repetitionLevel = repetitionLevel;
      this.keyReader = keyReader;
      this.valueReader = valueReader;
      this.column = keyReader.column();
      this.children =
          ImmutableList.<TripleIterator<?>>builder()
              .addAll(keyReader.columns())
              .addAll(valueReader.columns())
              .build();
    }

    @Override
    public void setPageSource(PageReadStore pageStore) {
      keyReader.setPageSource(pageStore);
      valueReader.setPageSource(pageStore);
    }

    @Override
    public TripleIterator<?> column() {
      return column;
    }

    @Override
    public M read(M reuse) {
      I intermediate = newMapData(reuse);

      do {
        if (column.currentDefinitionLevel() > definitionLevel) {
          Map.Entry<K, V> pair = getPair(intermediate);
          addPair(intermediate, keyReader.read(pair.getKey()), valueReader.read(pair.getValue()));
        } else {
          // consume the empty map triple
          for (TripleIterator<?> child : children) {
            child.nextNull();
          }
          // if the current definition level is equal to the definition level of this repeated type,
          // then the result is an empty list and the repetition level will always be <= rl.
          break;
        }
      } while (column.currentRepetitionLevel() > repetitionLevel);

      return buildMap(intermediate);
    }

    @Override
    public List<TripleIterator<?>> columns() {
      return children;
    }

    protected abstract I newMapData(M reuse);

    protected abstract Map.Entry<K, V> getPair(I map);

    protected abstract void addPair(I map, K key, V value);

    protected abstract M buildMap(I map);
  }

  public static class MapReader<K, V> extends RepeatedKeyValueReader<Map<K, V>, Map<K, V>, K, V> {
    private final ReusableEntry<K, V> nullEntry = new ReusableEntry<>();
    private Map<K, V> lastMap = null;
    private Iterator<Map.Entry<K, V>> pairs = null;

    public MapReader(
        int definitionLevel,
        int repetitionLevel,
        ParquetValueReader<K> keyReader,
        ParquetValueReader<V> valueReader) {
      super(definitionLevel, repetitionLevel, keyReader, valueReader);
    }

    @Override
    protected Map<K, V> newMapData(Map<K, V> reuse) {
      Map<K, V> map;
      if (lastMap != null) {
        lastMap.clear();
        map = lastMap;
      } else {
        map = Maps.newLinkedHashMap();
      }

      if (reuse != null) {
        this.lastMap = canReuseMapAsReadBuffer(reuse) ? reuse : null;
        this.pairs = reuse.entrySet().iterator();
      } else {
        this.lastMap = null;
        this.pairs = emptyIterator();
      }

      return map;
    }

    @Override
    protected Map.Entry<K, V> getPair(Map<K, V> map) {
      if (pairs.hasNext()) {
        return pairs.next();
      } else {
        return nullEntry;
      }
    }

    @Override
    protected void addPair(Map<K, V> map, K key, V value) {
      map.put(key, value);
    }

    @Override
    protected Map<K, V> buildMap(Map<K, V> map) {
      return map;
    }
  }

  public static class ReusableEntry<K, V> implements Map.Entry<K, V> {
    private K key = null;
    private V value = null;

    public void set(K newKey, V newValue) {
      this.key = newKey;
      this.value = newValue;
    }

    @Override
    public K getKey() {
      return key;
    }

    @Override
    public V getValue() {
      return value;
    }

    @Override
    public V setValue(V newValue) {
      V lastValue = this.value;
      this.value = newValue;
      return lastValue;
    }
  }

  public abstract static class StructReader<T, I> implements ParquetValueReader<T> {
    private final ParquetValueReader<?>[] readers;
    private final TripleIterator<?> column;
    private final List<TripleIterator<?>> children;

    protected StructReader(List<ParquetValueReader<?>> readers) {
      this.readers =
          (ParquetValueReader<?>[]) Array.newInstance(ParquetValueReader.class, readers.size());
      TripleIterator<?>[] columns =
          (TripleIterator<?>[]) Array.newInstance(TripleIterator.class, readers.size());

      ImmutableList.Builder<TripleIterator<?>> columnsBuilder = ImmutableList.builder();
      for (int i = 0; i < readers.size(); i += 1) {
        ParquetValueReader<?> reader = readers.get(i);
        this.readers[i] = readers.get(i);
        columns[i] = reader.column();
        columnsBuilder.addAll(reader.columns());
      }

      this.children = columnsBuilder.build();
      this.column = firstNonNullColumn(children);
    }

    @Override
    public final void setPageSource(PageReadStore pageStore) {
      for (ParquetValueReader<?> reader : readers) {
        reader.setPageSource(pageStore);
      }
    }

    @Override
    public final TripleIterator<?> column() {
      return column;
    }

    @Override
    public final T read(T reuse) {
      I intermediate = newStructData(reuse);

      for (int i = 0; i < readers.length; i += 1) {
        set(intermediate, i, readers[i].read(get(intermediate, i)));
        // setters[i].set(intermediate, i, get(intermediate, i));
      }

      return buildStruct(intermediate);
    }

    @Override
    public List<TripleIterator<?>> columns() {
      return children;
    }

    @SuppressWarnings("unchecked")
    private <E> E get(I intermediate, int pos) {
      return (E) getField(intermediate, pos);
    }

    protected abstract I newStructData(T reuse);

    protected abstract Object getField(I intermediate, int pos);

    protected abstract T buildStruct(I struct);

    /**
     * Used to set a struct value by position.
     *
     * <p>To avoid boxing, override {@link #setInteger(Object, int, int)} and similar methods.
     *
     * @param struct a struct object created by {@link #newStructData(Object)}
     * @param pos the position in the struct to set
     * @param value the value to set
     */
    protected abstract void set(I struct, int pos, Object value);

    protected void setNull(I struct, int pos) {
      set(struct, pos, null);
    }

    protected void setBoolean(I struct, int pos, boolean value) {
      set(struct, pos, value);
    }

    protected void setInteger(I struct, int pos, int value) {
      set(struct, pos, value);
    }

    protected void setLong(I struct, int pos, long value) {
      set(struct, pos, value);
    }

    protected void setFloat(I struct, int pos, float value) {
      set(struct, pos, value);
    }

    protected void setDouble(I struct, int pos, double value) {
      set(struct, pos, value);
    }

    private TripleIterator<?> firstNonNullColumn(List<TripleIterator<?>> columns) {
      // prefer a real file column over a constant reader's fixed definition level
      TripleIterator<?> constantColumn = NullReader.NULL_COLUMN;
      for (TripleIterator<?> col : columns) {
        if (col == NullReader.NULL_COLUMN) {
          continue;
        } else if (col instanceof ConstantReader.ConstantDLColumn) {
          if (constantColumn == NullReader.NULL_COLUMN) {
            constantColumn = col;
          }
        } else {
          return col;
        }
      }

      return constantColumn;
    }
  }

  private static class StructLikeReader<T extends StructLike> extends StructReader<T, T> {
    private final Types.StructType struct;
    private final DynConstructors.Ctor<T> ctor;

    StructLikeReader(
        List<ParquetValueReader<?>> readers, Types.StructType struct, Class<T> structLikeClass) {
      super(readers);
      this.struct = struct;
      this.ctor =
          DynConstructors.builder(StructLike.class)
              .hiddenImpl(structLikeClass, Types.StructType.class)
              .hiddenImpl(structLikeClass)
              .build();
    }

    @Override
    protected T newStructData(T reuse) {
      if (reuse != null) {
        return reuse;
      } else {
        return ctor.newInstance(struct);
      }
    }

    @Override
    protected Object getField(T intermediate, int pos) {
      return intermediate.get(pos, Object.class);
    }

    @Override
    protected T buildStruct(T s) {
      return s;
    }

    @Override
    protected void set(T s, int pos, Object value) {
      s.set(pos, value);
    }
  }

  private static class RecordReader extends StructReader<Record, Record> {
    private final GenericRecord template;

    RecordReader(List<ParquetValueReader<?>> readers, Types.StructType struct) {
      super(readers);
      this.template = struct != null ? GenericRecord.create(struct) : null;
    }

    @Override
    protected Record newStructData(Record reuse) {
      if (reuse != null) {
        return reuse;
      } else {
        // GenericRecord.copy() is more performant than GenericRecord.create(StructType) since
        // NAME_MAP_CACHE access is eliminated. Using copy here to gain performance.
        return template.copy();
      }
    }

    @Override
    protected Object getField(Record intermediate, int pos) {
      return intermediate.get(pos);
    }

    @Override
    protected Record buildStruct(Record struct) {
      return struct;
    }

    @Override
    protected void set(Record struct, int pos, Object value) {
      struct.set(pos, value);
    }
  }
}
