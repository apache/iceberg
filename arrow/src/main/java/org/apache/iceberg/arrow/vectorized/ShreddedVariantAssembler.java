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

import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.CharBuffer;
import java.nio.charset.CharsetDecoder;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Deque;
import java.util.List;
import java.util.Map;
import org.apache.arrow.memory.ArrowBuf;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.vector.BaseVariableWidthVector;
import org.apache.arrow.vector.BitVectorHelper;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.VarBinaryVector;
import org.apache.iceberg.parquet.ColumnIterator;
import org.apache.iceberg.parquet.ParquetVariantVisitor;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.relocated.com.google.common.collect.Streams;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.ByteBuffers;
import org.apache.iceberg.variants.PhysicalType;
import org.apache.iceberg.variants.ShreddedObject;
import org.apache.iceberg.variants.VariantBuilder;
import org.apache.iceberg.variants.VariantMetadata;
import org.apache.iceberg.variants.VariantObject;
import org.apache.iceberg.variants.VariantValue;
import org.apache.iceberg.variants.Variants;
import org.apache.parquet.column.ColumnDescriptor;
import org.apache.parquet.column.Dictionary;
import org.apache.parquet.column.page.PageReadStore;
import org.apache.parquet.hadoop.metadata.ColumnChunkMetaData;
import org.apache.parquet.hadoop.metadata.ColumnPath;
import org.apache.parquet.schema.GroupType;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.LogicalTypeAnnotation.DateLogicalTypeAnnotation;
import org.apache.parquet.schema.LogicalTypeAnnotation.DecimalLogicalTypeAnnotation;
import org.apache.parquet.schema.LogicalTypeAnnotation.IntLogicalTypeAnnotation;
import org.apache.parquet.schema.LogicalTypeAnnotation.StringLogicalTypeAnnotation;
import org.apache.parquet.schema.LogicalTypeAnnotation.TimeLogicalTypeAnnotation;
import org.apache.parquet.schema.LogicalTypeAnnotation.TimeUnit;
import org.apache.parquet.schema.LogicalTypeAnnotation.TimestampLogicalTypeAnnotation;
import org.apache.parquet.schema.LogicalTypeAnnotation.UUIDLogicalTypeAnnotation;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.PrimitiveType;

/**
 * Reads the leaves of a shredded variant column a batch at a time and writes each row's serialized
 * variant value. For well-formed input the bytes equal the row-based variant reader's; serialized
 * value and metadata bytes are copied without validation, as for unshredded variants.
 */
final class ShreddedVariantAssembler {
  private static final String TYPED_VALUE = "typed_value";
  private static final int DECIMAL16_SIZE = 16;
  private static final int UUID_WIDTH = 16;
  private static final int MAX_BATCH_BYTES = Integer.MAX_VALUE - 8;
  private static final int MAX_CACHED_METADATA = 256;
  private static final int MAX_CACHED_BUILDER_BYTES = 32 * 1024;

  private final ArrowLeaf metadataLeaf;
  private final ValueNode root;
  private final List<Leaf> valueLeaves;
  private final List<ObjectNode> objects;
  private final ValueWriter writer;
  private int[] rowOffsets = new int[0];

  private ShreddedVariantAssembler(
      ArrowLeaf metadataLeaf, ValueNode root, List<Leaf> valueLeaves, List<ObjectNode> objects) {
    this.metadataLeaf = metadataLeaf;
    this.root = root;
    this.valueLeaves = valueLeaves;
    this.objects = objects;
    this.writer = new ValueWriter(metadataLeaf);
  }

  /**
   * Returns an assembler for the shredded variant group at a path, or null if the group has a
   * shredded array or a typed_value type that the vectorized leaf readers cannot read.
   */
  static ShreddedVariantAssembler create(
      GroupType variant,
      MessageType fileSchema,
      String[] path,
      BufferAllocator allocator,
      boolean setArrowValidityVector) {
    for (ColumnDescriptor column : fileSchema.getColumns()) {
      String[] columnPath = column.getPath();
      if (column.getMaxRepetitionLevel() > 0
          && columnPath.length > path.length
          && Arrays.equals(columnPath, 0, path.length, path, 0, path.length)) {
        return null;
      }
    }

    PlanBuilder builder = new PlanBuilder(fileSchema, path, allocator, setArrowValidityVector);
    Node root = ParquetVariantVisitor.visit(variant, builder);
    if (!(root instanceof ValueNode)) {
      return null;
    }

    return new ShreddedVariantAssembler(
        builder.metadataLeaf, (ValueNode) root, builder.valueLeaves, builder.objects);
  }

  VectorizedArrowReader metadataReader() {
    return metadataLeaf.reader;
  }

  void setRowGroupInfo(PageReadStore source, Map<ColumnPath, ColumnChunkMetaData> metadata) {
    metadataLeaf.setRowGroupInfo(source, metadata);
    for (Leaf leaf : valueLeaves) {
      leaf.setRowGroupInfo(source, metadata);
    }
  }

  void setBatchSize(int batchSize) {
    metadataLeaf.setBatchSize(batchSize);
    for (Leaf leaf : valueLeaves) {
      leaf.setBatchSize(batchSize);
    }

    // a leaf clears its registered presences when its batch size is set
    for (ObjectNode object : objects) {
      object.registerPresence(batchSize);
    }
  }

  /**
   * Reads the next batch and writes each row's serialized value to a vector.
   *
   * @return the batch's metadata holder, whose nulls are the variant's nulls
   */
  VectorHolder read(int numRows, VarBinaryVector values) {
    for (ObjectNode object : objects) {
      object.presence.reset();
    }

    metadataLeaf.read(numRows);
    VectorHolder metadata = metadataLeaf.holder;
    long estimatedSize = 0;
    for (Leaf leaf : valueLeaves) {
      leaf.read(numRows);
      estimatedSize += leaf.dataSize(numRows);
    }

    writer.startBatch(estimatedSize + numRows);
    if (rowOffsets.length < numRows + 1) {
      this.rowOffsets = new int[numRows + 1];
    }

    NullabilityHolder nulls = metadata.nullabilityHolder();
    for (int row = 0; row < numRows; row += 1) {
      rowOffsets[row] = writer.position();
      if (nulls.isNullAt(row) == 0) {
        if (root.isPresent(row)) {
          root.writeRow(row, writer);
        } else {
          writer.writeNull();
        }
      }
    }

    rowOffsets[numRows] = writer.position();
    writer.copyTo(values, rowOffsets, nulls, numRows);
    return metadata;
  }

  void close() {
    metadataLeaf.close();
    for (Leaf leaf : valueLeaves) {
      leaf.close();
    }
  }

  private abstract static class Leaf {
    abstract void setRowGroupInfo(
        PageReadStore source, Map<ColumnPath, ColumnChunkMetaData> metadata);

    abstract void setBatchSize(int batchSize);

    abstract void registerPresence(NullabilityHolder presence, int definitionLevel);

    abstract void read(int numRows);

    abstract boolean isNull(int row);

    abstract long dataSize(int numRows);

    abstract void close();
  }

  // the vectorized page reader cannot read the RLE-encoded boolean pages Parquet v2 writers produce
  private static final class BooleanLeaf extends Leaf {
    private final ColumnDescriptor desc;
    private final ColumnIterator<?> column;
    private final List<VectorizedArrowReader.StructPresence> presences = Lists.newArrayList();
    private boolean[] values = new boolean[0];
    private NullabilityHolder nulls = new NullabilityHolder(0);

    private BooleanLeaf(ColumnDescriptor desc) {
      this.desc = desc;
      this.column = ColumnIterator.newIterator(desc, "");
    }

    @Override
    void setRowGroupInfo(PageReadStore source, Map<ColumnPath, ColumnChunkMetaData> metadata) {
      column.setPageSource(source.getPageReader(desc));
    }

    @Override
    void setBatchSize(int batchSize) {
      this.values = new boolean[batchSize];
      this.nulls = new NullabilityHolder(batchSize);
      presences.clear();
    }

    @Override
    void registerPresence(NullabilityHolder presence, int definitionLevel) {
      presences.add(new VectorizedArrowReader.StructPresence(presence, definitionLevel));
    }

    @Override
    void read(int numRows) {
      int maxDefinitionLevel = desc.getMaxDefinitionLevel();
      for (int row = 0; row < numRows; row += 1) {
        int definitionLevel = column.currentDefinitionLevel();
        for (VectorizedArrowReader.StructPresence presence : presences) {
          presence.set(row, definitionLevel);
        }

        if (definitionLevel == maxDefinitionLevel) {
          values[row] = column.nextBoolean();
          nulls.setNotNull(row);
        } else {
          column.nextNull();
          nulls.setNull(row);
        }
      }
    }

    @Override
    boolean isNull(int row) {
      return nulls.isNullAt(row) == 1;
    }

    @Override
    long dataSize(int numRows) {
      return numRows;
    }

    @Override
    void close() {}
  }

  private static final class ArrowLeaf extends Leaf {
    private final VectorizedArrowReader reader;
    private final PrimitiveType.PrimitiveTypeName type;
    private final int width;
    private VectorHolder holder;
    private NullabilityHolder nulls;
    private ArrowBuf data;
    private ByteBuffer dataView;
    private ArrowBuf offsets;
    private ArrowBuf ids;
    private Dictionary decodedDictionary;
    private int[] dictionaryInts;
    private long[] dictionaryLongs;
    private byte[] dictionaryBytes;
    private int[] dictionaryOffsets;

    private ArrowLeaf(
        VectorizedArrowReader reader, PrimitiveType.PrimitiveTypeName type, int width) {
      this.reader = reader;
      this.type = type;
      this.width = width;
    }

    @Override
    void setRowGroupInfo(PageReadStore source, Map<ColumnPath, ColumnChunkMetaData> metadata) {
      reader.setRowGroupInfo(source, metadata);
    }

    @Override
    void setBatchSize(int batchSize) {
      reader.setBatchSize(batchSize);
    }

    @Override
    void registerPresence(NullabilityHolder presence, int definitionLevel) {
      reader.registerStructPresence(presence, definitionLevel);
    }

    @Override
    void close() {
      reader.close();
    }

    @Override
    void read(int numRows) {
      this.holder = reader.read(holder, numRows);
      this.nulls = holder.nullabilityHolder();
      FieldVector vector = holder.vector();
      if (holder.isDictionaryEncoded()) {
        this.ids = vector.getDataBuffer();
        this.data = null;
        this.dataView = null;
        this.offsets = null;
        decode(holder.dictionary());
      } else {
        this.ids = null;
        this.data = vector.getDataBuffer();
        this.dataView = data.nioBuffer(0, Math.toIntExact(data.capacity()));
        this.offsets = vector instanceof BaseVariableWidthVector ? vector.getOffsetBuffer() : null;
      }
    }

    @Override
    long dataSize(int numRows) {
      if (ids != null) {
        return (long) numRows * Long.BYTES;
      } else if (offsets != null) {
        return offsets.getInt((long) numRows * Integer.BYTES);
      }

      return (long) numRows * Math.max(width, Long.BYTES);
    }

    private void decode(Dictionary dictionary) {
      if (dictionary == decodedDictionary) {
        return;
      }

      int size = dictionary.getMaxId() + 1;
      this.dictionaryInts = null;
      this.dictionaryLongs = null;
      this.dictionaryBytes = null;
      this.dictionaryOffsets = null;
      switch (type) {
        case INT32 -> {
          this.dictionaryInts = new int[size];
          Arrays.setAll(dictionaryInts, dictionary::decodeToInt);
        }
        case FLOAT -> {
          this.dictionaryInts = new int[size];
          Arrays.setAll(
              dictionaryInts, id -> Float.floatToRawIntBits(dictionary.decodeToFloat(id)));
        }
        case INT64 -> {
          this.dictionaryLongs = new long[size];
          Arrays.setAll(dictionaryLongs, dictionary::decodeToLong);
        }
        case DOUBLE -> {
          this.dictionaryLongs = new long[size];
          Arrays.setAll(
              dictionaryLongs, id -> Double.doubleToRawLongBits(dictionary.decodeToDouble(id)));
        }
        case BINARY, FIXED_LEN_BYTE_ARRAY -> decodeBinary(dictionary, size);
        default ->
            throw new UnsupportedOperationException("Cannot decode dictionary of type " + type);
      }

      this.decodedDictionary = dictionary;
    }

    private void decodeBinary(Dictionary dictionary, int size) {
      this.dictionaryOffsets = new int[size + 1];
      int total = 0;
      for (int id = 0; id < size; id += 1) {
        total += dictionary.decodeToBinary(id).length();
        dictionaryOffsets[id + 1] = total;
      }

      this.dictionaryBytes = new byte[total];
      for (int id = 0; id < size; id += 1) {
        ByteBuffer value = dictionary.decodeToBinary(id).toByteBuffer();
        value.get(dictionaryBytes, dictionaryOffsets[id], value.remaining());
      }
    }

    @Override
    boolean isNull(int row) {
      return nulls.isNullAt(row) == 1;
    }

    private int id(int row) {
      return ids.getInt((long) row * Integer.BYTES);
    }

    private boolean sameDictionaryEntry(int row, Dictionary dictionary, int id) {
      return ids != null && dictionary == decodedDictionary && id(row) == id;
    }

    private int intAt(int row) {
      return ids != null ? dictionaryInts[id(row)] : data.getInt((long) row * Integer.BYTES);
    }

    private long longAt(int row) {
      return ids != null ? dictionaryLongs[id(row)] : data.getLong((long) row * Long.BYTES);
    }

    private int binaryLength(int row) {
      if (ids != null) {
        int id = id(row);
        return dictionaryOffsets[id + 1] - dictionaryOffsets[id];
      }

      long offset = (long) row * Integer.BYTES;
      return offsets.getInt(offset + Integer.BYTES) - offsets.getInt(offset);
    }

    private void copyBinary(int row, byte[] dest, int destOffset) {
      if (ids != null) {
        int id = id(row);
        int start = dictionaryOffsets[id];
        System.arraycopy(
            dictionaryBytes, start, dest, destOffset, dictionaryOffsets[id + 1] - start);
      } else {
        long offset = (long) row * Integer.BYTES;
        int start = offsets.getInt(offset);
        data.getBytes(start, dest, destOffset, offsets.getInt(offset + Integer.BYTES) - start);
      }
    }

    private ByteBuffer binaryView(int row) {
      if (ids != null) {
        int id = id(row);
        int start = dictionaryOffsets[id];
        return ByteBuffer.wrap(dictionaryBytes, start, dictionaryOffsets[id + 1] - start).slice();
      }

      long offset = (long) row * Integer.BYTES;
      int start = offsets.getInt(offset);
      return dataView.slice(start, offsets.getInt(offset + Integer.BYTES) - start);
    }

    private ByteBuffer fixedView(int row) {
      if (ids != null) {
        return ByteBuffer.wrap(dictionaryBytes, dictionaryOffsets[id(row)], width).slice();
      }

      return dataView.slice(row * width, width);
    }
  }

  private static final class ValueWriter {
    private byte[] bytes = new byte[0];
    private CharBuffer stringChars = CharBuffer.allocate(0);
    private final CharsetDecoder utf8 = StandardCharsets.UTF_8.newDecoder();
    private final VariantBuilder primitives = new VariantBuilder(Variants.emptyMetadata());
    private int pos = 0;
    private final ArrowLeaf metadataLeaf;
    private int metadataRow = -1;
    private final Map<ByteBuffer, CachedMetadata> recentMetadata = Maps.newHashMap();
    private CachedMetadata[] metadataByDictionaryId = new CachedMetadata[0];
    private Dictionary metadataByDictionaryIdSource;
    private int metadataVersions = 0;
    private CachedMetadata cached;
    private Dictionary metadataDictionary;
    private int metadataId = -1;

    private ValueWriter(ArrowLeaf metadataLeaf) {
      this.metadataLeaf = metadataLeaf;
    }

    private void startBatch(long estimatedSize) {
      this.metadataRow = -1;
      this.pos = 0;
      ensure((int) Math.min(estimatedSize, MAX_BATCH_BYTES));
    }

    private int position() {
      return pos;
    }

    private void ensure(int size) {
      long required = (long) pos + size;
      if (required > bytes.length) {
        Preconditions.checkState(
            required <= MAX_BATCH_BYTES,
            "Cannot write %s variant bytes because a batch is limited to 2 GB",
            required);
        int capacity = (int) Math.min(Math.max(required, 2L * bytes.length), MAX_BATCH_BYTES);
        this.bytes = Arrays.copyOf(bytes, capacity);
      }
    }

    private void copyValue(ArrowLeaf leaf, int row) {
      int length = leaf.binaryLength(row);
      ensure(length);
      leaf.copyBinary(row, bytes, pos);
      this.pos += length;
    }

    private void writeNull() {
      primitives.reset();
      primitives.appendNull();
      finish(primitives);
    }

    private VariantBuilder startPrimitive() {
      primitives.reset();
      return primitives;
    }

    private VariantBuilder startObject(int row) {
      VariantMetadata rowMetadata = metadata(row);
      if (cached.objects == null) {
        cached.objects = new VariantBuilder(rowMetadata);
      } else {
        cached.objects.reset();
      }

      return cached.objects;
    }

    private void finish(VariantBuilder builder) {
      ByteBuffer value = builder.value();
      int length = value.remaining();
      ensure(length);
      value.get(bytes, pos, length);
      this.pos += length;
      // a cached builder keeps its buffer, so one that grew for a large value is not kept
      if (length > MAX_CACHED_BUILDER_BYTES && cached != null && builder == cached.objects) {
        cached.objects = null;
      }
    }

    private VariantValue serialized(ArrowLeaf leaf, int row) {
      return VariantValue.from(metadata(row), leaf.binaryView(row).order(ByteOrder.LITTLE_ENDIAN));
    }

    private void appendString(ArrowLeaf leaf, int row, VariantBuilder builder) {
      ByteBuffer value = leaf.binaryView(row);
      if (isValidUtf8(value)) {
        builder.appendString(value);
      } else {
        // the row reader decodes to a String, which replaces malformed bytes
        builder.appendString(new String(ByteBuffers.toByteArray(value), StandardCharsets.UTF_8));
      }
    }

    private boolean isValidUtf8(ByteBuffer value) {
      if (isAscii(value)) {
        return true;
      }

      int length = value.remaining();
      if (stringChars.capacity() < length) {
        this.stringChars = CharBuffer.allocate(Math.max(length, 2 * stringChars.capacity()));
      }

      stringChars.clear();
      return !utf8.reset().decode(value.duplicate(), stringChars, true).isError();
    }

    private static boolean isAscii(ByteBuffer value) {
      int index = value.position();
      int end = value.limit();
      for (; index + Long.BYTES <= end; index += Long.BYTES) {
        if ((value.getLong(index) & 0x8080808080808080L) != 0) {
          return false;
        }
      }

      for (; index < end; index += 1) {
        if (value.get(index) < 0) {
          return false;
        }
      }

      return true;
    }

    private VariantMetadata metadata(int row) {
      if (row != metadataRow) {
        if (cached == null
            || (!metadataLeaf.sameDictionaryEntry(row, metadataDictionary, metadataId)
                && !sameMetadata(row))) {
          this.cached = lookup(row);
        }

        this.metadataDictionary = metadataLeaf.decodedDictionary;
        this.metadataId = metadataLeaf.ids != null ? metadataLeaf.id(row) : -1;
        this.metadataRow = row;
      }

      return cached.metadata;
    }

    private boolean sameMetadata(int row) {
      int length = metadataLeaf.binaryLength(row);
      if (length != cached.bytes.length) {
        return false;
      }

      int start = pos;
      ensure(length);
      metadataLeaf.copyBinary(row, bytes, start);
      return Arrays.equals(bytes, start, start + length, cached.bytes, 0, length);
    }

    // rows with the same keys usually have the same metadata, even when it is written per row
    private CachedMetadata lookup(int row) {
      if (metadataLeaf.ids == null) {
        return lookupBytes(row);
      }

      if (metadataByDictionaryIdSource != metadataLeaf.decodedDictionary) {
        this.metadataByDictionaryId = new CachedMetadata[metadataLeaf.dictionaryOffsets.length - 1];
        this.metadataByDictionaryIdSource = metadataLeaf.decodedDictionary;
      }

      int id = metadataLeaf.id(row);
      if (metadataByDictionaryId[id] == null) {
        metadataByDictionaryId[id] = lookupBytes(row);
      }

      return metadataByDictionaryId[id];
    }

    private CachedMetadata lookupBytes(int row) {
      int length = metadataLeaf.binaryLength(row);
      ensure(length);
      metadataLeaf.copyBinary(row, bytes, pos);
      CachedMetadata found = recentMetadata.get(ByteBuffer.wrap(bytes, pos, length));
      if (found == null) {
        if (recentMetadata.size() >= MAX_CACHED_METADATA) {
          recentMetadata.clear();
          Arrays.fill(metadataByDictionaryId, null);
        }

        this.metadataVersions += 1;
        found = new CachedMetadata(Arrays.copyOfRange(bytes, pos, pos + length), metadataVersions);
        recentMetadata.put(ByteBuffer.wrap(found.bytes), found);
      }

      return found;
    }

    private void copyTo(
        VarBinaryVector vector, int[] offsets, NullabilityHolder nulls, int numRows) {
      while (vector.getValueCapacity() < numRows) {
        vector.reallocValidityAndOffsetBuffers();
      }

      if (vector.getDataBuffer().capacity() < pos) {
        vector.reallocDataBuffer(pos);
      }

      ArrowBuf validity = vector.getValidityBuffer();
      ArrowBuf offsetBuffer = vector.getOffsetBuffer();
      validity.setZero(0, (numRows + 7) / 8);
      for (int row = 0; row < numRows; row += 1) {
        offsetBuffer.setInt((long) row * Integer.BYTES, offsets[row]);
        if (nulls.isNullAt(row) == 0) {
          BitVectorHelper.setBit(validity, row);
        }
      }

      offsetBuffer.setInt((long) numRows * Integer.BYTES, offsets[numRows]);
      vector.getDataBuffer().setBytes(0, bytes, 0, pos);
      vector.setLastSet(numRows - 1);
      vector.setValueCount(numRows);
    }
  }

  private static final class CachedMetadata {
    private final byte[] bytes;
    private final VariantMetadata metadata;
    private final int version;
    private VariantBuilder objects = null;
    private int[][] objectFieldIds = new int[0][];

    private CachedMetadata(byte[] bytes, int version) {
      this.bytes = bytes;
      this.metadata = Variants.metadata(wrap(bytes));
      this.version = version;
    }

    // the IDs of an object node's shredded field names in this metadata
    private int[] fieldIds(int node, String[] names) {
      if (objectFieldIds.length <= node) {
        this.objectFieldIds = Arrays.copyOf(objectFieldIds, node + 1);
      }

      if (objectFieldIds[node] == null) {
        int[] ids = new int[names.length];
        for (int index = 0; index < names.length; index += 1) {
          ids[index] = metadata.id(names[index]);
        }

        objectFieldIds[node] = ids;
      }

      return objectFieldIds[node];
    }
  }

  private abstract static class Node {}

  private static final class LeafNode extends Node {
    private final ArrowLeaf leaf;

    private LeafNode(ArrowLeaf leaf) {
      this.leaf = leaf;
    }
  }

  private abstract static class TypedNode extends Node {
    abstract Leaf leaf();

    abstract void write(int row, VariantBuilder builder, ValueWriter out);
  }

  private static final class BooleanNode extends TypedNode {
    private final BooleanLeaf leaf;

    private BooleanNode(BooleanLeaf leaf) {
      this.leaf = leaf;
    }

    @Override
    Leaf leaf() {
      return leaf;
    }

    @Override
    void write(int row, VariantBuilder builder, ValueWriter out) {
      builder.appendBoolean(leaf.values[row]);
    }
  }

  private static final class TypedLeafNode extends TypedNode {
    private final ArrowLeaf values;
    private final PhysicalType type;
    private final int scale;

    private TypedLeafNode(ArrowLeaf values, PhysicalType type, int scale) {
      this.values = values;
      this.type = type;
      this.scale = scale;
    }

    @Override
    Leaf leaf() {
      return values;
    }

    @Override
    void write(int row, VariantBuilder builder, ValueWriter out) {
      switch (type) {
        case INT8 -> builder.appendByte((byte) values.intAt(row));
        case INT16 -> builder.appendShort((short) values.intAt(row));
        case INT32 -> builder.appendInt(values.intAt(row));
        case DATE -> builder.appendDate(values.intAt(row));
        case FLOAT -> builder.appendFloat(Float.intBitsToFloat(values.intAt(row)));
        case INT64 -> builder.appendLong(values.longAt(row));
        case DOUBLE -> builder.appendDouble(Double.longBitsToDouble(values.longAt(row)));
        case TIME -> builder.appendTime(values.longAt(row));
        case TIMESTAMPTZ -> builder.appendTimestamptz(values.longAt(row));
        case TIMESTAMPNTZ -> builder.appendTimestampntz(values.longAt(row));
        case TIMESTAMPTZ_NANOS -> builder.appendTimestamptzNanos(values.longAt(row));
        case TIMESTAMPNTZ_NANOS -> builder.appendTimestampntzNanos(values.longAt(row));
        case DECIMAL4 -> builder.appendDecimal4(values.intAt(row), scale);
        case DECIMAL8 -> builder.appendDecimal8(values.longAt(row), scale);
        case DECIMAL16 -> appendDecimal16(row, builder);
        case STRING -> out.appendString(values, row, builder);
        case BINARY -> builder.appendBinary(values.binaryView(row));
        case UUID -> builder.appendUUID(values.fixedView(row));
        default -> throw new UnsupportedOperationException("Unsupported primitive type: " + type);
      }
    }

    private void appendDecimal16(int row, VariantBuilder builder) {
      ByteBuffer unscaled = values.width > 0 ? values.fixedView(row) : values.binaryView(row);
      int length = unscaled.remaining();
      if (length == 0) {
        // the row reader reads the unscaled value with BigInteger, which rejects empty bytes
        throw new NumberFormatException("Zero length BigInteger");
      }

      // leading bytes that only extend the sign are dropped, as BigInteger does in the row reader
      int start = unscaled.position();
      int end = start + length;
      while (end - start > DECIMAL16_SIZE && unscaled.get(start) == unscaled.get(start + 1) >> 7) {
        start += 1;
      }

      if (end - start > DECIMAL16_SIZE) {
        BigDecimal decimal =
            new BigDecimal(new BigInteger(ByteBuffers.toByteArray(unscaled)), scale);
        throw new IllegalStateException(
            String.format("Invalid decimal16 value: %s needs more than 16 bytes", decimal));
      }

      unscaled.position(start);
      builder.appendDecimal16(unscaled, scale);
    }
  }

  private abstract static class ValueNode extends Node {
    abstract boolean isPresent(int row);

    /** Writes the row's value as a whole value; called only when the row has a value. */
    abstract void writeRow(int row, ValueWriter out);

    /** Appends the row's value to the value being built; called only when the row has a value. */
    abstract void write(int row, VariantBuilder builder, ValueWriter out);

    abstract Leaf firstLeaf();
  }

  private static final class PrimitiveNode extends ValueNode {
    private final ArrowLeaf value;
    private final TypedNode typed;

    private PrimitiveNode(ArrowLeaf value, TypedNode typed) {
      this.value = value;
      this.typed = typed;
    }

    @Override
    boolean isPresent(int row) {
      return (typed != null && !typed.leaf().isNull(row)) || (value != null && !value.isNull(row));
    }

    @Override
    void writeRow(int row, ValueWriter out) {
      if (isTyped(row, out)) {
        VariantBuilder builder = out.startPrimitive();
        typed.write(row, builder, out);
        out.finish(builder);
      } else {
        out.copyValue(value, row);
      }
    }

    @Override
    void write(int row, VariantBuilder builder, ValueWriter out) {
      if (isTyped(row, out)) {
        typed.write(row, builder, out);
      } else {
        builder.appendValue(out.serialized(value, row));
      }
    }

    private boolean isTyped(int row, ValueWriter out) {
      if (typed == null || typed.leaf().isNull(row)) {
        return false;
      }

      if (value != null && !value.isNull(row)) {
        VariantMetadata metadata = out.metadata(row);
        VariantBuilder shredded = new VariantBuilder(metadata);
        typed.write(row, shredded, out);
        throw new IllegalArgumentException(
            String.format(
                "Invalid variant, conflicting value and typed_value: value=%s typed_value=%s",
                out.serialized(value, row), shredded.build().value()));
      }

      return true;
    }

    @Override
    Leaf firstLeaf() {
      return value != null ? value : typed.leaf();
    }
  }

  private static final class ObjectNode extends ValueNode {
    private final ArrowLeaf value;
    private final int presenceDefinitionLevel;
    private final String[] names;
    private final ValueNode[] fields;
    private final int node;
    private int[] fieldIds;
    private int fieldIdsVersion = -1;
    private String[] residualNames = new String[0];
    private NullabilityHolder presence;

    private ObjectNode(
        ArrowLeaf value,
        int presenceDefinitionLevel,
        List<String> names,
        List<ValueNode> fields,
        int node) {
      this.value = value;
      this.node = node;
      this.presenceDefinitionLevel = presenceDefinitionLevel;
      Integer[] order = new Integer[names.size()];
      Arrays.setAll(order, index -> index);
      Arrays.sort(
          order,
          (left, right) ->
              VariantMetadata.FIELD_NAME_ORDER.compare(names.get(left), names.get(right)));
      this.names = new String[order.length];
      this.fields = new ValueNode[order.length];
      for (int index = 0; index < order.length; index += 1) {
        this.names[index] = names.get(order[index]);
        this.fields[index] = fields.get(order[index]);
      }
    }

    private void registerPresence(int batchSize) {
      this.presence = new NullabilityHolder(batchSize);
      fields[0].firstLeaf().registerPresence(presence, presenceDefinitionLevel);
    }

    @Override
    boolean isPresent(int row) {
      return presence.isNullAt(row) == 0 || (value != null && !value.isNull(row));
    }

    @Override
    Leaf firstLeaf() {
      return value != null ? value : fields[0].firstLeaf();
    }

    @Override
    void writeRow(int row, ValueWriter out) {
      if (presence.isNullAt(row) == 1) {
        out.copyValue(value, row);
      } else {
        VariantBuilder builder = out.startObject(row);
        write(row, builder, out);
        out.finish(builder);
      }
    }

    @Override
    void write(int row, VariantBuilder builder, ValueWriter out) {
      if (presence.isNullAt(row) == 1) {
        builder.appendValue(out.serialized(value, row));
      } else if (value != null && !value.isNull(row)) {
        writeMerged(row, builder, out);
      } else {
        writeShredded(row, builder, out);
      }
    }

    private void resolveFieldIds(int row, ValueWriter out) {
      out.metadata(row);
      if (fieldIdsVersion != out.cached.version) {
        this.fieldIds = out.cached.fieldIds(node, names);
        this.fieldIdsVersion = out.cached.version;
      }
    }

    private void writeShredded(int row, VariantBuilder builder, ValueWriter out) {
      resolveFieldIds(row, out);
      builder.startObject();
      for (int index = 0; index < fields.length; index += 1) {
        if (fields[index].isPresent(row)) {
          writeField(row, builder, out, index);
        }
      }

      builder.endObject();
    }

    private void writeField(int row, VariantBuilder builder, ValueWriter out, int index) {
      Preconditions.checkArgument(
          fieldIds[index] >= 0, "Cannot find field name in metadata: %s", names[index]);
      builder.appendFieldId(fieldIds[index]);
      fields[index].write(row, builder, out);
    }

    private void writeMerged(int row, VariantBuilder builder, ValueWriter out) {
      VariantMetadata metadata = out.metadata(row);
      VariantValue residual = out.serialized(value, row);
      Preconditions.checkArgument(
          residual.type() == PhysicalType.OBJECT,
          "Invalid variant, non-object value with shredded fields: %s",
          residual);
      VariantObject object = residual.asObject();
      int count = residualNames(object);
      if (count < 0) {
        writeLikeRowReader(row, builder, out, metadata, object);
        return;
      }

      resolveFieldIds(row, out);
      builder.startObject();
      int next = 0;
      for (int field = 0; field < count; field += 1) {
        String name = residualNames[field];
        while (next < names.length
            && VariantMetadata.FIELD_NAME_ORDER.compare(names[next], name) < 0) {
          writeIfPresent(row, builder, out, next);
          next += 1;
        }

        // a shredded field replaces a residual field with the same name, even when missing
        if (next < names.length && names[next].equals(name)) {
          continue;
        }

        int id = metadata.id(name);
        Preconditions.checkState(id >= 0, "Invalid metadata, missing: %s", name);
        builder.appendFieldId(id);
        builder.appendValue(object.get(name));
      }

      for (; next < names.length; next += 1) {
        writeIfPresent(row, builder, out, next);
      }

      builder.endObject();
    }

    private void writeIfPresent(int row, VariantBuilder builder, ValueWriter out, int index) {
      if (fields[index].isPresent(row)) {
        writeField(row, builder, out, index);
      }
    }

    // reads the names into residualNames; -1 if they are not strictly increasing
    private int residualNames(VariantObject object) {
      if (residualNames.length < object.numFields()) {
        this.residualNames = new String[object.numFields()];
      }

      int count = 0;
      for (String name : object.fieldNames()) {
        if (count > 0
            && VariantMetadata.FIELD_NAME_ORDER.compare(residualNames[count - 1], name) >= 0) {
          return -1;
        }

        residualNames[count] = name;
        count += 1;
      }

      return count;
    }

    private void writeLikeRowReader(
        int row,
        VariantBuilder builder,
        ValueWriter out,
        VariantMetadata metadata,
        VariantObject residual) {
      ShreddedObject object = Variants.object(metadata, residual);
      for (int index = 0; index < fields.length; index += 1) {
        if (fields[index].isPresent(row)) {
          VariantBuilder field = new VariantBuilder(metadata);
          fields[index].write(row, field, out);
          object.put(names[index], field.build().value());
        } else {
          object.remove(names[index]);
        }
      }

      builder.appendValue(object);
    }
  }

  private static ByteBuffer wrap(byte[] bytes) {
    return ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN);
  }

  private static final class PlanBuilder extends ParquetVariantVisitor<Node> {
    private final MessageType schema;
    private final String[] basePath;
    private final BufferAllocator allocator;
    private final boolean setArrowValidityVector;
    private final Deque<String> fieldNames = Lists.newLinkedList();
    private final List<Leaf> valueLeaves = Lists.newArrayList();
    private final List<ObjectNode> objects = Lists.newArrayList();
    private ArrowLeaf metadataLeaf;

    private PlanBuilder(
        MessageType schema,
        String[] basePath,
        BufferAllocator allocator,
        boolean setArrowValidityVector) {
      this.schema = schema;
      this.basePath = basePath;
      this.allocator = allocator;
      this.setArrowValidityVector = setArrowValidityVector;
    }

    @Override
    public void beforeField(org.apache.parquet.schema.Type type) {
      fieldNames.addLast(type.getName());
    }

    @Override
    public void afterField(org.apache.parquet.schema.Type type) {
      fieldNames.removeLast();
    }

    private String[] path(String... names) {
      return Streams.concat(Arrays.stream(basePath), fieldNames.stream(), Arrays.stream(names))
          .toArray(String[]::new);
    }

    private ArrowLeaf leaf(Type type, boolean required, int width) {
      return leaf(schema.getColumnDescription(path()), type, required, width);
    }

    private ArrowLeaf leaf(ColumnDescriptor desc, Type type, boolean required, int width) {
      String name = desc.getPath()[desc.getPath().length - 1];
      int id = VectorizedVariantVisitor.UNUSED_FIELD_ID;
      Types.NestedField field =
          required
              ? Types.NestedField.required(id, name, type)
              : Types.NestedField.optional(id, name, type);
      return new ArrowLeaf(
          new VectorizedArrowReader(desc, field, allocator, setArrowValidityVector),
          desc.getPrimitiveType().getPrimitiveTypeName(),
          width);
    }

    @Override
    public Node variant(GroupType variant, Node metadataResult, Node valueResult) {
      this.metadataLeaf = ((LeafNode) metadataResult).leaf;
      return valueResult;
    }

    @Override
    public Node metadata(PrimitiveType metadata) {
      return new LeafNode(leaf(Types.BinaryType.get(), true, 0));
    }

    @Override
    public Node serialized(PrimitiveType value) {
      ArrowLeaf leaf = leaf(Types.BinaryType.get(), false, 0);
      valueLeaves.add(leaf);
      return new LeafNode(leaf);
    }

    @Override
    public Node primitive(PrimitiveType primitive) {
      TypedNode typed = typedLeaf(primitive);
      if (typed != null) {
        valueLeaves.add(typed.leaf());
      }

      return typed;
    }

    private TypedNode typedLeaf(PrimitiveType primitive) {
      LogicalTypeAnnotation logical = primitive.getLogicalTypeAnnotation();
      return switch (primitive.getPrimitiveTypeName()) {
        case BOOLEAN ->
            logical == null
                ? new BooleanNode(new BooleanLeaf(schema.getColumnDescription(path())))
                : null;
        case INT32 -> int32Leaf(logical);
        case INT64 -> int64Leaf(logical);
        case FLOAT ->
            logical == null ? typed(Types.FloatType.get(), 0, PhysicalType.FLOAT, 0) : null;
        case DOUBLE ->
            logical == null ? typed(Types.DoubleType.get(), 0, PhysicalType.DOUBLE, 0) : null;
        case BINARY -> binaryLeaf(logical);
        case FIXED_LEN_BYTE_ARRAY -> fixedLeaf(logical, primitive.getTypeLength());
        case INT96 -> null;
      };
    }

    private TypedLeafNode binaryLeaf(LogicalTypeAnnotation logical) {
      if (logical == null) {
        return typed(Types.BinaryType.get(), 0, PhysicalType.BINARY, 0);
      } else if (logical instanceof StringLogicalTypeAnnotation) {
        return typed(Types.StringType.get(), 0, PhysicalType.STRING, 0);
      } else if (logical instanceof DecimalLogicalTypeAnnotation decimal) {
        // VectorizedArrowReader reads BINARY decimals as fixed-size values of width 0
        ColumnDescriptor desc = schema.getColumnDescription(path());
        PrimitiveType binary =
            new PrimitiveType(
                desc.getPrimitiveType().getRepetition(),
                PrimitiveType.PrimitiveTypeName.BINARY,
                desc.getPrimitiveType().getName());
        ColumnDescriptor binaryDesc =
            new ColumnDescriptor(
                desc.getPath(), binary, desc.getMaxRepetitionLevel(), desc.getMaxDefinitionLevel());
        return new TypedLeafNode(
            leaf(binaryDesc, Types.BinaryType.get(), false, 0),
            PhysicalType.DECIMAL16,
            decimal.getScale());
      }

      return null;
    }

    private TypedLeafNode fixedLeaf(LogicalTypeAnnotation logical, int width) {
      if (logical instanceof UUIDLogicalTypeAnnotation && width == UUID_WIDTH) {
        return typed(Types.UUIDType.get(), width, PhysicalType.UUID, 0);
      } else if (logical instanceof DecimalLogicalTypeAnnotation decimal) {
        return typed(
            Types.FixedType.ofLength(width), width, PhysicalType.DECIMAL16, decimal.getScale());
      }

      return null;
    }

    private TypedLeafNode int32Leaf(LogicalTypeAnnotation logical) {
      Type type = Types.IntegerType.get();
      if (logical == null) {
        return typed(type, 0, PhysicalType.INT32, 0);
      } else if (logical instanceof IntLogicalTypeAnnotation intType && intType.isSigned()) {
        return switch (intType.getBitWidth()) {
          case 8 -> typed(type, 0, PhysicalType.INT8, 0);
          case 16 -> typed(type, 0, PhysicalType.INT16, 0);
          case 32 -> typed(type, 0, PhysicalType.INT32, 0);
          default -> null;
        };
      } else if (logical instanceof DateLogicalTypeAnnotation) {
        return typed(Types.DateType.get(), 0, PhysicalType.DATE, 0);
      } else if (logical instanceof DecimalLogicalTypeAnnotation decimal) {
        return typed(type, 0, PhysicalType.DECIMAL4, decimal.getScale());
      }

      return null;
    }

    private TypedLeafNode int64Leaf(LogicalTypeAnnotation logical) {
      Type type = Types.LongType.get();
      if (logical == null) {
        return typed(type, 0, PhysicalType.INT64, 0);
      } else if (logical instanceof IntLogicalTypeAnnotation intType
          && intType.isSigned()
          && intType.getBitWidth() == 64) {
        return typed(type, 0, PhysicalType.INT64, 0);
      } else if (logical instanceof DecimalLogicalTypeAnnotation decimal) {
        return typed(type, 0, PhysicalType.DECIMAL8, decimal.getScale());
      } else if (logical instanceof TimeLogicalTypeAnnotation time
          && time.getUnit() == TimeUnit.MICROS
          && !time.isAdjustedToUTC()) {
        return typed(Types.TimeType.get(), 0, PhysicalType.TIME, 0);
      } else if (logical instanceof TimestampLogicalTypeAnnotation timestamp) {
        return timestampLeaf(timestamp);
      }

      return null;
    }

    private TypedLeafNode timestampLeaf(TimestampLogicalTypeAnnotation timestamp) {
      boolean utc = timestamp.isAdjustedToUTC();
      return switch (timestamp.getUnit()) {
        case MICROS ->
            typed(
                utc ? Types.TimestampType.withZone() : Types.TimestampType.withoutZone(),
                0,
                utc ? PhysicalType.TIMESTAMPTZ : PhysicalType.TIMESTAMPNTZ,
                0);
        case NANOS ->
            typed(
                utc ? Types.TimestampNanoType.withZone() : Types.TimestampNanoType.withoutZone(),
                0,
                utc ? PhysicalType.TIMESTAMPTZ_NANOS : PhysicalType.TIMESTAMPNTZ_NANOS,
                0);
        case MILLIS -> null;
      };
    }

    private TypedLeafNode typed(Type type, int width, PhysicalType physical, int scale) {
      return new TypedLeafNode(leaf(type, false, width), physical, scale);
    }

    @Override
    public Node value(GroupType group, Node valueResult, Node typedResult) {
      if (typedResult == null && group.containsField(TYPED_VALUE)) {
        return null;
      }

      return new PrimitiveNode(
          valueResult != null ? ((LeafNode) valueResult).leaf : null, (TypedNode) typedResult);
    }

    @Override
    public Node object(GroupType group, Node valueResult, List<Node> fieldResults) {
      List<ValueNode> fields = Lists.newArrayList();
      for (Node result : fieldResults) {
        if (!(result instanceof ValueNode)) {
          return null;
        }

        fields.add((ValueNode) result);
      }

      GroupType typedValue = group.getType(TYPED_VALUE).asGroupType();
      List<String> names = Lists.newArrayList();
      for (int index = 0; index < typedValue.getFieldCount(); index += 1) {
        names.add(typedValue.getFieldName(index));
      }

      ObjectNode object =
          new ObjectNode(
              valueResult != null ? ((LeafNode) valueResult).leaf : null,
              schema.getMaxDefinitionLevel(path(TYPED_VALUE)),
              names,
              fields,
              objects.size());
      objects.add(object);
      return object;
    }
  }
}
