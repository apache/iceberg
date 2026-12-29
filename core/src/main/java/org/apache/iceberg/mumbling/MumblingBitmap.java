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
package org.apache.iceberg.mumbling;

import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Map;
import java.util.NavigableMap;
import java.util.NoSuchElementException;
import java.util.PrimitiveIterator;
import org.apache.iceberg.ManifestBitmap;
import org.apache.iceberg.relocated.com.google.common.annotations.VisibleForTesting;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.util.ByteBuffers;

/**
 * Read-only view of a Mumbling compressed bitmap stored in a {@link ByteBuffer}.
 *
 * <p>The bitmap is lazy: no decoding is done at construction time. On the first call to {@link
 * #isSet}, the PFOR-encoded descriptor array is decoded and used to build an offsets array that
 * maps each container index to its absolute byte position in the buffer. This offsets array is the
 * only derived state kept by this class.
 *
 * <p>Format (all integers unsigned, little-endian):
 *
 * <ul>
 *   <li>Header (6 bytes): version (1), cardinality (3), container count (2)
 *   <li>Descriptor array: PFOR-encoded, one byte per container
 *   <li>Containers: concatenated sparse (0–31 bytes) or dense (32 bytes) containers
 * </ul>
 */
class MumblingBitmap implements ManifestBitmap, Iterable<Integer> {
  private static final ByteBuffer EMPTY_CONTAINER = ByteBuffer.allocate(0);
  private static final ByteBuffer EMPTY_BITMAP =
      ByteBuffer.wrap(new byte[] {0x01, 0x00, 0x00, 0x00, 0x00, 0x00});
  private static final int VERSION = 1;
  private static final int HEADER_SIZE = 6;
  private static final int DENSE_CONTAINER_BIT = 0b0010_0000;
  private static final int SPARSE_LENGTH_MASK = 0b0001_1111;
  private static final int DENSE_CONTAINER_SIZE = 32;
  private static final int MAX_SPARSE_CARDINALITY = 31;
  private static final int MAX_CONTAINER_COUNT = 8_192;
  private static final int MAX_CARDINALITY = 2_097_152;

  static Mutable newMutableBitmap() {
    return new MumblingBitmap(EMPTY_BITMAP).asMutable();
  }

  private final ByteBuffer data;
  private final int cardinality;
  private final int containerCount;
  private volatile int[] descriptors = null;
  private volatile int[] offsets = null;

  MumblingBitmap(ByteBuffer data) {
    int version = ByteBuffers.readByte(data, 0);
    if (version != VERSION) {
      throw new UnsupportedOperationException("Unsupported Mumbling bitmap version: " + version);
    }

    this.data = data.asReadOnlyBuffer();
    this.cardinality = ByteBuffers.readLittleEndianUnsigned(data, 1, 3);
    this.containerCount = ByteBuffers.readLittleEndianUnsigned(data, 4, 2);

    Preconditions.checkState(
        containerCount <= MAX_CONTAINER_COUNT,
        "Invalid container count: %s (must be <= 8,192)",
        containerCount);
    Preconditions.checkState(
        cardinality <= MAX_CARDINALITY,
        "Invalid cardinality: %s (must be <= 2,097,152)",
        cardinality);
  }

  @Override
  public ByteBuffer buffer() {
    return data.asReadOnlyBuffer();
  }

  /** Returns the number of bits set in the bitmap. */
  @Override
  public int cardinality() {
    return cardinality;
  }

  /**
   * Returns {@code true} if the bit at {@code pos} is set in the bitmap.
   *
   * <p>Positions beyond the range of any container are always unset.
   */
  @Override
  public boolean isSet(int pos) {
    Preconditions.checkArgument(pos >= 0, "Invalid bit position: %s < 0", pos);
    int containerIndex = containerIndex(pos);
    int posInContainer = posInContainer(pos);

    if (containerIndex >= containerCount) {
      return false;
    }

    int containerStart = offset(containerIndex);
    int descriptor = descriptor(containerIndex);

    if (isDense(descriptor)) {
      // Dense: 32-byte bitset, MSB of byte 0 is position 0
      int byteIndex = containerStart + denseByteIndex(posInContainer);
      int bitShift = denseBitShift(posInContainer);
      return ((ByteBuffers.readByte(data, byteIndex) >>> bitShift) & 0b1) == 0b1;

    } else {
      // Sparse: sorted list of set positions; scan until found or exceeded
      for (int i = 0; i < descriptor; i += 1) {
        int stored = ByteBuffers.readByte(data, containerStart + i);
        if (stored == posInContainer) {
          return true;
        }

        if (stored > posInContainer) {
          return false;
        }
      }

      return false;
    }
  }

  @Override
  public PrimitiveIterator.OfInt iterator() {
    return new BitmapIterator(this);
  }

  @VisibleForTesting
  int[] descriptors() {
    if (null == descriptors) {
      decodeDescriptors();
    }

    return descriptors;
  }

  private int descriptor(int containerIndex) {
    if (null == descriptors) {
      decodeDescriptors();
    }

    return descriptors[containerIndex];
  }

  private int offset(int containerIndex) {
    if (null == offsets) {
      decodeDescriptors();
    }

    return offsets[containerIndex];
  }

  public Mutable asMutable() {
    return new Mutable(this);
  }

  /**
   * A copy-on-write {@link MutableBitmap} implementation for Mumbling.
   *
   * <p>When a new bit position is set, an overlay is created for the position's container.
   *
   * <p>The initial buffer is not modified.
   */
  @VisibleForTesting
  static class Mutable implements MutableBitmap {
    private final NavigableMap<Integer, Container> overlays = Maps.newTreeMap();
    private final MumblingBitmap base;
    private final int baseContainerCount;
    private int cardinality = 0;

    private Mutable(MumblingBitmap base) {
      this.base = base;
      this.baseContainerCount = base.descriptors().length;
      this.cardinality = base.cardinality();
    }

    @Override
    public int cardinality() {
      return cardinality;
    }

    @Override
    public boolean isSet(int pos) {
      Container overlay = overlays.get(containerIndex(pos));
      if (overlay != null) {
        return overlay.isSet(posInContainer(pos));
      }

      return base.isSet(pos);
    }

    @Override
    public boolean set(int pos) {
      Preconditions.checkArgument(pos >= 0, "Cannot set invalid bit position: %s < 0", pos);
      Preconditions.checkArgument(
          pos < MAX_CARDINALITY, "Cannot set invalid bit position: %s (must be < 2,097,152)", pos);

      int containerIndex = containerIndex(pos);
      Container overlay = overlay(containerIndex);

      if (overlay.set(posInContainer(pos))) {
        this.cardinality += 1;
        return true;
      }

      return false;
    }

    @Override
    public void merge(ManifestBitmap bitmap) {
      if (bitmap instanceof Mutable) {
        merge((Mutable) bitmap);
      } else if (bitmap instanceof MumblingBitmap) {
        merge((MumblingBitmap) bitmap);
      } else {
        // use the buffer to get the bitmap as a supported class
        merge(new MumblingBitmap(bitmap.buffer()));
      }
    }

    @Override
    public ByteBuffer buffer() {
      int[] descriptorArray = descriptorArray();
      int containersSize = sizeOfContainers(descriptorArray, 0, descriptorArray.length);
      ByteBuffer descBuffer = PFOREncoding.encode(descriptorArray, descriptorArray.length);
      int descriptorsSize = descBuffer.remaining();

      ByteBuffer buffer = ByteBuffer.allocate(HEADER_SIZE + descriptorsSize + containersSize);
      int currentPos = writeHeader(buffer, cardinality, descriptorArray.length);

      buffer.put(HEADER_SIZE, descBuffer, descBuffer.position(), descriptorsSize);
      currentPos += descriptorsSize;

      int nextContainerIndex = 0;
      for (Map.Entry<Integer, Container> entry : overlays.entrySet()) {
        int containerIndex = entry.getKey();
        currentPos +=
            copyOriginalContainers(
                descriptorArray, nextContainerIndex, containerIndex, buffer, currentPos);
        currentPos += entry.getValue().writeTo(buffer, currentPos);
        nextContainerIndex = containerIndex + 1;
      }

      copyOriginalContainers(
          descriptorArray, nextContainerIndex, descriptorArray.length, buffer, currentPos);

      return buffer;
    }

    @VisibleForTesting
    int[] descriptorArray() {
      int[] baseDescriptors = base.descriptors();
      int lastOverlayIndex = overlays.isEmpty() ? -1 : overlays.lastKey();
      int numContainers = Math.max(lastOverlayIndex + 1, baseDescriptors.length);
      int[] descriptors = new int[numContainers]; // filled with 0
      System.arraycopy(baseDescriptors, 0, descriptors, 0, baseDescriptors.length);

      for (Map.Entry<Integer, Container> entry : overlays.entrySet()) {
        int containerIndex = entry.getKey();
        int containerCardinality = entry.getValue().cardinality();
        descriptors[containerIndex] = Math.min(containerCardinality, DENSE_CONTAINER_SIZE);
      }

      return descriptors;
    }

    private int sizeOfContainers(int[] descriptorArray, int startIndex, int endIndexExclusive) {
      int size = 0;
      for (int i = startIndex; i < endIndexExclusive; i += 1) {
        size += descriptorArray[i];
      }

      return size;
    }

    private static int writeHeader(ByteBuffer buffer, int cardinality, int descriptorCount) {
      ByteBuffers.writeByte(buffer, VERSION, 0);
      ByteBuffers.writeLittleEndianUnsigned(buffer, cardinality, 1, 3);
      ByteBuffers.writeLittleEndianUnsigned(buffer, descriptorCount, 4, 2);

      return HEADER_SIZE;
    }

    private int copyOriginalContainers(
        int[] descriptorArray,
        int startIndex,
        int endIndexExclusive,
        ByteBuffer buffer,
        int currentPos) {
      if (startIndex < baseContainerCount && startIndex < endIndexExclusive) {
        int offset = base.offset(startIndex);
        int sizeToCopy = sizeOfContainers(descriptorArray, startIndex, endIndexExclusive);
        if (sizeToCopy > 0) {
          ByteBuffer src = base.buffer();
          buffer.put(currentPos, src, src.position() + offset, sizeToCopy);
        }

        return sizeToCopy;
      }

      return 0;
    }

    private Container overlay(int containerIndex) {
      Container overlay = overlays.get(containerIndex);
      if (overlay == null) {
        overlay = Container.newOverlay(base, containerIndex);
        overlays.put(containerIndex, overlay);
      }

      return overlay;
    }

    private void merge(Mutable other) {
      int[] descriptors = other.descriptorArray();
      for (int containerIndex = 0; containerIndex < descriptors.length; containerIndex += 1) {
        if (descriptors[containerIndex] != 0) {
          Container overlay = overlay(containerIndex);
          this.cardinality += overlay.merge(other.overlay(containerIndex));
        }
      }
    }

    private void merge(MumblingBitmap other) {
      int[] descriptors = other.descriptors();
      for (int containerIndex = 0; containerIndex < descriptors.length; containerIndex += 1) {
        if (descriptors[containerIndex] != 0) {
          Container overlay = overlay(containerIndex);
          this.cardinality += overlay.merge(Container.newOverlay(other, containerIndex));
        }
      }
    }
  }

  private static class Container {
    private static Container newOverlay(MumblingBitmap bitmap, int containerIndex) {
      if (containerIndex < bitmap.containerCount) {
        ByteBuffer src = bitmap.buffer();
        int offset = src.position() + bitmap.offset(containerIndex);
        return new Container(src, offset, bitmap.descriptor(containerIndex));
      }

      return new Container();
    }

    private byte[] dense = null;
    private byte[] sparse = null;
    private int cardinality = 0;

    private Container() {
      this.sparse = new byte[DENSE_CONTAINER_SIZE];
    }

    private Container(ByteBuffer buffer, int offset, int length) {
      byte[] bytes = new byte[DENSE_CONTAINER_SIZE];
      buffer.get(offset, bytes, 0, length);

      if (isDense(length)) {
        this.dense = bytes;
        this.cardinality = denseCardinality(dense);
      } else {
        this.sparse = bytes;
        this.cardinality = length;
      }
    }

    int cardinality() {
      return cardinality;
    }

    private boolean isSet(int posInContainer) {
      if (cardinality < 32) {
        // sparse
        for (int i = 0; i < cardinality; i += 1) {
          if ((sparse[i] & 0xFF) == posInContainer) {
            return true;
          }
        }

        return false;
      } else {
        // dense
        int bitShift = denseBitShift(posInContainer);
        return ((dense[denseByteIndex(posInContainer)] >>> bitShift) & 0b1) == 0b1;
      }
    }

    private boolean set(int posInContainer) {
      if (setInternal(posInContainer)) {
        this.cardinality += 1;
        return true;
      }

      return false;
    }

    int writeTo(ByteBuffer buffer, int offset) {
      if (cardinality < DENSE_CONTAINER_SIZE) {
        buffer.put(offset, sparse, 0, cardinality);
        return cardinality;
      } else {
        buffer.put(offset, dense, 0, dense.length);
        return dense.length;
      }
    }

    private int merge(Container other) {
      int initialCardinality = cardinality;

      if (other.dense != null) {
        // other may be sparse and have a dense array
        if (dense != null) {
          // OR the dense bytes together
          for (int i = 0; i < dense.length; i += 1) {
            this.dense[i] |= other.dense[i];
          }
        } else {
          // Copy the dense bytes and set the positions from this container
          this.dense = Arrays.copyOf(other.dense, other.dense.length);
          for (int i = 0; i < cardinality; i += 1) {
            denseSet(dense, (sparse[i] & 0xFF));
          }
        }

        this.cardinality = denseCardinality(dense);

        // copy the sparse array if needed; other was sparse and merge set no new bits
        if (cardinality < DENSE_CONTAINER_SIZE) {
          this.sparse = Arrays.copyOf(other.sparse, other.sparse.length);
        } else {
          this.sparse = null;
        }
      } else {
        // Set the positions from the other container in this container
        for (int i = 0; i < other.cardinality; i += 1) {
          set(other.sparse[i] & 0xFF);
        }
      }

      return cardinality - initialCardinality;
    }

    private boolean setInternal(int posInContainer) {
      if (cardinality < MAX_SPARSE_CARDINALITY) {
        return sparseSet(sparse, cardinality, posInContainer);
      } else if (cardinality > MAX_SPARSE_CARDINALITY) {
        return denseSet(dense, posInContainer);
      } else {
        // convert to dense, reuse converted buffer if it is present
        if (dense == null) {
          this.dense = convertToDense(sparse, cardinality);
        }

        if (denseSet(dense, posInContainer)) {
          this.sparse = null;
          return true;
        }

        // leave the converted dense array for next set attempt
        return false;
      }
    }

    private static boolean sparseSet(byte[] bytes, int length, int posInContainer) {
      byte nextInsert = (byte) posInContainer;
      for (int i = 0; i < length; i += 1) {
        if (nextInsert == bytes[i]) {
          return false; // already set
        } else if ((nextInsert & 0xFF) < (bytes[i] & 0xFF)) {
          byte replaced = bytes[i];
          bytes[i] = nextInsert;
          nextInsert = replaced;
        }
      }

      bytes[length] = nextInsert;
      return true;
    }

    private static byte[] convertToDense(byte[] sparse, int cardinality) {
      byte[] dense = new byte[DENSE_CONTAINER_SIZE];
      for (int i = 0; i < cardinality; i += 1) {
        denseSet(dense, sparse[i] & 0xFF);
      }

      return dense;
    }

    private static boolean denseSet(byte[] bytes, int posInContainer) {
      int byteIndex = denseByteIndex(posInContainer);
      byte bit = (byte) (0b1 << denseBitShift(posInContainer));
      if ((bytes[byteIndex] & bit) != bit) {
        bytes[byteIndex] |= bit;
        return true;
      }

      return false;
    }

    private static int denseCardinality(byte[] bytes) {
      int cardinality = 0;
      for (int i = 0; i < bytes.length; i += 1) {
        cardinality += Integer.bitCount(bytes[i] & 0xFF);
      }

      return cardinality;
    }
  }

  /**
   * Decode the descriptor array and produce an array of absolute container offsets in the buffer.
   */
  private void decodeDescriptors() {
    int[] descriptorArray = new int[containerCount];
    int bytesRead = PFOREncoding.decode(data, HEADER_SIZE, descriptorArray, 0, containerCount);

    int[] offsetArray = new int[containerCount + 1];
    int firstContainerOffset = HEADER_SIZE + bytesRead;
    descriptorsToOffsets(firstContainerOffset, descriptorArray, offsetArray);

    // update the references last so that only valid values are available
    this.descriptors = descriptorArray;
    this.offsets = offsetArray;
  }

  private static boolean isDense(int descriptor) {
    return (descriptor & ~SPARSE_LENGTH_MASK) == DENSE_CONTAINER_BIT;
  }

  private static boolean isSparse(int descriptor) {
    return descriptor < DENSE_CONTAINER_SIZE;
  }

  private static int containerIndex(int pos) {
    return pos >>> 8;
  }

  private static int posInContainer(int pos) {
    return pos & 0xFF;
  }

  private static int denseByteIndex(int posInContainer) {
    return posInContainer >>> 3;
  }

  private static int denseBitShift(int posInContainer) {
    return 7 - (posInContainer & 0b111);
  }

  /**
   * Convert an array of lengths into an array of offsets starting at the given base.
   *
   * <p>For example, descriptorsToOffsets(0, [1, 1, 2]) produces [0, 1, 2, 4].
   *
   * <p>Dense descriptors are replaced with the dense container size.
   *
   * @param baseOffset initial offset of the first container
   * @param descriptors an array of descriptor bytes
   * @param offsets output array of offsets
   */
  private static void descriptorsToOffsets(int baseOffset, int[] descriptors, int[] offsets) {
    Preconditions.checkArgument(
        offsets.length > descriptors.length,
        "Cannot decode %s lengths into %s offsets (not enough space)",
        descriptors.length,
        offsets.length);

    offsets[0] = baseOffset;
    for (int i = 0; i < descriptors.length; i += 1) {
      if (isDense(descriptors[i])) {
        // the spec requires ignoring the low bits of a dense descriptor
        descriptors[i] = DENSE_CONTAINER_SIZE;
        offsets[i + 1] = offsets[i] + DENSE_CONTAINER_SIZE;
      } else if (isSparse(descriptors[i])) {
        offsets[i + 1] = offsets[i] + descriptors[i];
      } else {
        throw new IllegalStateException(
            "Invalid descriptor, not sparse or dense: " + descriptors[i]);
      }
    }
  }

  @VisibleForTesting
  static class SparseContainerIterator implements PrimitiveIterator.OfInt {
    private ByteBuffer sparse = EMPTY_CONTAINER;
    private int cardinality = 0;
    private int byteIndex = 0;

    @VisibleForTesting
    SparseContainerIterator() {}

    @VisibleForTesting
    SparseContainerIterator(byte[] container, int cardinality) {
      wrap(container, cardinality);
    }

    @VisibleForTesting
    void wrap(ByteBuffer buffer) {
      this.sparse = buffer;
      this.cardinality = buffer.remaining();
      this.byteIndex = 0;
    }

    @VisibleForTesting
    void wrap(byte[] container, int length) {
      Preconditions.checkArgument(
          length >= 0 && length <= MAX_SPARSE_CARDINALITY,
          "Invalid cardinality for sparse container: %s",
          length);
      wrap(ByteBuffer.wrap(container, 0, length));
    }

    @Override
    public boolean hasNext() {
      return byteIndex < cardinality;
    }

    @Override
    public int nextInt() {
      if (!hasNext()) {
        throw new NoSuchElementException();
      }

      int posInContainer = ByteBuffers.readByte(sparse, byteIndex);
      byteIndex += 1;

      return posInContainer;
    }
  }

  @VisibleForTesting
  static class DenseContainerIterator implements PrimitiveIterator.OfInt {
    private static final byte[] UNSET_BIT_MASKS =
        new byte[] {
          0b0111_1111,
          (byte) 0b1011_1111,
          (byte) 0b1101_1111,
          (byte) 0b1110_1111,
          (byte) 0b1111_0111,
          (byte) 0b1111_1011,
          (byte) 0b1111_1101,
          (byte) 0b1111_1110
        };
    private ByteBuffer dense = EMPTY_CONTAINER;
    private int byteIndex = 0;
    private byte nextByte = 0;
    private int nextBitPos = -1;

    @VisibleForTesting
    DenseContainerIterator() {}

    @VisibleForTesting
    DenseContainerIterator(byte[] container) {
      wrap(container);
    }

    @VisibleForTesting
    void wrap(ByteBuffer buffer) {
      this.dense = buffer;
      this.byteIndex = 0;
      this.nextByte = (byte) ByteBuffers.readByte(dense, byteIndex);
      this.nextBitPos = -1;
    }

    @VisibleForTesting
    void wrap(byte[] container) {
      wrap(ByteBuffer.wrap(container));
    }

    @Override
    public boolean hasNext() {
      if (nextBitPos > -1) {
        return true;
      }

      while (byteIndex < dense.remaining()) {
        if (nextByte != 0) {
          // subtract 24 to get the bit position in the last byte
          // 0x80 = 00000000 00000000 00000000 10000000 = 24 leading zeros
          this.nextBitPos = Integer.numberOfLeadingZeros(nextByte & 0xFF) - 24;
          // clear nextBitPos in the byte
          this.nextByte &= UNSET_BIT_MASKS[nextBitPos];
          return true;
        } else {
          // this byte contains no more set positions. go to the next byte
          this.byteIndex += 1;
          if (byteIndex < dense.remaining()) {
            this.nextByte = (byte) ByteBuffers.readByte(dense, byteIndex);
          }
        }
      }

      return false;
    }

    @Override
    public int nextInt() {
      if (!hasNext()) {
        throw new NoSuchElementException();
      }

      int posInContainer = (byteIndex << 3) + nextBitPos;
      this.nextBitPos = -1;

      return posInContainer;
    }
  }

  static class BitmapIterator implements PrimitiveIterator.OfInt {
    private final MumblingBitmap bitmap;
    private final SparseContainerIterator sparseIter = new SparseContainerIterator();
    private final DenseContainerIterator denseIter = new DenseContainerIterator();
    private int containerIndex = -1;
    private PrimitiveIterator.OfInt currentContainerIter = sparseIter;

    BitmapIterator(MumblingBitmap bitmap) {
      this.bitmap = bitmap;
    }

    @Override
    public boolean hasNext() {
      if (currentContainerIter.hasNext()) {
        return true;
      }

      // advance to the next container
      containerIndex += 1;
      while (containerIndex < bitmap.containerCount) {
        int containerStart = bitmap.offset(containerIndex);
        int descriptor = bitmap.descriptor(containerIndex);
        if (isDense(descriptor)) {
          ByteBuffer buffer = bitmap.buffer();
          denseIter.wrap(buffer.slice(buffer.position() + containerStart, DENSE_CONTAINER_SIZE));
          this.currentContainerIter = denseIter;
          return true;
        } else if (descriptor > 0) {
          ByteBuffer buffer = bitmap.buffer();
          sparseIter.wrap(buffer.slice(buffer.position() + containerStart, descriptor));
          this.currentContainerIter = sparseIter;
          return true;
        } else {
          // empty; check the next container
          containerIndex += 1;
        }
      }

      return false;
    }

    @Override
    public int nextInt() {
      if (!hasNext()) {
        throw new NoSuchElementException();
      }

      return (containerIndex << 8) + currentContainerIter.nextInt();
    }
  }
}
