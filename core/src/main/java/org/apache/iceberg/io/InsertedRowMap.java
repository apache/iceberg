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
package org.apache.iceberg.io;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.Arrays;
import java.util.List;
import org.apache.avro.io.BinaryEncoder;
import org.apache.avro.io.EncoderFactory;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.avro.AvroSchemaUtil;
import org.apache.iceberg.avro.InternalWriter;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.hash.HashFunction;
import org.apache.iceberg.relocated.com.google.common.hash.Hashing;
import org.apache.iceberg.types.Types;

/**
 * Tracks the data file position of the latest row written for each equality key. Not thread-safe.
 *
 * <p>Supports up to 2^23 data files and 2^40 rows per file; larger values fail the write.
 */
class InsertedRowMap {
  static final long ABSENT = -1L;

  private static final int POSITION_BITS = 40;
  private static final long MAX_POSITION = (1L << POSITION_BITS) - 1;
  private static final int MAX_FILES = 1 << (Long.SIZE - 1 - POSITION_BITS);
  private static final int INITIAL_CAPACITY = 16;
  private static final int MAX_CAPACITY = 1 << 30;
  private static final double LOAD_FACTOR = 0.75;
  private static final HashFunction MURMUR3 = Hashing.murmur3_32_fixed();

  private final KeyEncoder keyEncoder;
  private final List<CharSequence> paths = Lists.newArrayList();

  private int[] hashes;
  private byte[][] keys;
  private long[] values;
  private int size;
  private int resizeThreshold;

  InsertedRowMap(Types.StructType keyType) {
    this.keyEncoder = new KeyEncoder(keyType);
    allocateTable(INITIAL_CAPACITY);
  }

  long put(StructLike key, CharSequence path, long position) {
    Preconditions.checkArgument(position >= 0, "Invalid row position: %s (must be >= 0)", position);
    Preconditions.checkArgument(
        position <= MAX_POSITION,
        "Invalid row position: %s exceeds maximum %s",
        position,
        MAX_POSITION);
    long value = pack(fileOrdinal(path), position);

    byte[] encodedKey = keyEncoder.encode(key);
    int hash = hash(encodedKey);
    int slot = find(hash, encodedKey);
    if (slot >= 0) {
      long previous = values[slot];
      values[slot] = value;
      return previous;
    }

    if (size >= resizeThreshold) {
      resize();
      slot = find(hash, encodedKey);
    }

    int insertAt = ~slot;
    hashes[insertAt] = hash;
    keys[insertAt] = encodedKey;
    values[insertAt] = value;
    this.size += 1;
    return ABSENT;
  }

  long remove(StructLike key) {
    byte[] encodedKey = keyEncoder.encode(key);
    int slot = find(hash(encodedKey), encodedKey);
    if (slot < 0) {
      return ABSENT;
    }

    long previous = values[slot];
    deleteSlot(slot);
    this.size -= 1;
    return previous;
  }

  CharSequence path(long handle) {
    return paths.get((int) (handle >>> POSITION_BITS));
  }

  long position(long handle) {
    return handle & MAX_POSITION;
  }

  int size() {
    return size;
  }

  void clear() {
    paths.clear();
    this.size = 0;
    allocateTable(INITIAL_CAPACITY);
  }

  private static long pack(int fileOrdinal, long position) {
    return ((long) fileOrdinal << POSITION_BITS) | position;
  }

  private int fileOrdinal(CharSequence path) {
    int last = paths.size() - 1;
    if (last >= 0) {
      CharSequence lastPath = paths.get(last);
      if (lastPath == path || CharSequence.compare(lastPath, path) == 0) {
        return last;
      }
    }

    Preconditions.checkState(
        paths.size() < MAX_FILES, "Cannot track more than %s data files", MAX_FILES);
    paths.add(path);
    return paths.size() - 1;
  }

  private void allocateTable(int capacity) {
    this.hashes = new int[capacity];
    this.keys = new byte[capacity][];
    this.values = new long[capacity];
    this.resizeThreshold = (int) (capacity * LOAD_FACTOR);
  }

  // returns the slot holding the key, or ~(the empty slot where it belongs) if absent
  private int find(int hash, byte[] key) {
    int mask = keys.length - 1;
    int slot = hash & mask;
    while (true) {
      byte[] slotKey = keys[slot];
      if (slotKey == null) {
        return ~slot;
      }

      if (hashes[slot] == hash && Arrays.equals(slotKey, key)) {
        return slot;
      }

      slot = (slot + 1) & mask;
    }
  }

  private void deleteSlot(int slot) {
    int mask = keys.length - 1;
    int gap = slot;
    int next = (gap + 1) & mask;
    while (keys[next] != null) {
      int home = hashes[next] & mask;
      if (((next - home) & mask) >= ((next - gap) & mask)) {
        hashes[gap] = hashes[next];
        keys[gap] = keys[next];
        values[gap] = values[next];
        gap = next;
      }

      next = (next + 1) & mask;
    }

    keys[gap] = null;
  }

  private void resize() {
    Preconditions.checkState(keys.length < MAX_CAPACITY, "Cannot track more than %s keys", size);
    int[] oldHashes = hashes;
    byte[][] oldKeys = keys;
    long[] oldValues = values;
    allocateTable(oldKeys.length * 2);

    int mask = keys.length - 1;
    for (int i = 0; i < oldKeys.length; i += 1) {
      byte[] key = oldKeys[i];
      if (key != null) {
        int slot = oldHashes[i] & mask;
        while (keys[slot] != null) {
          slot = (slot + 1) & mask;
        }

        hashes[slot] = oldHashes[i];
        keys[slot] = key;
        values[slot] = oldValues[i];
      }
    }
  }

  private static int hash(byte[] encodedKey) {
    return MURMUR3.hashBytes(encodedKey).asInt();
  }

  private static class KeyEncoder {
    private final InternalWriter<StructLike> writer;
    private final ByteArrayOutputStream buffer = new ByteArrayOutputStream();
    private final BinaryEncoder encoder = EncoderFactory.get().directBinaryEncoder(buffer, null);

    private KeyEncoder(Types.StructType keyType) {
      this.writer = InternalWriter.create(AvroSchemaUtil.convert(keyType, "key"));
    }

    private byte[] encode(StructLike key) {
      buffer.reset();
      try {
        writer.write(key, encoder);
      } catch (IOException e) {
        throw new UncheckedIOException("Failed to serialize equality key", e);
      }

      return buffer.toByteArray();
    }
  }
}
