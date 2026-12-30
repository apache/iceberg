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
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.nio.ByteOrder;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import org.apache.avro.io.BinaryEncoder;
import org.apache.avro.io.EncoderFactory;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.avro.AvroSchemaUtil;
import org.apache.iceberg.avro.InternalWriter;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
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
  private static final VarHandle LONG_VIEW =
      MethodHandles.byteArrayViewVarHandle(long[].class, ByteOrder.BIG_ENDIAN);

  private final KeyEncoder keyEncoder;
  private final List<String> paths = Lists.newArrayList();
  private final Map<String, Integer> ordinalsByPath = Maps.newHashMap();

  private int[] hashes;
  private byte[][] entries;
  private int size;
  private int resizeThreshold;
  private int lastOrdinal = -1;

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
      long previous = Entry.value(entries[slot]);
      Entry.setValue(entries[slot], value);
      return previous;
    }

    if (size >= resizeThreshold) {
      resize();
      slot = find(hash, encodedKey);
    }

    int insertAt = ~slot;
    hashes[insertAt] = hash;
    entries[insertAt] = Entry.create(encodedKey, value);
    this.size += 1;
    return ABSENT;
  }

  long remove(StructLike key) {
    byte[] encodedKey = keyEncoder.encode(key);
    int slot = find(hash(encodedKey), encodedKey);
    if (slot < 0) {
      return ABSENT;
    }

    long previous = Entry.value(entries[slot]);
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
    ordinalsByPath.clear();
    this.lastOrdinal = -1;
    this.size = 0;
    allocateTable(INITIAL_CAPACITY);
  }

  private static long pack(int fileOrdinal, long position) {
    return ((long) fileOrdinal << POSITION_BITS) | position;
  }

  private int fileOrdinal(CharSequence path) {
    if (lastOrdinal >= 0 && paths.get(lastOrdinal).contentEquals(path)) {
      return lastOrdinal;
    }

    String location = path.toString();
    Integer ordinal = ordinalsByPath.get(location);
    if (ordinal == null) {
      Preconditions.checkState(
          paths.size() < MAX_FILES, "Cannot track more than %s data files", MAX_FILES);
      ordinal = paths.size();
      paths.add(location);
      ordinalsByPath.put(location, ordinal);
    }

    this.lastOrdinal = ordinal;
    return ordinal;
  }

  private void allocateTable(int capacity) {
    this.hashes = new int[capacity];
    this.entries = new byte[capacity][];
    this.resizeThreshold = (int) (capacity * LOAD_FACTOR);
  }

  // returns the slot holding the key, or ~(the empty slot where it belongs) if absent
  private int find(int hash, byte[] key) {
    int mask = entries.length - 1;
    int slot = hash & mask;
    while (true) {
      byte[] entry = entries[slot];
      if (entry == null) {
        return ~slot;
      }

      if (hashes[slot] == hash && Entry.hasKey(entry, key)) {
        return slot;
      }

      slot = (slot + 1) & mask;
    }
  }

  private void deleteSlot(int slot) {
    int mask = entries.length - 1;
    int gap = slot;
    int next = (gap + 1) & mask;
    while (entries[next] != null) {
      int home = hashes[next] & mask;
      if (((next - home) & mask) >= ((next - gap) & mask)) {
        hashes[gap] = hashes[next];
        entries[gap] = entries[next];
        gap = next;
      }

      next = (next + 1) & mask;
    }

    entries[gap] = null;
  }

  private void resize() {
    Preconditions.checkState(entries.length < MAX_CAPACITY, "Cannot track more than %s keys", size);
    int[] oldHashes = hashes;
    byte[][] oldEntries = entries;
    allocateTable(oldEntries.length * 2);

    int mask = entries.length - 1;
    for (int i = 0; i < oldEntries.length; i += 1) {
      byte[] entry = oldEntries[i];
      if (entry != null) {
        int slot = oldHashes[i] & mask;
        while (entries[slot] != null) {
          slot = (slot + 1) & mask;
        }

        hashes[slot] = oldHashes[i];
        entries[slot] = entry;
      }
    }
  }

  private static int hash(byte[] encodedKey) {
    return MURMUR3.hashBytes(encodedKey).asInt();
  }

  // Each entry is the key's encoding followed by its packed file ordinal and row position.
  private static class Entry {
    private static byte[] create(byte[] key, long value) {
      byte[] entry = Arrays.copyOf(key, key.length + Long.BYTES);
      LONG_VIEW.set(entry, key.length, value);
      return entry;
    }

    private static boolean hasKey(byte[] entry, byte[] key) {
      return entry.length - Long.BYTES == key.length
          && Arrays.equals(entry, 0, key.length, key, 0, key.length);
    }

    private static long value(byte[] entry) {
      return (long) LONG_VIEW.get(entry, entry.length - Long.BYTES);
    }

    private static void setValue(byte[] entry, long value) {
      LONG_VIEW.set(entry, entry.length - Long.BYTES, value);
    }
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
