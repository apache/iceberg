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

import java.util.function.Function;
import java.util.function.Supplier;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.Table;
import org.apache.iceberg.data.BaseDeleteLoader;
import org.apache.iceberg.data.DeleteLoader;
import org.apache.iceberg.deletes.PositionDeleteIndex;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.spark.SparkExecutorCache;

class SparkDeleteLoader extends BaseDeleteLoader {
  private final SparkExecutorCache readerCache;
  private final String tableName;
  private final String dvCacheGroup;

  private SparkDeleteLoader(
      Table table, Function<DeleteFile, InputFile> loadInputFile, SparkExecutorCache readerCache) {
    super(loadInputFile);
    this.readerCache = readerCache;
    this.tableName = table.name();
    this.dvCacheGroup = SerializableTableWithSize.dvCacheGroup(table);
  }

  static DeleteLoader forReader(Table table, Function<DeleteFile, InputFile> loadInputFile) {
    SparkExecutorCache cache = SparkExecutorCache.getOrCreate();
    return cache != null
        ? new SparkDeleteLoader(table, loadInputFile, cache)
        : new BaseDeleteLoader(loadInputFile);
  }

  static DeleteLoader forWriter(Table table, Function<DeleteFile, InputFile> loadInputFile) {
    return SerializableTableWithSize.dvCacheGroup(table) != null
        ? new SparkDeleteLoader(table, loadInputFile, null /* lookup only */)
        : new BaseDeleteLoader(loadInputFile);
  }

  @Override
  protected boolean canCache(long size) {
    return readerCache != null && size < readerCache.maxEntrySize();
  }

  @Override
  protected <V> V getOrLoad(String key, Supplier<V> valueSupplier, long valueSize) {
    return readerCache.getOrLoad(tableName, key, valueSupplier, valueSize);
  }

  @Override
  protected PositionDeleteIndex loadDV(DeleteFile dv, Supplier<byte[]> readBytes) {
    if (dvCacheGroup == null || dv.keyMetadata() != null) {
      return super.loadDV(dv, readBytes);
    }

    long size = dv.contentSizeInBytes();
    String key = dv.contentOffset() + ":" + size + ":" + dv.location();
    if (readerCache == null) {
      SparkExecutorCache cache = SparkExecutorCache.get();
      byte[] cached = cache != null ? cache.getIfPresent(dvCacheGroup, key) : null;
      return PositionDeleteIndex.deserialize(cached != null ? cached : readBytes.get(), dv);
    }

    long weight = size + (long) Character.BYTES * (dvCacheGroup.length() + key.length());
    DVLoader loader = new DVLoader(dv, readBytes);
    byte[] bytes = readerCache.getOrLoad(dvCacheGroup, key, loader, weight);
    return loader.loadedIndex != null
        ? loader.loadedIndex
        : PositionDeleteIndex.deserialize(bytes, dv);
  }

  // Validate before publishing bytes and reuse the decoded index on a cache miss.
  private static class DVLoader implements Supplier<byte[]> {
    private final DeleteFile dv;
    private final Supplier<byte[]> readBytes;
    private PositionDeleteIndex loadedIndex;

    private DVLoader(DeleteFile dv, Supplier<byte[]> readBytes) {
      this.dv = dv;
      this.readBytes = readBytes;
    }

    @Override
    public byte[] get() {
      byte[] bytes = readBytes.get();
      this.loadedIndex = PositionDeleteIndex.deserialize(bytes, dv);
      return bytes;
    }
  }
}
