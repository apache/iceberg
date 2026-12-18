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

import java.io.IOException;
import org.apache.iceberg.exceptions.RuntimeIOException;
import org.apache.iceberg.parquet.ParquetIO.ParquetRangeReadableInputStreamAdapter;
import org.apache.iceberg.relocated.com.google.common.collect.Iterables;
import org.apache.parquet.column.ColumnDescriptor;
import org.apache.parquet.column.page.DictionaryPage;
import org.apache.parquet.column.page.DictionaryPageReadStore;
import org.apache.parquet.hadoop.metadata.BlockMetaData;
import org.apache.parquet.hadoop.metadata.ColumnChunkMetaData;
import org.apache.parquet.hadoop.metadata.ColumnPath;

/** Reads the dictionary pages of a row group using range reads. */
class RangeReadDictionaryStore implements DictionaryPageReadStore {
  private final DictionaryPageReadStore delegate;
  private final BlockMetaData rowGroup;
  private final ParquetRangeReadableInputStreamAdapter<?> stream;

  /**
   * @param delegate a store that reads dictionary pages from {@code stream}
   * @param rowGroup metadata for the row group that is read by {@code delegate}
   * @param stream the stream that is used by {@code delegate}
   */
  RangeReadDictionaryStore(
      DictionaryPageReadStore delegate,
      BlockMetaData rowGroup,
      ParquetRangeReadableInputStreamAdapter<?> stream) {
    this.delegate = delegate;
    this.rowGroup = rowGroup;
    this.stream = stream;
  }

  @Override
  public DictionaryPage readDictionaryPage(ColumnDescriptor descriptor) {
    ColumnPath path = ColumnPath.get(descriptor.getPath());
    ColumnChunkMetaData column =
        Iterables.find(rowGroup.getColumns(), chunk -> chunk.getPath().equals(path));
    long start = column.getDictionaryPageOffset();
    long end = column.getFirstDataPageOffset();

    // some writers do not set a usable dictionary offset, so the dictionary length is not known
    if (start <= 0 || start >= end) {
      return delegate.readDictionaryPage(descriptor);
    }

    try {
      stream.buffer(start, Math.toIntExact(end - start));
    } catch (IOException e) {
      throw new RuntimeIOException(e, "Failed to read dictionary for column: %s", path);
    }

    try {
      return delegate.readDictionaryPage(descriptor);
    } finally {
      stream.clearBuffer();
    }
  }

  @Override
  public void close() {
    delegate.close();
  }
}
