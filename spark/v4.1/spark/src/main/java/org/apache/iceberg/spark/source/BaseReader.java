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

import java.io.Closeable;
import java.io.IOException;
import java.util.Collection;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ThreadLocalRandom;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.apache.iceberg.ContentFile;
import org.apache.iceberg.ContentScanTask;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.MetadataColumns;
import org.apache.iceberg.Partitioning;
import org.apache.iceberg.ScanTask;
import org.apache.iceberg.ScanTaskGroup;
import org.apache.iceberg.Schema;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.data.BaseDeleteLoader;
import org.apache.iceberg.data.DeleteFilter;
import org.apache.iceberg.data.DeleteLoader;
import org.apache.iceberg.deletes.DeleteCounter;
import org.apache.iceberg.encryption.EncryptingFileIO;
import org.apache.iceberg.io.CloseableIterator;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.mapping.NameMapping;
import org.apache.iceberg.mapping.NameMappingParser;
import org.apache.iceberg.spark.SparkExecutorCache;
import org.apache.iceberg.spark.SparkSchemaUtil;
import org.apache.iceberg.spark.SparkUtil;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.types.Types.StructType;
import org.apache.iceberg.util.PartitionUtil;
import org.apache.spark.rdd.InputFileBlockHolder;
import org.apache.spark.sql.catalyst.InternalRow;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Base class of Spark readers.
 *
 * @param <T> is the Java class returned by this reader whose objects contain one or more rows.
 */
abstract class BaseReader<T, TaskT extends ScanTask> implements Closeable {
  private static final Logger LOG = LoggerFactory.getLogger(BaseReader.class);
  private static final int ROW_SAMPLE_INTERVAL = 64;
  private static final int CLOCK_CALIBRATION_ROUNDS = 1000;
  // a sampled window includes part of the clock reads around it, which scaling would charge to
  // every row
  private static final long CLOCK_OVERHEAD_NANOS = measureClockOverhead();

  private final Table table;
  private final EncryptingFileIO fileIO;
  private final Schema expectedSchema;
  private final boolean caseSensitive;
  private final NameMapping nameMapping;
  private final ScanTaskGroup<TaskT> taskGroup;
  private final Iterator<TaskT> tasks;
  private final DeleteCounter counter;
  private final boolean cacheDeleteFilesOnExecutors;
  // nanos, not millis: a single split can be read in well under a millisecond
  private long scanDurationNanos = 0L;
  private int callsUntilSample = nextSampleGap();

  private Map<String, InputFile> lazyInputFiles;
  private CloseableIterator<T> currentIterator;
  private T current = null;
  private TaskT currentTask = null;

  BaseReader(
      Table table,
      FileIO fileIO,
      ScanTaskGroup<TaskT> taskGroup,
      Schema expectedSchema,
      boolean caseSensitive,
      boolean cacheDeleteFilesOnExecutors) {
    this.table = table;
    this.fileIO = EncryptingFileIO.combine(fileIO, table().encryption());
    this.taskGroup = taskGroup;
    this.tasks = taskGroup.tasks().iterator();
    this.currentIterator = CloseableIterator.empty();
    this.expectedSchema = expectedSchema;
    this.caseSensitive = caseSensitive;
    String nameMappingString = table.properties().get(TableProperties.DEFAULT_NAME_MAPPING);
    this.nameMapping =
        nameMappingString != null ? NameMappingParser.fromJson(nameMappingString) : null;
    this.counter = new DeleteCounter();
    this.cacheDeleteFilesOnExecutors = cacheDeleteFilesOnExecutors;
  }

  protected abstract CloseableIterator<T> open(TaskT task);

  protected abstract Stream<ContentFile<?>> referencedFiles(TaskT task);

  protected Schema expectedSchema() {
    return expectedSchema;
  }

  protected boolean caseSensitive() {
    return caseSensitive;
  }

  protected boolean cacheDeleteFilesOnExecutors() {
    return cacheDeleteFilesOnExecutors;
  }

  protected NameMapping nameMapping() {
    return nameMapping;
  }

  protected Table table() {
    return table;
  }

  protected DeleteCounter counter() {
    return counter;
  }

  /**
   * Wall time in nanoseconds spent in {@link #next()} for this task.
   *
   * <p>Readers that do not time each call report a sampled estimate: moving to each file and
   * reading its first row are always timed, and the rest is scaled up from a random sample of
   * calls. A single task's estimate can be far off, so only the sum across tasks is reliable.
   */
  protected long scanDurationNanos() {
    return scanDurationNanos;
  }

  /**
   * Whether every call to {@link #next()} is timed rather than a random sample of calls.
   *
   * <p>Only readers that return many rows per call should time every call, as timing each row adds
   * measurable overhead.
   */
  protected boolean timeEachCall() {
    return false;
  }

  public boolean next() throws IOException {
    boolean timeEachCall = timeEachCall();
    boolean timeCall = timeEachCall || --callsUntilSample == 0;
    long startNanos = timeCall ? System.nanoTime() : 0L;
    boolean opened = false;
    long openStartNanos = 0L;

    try {
      while (true) {
        if (currentIterator.hasNext()) {
          this.current = currentIterator.next();
          return true;
        } else if (tasks.hasNext()) {
          if (!opened) {
            opened = true;
            openStartNanos = System.nanoTime();
          }

          this.currentIterator.close();
          this.currentTask = tasks.next();
          this.currentIterator = open(currentTask);
        } else {
          this.currentIterator.close();
          return false;
        }
      }
    } catch (IOException | RuntimeException e) {
      if (currentTask != null && !currentTask.isDataTask()) {
        String filePaths =
            referencedFiles(currentTask)
                .map(ContentFile::location)
                .collect(Collectors.joining(", "));
        LOG.error("Error reading file(s): {}", filePaths, e);
      }
      throw e;
    } finally {
      recordScanDuration(timeEachCall, timeCall, startNanos, opened, openStartNanos);
    }
  }

  private void recordScanDuration(
      boolean timeEachCall,
      boolean timeCall,
      long startNanos,
      boolean opened,
      long openStartNanos) {
    long endNanos = timeCall || opened ? System.nanoTime() : 0L;
    if (opened) {
      this.scanDurationNanos += endNanos - openStartNanos;
    }

    if (timeCall) {
      long callNanos = (opened ? openStartNanos : endNanos) - startNanos;
      if (timeEachCall) {
        this.scanDurationNanos += callNanos;
      } else {
        this.scanDurationNanos +=
            Math.max(0L, callNanos - CLOCK_OVERHEAD_NANOS) * ROW_SAMPLE_INTERVAL;
        this.callsUntilSample = nextSampleGap();
      }
    }
  }

  // a random gap averaging ROW_SAMPLE_INTERVAL keeps samples from lining up with Parquet pages,
  // whose first row is much more expensive to read than the rest
  private static int nextSampleGap() {
    return ThreadLocalRandom.current().nextInt(1, 2 * ROW_SAMPLE_INTERVAL);
  }

  private static long measureClockOverhead() {
    long minNanos = Long.MAX_VALUE;
    for (int i = 0; i < CLOCK_CALIBRATION_ROUNDS; i++) {
      long startNanos = System.nanoTime();
      minNanos = Math.min(minNanos, System.nanoTime() - startNanos);
    }

    return minNanos;
  }

  public T get() {
    return current;
  }

  @Override
  public void close() throws IOException {
    InputFileBlockHolder.unset();

    // close the current iterator
    this.currentIterator.close();

    // exhaust the task iterator
    while (tasks.hasNext()) {
      tasks.next();
    }
  }

  protected InputFile getInputFile(String location) {
    return inputFiles().get(location);
  }

  private Map<String, InputFile> inputFiles() {
    if (lazyInputFiles == null) {
      this.lazyInputFiles =
          fileIO.bulkDecrypt(
              () -> taskGroup.tasks().stream().flatMap(this::referencedFiles).iterator());
    }

    return lazyInputFiles;
  }

  protected Map<Integer, ?> constantsMap(ContentScanTask<?> task, Schema readSchema) {
    if (readSchema.findField(MetadataColumns.PARTITION_COLUMN_ID) != null) {
      StructType partitionType = Partitioning.partitionType(table);
      return PartitionUtil.constantsMap(task, partitionType, SparkUtil::internalToSpark);
    } else {
      return PartitionUtil.constantsMap(task, SparkUtil::internalToSpark);
    }
  }

  protected class SparkDeleteFilter extends DeleteFilter<InternalRow> {
    private final InternalRowWrapper asStructLike;

    SparkDeleteFilter(
        String filePath, List<DeleteFile> deletes, DeleteCounter counter, boolean needRowPosCol) {
      super(filePath, deletes, new FieldLookup(table), expectedSchema, counter, needRowPosCol);
      this.asStructLike =
          new InternalRowWrapper(
              SparkSchemaUtil.convert(requiredSchema()), requiredSchema().asStruct());
    }

    @Override
    protected StructLike asStructLike(InternalRow row) {
      return asStructLike.wrap(row);
    }

    @Override
    protected InputFile getInputFile(String location) {
      return BaseReader.this.getInputFile(location);
    }

    @Override
    protected void markRowDeleted(InternalRow row) {
      if (!row.getBoolean(columnIsDeletedPosition())) {
        row.setBoolean(columnIsDeletedPosition(), true);
        counter().increment();
      }
    }

    @Override
    protected DeleteLoader newDeleteLoader() {
      if (cacheDeleteFilesOnExecutors) {
        return new CachingDeleteLoader(this::loadInputFile);
      }
      return new BaseDeleteLoader(this::loadInputFile);
    }

    private class CachingDeleteLoader extends BaseDeleteLoader {
      private final SparkExecutorCache cache;

      CachingDeleteLoader(Function<DeleteFile, InputFile> loadInputFile) {
        super(loadInputFile);
        this.cache = SparkExecutorCache.getOrCreate();
      }

      @Override
      protected boolean canCache(long size) {
        return cache != null && size < cache.maxEntrySize();
      }

      @Override
      protected <V> V getOrLoad(String key, Supplier<V> valueSupplier, long valueSize) {
        return cache.getOrLoad(table().name(), key, valueSupplier, valueSize);
      }
    }

    // field lookup for serializable tables that assumes fetching historic schemas is expensive
    private static class FieldLookup implements Function<Integer, Types.NestedField> {
      private final Table table;
      private volatile Map<Integer, Types.NestedField> historicSchemaFields;

      private FieldLookup(Table table) {
        this.table = table;
      }

      @Override
      public Types.NestedField apply(Integer id) {
        Types.NestedField field = table.schema().findField(id);
        return field != null ? field : historicSchemaFields().get(id);
      }

      private Map<Integer, Types.NestedField> historicSchemaFields() {
        if (historicSchemaFields == null) {
          synchronized (this) {
            if (historicSchemaFields == null) {
              this.historicSchemaFields = Schema.indexFields(historicSchemas(table));
            }
          }
        }
        return historicSchemaFields;
      }

      private static Collection<Schema> historicSchemas(Table table) {
        return table.schemas().values().stream()
            .filter(schema -> schema.schemaId() != table.schema().schemaId())
            .collect(Collectors.toList());
      }
    }
  }
}
