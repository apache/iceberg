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

import java.io.Closeable;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.List;
import java.util.Map;
import java.util.function.Supplier;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.deletes.DeleteGranularity;
import org.apache.iceberg.deletes.EqualityDeleteWriter;
import org.apache.iceberg.deletes.PositionDelete;
import org.apache.iceberg.deletes.SortingPositionOnlyDeleteWriter;
import org.apache.iceberg.encryption.EncryptedOutputFile;
import org.apache.iceberg.relocated.com.google.common.base.MoreObjects;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.relocated.com.google.common.collect.Iterables;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.CharSequenceSet;
import org.apache.iceberg.util.StructLikeMap;
import org.apache.iceberg.util.StructLikeUtil;
import org.apache.iceberg.util.StructProjection;
import org.apache.iceberg.util.Tasks;
import org.apache.iceberg.util.ThreadPools;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public abstract class BaseTaskWriter<T> implements TaskWriter<T> {
  private static final Logger LOG = LoggerFactory.getLogger(BaseTaskWriter.class);

  private final List<DataFile> completedDataFiles = Lists.newArrayList();
  private final List<DeleteFile> completedDeleteFiles = Lists.newArrayList();
  private final CharSequenceSet referencedDataFiles = CharSequenceSet.empty();

  private final PartitionSpec spec;
  private final FileFormat format;
  private final FileAppenderFactory<T> appenderFactory;
  private final FileWriterFactory<T> writerFactory;
  private final OutputFileFactory fileFactory;
  private final FileIO io;
  private final long targetFileSize;
  private Throwable failure;
  private PartitioningDVWriter<T> dvFileWriter;

  protected BaseTaskWriter(
      PartitionSpec spec,
      FileFormat format,
      FileAppenderFactory<T> appenderFactory,
      OutputFileFactory fileFactory,
      FileIO io,
      long targetFileSize) {
    this.spec = spec;
    this.format = format;
    this.appenderFactory = appenderFactory;
    this.writerFactory = null;
    this.fileFactory = fileFactory;
    this.io = io;
    this.targetFileSize = targetFileSize;
  }

  protected BaseTaskWriter(
      PartitionSpec spec,
      FileFormat format,
      FileWriterFactory<T> writerFactory,
      OutputFileFactory fileFactory,
      FileIO io,
      long targetFileSize) {
    this.spec = spec;
    this.format = format;
    this.appenderFactory = null;
    this.writerFactory = writerFactory;
    this.fileFactory = fileFactory;
    this.io = io;
    this.targetFileSize = targetFileSize;
  }

  protected BaseTaskWriter(
      PartitionSpec spec,
      FileFormat format,
      FileWriterFactory<T> writerFactory,
      OutputFileFactory fileFactory,
      FileIO io,
      long targetFileSize,
      boolean useDv) {
    this.spec = spec;
    this.format = format;
    this.appenderFactory = null;
    this.writerFactory = writerFactory;
    this.fileFactory = fileFactory;
    this.io = io;
    this.targetFileSize = targetFileSize;
    if (useDv) {
      this.dvFileWriter = new PartitioningDVWriter<>(fileFactory, p -> null);
    }
  }

  protected PartitionSpec spec() {
    return spec;
  }

  protected void setFailure(Throwable throwable) {
    if (failure == null) {
      this.failure = throwable;
    }
  }

  protected PartitioningDVWriter<T> dvFileWriter() {
    return dvFileWriter;
  }

  @Override
  public void abort() throws IOException {
    close();

    // clean up files created by this writer
    Tasks.foreach(Iterables.concat(completedDataFiles, completedDeleteFiles))
        .executeWith(ThreadPools.getWorkerPool())
        .throwFailureWhenFinished()
        .noRetry()
        .run(file -> io.deleteFile(file.location()));
  }

  @Override
  public WriteResult complete() throws IOException {
    close();

    Preconditions.checkState(failure == null, "Cannot return results from failed writer", failure);

    return WriteResult.builder()
        .addDataFiles(completedDataFiles)
        .addDeleteFiles(completedDeleteFiles)
        .addReferencedDataFiles(referencedDataFiles)
        .build();
  }

  @Override
  public void close() throws IOException {
    try {
      if (dvFileWriter != null) {
        try {
          // complete will call close
          dvFileWriter.close();
          DeleteWriteResult result = dvFileWriter.result();
          completedDeleteFiles.addAll(result.deleteFiles());
          referencedDataFiles.addAll(result.referencedDataFiles());
        } finally {
          dvFileWriter = null;
        }
      }
    } catch (IOException e) {
      throw new UncheckedIOException("Failed to close dvFileWriter", e);
    }
  }

  /**
   * Tracks the file position of the latest row written for each equality key within one commit, so
   * that a later write or delete of the same key is retired with a position delete. An equality
   * delete cannot do that, because it only applies to data files with a strictly lower data
   * sequence number than its own, and every file in one commit shares a sequence number.
   *
   * <p>Writers that share a tracker must write the same table, branch, partition spec, and
   * partition, and the files they produce must be committed together in one commit. A writer only
   * clears a tracker it created itself.
   */
  public static final class InsertedRowTracker {
    private final Types.StructType keyType;
    private final Map<StructLike, PathOffset> offsetsByKey;

    private InsertedRowTracker(Types.StructType keyType) {
      this.keyType = keyType;
      this.offsetsByKey = StructLikeMap.create(allOptional(keyType));
    }

    /**
     * Creates a tracker keyed by the given equality-delete key struct type.
     *
     * @param keyType the struct type of the equality fields, i.e. the equality-delete schema
     */
    public static InsertedRowTracker create(Types.StructType keyType) {
      Preconditions.checkNotNull(keyType, "Inserted-row tracker key type cannot be null");
      return new InsertedRowTracker(keyType);
    }

    Types.StructType keyType() {
      return keyType;
    }

    /**
     * Returns whether keys of the given struct type can be stored and looked up in this tracker.
     *
     * <p>The key types must have the same field IDs and types in the same order. Optionality, field
     * names, docs and defaults may differ: keys are stored under an all-optional key type, so keys
     * of a required and an optional version of a field compare equal.
     */
    boolean acceptsKeyType(Types.StructType otherKeyType) {
      List<Types.NestedField> fields = keyType.fields();
      List<Types.NestedField> otherFields = otherKeyType.fields();
      if (fields.size() != otherFields.size()) {
        return false;
      }

      for (int pos = 0; pos < fields.size(); pos += 1) {
        Types.NestedField field = fields.get(pos);
        Types.NestedField otherField = otherFields.get(pos);
        if (field.fieldId() != otherField.fieldId() || !field.type().equals(otherField.type())) {
          return false;
        }
      }

      return true;
    }

    private static Types.StructType allOptional(Types.StructType keyType) {
      List<Types.NestedField> optionalFields = Lists.newArrayList();
      for (Types.NestedField field : keyType.fields()) {
        optionalFields.add(field.asOptional());
      }

      return Types.StructType.of(optionalFields);
    }

    private void clear() {
      offsetsByKey.clear();
    }

    private PathOffset put(StructLike key, PathOffset offset) {
      return offsetsByKey.put(key, offset);
    }

    private PathOffset remove(StructLike key) {
      return offsetsByKey.remove(key);
    }
  }

  /** Base equality delta writer to write both insert records and equality-deletes. */
  protected abstract class BaseEqualityDeltaWriter implements Closeable {
    private final StructProjection structProjection;
    private final PositionDelete<T> positionDelete;
    private final StructLike partitionKey;
    private final boolean ownsInsertedRows;
    private RollingFileWriter dataWriter;
    private RollingEqDeleteWriter eqDeleteWriter;
    private PartitioningWriter<PositionDelete<T>, DeleteWriteResult> posDeleteWriter;
    private InsertedRowTracker insertedRows;
    private boolean closePosDeleteWriter;

    protected BaseEqualityDeltaWriter(StructLike partition, Schema schema, Schema deleteSchema) {
      this(partition, schema, deleteSchema, DeleteGranularity.PARTITION, null);
    }

    protected BaseEqualityDeltaWriter(
        StructLike partition,
        Schema schema,
        Schema deleteSchema,
        DeleteGranularity deleteGranularity) {
      this(partition, schema, deleteSchema, deleteGranularity, null);
    }

    protected BaseEqualityDeltaWriter(
        StructLike partition,
        Schema schema,
        Schema deleteSchema,
        DeleteGranularity deleteGranularity,
        PartitioningDVWriter<T> posDeleteWriter) {
      this(partition, schema, deleteSchema, deleteGranularity, posDeleteWriter, null);
    }

    /**
     * Creates an equality delta writer that records inserted rows in a shared tracker.
     *
     * <p>Writers that share a tracker must write the same table, branch, partition spec, and
     * partition, and the files they produce must be committed together in one commit. If the
     * tracker's key type does not match the equality-delete schema, the writer logs a warning and
     * uses a private tracker instead.
     *
     * @param sharedInsertedRows a tracker shared with other writers, or null to use a private
     *     tracker
     */
    protected BaseEqualityDeltaWriter(
        StructLike partition,
        Schema schema,
        Schema deleteSchema,
        DeleteGranularity deleteGranularity,
        PartitioningDVWriter<T> posDeleteWriter,
        InsertedRowTracker sharedInsertedRows) {
      Preconditions.checkNotNull(schema, "Iceberg table schema cannot be null.");
      Preconditions.checkNotNull(deleteSchema, "Equality-delete schema cannot be null.");
      this.structProjection = StructProjection.create(schema, deleteSchema);
      this.positionDelete = PositionDelete.create();

      this.dataWriter = new RollingFileWriter(partition);
      this.eqDeleteWriter = new RollingEqDeleteWriter(partition);
      this.posDeleteWriter =
          posDeleteWriter != null
              ? posDeleteWriter
              : createPosDeleteWriter(partition, deleteGranularity);
      this.insertedRows = sharedOrPrivateInsertedRows(sharedInsertedRows, deleteSchema.asStruct());
      this.ownsInsertedRows = insertedRows != sharedInsertedRows;
      this.partitionKey = partition;
    }

    /** Wrap the data as a {@link StructLike}. */
    protected abstract StructLike asStructLike(T data);

    /** Wrap the passed in key of a row as a {@link StructLike} */
    protected abstract StructLike asStructLikeKey(T key);

    public void write(T row) throws IOException {
      PathOffset pathOffset = PathOffset.of(dataWriter.currentPath(), dataWriter.currentRows());

      // Create a copied key from this row.
      StructLike copiedKey = StructLikeUtil.copy(structProjection.wrap(asStructLike(row)));

      // Adding a pos-delete to replace the old path-offset.
      PathOffset previous = insertedRows.put(copiedKey, pathOffset);
      if (previous != null) {
        // TODO attach the previous row if has a positional-delete row schema in appender factory.
        writePosDelete(previous);
      }

      dataWriter.write(row);
    }

    private PartitioningWriter<PositionDelete<T>, DeleteWriteResult> createPosDeleteWriter(
        StructLike partition, DeleteGranularity deleteGranularity) {
      this.closePosDeleteWriter = true;
      return new WrappedPositionDeleteWriter<>(
          () ->
              writerFactory != null
                  ? writerFactory.newPositionDeleteWriter(newOutputFile(partition), spec, partition)
                  : appenderFactory.newPosDeleteWriter(newOutputFile(partition), format, partition),
          deleteGranularity);
    }

    private EncryptedOutputFile newOutputFile(StructLike partition) {
      if (spec.isUnpartitioned() || partition == null) {
        return fileFactory.newOutputFile();
      } else {
        return fileFactory.newOutputFile(spec, partition);
      }
    }

    private void writePosDelete(PathOffset pathOffset) {
      positionDelete.set(pathOffset.path, pathOffset.rowOffset);
      posDeleteWriter.write(positionDelete, spec, partitionKey);
    }

    /**
     * Write the pos-delete if there's an existing row matching the given key.
     *
     * @param key has the same columns with the equality fields.
     */
    private boolean internalPosDelete(StructLike key) {
      PathOffset previous = insertedRows.remove(key);

      if (previous != null) {
        // TODO attach the previous row if has a positional-delete row schema in appender factory.
        writePosDelete(previous);
        return true;
      }

      return false;
    }

    /**
     * Delete those rows whose equality fields has the same values with the given row. It will write
     * the entire row into the equality-delete file.
     *
     * @param row the given row to delete.
     */
    public void delete(T row) throws IOException {
      if (!internalPosDelete(structProjection.wrap(asStructLike(row)))) {
        eqDeleteWriter.write(row);
      }
    }

    /**
     * Delete those rows with the given key. It will only write the values of equality fields into
     * the equality-delete file.
     *
     * @param key is the projected data whose columns are the same as the equality fields.
     */
    public void deleteKey(T key) throws IOException {
      if (!internalPosDelete(asStructLikeKey(key))) {
        eqDeleteWriter.write(key);
      }
    }

    @Override
    public void close() throws IOException {
      try {
        // Close data writer and add completed data files.
        if (dataWriter != null) {
          try {
            dataWriter.close();
          } finally {
            dataWriter = null;
          }
        }

        // Close eq-delete writer and add completed equality-delete files.
        if (eqDeleteWriter != null) {
          try {
            eqDeleteWriter.close();
          } finally {
            eqDeleteWriter = null;
          }
        }

        if (insertedRows != null) {
          if (ownsInsertedRows) {
            insertedRows.clear();
          }

          insertedRows = null;
        }

        // Add the completed pos-delete files.
        if (closePosDeleteWriter && posDeleteWriter != null) {
          try {
            // complete will call close
            posDeleteWriter.close();
            DeleteWriteResult result = posDeleteWriter.result();
            completedDeleteFiles.addAll(result.deleteFiles());
            referencedDataFiles.addAll(result.referencedDataFiles());
          } finally {
            posDeleteWriter = null;
          }
        }
      } catch (IOException | RuntimeException e) {
        setFailure(e);
        throw e;
      }
    }

    private InsertedRowTracker sharedOrPrivateInsertedRows(
        InsertedRowTracker sharedInsertedRows, Types.StructType keyType) {
      if (sharedInsertedRows == null) {
        return InsertedRowTracker.create(keyType);
      }

      if (!sharedInsertedRows.acceptsKeyType(keyType)) {
        LOG.warn(
            "Not sharing inserted-row tracker: its key type {} does not match equality-delete "
                + "schema {}. Re-writes of a key across writers within one commit will produce "
                + "equality deletes that do not apply to rows written in the same commit",
            sharedInsertedRows.keyType(),
            keyType);
        return InsertedRowTracker.create(keyType);
      }

      return sharedInsertedRows;
    }
  }

  private static class PathOffset {
    private final CharSequence path;
    private final long rowOffset;

    private PathOffset(CharSequence path, long rowOffset) {
      this.path = path;
      this.rowOffset = rowOffset;
    }

    private static PathOffset of(CharSequence path, long rowOffset) {
      return new PathOffset(path, rowOffset);
    }

    @Override
    public String toString() {
      return MoreObjects.toStringHelper(this)
          .add("path", path)
          .add("row_offset", rowOffset)
          .toString();
    }
  }

  private abstract class BaseRollingWriter<W extends Closeable> implements Closeable {
    private static final int ROWS_DIVISOR = 1000;
    private final StructLike partitionKey;

    private EncryptedOutputFile currentFile = null;
    private W currentWriter = null;
    private long currentRows = 0;

    private BaseRollingWriter(StructLike partitionKey) {
      this.partitionKey = partitionKey;
      openCurrent();
    }

    abstract W newWriter(EncryptedOutputFile file, StructLike partition);

    abstract long length(W writer);

    abstract void write(W writer, T record);

    abstract void complete(W closedWriter);

    public void write(T record) throws IOException {
      write(currentWriter, record);
      this.currentRows++;

      if (shouldRollToNewFile()) {
        closeCurrent();
        openCurrent();
      }
    }

    public CharSequence currentPath() {
      Preconditions.checkNotNull(currentFile, "The currentFile shouldn't be null");
      return currentFile.encryptingOutputFile().location();
    }

    public long currentRows() {
      return currentRows;
    }

    private void openCurrent() {
      if (partitionKey == null) {
        // unpartitioned
        this.currentFile = fileFactory.newOutputFile();
      } else {
        // partitioned
        this.currentFile = fileFactory.newOutputFile(partitionKey);
      }
      this.currentWriter = newWriter(currentFile, partitionKey);
      this.currentRows = 0;
    }

    private boolean shouldRollToNewFile() {
      return currentRows % ROWS_DIVISOR == 0 && length(currentWriter) >= targetFileSize;
    }

    private void closeCurrent() throws IOException {
      if (currentWriter != null) {
        try {
          currentWriter.close();

          if (currentRows == 0L) {
            // the file may not have been created or cannot be deleted, and it isn't worth failing
            // the job to clean up, skip deleting
            Tasks.foreach(currentFile.encryptingOutputFile())
                .suppressFailureWhenFinished()
                .onFailure(
                    (file, exc) ->
                        LOG.warn(
                            "Failed to delete the uncommitted empty file during writer clean up: {}",
                            file,
                            exc))
                .run(io::deleteFile);
          } else {
            complete(currentWriter);
          }

        } catch (IOException | RuntimeException e) {
          setFailure(e);
          throw e;

        } finally {
          this.currentFile = null;
          this.currentWriter = null;
          this.currentRows = 0;
        }
      }
    }

    @Override
    public void close() throws IOException {
      closeCurrent();
    }
  }

  protected class RollingFileWriter extends BaseRollingWriter<DataWriter<T>> {
    public RollingFileWriter(StructLike partitionKey) {
      super(partitionKey);
    }

    @Override
    DataWriter<T> newWriter(EncryptedOutputFile file, StructLike partitionKey) {
      if (writerFactory != null) {
        return writerFactory.newDataWriter(file, spec, partitionKey);
      } else {
        return appenderFactory.newDataWriter(file, format, partitionKey);
      }
    }

    @Override
    long length(DataWriter<T> writer) {
      return writer.length();
    }

    @Override
    void write(DataWriter<T> writer, T record) {
      writer.write(record);
    }

    @Override
    void complete(DataWriter<T> closedWriter) {
      completedDataFiles.add(closedWriter.toDataFile());
    }
  }

  protected class RollingEqDeleteWriter extends BaseRollingWriter<EqualityDeleteWriter<T>> {
    RollingEqDeleteWriter(StructLike partitionKey) {
      super(partitionKey);
    }

    @Override
    EqualityDeleteWriter<T> newWriter(EncryptedOutputFile file, StructLike partitionKey) {
      if (writerFactory != null) {
        return writerFactory.newEqualityDeleteWriter(file, spec, partitionKey);
      } else {
        return appenderFactory.newEqDeleteWriter(file, format, partitionKey);
      }
    }

    @Override
    long length(EqualityDeleteWriter<T> writer) {
      return writer.length();
    }

    @Override
    void write(EqualityDeleteWriter<T> writer, T record) {
      writer.write(record);
    }

    @Override
    void complete(EqualityDeleteWriter<T> closedWriter) {
      completedDeleteFiles.add(closedWriter.toDeleteFile());
    }
  }

  private static class WrappedPositionDeleteWriter<T> extends SortingPositionOnlyDeleteWriter<T>
      implements PartitioningWriter<PositionDelete<T>, DeleteWriteResult> {

    WrappedPositionDeleteWriter(
        Supplier<FileWriter<PositionDelete<T>, DeleteWriteResult>> writers,
        DeleteGranularity granularity) {
      super(writers, granularity);
    }

    @Override
    public void write(PositionDelete<T> positionDelete, PartitionSpec spec, StructLike partition) {
      super.write(positionDelete);
    }
  }
}
