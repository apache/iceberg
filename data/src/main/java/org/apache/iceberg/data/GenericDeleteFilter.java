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
package org.apache.iceberg.data;

import java.util.function.Function;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.Schema;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.Table;
import org.apache.iceberg.deletes.DeleteCounter;
import org.apache.iceberg.encryption.InputFilesDecryptor;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.types.Types;

public class GenericDeleteFilter extends DeleteFilter<Record> {
  private final Function<String, InputFile> inputFileProvider;
  private final InternalRecordWrapper asStructLike;

  /**
   * @deprecated since 1.13.0, will be removed in 1.14.0; use {@link
   *     #GenericDeleteFilter(InputFilesDecryptor, FileScanTask, Schema, Schema)} instead.
   */
  @Deprecated
  public GenericDeleteFilter(
      FileIO io, FileScanTask task, Schema tableSchema, Schema requestedSchema) {
    this(io::newInputFile, task, tableSchema, requestedSchema);
  }

  public GenericDeleteFilter(
      InputFilesDecryptor decryptor,
      FileScanTask task,
      Schema tableSchema,
      Schema requestedSchema) {
    this(decryptor::getInputFile, task, tableSchema, requestedSchema);
  }

  /**
   * Creates a filter that also finds equality delete fields that were dropped from the table.
   *
   * @param decryptor a decryptor to open delete files
   * @param task a task for the data file to filter
   * @param table the table the task belongs to
   * @param requestedSchema the schema requested by the reader
   */
  public GenericDeleteFilter(
      InputFilesDecryptor decryptor, FileScanTask task, Table table, Schema requestedSchema) {
    super(
        task.file().location(),
        task.deletes(),
        fieldLookup(table),
        requestedSchema,
        new DeleteCounter(),
        true);
    this.inputFileProvider = decryptor::getInputFile;
    this.asStructLike = new InternalRecordWrapper(requiredSchema().asStruct());
  }

  private GenericDeleteFilter(
      Function<String, InputFile> inputFileProvider,
      FileScanTask task,
      Schema tableSchema,
      Schema requestedSchema) {
    super(task.file().location(), task.deletes(), tableSchema, requestedSchema);
    this.inputFileProvider = inputFileProvider;
    this.asStructLike = new InternalRecordWrapper(requiredSchema().asStruct());
  }

  private static Function<Integer, Types.NestedField> fieldLookup(Table table) {
    return id -> {
      Types.NestedField field = table.schema().findField(id);
      return field != null ? field : Schema.indexFields(table.schemas().values()).get(id);
    };
  }

  @Override
  protected long pos(Record record) {
    return (Long) posAccessor().get(record);
  }

  @Override
  protected StructLike asStructLike(Record record) {
    return asStructLike.wrap(record);
  }

  @Override
  protected InputFile getInputFile(String location) {
    return inputFileProvider.apply(location);
  }
}
