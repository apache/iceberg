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
package org.apache.iceberg.spark.data;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.File;
import java.io.IOException;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import org.apache.iceberg.Files;
import org.apache.iceberg.MetadataColumns;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.orc.GenericOrcReader;
import org.apache.iceberg.data.orc.GenericOrcWriter;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.DataWriter;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.orc.ORC;
import org.apache.iceberg.orc.ORCFormatModel;
import org.apache.iceberg.orc.OrcBatchReader;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableList;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.relocated.com.google.common.collect.Iterators;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.spark.data.vectorized.VectorizedSparkOrcReaders;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.DateTimeUtil;
import org.apache.orc.OrcConf;
import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.sql.vectorized.ColumnarBatch;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;

public class TestVectorizedOrcDataReader {
  @TempDir public static Path temp;

  private static final long STORED_TIMESTAMP_MICROS = 1_700_000_000_123_456L;
  private static final Schema SCHEMA =
      new Schema(
          Types.NestedField.required(1, "id", Types.LongType.get()),
          Types.NestedField.optional(2, "data", Types.StringType.get()),
          Types.NestedField.optional(3, "binary", Types.BinaryType.get()),
          Types.NestedField.required(
              4, "array", Types.ListType.ofOptional(5, Types.IntegerType.get())),
          Types.NestedField.optional(
              6, MetadataColumns.LAST_UPDATED_TIMESTAMP.name(), Types.TimestampType.withZone()));
  private static OutputFile outputFile;

  @BeforeAll
  public static void createDataFile() throws IOException {
    GenericRecord bufferRecord = GenericRecord.create(SCHEMA);
    bufferRecord.setField(
        MetadataColumns.LAST_UPDATED_TIMESTAMP.name(),
        DateTimeUtil.timestamptzFromMicros(STORED_TIMESTAMP_MICROS));

    ImmutableList.Builder<Record> builder = ImmutableList.builder();
    builder.add(
        bufferRecord.copy(
            ImmutableMap.of("id", 1L, "data", "a", "array", Collections.singletonList(1))));
    builder.add(
        bufferRecord.copy(ImmutableMap.of("id", 2L, "data", "b", "array", Arrays.asList(2, 3))));
    builder.add(
        bufferRecord.copy(ImmutableMap.of("id", 3L, "data", "c", "array", Arrays.asList(3, 4, 5))));
    builder.add(
        bufferRecord.copy(
            ImmutableMap.of("id", 4L, "data", "d", "array", Arrays.asList(4, 5, 6, 7))));
    builder.add(
        bufferRecord.copy(
            ImmutableMap.of("id", 5L, "data", "e", "array", Arrays.asList(5, 6, 7, 8, 9))));

    outputFile = Files.localOutput(File.createTempFile("test", ".orc", temp.toFile()));

    try (DataWriter<Record> dataWriter =
        ORC.writeData(outputFile)
            .schema(SCHEMA)
            .createWriterFunc(GenericOrcWriter::buildWriter)
            .overwrite()
            .withSpec(PartitionSpec.unpartitioned())
            .build()) {
      for (Record record : builder.build()) {
        dataWriter.write(record);
      }
    }
  }

  private Iterator<InternalRow> batchesToRows(Iterator<ColumnarBatch> batches) {
    return Iterators.concat(Iterators.transform(batches, ColumnarBatch::rowIterator));
  }

  private OutputFile createStoredTimestampFile(Long timestampMicros) throws IOException {
    Schema storedTimestampSchema =
        new Schema(
            SCHEMA.findField("id"),
            Types.NestedField.optional(
                MetadataColumns.LAST_UPDATED_TIMESTAMP.fieldId(),
                MetadataColumns.LAST_UPDATED_TIMESTAMP.name(),
                MetadataColumns.LAST_UPDATED_TIMESTAMP.type()));
    GenericRecord record = GenericRecord.create(storedTimestampSchema);
    record.setField("id", 1L);
    record.setField(
        MetadataColumns.LAST_UPDATED_TIMESTAMP.name(),
        timestampMicros == null ? null : DateTimeUtil.timestamptzFromMicros(timestampMicros));
    OutputFile storedTimestampFile =
        Files.localOutput(File.createTempFile("stored-timestamp", ".orc", temp.toFile()));

    try (DataWriter<Record> dataWriter =
        ORC.writeData(storedTimestampFile)
            .schema(storedTimestampSchema)
            .createWriterFunc(GenericOrcWriter::buildWriter)
            .overwrite()
            .withSpec(PartitionSpec.unpartitioned())
            .build()) {
      dataWriter.write(record);
    }

    return storedTimestampFile;
  }

  private void validateAllRows(Iterator<InternalRow> rows) {
    long rowCount = 0;
    long expId = 1;
    char expChar = 'a';
    while (rows.hasNext()) {
      InternalRow row = rows.next();
      assertThat(row.getLong(0)).isEqualTo(expId);
      assertThat(row.getString(1)).isEqualTo(Character.toString(expChar));
      assertThat(row.isNullAt(2)).isTrue();
      expId += 1;
      expChar += 1;
      rowCount += 1;
    }
    assertThat(rowCount).isEqualTo(5);
  }

  @Test
  public void testReader() throws IOException {
    try (CloseableIterable<ColumnarBatch> reader =
        ORC.read(outputFile.toInputFile())
            .project(SCHEMA)
            .createBatchedReaderFunc(
                readOrcSchema ->
                    VectorizedSparkOrcReaders.buildReader(SCHEMA, readOrcSchema, ImmutableMap.of()))
            .build()) {
      validateAllRows(batchesToRows(reader.iterator()));
    }
  }

  @ParameterizedTest
  @ValueSource(ints = {0, 1, 2})
  public void testMissingTimestampInMixedProjection(int timestampPosition) throws IOException {
    List<Types.NestedField> fields = Lists.newArrayList(SCHEMA.select("id", "data").columns());
    fields.add(
        timestampPosition,
        Types.NestedField.optional(
            MetadataColumns.LAST_UPDATED_TIMESTAMP.fieldId(),
            "updated_at",
            MetadataColumns.LAST_UPDATED_TIMESTAMP.type()));
    Schema projection = new Schema(fields);
    int idPosition = timestampPosition == 0 ? 1 : 0;
    int dataPosition = timestampPosition == 2 ? 1 : 2;

    try (CloseableIterable<ColumnarBatch> reader =
        ORC.read(outputFile.toInputFile())
            .project(projection)
            .recordsPerBatch(2)
            .createBatchedReaderFunc(
                readOrcSchema ->
                    VectorizedSparkOrcReaders.buildReader(
                        projection, readOrcSchema, ImmutableMap.of()))
            .build()) {
      int rowCount = 0;
      for (ColumnarBatch batch : reader) {
        assertThat(batch.numRows()).isEqualTo(Math.min(2, 5 - rowCount));
        assertThat(batch.numCols()).isEqualTo(projection.columns().size());
        assertThat(batch.column(timestampPosition).dataType()).isEqualTo(DataTypes.TimestampType);
        assertThat(batch.column(timestampPosition).hasNull()).isTrue();
        assertThat(batch.column(timestampPosition).numNulls()).isEqualTo(batch.numRows());
        Iterator<InternalRow> rows = batch.rowIterator();
        while (rows.hasNext()) {
          InternalRow row = rows.next();
          assertThat(row.isNullAt(timestampPosition)).isTrue();
          assertThat(row.getLong(idPosition)).isEqualTo(rowCount + 1L);
          assertThat(row.getString(dataPosition)).isEqualTo(Character.toString('a' + rowCount));
          rowCount += 1;
        }
      }

      assertThat(rowCount).isEqualTo(5);
    }
  }

  @ParameterizedTest
  @NullSource
  @ValueSource(longs = 1_700_000_000_123_456L)
  public void testTimestampConstant(Long timestampMicros) throws IOException {
    Schema projection =
        new Schema(
            SCHEMA.findField("id"),
            MetadataColumns.LAST_UPDATED_TIMESTAMP,
            SCHEMA.findField("data"));
    Map<Integer, Long> constants =
        Collections.singletonMap(MetadataColumns.LAST_UPDATED_TIMESTAMP.fieldId(), timestampMicros);

    try (CloseableIterable<ColumnarBatch> reader =
        ORC.read(outputFile.toInputFile())
            .project(projection)
            .recordsPerBatch(2)
            .createBatchedReaderFunc(
                readOrcSchema ->
                    VectorizedSparkOrcReaders.buildReader(projection, readOrcSchema, constants))
            .build()) {
      Iterator<InternalRow> rows = batchesToRows(reader.iterator());
      int rowCount = 0;
      while (rows.hasNext()) {
        InternalRow row = rows.next();
        assertThat(row.getLong(0)).isEqualTo(rowCount + 1L);
        if (timestampMicros == null) {
          assertThat(row.isNullAt(1)).isTrue();
        } else {
          assertThat(row.isNullAt(1)).isFalse();
          assertThat(row.getLong(1)).isEqualTo(timestampMicros);
        }

        assertThat(row.getString(2)).isEqualTo(Character.toString('a' + rowCount));
        rowCount += 1;
      }

      assertThat(rowCount).isEqualTo(5);
    }
  }

  @Test
  public void testUserColumnWithTimestampMetadataName() throws IOException {
    Schema projection = new Schema(SCHEMA.findField(MetadataColumns.LAST_UPDATED_TIMESTAMP.name()));

    try (CloseableIterable<ColumnarBatch> reader =
        ORC.read(outputFile.toInputFile())
            .project(projection)
            .createBatchedReaderFunc(
                readOrcSchema ->
                    VectorizedSparkOrcReaders.buildReader(
                        projection, readOrcSchema, ImmutableMap.of()))
            .build()) {
      Iterator<InternalRow> rows = batchesToRows(reader.iterator());
      int rowCount = 0;
      while (rows.hasNext()) {
        InternalRow row = rows.next();
        assertThat(row.isNullAt(0)).isFalse();
        assertThat(row.getLong(0)).isEqualTo(STORED_TIMESTAMP_MICROS);
        rowCount += 1;
      }

      assertThat(rowCount).isEqualTo(5);
    }
  }

  @Test
  public void testStoredTimestampWithoutInheritanceFails() throws IOException {
    OutputFile storedTimestampFile = createStoredTimestampFile(STORED_TIMESTAMP_MICROS);
    Schema projection = new Schema(MetadataColumns.LAST_UPDATED_TIMESTAMP);
    CloseableIterable<ColumnarBatch> reader =
        ORC.read(storedTimestampFile.toInputFile())
            .project(projection)
            .createBatchedReaderFunc(
                readOrcSchema ->
                    VectorizedSparkOrcReaders.buildReader(
                        projection, readOrcSchema, ImmutableMap.of()))
            .build();
    try (reader) {
      assertThatThrownBy(reader::iterator)
          .isInstanceOf(IllegalArgumentException.class)
          .hasMessage(
              "Cannot read ORC file with a stored _last_updated_timestamp and no inheritance "
                  + "constant");
    }

    CloseableIterable<Record> rowReader =
        ORC.read(storedTimestampFile.toInputFile())
            .project(projection)
            .createReaderFunc(fileSchema -> GenericOrcReader.buildReader(projection, fileSchema))
            .build();
    try (rowReader) {
      assertThatThrownBy(rowReader::iterator)
          .isInstanceOf(IllegalArgumentException.class)
          .hasMessage(
              "Cannot read ORC file with a stored _last_updated_timestamp and no inheritance "
                  + "constant");
    }
  }

  @Test
  public void testStoredTimestampWithInheritanceConstant() throws IOException {
    OutputFile storedTimestampFile = createStoredTimestampFile(null);
    Schema projection = new Schema(MetadataColumns.LAST_UPDATED_TIMESTAMP);
    long inheritedTimestampMicros = STORED_TIMESTAMP_MICROS + 1;
    Map<Integer, Long> constants =
        Collections.singletonMap(
            MetadataColumns.LAST_UPDATED_TIMESTAMP.fieldId(), inheritedTimestampMicros);
    ORCFormatModel<ColumnarBatch, StructType, OrcBatchReader<?>> formatModel =
        ORCFormatModel.create(
            ColumnarBatch.class,
            StructType.class,
            (expectedSchema, fileSchema, engineSchema, idToConstant) ->
                VectorizedSparkOrcReaders.buildReader(expectedSchema, fileSchema, idToConstant));

    try (CloseableIterable<ColumnarBatch> reader =
        formatModel
            .readBuilder(storedTimestampFile.toInputFile())
            .project(projection)
            .idToConstant(constants)
            .reuseContainers()
            .build()) {
      Iterator<InternalRow> rows = batchesToRows(reader.iterator());
      assertThat(rows).hasNext();
      InternalRow row = rows.next();
      assertThat(row.getLong(0)).isEqualTo(inheritedTimestampMicros);
      assertThat(rows).isExhausted();
    }
  }

  @Test
  public void testStoredTimestampNotProjected() throws IOException {
    OutputFile storedTimestampFile = createStoredTimestampFile(STORED_TIMESTAMP_MICROS);
    Schema projection = SCHEMA.select("id");

    try (CloseableIterable<ColumnarBatch> reader =
        ORC.read(storedTimestampFile.toInputFile())
            .project(projection)
            .createBatchedReaderFunc(
                readOrcSchema ->
                    VectorizedSparkOrcReaders.buildReader(
                        projection, readOrcSchema, ImmutableMap.of()))
            .build()) {
      Iterator<InternalRow> rows = batchesToRows(reader.iterator());
      assertThat(rows).hasNext();
      assertThat(rows.next().getLong(0)).isEqualTo(1L);
      assertThat(rows).isExhausted();
    }

    try (CloseableIterable<Record> reader =
        ORC.read(storedTimestampFile.toInputFile())
            .project(projection)
            .createReaderFunc(fileSchema -> GenericOrcReader.buildReader(projection, fileSchema))
            .build()) {
      Iterator<Record> rows = reader.iterator();
      assertThat(rows).hasNext();
      assertThat(rows.next().getField("id")).isEqualTo(1L);
      assertThat(rows).isExhausted();
    }
  }

  @Test
  public void testReaderWithFilter() throws IOException {
    try (CloseableIterable<ColumnarBatch> reader =
        ORC.read(outputFile.toInputFile())
            .project(SCHEMA)
            .createBatchedReaderFunc(
                readOrcSchema ->
                    VectorizedSparkOrcReaders.buildReader(SCHEMA, readOrcSchema, ImmutableMap.of()))
            .filter(Expressions.equal("id", 3L))
            .config(OrcConf.ALLOW_SARG_TO_FILTER.getAttribute(), String.valueOf(true))
            .build()) {
      validateAllRows(batchesToRows(reader.iterator()));
    }
  }

  @Test
  public void testWithFilterWithSelected() throws IOException {
    Schema projection =
        new Schema(
            SCHEMA.findField("id"),
            MetadataColumns.LAST_UPDATED_TIMESTAMP,
            SCHEMA.findField("data"),
            SCHEMA.findField("array"));
    try (CloseableIterable<ColumnarBatch> reader =
        ORC.read(outputFile.toInputFile())
            .project(projection)
            .createBatchedReaderFunc(
                readOrcSchema ->
                    VectorizedSparkOrcReaders.buildReader(
                        projection, readOrcSchema, ImmutableMap.of()))
            .filter(Expressions.equal("id", 3L))
            .config(OrcConf.ALLOW_SARG_TO_FILTER.getAttribute(), String.valueOf(true))
            .config(OrcConf.READER_USE_SELECTED.getAttribute(), String.valueOf(true))
            .build()) {
      Iterator<InternalRow> rows = batchesToRows(reader.iterator());
      assertThat(rows).hasNext();
      InternalRow row = rows.next();
      assertThat(row.getLong(0)).isEqualTo(3L);
      assertThat(row.isNullAt(1)).isTrue();
      assertThat(row.getString(2)).isEqualTo("c");
      assertThat(row.getArray(3).toIntArray()).isEqualTo(new int[] {3, 4, 5});
      assertThat(rows).isExhausted();
    }
  }
}
