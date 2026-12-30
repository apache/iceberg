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

import static org.apache.iceberg.types.Types.NestedField.required;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assumptions.assumeThat;

import java.io.File;
import java.io.IOException;
import java.util.Arrays;
import java.util.Collection;
import java.util.Iterator;
import java.util.List;
import java.util.stream.Collectors;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.iceberg.Files;
import org.apache.iceberg.MetadataColumns;
import org.apache.iceberg.Schema;
import org.apache.iceberg.data.DeleteFilter;
import org.apache.iceberg.exceptions.RuntimeIOException;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.FileAppender;
import org.apache.iceberg.orc.ORC;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.relocated.com.google.common.collect.Iterables;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.spark.data.vectorized.VectorizedSparkOrcReaders;
import org.apache.iceberg.spark.source.BatchReaderUtil;
import org.apache.iceberg.types.TypeUtil;
import org.apache.iceberg.types.Types;
import org.apache.orc.OrcConf;
import org.apache.orc.OrcFile;
import org.apache.orc.Reader;
import org.apache.orc.StripeInformation;
import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.catalyst.expressions.GenericInternalRow;
import org.apache.spark.sql.vectorized.ColumnarBatch;
import org.apache.spark.unsafe.types.UTF8String;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.Parameter;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;

@ParameterizedClass(name = "vectorized = {0}")
@MethodSource("parameters")
public class TestSparkOrcReadMetadataColumns {
  private static final Schema DATA_SCHEMA =
      new Schema(
          required(100, "id", Types.LongType.get()), required(101, "data", Types.StringType.get()));

  private static final Schema PROJECTION_SCHEMA =
      new Schema(
          required(100, "id", Types.LongType.get()),
          required(101, "data", Types.StringType.get()),
          MetadataColumns.ROW_POSITION,
          MetadataColumns.IS_DELETED);

  private static final DeleteFilter<InternalRow> NO_DELETES_FILTER =
      new TestHelpers.CustomizedDeleteFilter(false, DATA_SCHEMA, PROJECTION_SCHEMA);

  private static final int NUM_ROWS = 1000;
  private static final int RECORDS_PER_BATCH = 10;
  private static final List<InternalRow> DATA_ROWS;
  private static final List<InternalRow> EXPECTED_ROWS;

  static {
    DATA_ROWS = Lists.newArrayListWithCapacity(NUM_ROWS);
    for (long i = 0; i < NUM_ROWS; i++) {
      InternalRow row = new GenericInternalRow(DATA_SCHEMA.columns().size());
      row.update(0, i);
      row.update(1, UTF8String.fromString("str" + i));
      DATA_ROWS.add(row);
    }

    EXPECTED_ROWS = Lists.newArrayListWithCapacity(NUM_ROWS);
    for (long i = 0; i < NUM_ROWS; i++) {
      InternalRow row = new GenericInternalRow(PROJECTION_SCHEMA.columns().size());
      row.update(0, i);
      row.update(1, UTF8String.fromString("str" + i));
      row.update(2, i);
      row.update(3, false);
      EXPECTED_ROWS.add(row);
    }
  }

  public static Collection<Boolean> parameters() {
    return Arrays.asList(false, true);
  }

  @TempDir private java.nio.file.Path temp;

  @Parameter private boolean vectorized;
  private File testFile;

  @BeforeEach
  public void writeFile() throws IOException {
    testFile = File.createTempFile("junit", null, temp.toFile());
    assertThat(testFile.delete()).as("Delete should succeed").isTrue();

    try (FileAppender<InternalRow> writer =
        ORC.write(Files.localOutput(testFile))
            .createWriterFunc(SparkOrcWriter::new)
            .schema(DATA_SCHEMA)
            // write in such a way that the file contains 10 stripes each with 100 rows
            .set("iceberg.orc.vectorbatch.size", "100")
            .set(OrcConf.ROWS_BETWEEN_CHECKS.getAttribute(), "100")
            .set(OrcConf.STRIPE_SIZE.getAttribute(), "1")
            .build()) {
      writer.addAll(DATA_ROWS);
    }
  }

  @Test
  public void testReadRowNumbers() throws IOException {
    readAndValidate(null, null, null, EXPECTED_ROWS, NO_DELETES_FILTER);
  }

  @Test
  public void testReadRowNumbersWithDelete() throws IOException {
    assumeThat(vectorized).isTrue();

    List<InternalRow> expectedRowsAfterDelete = Lists.newArrayList();
    EXPECTED_ROWS.forEach(row -> expectedRowsAfterDelete.add(row.copy()));
    // remove row at position 98, 99, 100, 101, 102, this crosses two row groups [0, 100) and [100,
    // 200)
    for (int i = 98; i <= 102; i++) {
      expectedRowsAfterDelete.get(i).update(3, true);
    }

    DeleteFilter<InternalRow> deleteFilter =
        new TestHelpers.CustomizedDeleteFilter(true, DATA_SCHEMA, PROJECTION_SCHEMA);

    readAndValidate(null, null, null, expectedRowsAfterDelete, deleteFilter);
  }

  @Test
  public void testReadRowNumbersWithFilter() throws IOException {
    readAndValidate(
        Expressions.greaterThanOrEqual("id", 500),
        null,
        null,
        EXPECTED_ROWS.subList(500, 1000),
        NO_DELETES_FILTER);
  }

  @Test
  public void testReadRowNumbersWithSplits() throws IOException {
    Reader reader;
    try {
      OrcFile.ReaderOptions readerOptions =
          OrcFile.readerOptions(new Configuration()).useUTCTimestamp(true);
      reader = OrcFile.createReader(new Path(testFile.toString()), readerOptions);
    } catch (IOException ioe) {
      throw new RuntimeIOException(ioe, "Failed to open file: %s", testFile);
    }
    List<Long> splitOffsets =
        reader.getStripes().stream().map(StripeInformation::getOffset).collect(Collectors.toList());
    List<Long> splitLengths =
        reader.getStripes().stream().map(StripeInformation::getLength).collect(Collectors.toList());

    for (int i = 0; i < 10; i++) {
      readAndValidate(
          null,
          splitOffsets.get(i),
          splitLengths.get(i),
          EXPECTED_ROWS.subList(i * 100, (i + 1) * 100),
          NO_DELETES_FILTER);
    }
  }

  @Test
  public void testReadNullLastUpdatedTimestamp() throws IOException {
    Schema projection =
        new Schema(
            required(100, "id", Types.LongType.get()), MetadataColumns.LAST_UPDATED_TIMESTAMP);
    ORC.ReadBuilder builder = ORC.read(Files.localInput(testFile)).project(projection);
    CloseableIterable<InternalRow> reader;
    if (vectorized) {
      reader =
          batchesToRows(
              builder
                  .recordsPerBatch(RECORDS_PER_BATCH)
                  .createBatchedReaderFunc(
                      readOrcSchema ->
                          VectorizedSparkOrcReaders.buildReader(
                              projection, readOrcSchema, ImmutableMap.of()))
                  .build());
    } else {
      reader =
          builder
              .createReaderFunc(readOrcSchema -> new SparkOrcReader(projection, readOrcSchema))
              .build();
    }

    try (reader) {
      long expectedId = 0;
      for (InternalRow row : reader) {
        assertThat(row.getLong(0)).isEqualTo(expectedId);
        assertThat(row.isNullAt(1)).as("_last_updated_timestamp should be null").isTrue();
        expectedId += 1;
      }

      assertThat(expectedId).isEqualTo(NUM_ROWS);
    }
  }

  private void readAndValidate(
      Expression filter,
      Long splitStart,
      Long splitLength,
      List<InternalRow> expected,
      DeleteFilter<InternalRow> deleteFilter)
      throws IOException {
    Schema projectionWithoutMetadataFields =
        TypeUtil.selectNot(PROJECTION_SCHEMA, MetadataColumns.metadataFieldIds());
    CloseableIterable<InternalRow> reader = null;
    try {
      ORC.ReadBuilder builder =
          ORC.read(Files.localInput(testFile)).project(projectionWithoutMetadataFields);

      if (vectorized) {
        builder =
            builder
                .recordsPerBatch(RECORDS_PER_BATCH)
                .createBatchedReaderFunc(
                    readOrcSchema ->
                        VectorizedSparkOrcReaders.buildReader(
                            PROJECTION_SCHEMA, readOrcSchema, ImmutableMap.of()));
      } else {
        builder =
            builder.createReaderFunc(
                readOrcSchema -> new SparkOrcReader(PROJECTION_SCHEMA, readOrcSchema));
      }

      if (filter != null) {
        builder = builder.filter(filter);
      }

      if (splitStart != null && splitLength != null) {
        builder = builder.split(splitStart, splitLength);
      }

      if (vectorized) {
        reader = batchesToRows(BatchReaderUtil.applyDeleteFilter(builder.build(), deleteFilter));
      } else {
        reader = builder.build();
      }

      final Iterator<InternalRow> actualRows = reader.iterator();
      final Iterator<InternalRow> expectedRows = expected.iterator();
      while (expectedRows.hasNext()) {
        assertThat(actualRows).as("Should have expected number of rows").hasNext();
        TestHelpers.assertEquals(PROJECTION_SCHEMA, expectedRows.next(), actualRows.next());
      }
      assertThat(actualRows).as("Should not have extra rows").isExhausted();
    } finally {
      if (reader != null) {
        reader.close();
      }
    }
  }

  private CloseableIterable<InternalRow> batchesToRows(CloseableIterable<ColumnarBatch> batches) {
    return CloseableIterable.combine(
        Iterables.concat(Iterables.transform(batches, b -> (Iterable<InternalRow>) b::rowIterator)),
        batches);
  }
}
