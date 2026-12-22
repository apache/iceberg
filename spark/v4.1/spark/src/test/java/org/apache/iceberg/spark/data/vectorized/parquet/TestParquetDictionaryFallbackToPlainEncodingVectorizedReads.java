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
package org.apache.iceberg.spark.data.vectorized.parquet;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.File;
import java.io.IOException;
import java.util.List;
import java.util.stream.IntStream;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.iceberg.Files;
import org.apache.iceberg.Schema;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.data.RandomGenericData;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.io.FileAppender;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.relocated.com.google.common.base.Function;
import org.apache.iceberg.relocated.com.google.common.collect.Iterables;
import org.apache.parquet.column.Encoding;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.metadata.BlockMetaData;
import org.apache.parquet.hadoop.metadata.ColumnChunkMetaData;
import org.apache.parquet.hadoop.util.HadoopInputFile;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;

public class TestParquetDictionaryFallbackToPlainEncodingVectorizedReads
    extends TestParquetVectorizedReads {
  private static final int NUM_ROWS = 200_000;

  @Override
  protected int getNumRows() {
    return NUM_ROWS;
  }

  @Override
  Iterable<Record> generateData(
      Schema schema,
      int numRecords,
      long seed,
      float nullPercentage,
      Function<Record, Record> transform) {
    // TODO: take into account nullPercentage when generating fallback encoding data
    Iterable data =
        RandomGenericData.generateFallbackRecords(schema, numRecords, seed, numRecords / 20);
    return transform == IDENTITY ? data : Iterables.transform(data, transform);
  }

  @Override
  FileAppender<Record> getParquetWriter(Schema schema, File testFile) throws IOException {
    return Parquet.write(Files.localOutput(testFile))
        .schema(schema)
        .createWriterFunc(GenericParquetWriter::create)
        .named("test")
        .set(TableProperties.PARQUET_DICT_SIZE_BYTES, "102400")
        .set(TableProperties.PARQUET_PAGE_ROW_LIMIT, "100")
        .set(TableProperties.PARQUET_ROW_GROUP_SIZE_BYTES, "16777216")
        .build();
  }

  @Test
  @Override
  @Disabled // Fallback encoding not triggered when data is mostly null
  public void testMostlyNullsForOptionalFields() {}

  @Test
  @Override
  @Disabled // The fallback generator ignores nullPercentage, so the struct column is not all null
  void allNullNestedStruct() {}

  @Test
  @Override
  @Disabled // Ignored since this code path is already tested in TestParquetVectorizedReads
  public void testVectorizedReadsWithNewContainers() throws IOException {}

  @Test
  void fallbackMixesDictionaryAndPlainPages() throws IOException {
    Schema schema = new Schema(SUPPORTED_PRIMITIVES.fields());
    File testFile = temp.resolve("fallback.parquet").toFile();
    try (FileAppender<Record> writer = getParquetWriter(schema, testFile)) {
      writer.addAll(generateData(schema, NUM_ROWS, 0L, 0.0f, IDENTITY));
    }

    try (ParquetFileReader reader =
        ParquetFileReader.open(
            HadoopInputFile.fromPath(new Path(testFile.toURI()), new Configuration()))) {
      List<BlockMetaData> rowGroups = reader.getFooter().getBlocks();
      assertThat(rowGroups).hasSizeGreaterThan(1);

      List<ColumnChunkMetaData> first = rowGroups.get(0).getColumns();
      List<ColumnChunkMetaData> second = rowGroups.get(1).getColumns();
      assertThat(IntStream.range(0, first.size()))
          .as("A column should mix dictionary and plain pages, then use only plain pages")
          .anyMatch(i -> isMixed(first.get(i)) && isPlainOnly(second.get(i)));
    }
  }

  private static boolean isMixed(ColumnChunkMetaData column) {
    return usesDictionary(column) && column.getEncodings().contains(Encoding.PLAIN);
  }

  private static boolean isPlainOnly(ColumnChunkMetaData column) {
    return !usesDictionary(column) && column.getEncodings().contains(Encoding.PLAIN);
  }

  private static boolean usesDictionary(ColumnChunkMetaData column) {
    return column.getEncodings().stream().anyMatch(Encoding::usesDictionary);
  }
}
