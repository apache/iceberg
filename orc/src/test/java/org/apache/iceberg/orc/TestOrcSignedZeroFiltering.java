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
package org.apache.iceberg.orc;

import static org.apache.iceberg.TableProperties.ORC_BLOOM_FILTER_COLUMNS;
import static org.apache.iceberg.expressions.Expressions.equal;
import static org.apache.iceberg.expressions.Expressions.greaterThanOrEqual;
import static org.apache.iceberg.expressions.Expressions.in;
import static org.apache.iceberg.expressions.Expressions.lessThanOrEqual;
import static org.apache.iceberg.types.Types.NestedField.required;
import static org.assertj.core.api.Assertions.assertThat;

import java.io.File;
import java.io.IOException;
import java.util.List;
import org.apache.iceberg.Files;
import org.apache.iceberg.Schema;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.orc.GenericOrcReader;
import org.apache.iceberg.data.orc.GenericOrcWriter;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.FileAppender;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

class TestOrcSignedZeroFiltering {
  private static final Schema SCHEMA =
      new Schema(
          required(1, "float", Types.FloatType.get()),
          required(2, "double", Types.DoubleType.get()));

  @TempDir private File temp;

  @ParameterizedTest
  @CsvSource({"double,0.0", "double,-0.0", "float,-0.0"})
  void equalToOppositeZero(String column, double stored) throws IOException {
    assertThat(writeAndRead("", equal(column, -stored), stored)).containsExactly(stored);
  }

  @ParameterizedTest
  @ValueSource(doubles = {0.0, -0.0})
  void inWithOppositeZero(double stored) throws IOException {
    assertThat(writeAndRead("", in("double", -stored, 77.0), stored)).containsExactly(stored);
  }

  @Test
  void equalWithBothZerosStored() throws IOException {
    assertThat(writeAndRead("", equal("double", -0.0), 0.0, -0.0, 5.0))
        .containsExactly(0.0, -0.0, 5.0);
  }

  @Test
  void greaterThanOrEqualToZero() throws IOException {
    assertThat(writeAndRead("", greaterThanOrEqual("double", 0.0), -5.0, -0.0))
        .containsExactly(-5.0, -0.0);
  }

  @Test
  void lessThanOrEqualToNegativeZero() throws IOException {
    assertThat(writeAndRead("", lessThanOrEqual("double", -0.0), 0.0, 5.0))
        .containsExactly(0.0, 5.0);
  }

  @ParameterizedTest
  @CsvSource({"double,0.0", "double,-0.0", "float,-0.0"})
  void bloomFilterWithOppositeZero(String column, double stored) throws IOException {
    assertThat(writeAndRead(column, equal(column, -stored), -5.0, stored, 5.0))
        .containsExactly(-5.0, stored, 5.0);
  }

  @Test
  void bloomFilterWithoutZero() throws IOException {
    assertThat(writeAndRead("double", equal("double", 0.0), -5.0, 5.0)).isEmpty();
  }

  private List<Double> writeAndRead(String bloomFilterColumns, Expression filter, double... values)
      throws IOException {
    File file = new File(temp, "signed-zero.orc");
    try (FileAppender<Record> writer =
        ORC.write(Files.localOutput(file))
            .schema(SCHEMA)
            .createWriterFunc(GenericOrcWriter::buildWriter)
            .set(ORC_BLOOM_FILTER_COLUMNS, bloomFilterColumns)
            .build()) {
      for (double value : values) {
        writer.add(GenericRecord.create(SCHEMA).copy("float", (float) value, "double", value));
      }
    }

    try (CloseableIterable<Record> reader =
        ORC.read(Files.localInput(file))
            .project(SCHEMA)
            .createReaderFunc(fileSchema -> GenericOrcReader.buildReader(SCHEMA, fileSchema))
            .filter(filter)
            .build()) {
      return Lists.newArrayList(
          CloseableIterable.transform(reader, row -> (Double) row.getField("double")));
    }
  }
}
