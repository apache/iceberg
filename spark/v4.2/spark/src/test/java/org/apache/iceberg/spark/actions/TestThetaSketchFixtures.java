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
package org.apache.iceberg.spark.actions;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.List;
import java.util.stream.LongStream;
import org.apache.datasketches.memory.Memory;
import org.apache.datasketches.theta.CompactSketch;
import org.apache.datasketches.theta.Sketch;
import org.apache.iceberg.IcebergBuild;
import org.apache.iceberg.inmemory.InMemoryOutputFile;
import org.apache.iceberg.puffin.Blob;
import org.apache.iceberg.puffin.Puffin;
import org.apache.iceberg.puffin.PuffinWriter;
import org.apache.iceberg.puffin.StandardBlobTypes;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableList;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.spark.sql.catalyst.expressions.BoundReference;
import org.apache.spark.sql.catalyst.expressions.GenericInternalRow;
import org.apache.spark.sql.stats.ThetaSketchAgg;
import org.apache.spark.sql.types.DataTypes;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/**
 * Writes the Puffin files with {@code apache-datasketches-theta-v1} blobs that iceberg-verification
 * stores as Iceberg Java's theta sketch fixtures.
 *
 * <p>Runs only when {@value #OUTPUT_DIR_ENV} names the directory to write to. Each file replaces
 * any file of the same name there.
 */
@EnabledIfEnvironmentVariable(named = TestThetaSketchFixtures.OUTPUT_DIR_ENV, matches = ".+")
class TestThetaSketchFixtures {

  static final String OUTPUT_DIR_ENV = "ICEBERG_THETA_SKETCH_FIXTURES_DIR";

  private static final int FIELD_ID = 1;
  private static final long SNAPSHOT_ID = 1L;
  private static final long SEQUENCE_NUMBER = 1L;

  private static final ThetaSketchAgg AGG =
      new ThetaSketchAgg(new BoundReference(0, DataTypes.LongType, false), 0, 0);

  enum ThetaSketchCase {
    EMPTY("empty", true, false, range(0L, 0L)),
    SINGLE_ITEM("single-item", false, false, range(0L, 1L)),
    EXACT_MODE("exact-mode", false, false, range(0L, 1_000L)),
    ESTIMATION_MODE("estimation-mode", false, true, range(0L, 100_000L)),
    MERGED_ESTIMATION_MODE(
        "merged-estimation-mode",
        false,
        true,
        range(0L, 40_000L),
        range(20_000L, 60_000L),
        range(40_000L, 80_000L),
        range(60_000L, 100_000L));

    private final String fileName;
    private final boolean isEmpty;
    private final boolean isEstimationMode;
    private final long[][] partitionRanges;

    ThetaSketchCase(
        String fileName, boolean isEmpty, boolean isEstimationMode, long[]... partitionRanges) {
      this.fileName = fileName;
      this.isEmpty = isEmpty;
      this.isEstimationMode = isEstimationMode;
      this.partitionRanges = partitionRanges;
    }

    List<long[]> partitions() {
      List<long[]> partitions = Lists.newArrayListWithExpectedSize(partitionRanges.length);
      for (long[] range : partitionRanges) {
        partitions.add(LongStream.range(range[0], range[1]).toArray());
      }

      return partitions;
    }
  }

  private static long[] range(long startInclusive, long endExclusive) {
    return new long[] {startInclusive, endExclusive};
  }

  @ParameterizedTest
  @EnumSource(ThetaSketchCase.class)
  void writeFixture(ThetaSketchCase thetaCase) throws IOException {
    byte[] sketchBytes = aggregate(thetaCase.partitions());

    Sketch sketch = CompactSketch.wrap(Memory.wrap(sketchBytes));
    assertThat(sketch.isEmpty()).as("Empty state of %s", thetaCase).isEqualTo(thetaCase.isEmpty);
    assertThat(sketch.isEstimationMode())
        .as("Estimation mode of %s", thetaCase)
        .isEqualTo(thetaCase.isEstimationMode);

    Blob blob =
        new Blob(
            StandardBlobTypes.APACHE_DATASKETCHES_THETA_V1,
            ImmutableList.of(FIELD_ID),
            SNAPSHOT_ID,
            SEQUENCE_NUMBER,
            ByteBuffer.wrap(sketchBytes),
            null,
            ImmutableMap.of(
                NDVSketchUtil.APACHE_DATASKETCHES_THETA_V1_NDV_PROPERTY,
                String.valueOf((long) sketch.getEstimate())));

    InMemoryOutputFile outputFile = new InMemoryOutputFile();
    try (PuffinWriter writer =
        Puffin.write(outputFile).createdBy(IcebergBuild.fullVersion()).build()) {
      writer.add(blob);
    }

    Path outputDir = Paths.get(System.getenv(OUTPUT_DIR_ENV));
    Files.createDirectories(outputDir);
    Files.write(outputDir.resolve(thetaCase.fileName + ".puffin"), outputFile.toByteArray());
  }

  private static byte[] aggregate(List<long[]> partitions) {
    List<byte[]> partials = Lists.newArrayListWithExpectedSize(partitions.size());
    for (long[] partition : partitions) {
      Sketch buffer = AGG.createAggregationBuffer();
      for (long value : partition) {
        buffer = AGG.update(buffer, new GenericInternalRow(new Object[] {value}));
      }

      partials.add(AGG.serialize(buffer));
    }

    Sketch buffer = AGG.createAggregationBuffer();
    for (byte[] partial : partials) {
      buffer = AGG.merge(buffer, AGG.deserialize(partial));
    }

    return (byte[]) AGG.eval(buffer);
  }
}
