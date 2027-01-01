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
package org.apache.iceberg.spark.procedures;

import static org.apache.iceberg.spark.procedures.BuildScalarIndexProcedure.DEFAULT_TARGET_LEAF_FILES;
import static org.apache.iceberg.spark.procedures.BuildScalarIndexProcedure.DEFAULT_TARGET_LEAF_FILE_SIZE_BYTES;
import static org.apache.iceberg.spark.procedures.BuildScalarIndexProcedure.ESTIMATED_ENTRY_SIZE_BYTES;
import static org.apache.iceberg.spark.procedures.BuildScalarIndexProcedure.TARGET_LEAF_FILES_OPTION;
import static org.apache.iceberg.spark.procedures.BuildScalarIndexProcedure.TARGET_LEAF_FILE_SIZE_OPTION;
import static org.apache.iceberg.spark.procedures.BuildScalarIndexProcedure.leafFileCount;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.Map;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.junit.jupiter.api.Test;

class TestBuildScalarIndexLeafFileCount {

  private static final Map<String, String> NO_OPTIONS = ImmutableMap.of();

  private static long expectedLeafFiles(long records, long targetBytes) {
    return (records * ESTIMATED_ENTRY_SIZE_BYTES + targetBytes - 1) / targetBytes;
  }

  @Test
  void explicitLeafFileCountWins() {
    Map<String, String> options = ImmutableMap.of(TARGET_LEAF_FILES_OPTION, "7");

    assertThat(leafFileCount(options, 1_000_000_000L)).isEqualTo(7);
    assertThat(leafFileCount(options, null)).isEqualTo(7);
  }

  @Test
  void explicitLeafFileCountTakesPrecedenceOverTheSizeOption() {
    Map<String, String> options =
        ImmutableMap.of(TARGET_LEAF_FILES_OPTION, "3", TARGET_LEAF_FILE_SIZE_OPTION, "1024");

    assertThat(leafFileCount(options, 1_000_000_000L)).isEqualTo(3);
  }

  @Test
  void smallOrUnknownRecordCountsUseTheDefault() {
    assertThat(leafFileCount(NO_OPTIONS, 0L)).isEqualTo(DEFAULT_TARGET_LEAF_FILES);
    assertThat(leafFileCount(NO_OPTIONS, 1_000L)).isEqualTo(DEFAULT_TARGET_LEAF_FILES);
    assertThat(leafFileCount(NO_OPTIONS, null)).isEqualTo(DEFAULT_TARGET_LEAF_FILES);
  }

  @Test
  void leafFileCountGrowsWithTheRecordCount() {
    long records = 100_000_000L;
    int expected = (int) expectedLeafFiles(records, DEFAULT_TARGET_LEAF_FILE_SIZE_BYTES);

    assertThat(expected).isGreaterThan(DEFAULT_TARGET_LEAF_FILES);
    assertThat(leafFileCount(NO_OPTIONS, records)).isEqualTo(expected);
    assertThat(leafFileCount(NO_OPTIONS, records * 10)).isGreaterThan(expected);
  }

  @Test
  void sizeOptionChangesTheLeafFileCount() {
    long records = 100_000_000L;
    long smaller = DEFAULT_TARGET_LEAF_FILE_SIZE_BYTES / 2;
    Map<String, String> options =
        ImmutableMap.of(TARGET_LEAF_FILE_SIZE_OPTION, Long.toString(smaller));

    assertThat(leafFileCount(options, records))
        .isEqualTo((int) expectedLeafFiles(records, smaller));
    assertThat(leafFileCount(options, records)).isGreaterThan(leafFileCount(NO_OPTIONS, records));
  }

  @Test
  void nonPositiveOptionsAreRejected() {
    assertThatThrownBy(() -> leafFileCount(ImmutableMap.of(TARGET_LEAF_FILES_OPTION, "0"), 10L))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining(TARGET_LEAF_FILES_OPTION)
        .hasMessageContaining("positive");
    assertThatThrownBy(
            () -> leafFileCount(ImmutableMap.of(TARGET_LEAF_FILE_SIZE_OPTION, "-5"), 10L))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining(TARGET_LEAF_FILE_SIZE_OPTION)
        .hasMessageContaining("positive");
  }

  @Test
  void sizeSmallEnoughToWriteAbsurdlyManyLeafFilesIsRejected() {
    Map<String, String> options = ImmutableMap.of(TARGET_LEAF_FILE_SIZE_OPTION, "1");

    assertThatThrownBy(() -> leafFileCount(options, 100_000_000L))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining(TARGET_LEAF_FILE_SIZE_OPTION)
        .hasMessageContaining(TARGET_LEAF_FILES_OPTION);
  }
}
