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
package org.apache.iceberg;

import static org.apache.iceberg.types.Types.NestedField.required;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;

public class TestPartitionsTable {

  private static final Schema SCHEMA =
      new Schema(
          required(3, "id", Types.IntegerType.get()), required(4, "data", Types.StringType.get()));
  private static final PartitionSpec SPEC_0 =
      PartitionSpec.builderFor(SCHEMA).bucket("data", 16).withSpecId(0).build();
  private static final PartitionSpec SPEC_1 =
      PartitionSpec.builderFor(SCHEMA).bucket("data", 16).withSpecId(1).build();
  private static final DataFile SPEC_0_FILE =
      DataFiles.builder(SPEC_0)
          .withPath("/path/to/data-spec-0.parquet")
          .withPartitionPath("data_bucket=0")
          .withFileSizeInBytes(10)
          .withRecordCount(1)
          .build();
  private static final DataFile SPEC_1_FILE =
      DataFiles.builder(SPEC_1)
          .withPath("/path/to/data-spec-1.parquet")
          .withPartitionPath("data_bucket=0")
          .withFileSizeInBytes(10)
          .withRecordCount(1)
          .build();

  private static PartitionsTable.Partition newPartition() {
    return new PartitionsTable.Partition(
        SPEC_0_FILE.partition(), new PartitionData(SPEC_0.partitionType()));
  }

  private static Snapshot liveSnapshot() {
    Snapshot snapshot = mock(Snapshot.class);
    when(snapshot.timestampMillis()).thenReturn(1000L);
    when(snapshot.snapshotId()).thenReturn(42L);
    return snapshot;
  }

  @Test
  public void liveThenExpiredFileKeepsLiveSpecId() {
    PartitionsTable.Partition partition = newPartition();

    partition.update(SPEC_1_FILE, liveSnapshot());
    partition.update(SPEC_0_FILE, null);

    assertThat(partition.specId())
        .as("Expired file from another spec must not overwrite the live spec id")
        .isEqualTo(1);
  }

  @Test
  public void expiredThenLiveFileUsesLiveSpecId() {
    PartitionsTable.Partition partition = newPartition();

    partition.update(SPEC_0_FILE, null);
    partition.update(SPEC_1_FILE, liveSnapshot());

    assertThat(partition.specId()).isEqualTo(1);
  }

  @Test
  public void expiredFilesFromDifferentSpecsUseMaxSpecId() {
    PartitionsTable.Partition lowThenHigh = newPartition();
    lowThenHigh.update(SPEC_0_FILE, null);
    lowThenHigh.update(SPEC_1_FILE, null);
    assertThat(lowThenHigh.specId()).isEqualTo(1);

    PartitionsTable.Partition highThenLow = newPartition();
    highThenLow.update(SPEC_1_FILE, null);
    highThenLow.update(SPEC_0_FILE, null);
    assertThat(highThenLow.specId()).isEqualTo(1);
  }
}
