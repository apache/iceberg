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
package org.apache.iceberg.flink.maintenance.api;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.time.Duration;
import org.apache.flink.core.execution.JobClient;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.SnapshotRef;
import org.apache.iceberg.Table;
import org.apache.iceberg.flink.maintenance.operator.MiniClusterTestBase;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableList;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class TestMaintenanceE2E extends MiniClusterTestBase {
  private StreamExecutionEnvironment env;

  @BeforeEach
  public void beforeEach() throws IOException {
    this.env = StreamExecutionEnvironment.getExecutionEnvironment();
    Table table = createTable();
    insert(table, 1, "a");
  }

  @Test
  void testE2e() throws Exception {
    TableMaintenance.forTable(env, tableLoader(), LOCK_FACTORY)
        .uidSuffix("E2eTestUID")
        .rateLimit(Duration.ofMinutes(10))
        .lockCheckDelay(Duration.ofSeconds(10))
        .add(
            ExpireSnapshots.builder()
                .scheduleOnCommitCount(10)
                .maxSnapshotAge(Duration.ofMinutes(10))
                .retainLast(5)
                .deleteBatchSize(5)
                .parallelism(8))
        .add(
            RewriteDataFiles.builder()
                .scheduleOnDataFileCount(10)
                .partialProgressEnabled(true)
                .partialProgressMaxCommits(10)
                .maxRewriteBytes(1000L)
                .targetFileSizeBytes(1000L)
                .minFileSizeBytes(1000L)
                .maxFileSizeBytes(1000L)
                .minInputFiles(10)
                .deleteFileThreshold(10)
                .rewriteAll(false)
                .maxFileGroupSizeBytes(1000L))
        .append();

    JobClient jobClient = null;
    try {
      jobClient = env.executeAsync();

      // Just make sure that we are able to instantiate the flow
      assertThat(jobClient).isNotNull();
    } finally {
      closeJobClient(jobClient);
    }
  }

  @Test
  void testE2eUseCoordinator() throws Exception {
    TableMaintenance.forTable(env, tableLoader())
        .uidSuffix("E2eTestUID")
        .rateLimit(Duration.ofMinutes(10))
        .lockCheckDelay(Duration.ofSeconds(10))
        .add(
            ExpireSnapshots.builder()
                .scheduleOnCommitCount(10)
                .maxSnapshotAge(Duration.ofMinutes(10))
                .retainLast(5)
                .deleteBatchSize(5)
                .parallelism(8))
        .add(
            RewriteDataFiles.builder()
                .scheduleOnDataFileCount(10)
                .partialProgressEnabled(true)
                .partialProgressMaxCommits(10)
                .maxRewriteBytes(1000L)
                .targetFileSizeBytes(1000L)
                .minFileSizeBytes(1000L)
                .maxFileSizeBytes(1000L)
                .minInputFiles(10)
                .deleteFileThreshold(10)
                .rewriteAll(false)
                .maxFileGroupSizeBytes(1000L))
        .append();

    JobClient jobClient = null;
    try {
      jobClient = env.executeAsync();

      // Just make sure that we are able to instantiate the flow
      assertThat(jobClient).isNotNull();
    } finally {
      closeJobClient(jobClient);
    }
  }

  @Test
  void testE2eConvertEqualityDeletes() throws Exception {
    // Converter requires V3 (DV support); replace the V2 table created in @BeforeEach.
    dropTable();
    createTable(3, FileFormat.PARQUET);

    TableMaintenance.forTable(env, tableLoader(), LOCK_FACTORY)
        .uidSuffix("E2eConvertEqualityDeletesUID")
        .rateLimit(Duration.ofMinutes(10))
        .lockCheckDelay(Duration.ofSeconds(10))
        .add(
            ConvertEqualityDeletes.builder()
                .scheduleOnEqDeleteFileCount(1)
                .stagingBranch("staging")
                .targetBranch(SnapshotRef.MAIN_BRANCH)
                .equalityFieldColumns(ImmutableList.of("id"))
                .parallelism(2))
        .append();

    JobClient jobClient = null;
    try {
      jobClient = env.executeAsync();

      // Just make sure that we are able to instantiate the flow
      assertThat(jobClient).isNotNull();
    } finally {
      closeJobClient(jobClient);
    }
  }
}
