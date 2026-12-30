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
package org.apache.iceberg.flink.source;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.tuple;

import java.nio.file.Path;
import java.time.Duration;
import java.util.Collection;
import java.util.List;
import org.apache.flink.api.common.JobID;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.client.program.ClusterClient;
import org.apache.flink.configuration.CheckpointingOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.ExternalizedCheckpointRetention;
import org.apache.flink.configuration.StateRecoveryOptions;
import org.apache.flink.core.execution.CheckpointType;
import org.apache.flink.runtime.testutils.MiniClusterResourceConfiguration;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.data.RowData;
import org.apache.flink.test.junit5.InjectClusterClient;
import org.apache.flink.test.junit5.MiniClusterExtension;
import org.apache.iceberg.BaseCombinedScanTask;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.data.GenericAppenderHelper;
import org.apache.iceberg.flink.FlinkReadOptions;
import org.apache.iceberg.flink.HadoopTableExtension;
import org.apache.iceberg.flink.SimpleDataUtil;
import org.apache.iceberg.flink.TestFixtures;
import org.apache.iceberg.flink.maintenance.operator.CollectingSink;
import org.apache.iceberg.flink.source.assigner.DefaultSplitAssigner;
import org.apache.iceberg.flink.source.assigner.GetSplitResult;
import org.apache.iceberg.flink.source.assigner.SimpleSplitAssignerFactory;
import org.apache.iceberg.flink.source.assigner.SplitAssigner;
import org.apache.iceberg.flink.source.split.IcebergSourceSplit;
import org.apache.iceberg.flink.source.split.IcebergSourceSplitState;
import org.apache.iceberg.relocated.com.google.common.collect.Iterables;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

@Timeout(120)
class TestIcebergEnumeratorCheckpointMigration {
  private static final Duration POLL_TIMEOUT = Duration.ofSeconds(30);
  private static final int PENDING_SPLITS = 2;

  @RegisterExtension
  private static final MiniClusterExtension MINI_CLUSTER =
      new MiniClusterExtension(
          new MiniClusterResourceConfiguration.Builder()
              .setNumberTaskManagers(1)
              .setNumberSlotsPerTaskManager(1)
              .build());

  @RegisterExtension
  private static final HadoopTableExtension TABLE =
      new HadoopTableExtension(TestFixtures.DATABASE, TestFixtures.TABLE, SimpleDataUtil.SCHEMA);

  @TempDir Path temporaryFolder;

  @ParameterizedTest
  @CsvSource({"2, 3", "3, 2"})
  void restoresPendingSplits(
      String fromVersion, String toVersion, @InjectClusterClient ClusterClient<?> client)
      throws Exception {
    GenericAppenderHelper appender =
        new GenericAppenderHelper(TABLE.table(), FileFormat.PARQUET, temporaryFolder);
    DataFile skippedFile = appender.writeFile(List.of(SimpleDataUtil.createRecord(100, "skip")));
    DataFile partialFile =
        appender.writeFile(
            List.of(SimpleDataUtil.createRecord(200, "skip"), SimpleDataUtil.createRecord(2, "b")));
    appender.appendToTable(
        appender.writeFile(List.of(SimpleDataUtil.createRecord(1, "a"))),
        skippedFile,
        partialFile,
        appender.writeFile(List.of(SimpleDataUtil.createRecord(3, "c"))));

    PendingSplitsAssignerFactory assignerFactory =
        new PendingSplitsAssignerFactory(skippedFile.location(), partialFile.location());
    Path checkpointDir = temporaryFolder.resolve("checkpoints");
    Configuration configuration = new Configuration();
    configuration.set(CheckpointingOptions.CHECKPOINTS_DIRECTORY, checkpointDir.toUri().toString());
    configuration.set(
        CheckpointingOptions.EXTERNALIZED_CHECKPOINT_RETENTION,
        ExternalizedCheckpointRetention.RETAIN_ON_CANCELLATION);
    CollectingSink<Integer> beforeRestore = new CollectingSink<>();
    JobID initialJob =
        startCheckpointJob(configuration, fromVersion, beforeRestore, assignerFactory);
    int firstId;
    Path checkpoint;
    try {
      firstId = beforeRestore.poll(POLL_TIMEOUT);
      long checkpointId = client.triggerCheckpoint(initialJob, CheckpointType.FULL).get();
      checkpoint = checkpointDir.resolve(initialJob.toHexString()).resolve("chk-" + checkpointId);
    } finally {
      client.cancel(initialJob).get();
    }

    assertThat(checkpoint.resolve("_metadata")).isRegularFile();
    appender.appendToTable(List.of(SimpleDataUtil.createRecord(4, "d")));
    configuration.set(StateRecoveryOptions.SAVEPOINT_PATH, checkpoint.toUri().toString());
    CollectingSink<Integer> afterRestore = new CollectingSink<>();
    JobID restoredJob = startCheckpointJob(configuration, toVersion, afterRestore, assignerFactory);
    try {
      assertThat(List.of(firstId, afterRestore.poll(POLL_TIMEOUT), afterRestore.poll(POLL_TIMEOUT)))
          .containsExactlyInAnyOrder(1, 2, 3);
      assertThat(afterRestore.poll(POLL_TIMEOUT)).isEqualTo(4);
      assertThat(client.triggerCheckpoint(restoredJob, CheckpointType.FULL).get()).isPositive();
    } finally {
      client.cancel(restoredJob).get();
    }
  }

  private static JobID startCheckpointJob(
      Configuration configuration,
      String writeVersion,
      CollectingSink<Integer> results,
      PendingSplitsAssignerFactory assignerFactory)
      throws Exception {
    StreamExecutionEnvironment env =
        StreamExecutionEnvironment.getExecutionEnvironment(configuration);
    env.setParallelism(1);
    env.enableCheckpointing(Duration.ofDays(1).toMillis());
    IcebergSource<RowData> source =
        IcebergSource.forRowData()
            .tableLoader(TABLE.tableLoader())
            .assignerFactory(assignerFactory)
            .splitOpenFileCost(TableProperties.SPLIT_SIZE_DEFAULT)
            .streaming(true)
            .monitorInterval(Duration.ofMillis(50))
            .streamingStartingStrategy(StreamingStartingStrategy.INCREMENTAL_FROM_EARLIEST_SNAPSHOT)
            .set(FlinkReadOptions.ENUMERATOR_CHECKPOINT_VERSION, writeVersion)
            .build();
    env.fromSource(
            source,
            WatermarkStrategy.noWatermarks(),
            "IcebergSource",
            TypeInformation.of(RowData.class))
        .uid("iceberg-source")
        .map(row -> row.getInt(0))
        .sinkTo(results);
    return env.executeAsync("Iceberg enumerator checkpoint migration").getJobID();
  }

  private static class PendingSplitsAssignerFactory extends SimpleSplitAssignerFactory {
    private final String skippedPath;
    private final String partialPath;

    private PendingSplitsAssignerFactory(String skippedPath, String partialPath) {
      this.skippedPath = skippedPath;
      this.partialPath = partialPath;
    }

    @Override
    public SplitAssigner createAssigner() {
      return new DefaultSplitAssigner(null) {
        @Override
        public void onDiscoveredSplits(Collection<IcebergSourceSplit> splits) {
          if (splits.isEmpty()) {
            return;
          }

          List<IcebergSourceSplit> pending = Lists.newArrayList();
          FileScanTask skipped = null;
          FileScanTask partial = null;
          for (IcebergSourceSplit split : splits) {
            FileScanTask task = Iterables.getOnlyElement(split.task().files());
            String path = task.file().location();
            if (path.equals(skippedPath)) {
              skipped = task;
            } else if (path.equals(partialPath)) {
              partial = task;
            } else {
              pending.add(split);
            }
          }

          assertThat(skipped).isNotNull();
          assertThat(partial).isNotNull();
          pending.add(
              IcebergSourceSplit.fromCombinedScanTask(
                  new BaseCombinedScanTask(skipped, partial), 1, 1L));
          super.onDiscoveredSplits(pending);
        }

        @Override
        public GetSplitResult getNext(String hostname) {
          if (pendingSplitCount() == PENDING_SPLITS) {
            return GetSplitResult.constrained();
          }

          return super.getNext(hostname);
        }
      };
    }

    @Override
    public SplitAssigner createAssigner(Collection<IcebergSourceSplitState> assignerState) {
      assertThat(assignerState)
          .extracting(state -> state.split().fileOffset(), state -> state.split().recordOffset())
          .containsExactlyInAnyOrder(tuple(1, 1L), tuple(0, 0L));
      return super.createAssigner(assignerState);
    }
  }
}
