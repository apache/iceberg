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
package org.apache.iceberg.flink.sink;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import java.util.Collections;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.data.RowData;
import org.apache.iceberg.Table;
import org.apache.iceberg.flink.HadoopCatalogExtension;
import org.apache.iceberg.flink.SimpleDataUtil;
import org.apache.iceberg.flink.TestFixtures;
import org.apache.iceberg.flink.sink.dynamic.DynamicIcebergSink;
import org.apache.iceberg.flink.util.FlinkCompatibilityUtil;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

class TestSinkCheckpointing {
  @RegisterExtension
  private static final HadoopCatalogExtension CATALOG_EXTENSION =
      new HadoopCatalogExtension(TestFixtures.DATABASE, TestFixtures.TABLE);

  private Table table;

  @BeforeEach
  void createTable() {
    this.table =
        CATALOG_EXTENSION
            .catalog()
            .createTable(TestFixtures.TABLE_IDENTIFIER, SimpleDataUtil.SCHEMA);
  }

  @ParameterizedTest
  @EnumSource(SinkType.class)
  void rejectsUnalignedCheckpoints(SinkType sinkType) throws Exception {
    try (StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment()) {
      env.enableCheckpointing(Duration.ofSeconds(1).toMillis());
      env.getCheckpointConfig().enableUnalignedCheckpoints();

      assertThatThrownBy(() -> appendSink(sinkType, env))
          .isInstanceOf(UnsupportedOperationException.class)
          .hasMessage(
              "Cannot use unaligned checkpoints with an Iceberg sink: "
                  + "set execution.checkpointing.unaligned.enabled to false");
    }
  }

  @ParameterizedTest
  @EnumSource(SinkType.class)
  void acceptsAlignedCheckpoints(SinkType sinkType) throws Exception {
    try (StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment()) {
      env.enableCheckpointing(Duration.ofSeconds(1).toMillis());

      appendSink(sinkType, env);
    }
  }

  @ParameterizedTest
  @EnumSource(SinkType.class)
  void acceptsDisabledCheckpointing(SinkType sinkType) throws Exception {
    try (StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment()) {
      env.getCheckpointConfig().enableUnalignedCheckpoints();

      appendSink(sinkType, env);
    }
  }

  private void appendSink(SinkType sinkType, StreamExecutionEnvironment env) {
    DataStream<RowData> input =
        env.fromData(
            Collections.emptyList(), FlinkCompatibilityUtil.toTypeInfo(SimpleDataUtil.ROW_TYPE));

    switch (sinkType) {
      case FLINK_SINK ->
          FlinkSink.forRowData(input)
              .table(table)
              .tableLoader(CATALOG_EXTENSION.tableLoader())
              .append();
      case ICEBERG_SINK ->
          IcebergSink.forRowData(input)
              .table(table)
              .tableLoader(CATALOG_EXTENSION.tableLoader())
              .append();
      case DYNAMIC_ICEBERG_SINK ->
          DynamicIcebergSink.forInput(input)
              .generator((row, out) -> {})
              .catalogLoader(CATALOG_EXTENSION.catalogLoader())
              .append();
    }
  }

  private enum SinkType {
    FLINK_SINK,
    ICEBERG_SINK,
    DYNAMIC_ICEBERG_SINK
  }
}
