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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;

import java.io.IOException;
import org.apache.flink.metrics.groups.UnregisteredMetricsGroup;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.iceberg.io.TaskWriter;
import org.apache.iceberg.io.WriteResult;
import org.junit.jupiter.api.Test;

class TestIcebergSinkWriter {
  private static final String TABLE = "db.table";

  @Test
  void testCloseAbortsUncommittedWriter() throws Exception {
    TestTaskWriterFactory factory = new TestTaskWriterFactory(false);
    IcebergSinkWriter sinkWriter = sinkWriter(factory);
    sinkWriter.write(GenericRowData.of(1), null);

    sinkWriter.close();

    assertThat(factory.current.aborted).isEqualTo(1);
    assertThat(factory.current.completed).isEqualTo(0);
  }

  @Test
  void testCloseDoesNotFailWhenAbortFails() throws Exception {
    TestTaskWriterFactory factory = new TestTaskWriterFactory(true);
    IcebergSinkWriter sinkWriter = sinkWriter(factory);
    sinkWriter.write(GenericRowData.of(1), null);

    assertThatCode(sinkWriter::close).doesNotThrowAnyException();
    assertThat(factory.current.aborted).isEqualTo(1);

    // closing again is a no-op
    assertThatCode(sinkWriter::close).doesNotThrowAnyException();
    assertThat(factory.current.aborted).isEqualTo(1);
  }

  @Test
  void testCloseAfterPrepareCommitLeavesCommittedWriterAlone() throws Exception {
    TestTaskWriterFactory factory = new TestTaskWriterFactory(false);
    IcebergSinkWriter sinkWriter = sinkWriter(factory);
    sinkWriter.write(GenericRowData.of(1), null);
    TestTaskWriter committed = factory.current;

    assertThat(sinkWriter.prepareCommit()).hasSize(1);
    sinkWriter.close();

    assertThat(committed.completed).isEqualTo(1);
    assertThat(committed.aborted).isEqualTo(0);
    assertThat(factory.current).isNotSameAs(committed);
    assertThat(factory.current.aborted).isEqualTo(1);
  }

  private static IcebergSinkWriter sinkWriter(TestTaskWriterFactory factory) {
    return new IcebergSinkWriter(
        TABLE,
        factory,
        new IcebergStreamWriterMetrics(new UnregisteredMetricsGroup(), TABLE),
        0,
        0);
  }

  private static class TestTaskWriterFactory implements TaskWriterFactory<RowData> {
    private final boolean failOnAbort;
    private TestTaskWriter current;

    TestTaskWriterFactory(boolean failOnAbort) {
      this.failOnAbort = failOnAbort;
    }

    @Override
    public void initialize(int taskId, int attemptId) {}

    @Override
    public TaskWriter<RowData> create() {
      this.current = new TestTaskWriter(failOnAbort);
      return current;
    }
  }

  private static class TestTaskWriter implements TaskWriter<RowData> {
    private final boolean failOnAbort;
    private int aborted;
    private int completed;

    TestTaskWriter(boolean failOnAbort) {
      this.failOnAbort = failOnAbort;
    }

    @Override
    public void write(RowData row) {}

    @Override
    public void abort() throws IOException {
      aborted++;
      if (failOnAbort) {
        throw new IOException("Storage is not reachable");
      }
    }

    @Override
    public WriteResult complete() {
      completed++;
      return WriteResult.builder().build();
    }

    @Override
    public void close() {}
  }
}
