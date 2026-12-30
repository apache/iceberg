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
package org.apache.iceberg.connect.channel;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.connect.events.AvroUtil;
import org.apache.iceberg.connect.events.DataWritten;
import org.apache.iceberg.connect.events.Event;
import org.apache.iceberg.connect.events.TableReference;
import org.apache.iceberg.types.Types.StructType;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentMatchers;

class TestRolledBackOffsetsDetector extends ChannelTestBase {
  private RolledBackOffsetsDetector detector;

  @BeforeEach
  void createDetector() {
    when(config.controlGroupIdPrefix()).thenReturn("cg-control-");
    detector = new RolledBackOffsetsDetector(config, clientFactory);
  }

  @Test
  void filesMissingFromTableAreReported() {
    scheduleDataWritten(TABLE_IDENTIFIER.name());

    assertThat(check(Map.of(0, 2L), Map.of(0, 4L))).isTrue();
  }

  @Test
  void idleTableIsNotReported() {
    scheduleDataWritten("other");

    assertThat(check(Map.of(0, 2L), Map.of(0, 4L))).isFalse();
  }

  @Test
  void upToDateTableDoesNotReadControlTopic() {
    detector.check(reference(TABLE_IDENTIFIER.name()), table, Map.of(0, 4L), Map.of(0, 4L));

    verify(clientFactory, never()).createConsumer(ArgumentMatchers.any());
  }

  @Test
  void offsetsMovingBackWhileRunningAreReported() {
    detector.committed(reference(TABLE_IDENTIFIER.name()), table, Map.of(0, 4L));

    assertThat(check(Map.of(0, 2L), Map.of(0, 4L))).isTrue();
  }

  @Test
  void tableWithoutOffsetsIsReported() {
    scheduleDataWritten(TABLE_IDENTIFIER.name());

    assertThat(check(Map.of(), Map.of(0, 4L))).isTrue();
  }

  @Test
  void tableWithoutOffsetsOrEventsIsNotReported() {
    scheduleDataWritten("other");

    assertThat(check(Map.of(), Map.of(0, 4L))).isFalse();
  }

  @Test
  void tableWithExpiredHistoryIsNotReported() {
    table.newAppend().appendFile(EventTestUtil.createDataFile()).commit();
    long firstSnapshotId = table.currentSnapshot().snapshotId();
    table.newAppend().appendFile(EventTestUtil.createDataFile()).commit();
    table.expireSnapshots().expireSnapshotId(firstSnapshotId).cleanExpiredFiles(false).commit();
    table.refresh();

    assertThat(check(Map.of(), Map.of(0, 4L))).isFalse();
    verify(clientFactory, never()).createConsumer(ArgumentMatchers.any());
  }

  private boolean check(Map<Integer, Long> tableOffsets, Map<Integer, Long> groupOffsets) {
    return detector.check(reference(TABLE_IDENTIFIER.name()), table, tableOffsets, groupOffsets);
  }

  private TableReference reference(String name) {
    return TableReference.of("catalog", TableIdentifier.of(NAMESPACE, name), null);
  }

  private void scheduleDataWritten(String tableName) {
    TopicPartition tp = new TopicPartition(CTL_TOPIC_NAME, 0);
    consumer.updateBeginningOffsets(Map.of(tp, 0L));
    Event event =
        new Event(
            CONNECT_CONSUMER_GROUP_ID,
            new DataWritten(
                StructType.of(),
                UUID.randomUUID(),
                reference(tableName),
                List.of(EventTestUtil.createDataFile()),
                List.of()));
    byte[] bytes = AvroUtil.encode(event);
    consumer.schedulePollTask(
        () -> {
          consumer.addRecord(new ConsumerRecord<>(CTL_TOPIC_NAME, 0, 2, "key", bytes));
          consumer.addRecord(new ConsumerRecord<>(CTL_TOPIC_NAME, 0, 3, "key", bytes));
        });
  }
}
