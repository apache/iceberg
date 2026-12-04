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
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.lang.reflect.Field;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableList;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableSet;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.connect.sink.SinkTaskContext;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

@SuppressWarnings("deprecation")
class TestCommitterImplIdleWorker extends ChannelTestBase {

  private SinkTaskContext context;
  private CommitterImpl committer;

  @BeforeEach
  void setUpContext() {
    context = mock(SinkTaskContext.class);
  }

  @AfterEach
  void stopCommitter() {
    if (committer != null) {
      committer.close(ImmutableList.of());
    }
  }

  @Test
  void idleTaskWithAssignmentStartsWorker() throws Exception {
    committer = committer(ImmutableSet.of(new TopicPartition(SRC_TOPIC_NAME, 0)));

    committer.save(ImmutableList.of());

    assertThat(worker(committer)).isNotNull();
  }

  @Test
  void taskWithoutAssignmentDoesNotStartWorker() throws Exception {
    committer = committer(ImmutableSet.of());

    committer.save(ImmutableList.of());

    assertThat(worker(committer)).isNull();
  }

  private CommitterImpl committer(Set<TopicPartition> assignment) throws Exception {
    when(context.assignment()).thenReturn(assignment);

    CommitterImpl newCommitter = new CommitterImpl();
    setField(newCommitter, "catalog", catalog);
    setField(newCommitter, "config", config);
    setField(newCommitter, "context", context);
    setField(newCommitter, "clientFactory", clientFactory);
    setField(newCommitter, "taskId", "connector-0");
    ((AtomicBoolean) field("isInitialized").get(newCommitter)).set(true);
    return newCommitter;
  }

  private static Worker worker(CommitterImpl committer) throws Exception {
    return (Worker) field("worker").get(committer);
  }

  private static void setField(CommitterImpl committer, String name, Object value)
      throws Exception {
    field(name).set(committer, value);
  }

  private static Field field(String name) throws Exception {
    Field field = CommitterImpl.class.getDeclaredField(name);
    field.setAccessible(true);
    return field;
  }
}
