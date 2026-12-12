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

import java.time.OffsetDateTime;
import java.util.UUID;
import org.apache.iceberg.connect.IcebergSinkConfig;
import org.apache.iceberg.connect.events.DataComplete;
import org.apache.iceberg.connect.events.Event;
import org.apache.iceberg.connect.events.Payload;
import org.apache.iceberg.connect.events.TopicPartitionOffset;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableList;
import org.junit.jupiter.api.Test;

public class TestCommitState {
  @Test
  public void testIsCommitReady() {
    TopicPartitionOffset tp = mock(TopicPartitionOffset.class);

    CommitState commitState = new CommitState(mock(IcebergSinkConfig.class));
    commitState.startNewCommit();

    DataComplete payload1 = mock(DataComplete.class);
    when(payload1.commitId()).thenReturn(commitState.currentCommitId());
    when(payload1.assignments()).thenReturn(ImmutableList.of(tp, tp));

    DataComplete payload2 = mock(DataComplete.class);
    when(payload2.commitId()).thenReturn(commitState.currentCommitId());
    when(payload2.assignments()).thenReturn(ImmutableList.of(tp));

    DataComplete payload3 = mock(DataComplete.class);
    when(payload3.commitId()).thenReturn(UUID.randomUUID());
    when(payload3.assignments()).thenReturn(ImmutableList.of(tp));

    commitState.addReady(wrapInEnvelope(payload1));
    commitState.addReady(wrapInEnvelope(payload2));
    commitState.addReady(wrapInEnvelope(payload3));

    assertThat(commitState.isCommitReady(3)).isTrue();
    assertThat(commitState.isCommitReady(4)).isFalse();
  }

  @Test
  public void testIsCommitReadyResetsBetweenCommits() {
    TopicPartitionOffset tp = mock(TopicPartitionOffset.class);

    CommitState commitState = new CommitState(mock(IcebergSinkConfig.class));
    commitState.startNewCommit();

    DataComplete firstPayload = mock(DataComplete.class);
    when(firstPayload.commitId()).thenReturn(commitState.currentCommitId());
    when(firstPayload.assignments()).thenReturn(ImmutableList.of(tp, tp));
    commitState.addReady(wrapInEnvelope(firstPayload));
    assertThat(commitState.isCommitReady(2)).isTrue();

    commitState.endCurrentCommit();
    commitState.startNewCommit();

    assertThat(commitState.isCommitReady(1)).isFalse();

    DataComplete secondPayload = mock(DataComplete.class);
    when(secondPayload.commitId()).thenReturn(commitState.currentCommitId());
    when(secondPayload.assignments()).thenReturn(ImmutableList.of(tp));
    commitState.addReady(wrapInEnvelope(secondPayload));

    assertThat(commitState.isCommitReady(1)).isTrue();
    assertThat(commitState.isCommitReady(2)).isFalse();
  }

  @Test
  public void testIsCommitReadyIgnoresZombieCoordinatorPayloads() {
    TopicPartitionOffset tp = mock(TopicPartitionOffset.class);

    CommitState commitState = new CommitState(mock(IcebergSinkConfig.class));
    commitState.startNewCommit();

    // Stale DataComplete from a zombie Coordinator that started a different commit.
    DataComplete zombiePayload = mock(DataComplete.class);
    when(zombiePayload.commitId()).thenReturn(UUID.randomUUID());
    when(zombiePayload.assignments()).thenReturn(ImmutableList.of(tp, tp));

    DataComplete currentPayload = mock(DataComplete.class);
    when(currentPayload.commitId()).thenReturn(commitState.currentCommitId());
    when(currentPayload.assignments()).thenReturn(ImmutableList.of(tp));

    commitState.addReady(wrapInEnvelope(zombiePayload));
    commitState.addReady(wrapInEnvelope(currentPayload));

    // Only the current commit's payload counts toward readiness.
    assertThat(commitState.isCommitReady(1)).isTrue();
    assertThat(commitState.isCommitReady(2)).isFalse();
  }

  @Test
  public void testGetValidThroughTs() {
    DataComplete payload1 = mock(DataComplete.class);
    TopicPartitionOffset tp1 = mock(TopicPartitionOffset.class);
    OffsetDateTime ts1 = EventTestUtil.now();
    when(tp1.timestamp()).thenReturn(ts1);

    TopicPartitionOffset tp2 = mock(TopicPartitionOffset.class);
    OffsetDateTime ts2 = ts1.plusSeconds(1);
    when(tp2.timestamp()).thenReturn(ts2);
    when(payload1.assignments()).thenReturn(ImmutableList.of(tp1, tp2));

    DataComplete payload2 = mock(DataComplete.class);
    TopicPartitionOffset tp3 = mock(TopicPartitionOffset.class);
    OffsetDateTime ts3 = ts1.plusSeconds(2);
    when(tp3.timestamp()).thenReturn(ts3);
    when(payload2.assignments()).thenReturn(ImmutableList.of(tp3));

    CommitState commitState = new CommitState(mock(IcebergSinkConfig.class));
    commitState.startNewCommit();

    commitState.addReady(wrapInEnvelope(payload1));
    commitState.addReady(wrapInEnvelope(payload2));

    assertThat(commitState.validThroughTs(false)).isEqualTo(ts1);
    assertThat(commitState.validThroughTs(true)).isNull();

    // null timestamp for one, so should not set a valid-through timestamp
    DataComplete payload3 = mock(DataComplete.class);
    TopicPartitionOffset tp4 = mock(TopicPartitionOffset.class);
    when(tp4.timestamp()).thenReturn(null);
    when(payload3.assignments()).thenReturn(ImmutableList.of(tp4));

    commitState.addReady(wrapInEnvelope(payload3));

    assertThat(commitState.validThroughTs(false)).isNull();
    assertThat(commitState.validThroughTs(true)).isNull();
  }

  @Test
  public void testResumeCommitInterval() {
    IcebergSinkConfig config = mock(IcebergSinkConfig.class);
    when(config.commitIntervalMs()).thenReturn(300_000);
    when(config.commitStartupGraceMs()).thenReturn(15_000);
    long now = System.currentTimeMillis();

    // the last commit is recent, so the interval continues from the last commit
    CommitState commitState = new CommitState(config);
    commitState.resumeCommitInterval(now - 100_000);
    assertThat(commitState.isCommitIntervalReached()).isFalse();
    assertIntervalStartedBetween(config, commitState, 100_000, 110_000);

    // the last commit is older than the interval, so the next commit is due after the grace period
    when(config.commitIntervalMs()).thenReturn(300_000);
    commitState = new CommitState(config);
    commitState.resumeCommitInterval(now - 400_000);
    assertThat(commitState.isCommitIntervalReached()).isFalse();
    assertIntervalStartedBetween(config, commitState, 285_000, 295_000);

    // a last commit time in the future is treated as now
    when(config.commitIntervalMs()).thenReturn(300_000);
    commitState = new CommitState(config);
    commitState.resumeCommitInterval(now + 100_000);
    assertThat(commitState.isCommitIntervalReached()).isFalse();
    assertIntervalStartedBetween(config, commitState, 0, 10_000);
  }

  @Test
  public void testResumeCommitIntervalWithoutGracePeriod() {
    IcebergSinkConfig config = mock(IcebergSinkConfig.class);
    when(config.commitIntervalMs()).thenReturn(300_000);
    when(config.commitStartupGraceMs()).thenReturn(0);

    CommitState commitState = new CommitState(config);
    commitState.resumeCommitInterval(System.currentTimeMillis() - 400_000);

    assertThat(commitState.isCommitIntervalReached()).isTrue();
  }

  // the interval start time is not exposed, so vary the interval to find how long ago it started
  private void assertIntervalStartedBetween(
      IcebergSinkConfig config, CommitState commitState, int minElapsedMs, int maxElapsedMs) {
    when(config.commitIntervalMs()).thenReturn(minElapsedMs);
    assertThat(commitState.isCommitIntervalReached()).isTrue();
    when(config.commitIntervalMs()).thenReturn(maxElapsedMs);
    assertThat(commitState.isCommitIntervalReached()).isFalse();
  }

  private Envelope wrapInEnvelope(Payload payload) {
    Event event = mock(Event.class);
    when(event.payload()).thenReturn(payload);
    return new Envelope(event, 0, 0);
  }
}
