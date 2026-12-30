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
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.time.Duration;
import java.util.List;
import java.util.UUID;
import org.apache.iceberg.connect.IcebergSinkConfig;
import org.apache.iceberg.connect.events.AvroUtil;
import org.apache.iceberg.connect.events.Event;
import org.apache.iceberg.connect.events.StartCommit;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.TransactionAbortableException;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.connect.sink.SinkTaskContext;
import org.junit.jupiter.api.Test;

public class TestChannel extends ChannelTestBase {

  private static final TopicPartition CTL_TOPIC_PARTITION = new TopicPartition(CTL_TOPIC_NAME, 0);

  @Test
  public void controlTopicOffsetsTrackTheHighestPositionConsumed() {
    TestChannelImpl channel = startChannel();

    consume(channel, 0, 1, 2, 3, 4);
    assertThat(channel.controlTopicOffsets()).isEqualTo(ImmutableMap.of(0, 5L));

    // a re-read of the control topic, as happens when a rebalance resumes the consumer from the
    // last committed offsets, delivers records that were already handled. Only part of the replay
    // arrives in this batch, so the last record seen is behind the position reached above.
    consumer.seek(CTL_TOPIC_PARTITION, 1L);
    consume(channel, 1, 2);

    assertThat(channel.controlTopicOffsets()).isEqualTo(ImmutableMap.of(0, 5L));
    assertThat(channel.received()).hasSize(5);
  }

  @Test
  void retriesAbortableTransaction() {
    producer = new FailingProducer(new TransactionAbortableException("abortable"), 1, false);
    when(clientFactory.createProducer(any())).thenReturn(producer);
    TestChannelImpl channel =
        new TestChannelImpl(config, clientFactory, mock(SinkTaskContext.class));
    Event event = new Event(CONNECT_CONSUMER_GROUP_ID, new StartCommit(UUID.randomUUID()));

    assertThatCode(() -> channel.send(event)).doesNotThrowAnyException();

    assertThat(producer.history()).hasSize(1);
    assertThat(producer.transactionCommitted()).isTrue();
    assertThat(producer.transactionInFlight()).isFalse();
  }

  @Test
  void retriesWrappedAbortableTransaction() {
    FailingProducer failingProducer =
        new FailingProducer(
            new KafkaException(
                "Cannot execute transactional method because we are in an error state",
                new TransactionAbortableException("abortable")),
            1,
            false);
    producer = failingProducer;
    when(clientFactory.createProducer(any())).thenReturn(producer);
    TestChannelImpl channel =
        new TestChannelImpl(config, clientFactory, mock(SinkTaskContext.class));
    Event event = new Event(CONNECT_CONSUMER_GROUP_ID, new StartCommit(UUID.randomUUID()));

    assertThatCode(() -> channel.send(event)).doesNotThrowAnyException();

    assertThat(failingProducer.beginAttempts()).isEqualTo(2);
    assertThat(failingProducer.commitAttempts()).isEqualTo(2);
    assertThat(failingProducer.abortAttempts()).isEqualTo(1);
    assertThat(failingProducer.history()).hasSize(1);
    assertThat(failingProducer.transactionCommitted()).isTrue();
    assertThat(failingProducer.transactionInFlight()).isFalse();
  }

  @Test
  void retriesAbortableTransactionWhenCommittingConsumerOffsets() {
    producer = new FailingProducer(new TransactionAbortableException("abortable"), 1, false);
    when(clientFactory.createProducer(any())).thenReturn(producer);
    TestChannelImpl channel =
        new TestChannelImpl(config, clientFactory, mock(SinkTaskContext.class));
    channel.controlTopicOffsets().put(0, 5L);

    channel.commitConsumerOffsets();

    assertThat(committedGroupOffsets(consumer.groupMetadata().groupId()))
        .containsEntry(CTL_TOPIC_PARTITION, new OffsetAndMetadata(5L));
    assertThat(producer.consumerGroupOffsetsHistory()).hasSize(1);
  }

  @Test
  void retriesWrappedAbortableTransactionWhenCommittingConsumerOffsets() {
    FailingProducer failingProducer =
        new FailingProducer(
            new KafkaException(
                "Cannot execute transactional method because we are in an error state",
                new TransactionAbortableException("abortable")),
            1,
            false);
    producer = failingProducer;
    when(clientFactory.createProducer(any())).thenReturn(producer);
    TestChannelImpl channel =
        new TestChannelImpl(config, clientFactory, mock(SinkTaskContext.class));
    channel.controlTopicOffsets().put(0, 5L);

    channel.commitConsumerOffsets();

    assertThat(failingProducer.beginAttempts()).isEqualTo(2);
    assertThat(failingProducer.commitAttempts()).isEqualTo(2);
    assertThat(failingProducer.abortAttempts()).isEqualTo(1);
    assertThat(committedGroupOffsets(consumer.groupMetadata().groupId()))
        .containsEntry(CTL_TOPIC_PARTITION, new OffsetAndMetadata(5L));
    assertThat(failingProducer.consumerGroupOffsetsHistory()).hasSize(1);
  }

  @Test
  void doesNotAdvanceCommittedOffsetsAfterFailedTransaction() {
    FailingProducer failingProducer =
        new FailingProducer(new TransactionAbortableException("abortable"), 3, false);
    producer = failingProducer;
    when(clientFactory.createProducer(any())).thenReturn(producer);
    TestChannelImpl channel =
        new TestChannelImpl(config, clientFactory, mock(SinkTaskContext.class));
    channel.controlTopicOffsets().put(0, 5L);

    assertThat(catchThrowable(channel::commitConsumerOffsets))
        .isInstanceOf(TransactionAbortableException.class);
    assertThat(producer.consumerGroupOffsetsHistory()).isEmpty();

    channel.commitConsumerOffsets();

    assertThat(committedGroupOffsets(consumer.groupMetadata().groupId()))
        .containsEntry(CTL_TOPIC_PARTITION, new OffsetAndMetadata(5L));
  }

  @Test
  void stopsAfterThreeAbortableTransactionAttempts() {
    FailingProducer failingProducer =
        new FailingProducer(new TransactionAbortableException("abortable"), 3, false);
    producer = failingProducer;
    when(clientFactory.createProducer(any())).thenReturn(producer);
    TestChannelImpl channel =
        new TestChannelImpl(config, clientFactory, mock(SinkTaskContext.class));
    Event event = new Event(CONNECT_CONSUMER_GROUP_ID, new StartCommit(UUID.randomUUID()));

    Throwable failure = catchThrowable(() -> channel.send(event));

    assertThat(failure).isInstanceOf(TransactionAbortableException.class);
    assertThat(failingProducer.commitAttempts()).isEqualTo(3);
    assertThat(failingProducer.abortAttempts()).isEqualTo(3);
    assertThat(failingProducer.history()).isEmpty();
    assertThat(failingProducer.transactionInFlight()).isFalse();
  }

  @Test
  void doesNotRetryNonAbortableTransactionFailure() {
    IllegalStateException commitFailure = new IllegalStateException("non-retryable");
    FailingProducer failingProducer = new FailingProducer(commitFailure, 1, false);
    producer = failingProducer;
    when(clientFactory.createProducer(any())).thenReturn(producer);
    TestChannelImpl channel =
        new TestChannelImpl(config, clientFactory, mock(SinkTaskContext.class));
    Event event = new Event(CONNECT_CONSUMER_GROUP_ID, new StartCommit(UUID.randomUUID()));

    Throwable failure = catchThrowable(() -> channel.send(event));

    assertThat(failure).isSameAs(commitFailure);
    assertThat(failingProducer.commitAttempts()).isEqualTo(1);
    assertThat(failingProducer.abortAttempts()).isEqualTo(1);
  }

  @Test
  void doesNotRetryNonAbortableKafkaException() {
    KafkaException commitFailure = new KafkaException("non-retryable");
    FailingProducer failingProducer = new FailingProducer(commitFailure, 1, false);
    producer = failingProducer;
    when(clientFactory.createProducer(any())).thenReturn(producer);
    TestChannelImpl channel =
        new TestChannelImpl(config, clientFactory, mock(SinkTaskContext.class));
    Event event = new Event(CONNECT_CONSUMER_GROUP_ID, new StartCommit(UUID.randomUUID()));

    Throwable failure = catchThrowable(() -> channel.send(event));

    assertThat(failure).isSameAs(commitFailure);
    assertThat(failingProducer.commitAttempts()).isEqualTo(1);
    assertThat(failingProducer.abortAttempts()).isEqualTo(1);
  }

  @Test
  void doesNotRetryNonAbortableKafkaExceptionWhenCommittingConsumerOffsets() {
    KafkaException commitFailure = new KafkaException("non-retryable");
    FailingProducer failingProducer = new FailingProducer(commitFailure, 1, false);
    producer = failingProducer;
    when(clientFactory.createProducer(any())).thenReturn(producer);
    TestChannelImpl channel =
        new TestChannelImpl(config, clientFactory, mock(SinkTaskContext.class));
    channel.controlTopicOffsets().put(0, 5L);

    Throwable failure = catchThrowable(channel::commitConsumerOffsets);

    assertThat(failure).isSameAs(commitFailure);
    assertThat(failingProducer.commitAttempts()).isEqualTo(1);
    assertThat(failingProducer.abortAttempts()).isEqualTo(1);
    assertThat(failingProducer.consumerGroupOffsetsHistory()).isEmpty();
  }

  @Test
  void doesNotRetryNonKafkaFailureWhenCommittingConsumerOffsets() {
    IllegalStateException commitFailure = new IllegalStateException("non-retryable");
    FailingProducer failingProducer = new FailingProducer(commitFailure, 1, false);
    producer = failingProducer;
    when(clientFactory.createProducer(any())).thenReturn(producer);
    TestChannelImpl channel =
        new TestChannelImpl(config, clientFactory, mock(SinkTaskContext.class));
    channel.controlTopicOffsets().put(0, 5L);

    Throwable failure = catchThrowable(channel::commitConsumerOffsets);

    assertThat(failure).isSameAs(commitFailure);
    assertThat(failingProducer.commitAttempts()).isEqualTo(1);
    assertThat(failingProducer.abortAttempts()).isEqualTo(1);
    assertThat(failingProducer.consumerGroupOffsetsHistory()).isEmpty();
  }

  @Test
  void doesNotRetryWhenAbortFails() {
    FailingProducer failingProducer =
        new FailingProducer(new TransactionAbortableException("abortable"), 1, true);
    producer = failingProducer;
    when(clientFactory.createProducer(any())).thenReturn(producer);
    TestChannelImpl channel =
        new TestChannelImpl(config, clientFactory, mock(SinkTaskContext.class));
    Event event = new Event(CONNECT_CONSUMER_GROUP_ID, new StartCommit(UUID.randomUUID()));

    Throwable failure = catchThrowable(() -> channel.send(event));

    assertThat(failure).isInstanceOf(TransactionAbortableException.class);
    assertThat(failure.getSuppressed()).hasSize(1);
    assertThat(failingProducer.beginAttempts()).isEqualTo(1);
    assertThat(failingProducer.commitAttempts()).isEqualTo(1);
    assertThat(failingProducer.abortAttempts()).isEqualTo(1);
    assertThat(failingProducer.transactionInFlight()).isTrue();
  }

  @Test
  public void committedControlTopicOffsetsDoNotRegressOnReplay() {
    TestChannelImpl channel = startChannel();

    consume(channel, 0, 1, 2, 3, 4);
    consumer.seek(CTL_TOPIC_PARTITION, 1L);
    consume(channel, 1, 2);

    channel.commitConsumerOffsets();

    // the offset committed for the group is what a restarted channel resumes from, and what the
    // coordinator stamps on the snapshot, so a regression here is durable
    assertThat(committedGroupOffsets(consumer.groupMetadata().groupId()))
        .containsEntry(CTL_TOPIC_PARTITION, new OffsetAndMetadata(5L));
  }

  private static class FailingProducer extends MockProducer<String, byte[]> {
    private final RuntimeException commitFailure;
    private final int failedCommits;
    private final boolean failAbort;
    private int beginAttempts;
    private int commitAttempts;
    private int abortAttempts;

    FailingProducer(RuntimeException commitFailure, int failedCommits, boolean failAbort) {
      super(false, new StringSerializer(), new ByteArraySerializer());
      this.commitFailure = commitFailure;
      this.failedCommits = failedCommits;
      this.failAbort = failAbort;
      initTransactions();
    }

    @Override
    public void beginTransaction() {
      beginAttempts++;
      super.beginTransaction();
    }

    @Override
    public void commitTransaction() {
      commitAttempts++;
      if (commitAttempts <= failedCommits) {
        throw commitFailure;
      }

      super.commitTransaction();
    }

    @Override
    public void abortTransaction() {
      abortAttempts++;
      if (failAbort) {
        throw new IllegalStateException("simulated abort failure");
      }

      super.abortTransaction();
    }

    int beginAttempts() {
      return beginAttempts;
    }

    int commitAttempts() {
      return commitAttempts;
    }

    int abortAttempts() {
      return abortAttempts;
    }
  }

  @Test
  public void controlTopicOffsetsAreTrackedPerPartition() {
    TestChannelImpl channel = startChannel();
    TopicPartition other = new TopicPartition(CTL_TOPIC_NAME, 1);
    consumer.rebalance(Lists.newArrayList(CTL_TOPIC_PARTITION, other));
    consumer.updateBeginningOffsets(ImmutableMap.of(CTL_TOPIC_PARTITION, 0L, other, 0L));

    addRecord(0, 0);
    addRecord(0, 1);
    addRecord(1, 0);
    channel.consumeAvailable(Duration.ZERO);

    assertThat(channel.controlTopicOffsets()).isEqualTo(ImmutableMap.of(0, 2L, 1, 1L));
  }

  private TestChannelImpl startChannel() {
    TestChannelImpl channel =
        new TestChannelImpl(config, clientFactory, mock(SinkTaskContext.class));
    channel.start();

    // init consumer after subscribe()
    initConsumer();
    return channel;
  }

  private void consume(TestChannelImpl channel, int... offsets) {
    for (int offset : offsets) {
      addRecord(0, offset);
    }
    channel.consumeAvailable(Duration.ZERO);
  }

  private void addRecord(int partition, long offset) {
    Event event = new Event(CONNECT_CONSUMER_GROUP_ID, new StartCommit(UUID.randomUUID()));
    consumer.addRecord(
        new ConsumerRecord<>(CTL_TOPIC_NAME, partition, offset, "key", AvroUtil.encode(event)));
  }

  private static class TestChannelImpl extends Channel {
    private final List<Envelope> received = Lists.newArrayList();

    TestChannelImpl(
        IcebergSinkConfig config, KafkaClientFactory clientFactory, SinkTaskContext context) {
      super("test", CONNECT_CONSUMER_GROUP_ID + "-test", config, clientFactory, context);
    }

    @Override
    protected boolean receive(Envelope envelope) {
      received.add(envelope);
      return true;
    }

    List<Envelope> received() {
      return received;
    }
  }
}
