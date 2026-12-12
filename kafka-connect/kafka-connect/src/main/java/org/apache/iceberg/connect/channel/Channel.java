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

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Collectors;
import org.apache.iceberg.connect.IcebergSinkConfig;
import org.apache.iceberg.connect.data.Offset;
import org.apache.iceberg.connect.events.AvroUtil;
import org.apache.iceberg.connect.events.Event;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableList;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.InvalidProducerEpochException;
import org.apache.kafka.common.errors.ProducerFencedException;
import org.apache.kafka.common.errors.TransactionAbortableException;
import org.apache.kafka.connect.sink.SinkTaskContext;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

abstract class Channel {

  private static final Logger LOG = LoggerFactory.getLogger(Channel.class);
  private static final int MAX_TRANSACTION_ATTEMPTS = 3;

  private final String controlTopic;
  private final String connectGroupId;
  private final Producer<String, byte[]> producer;
  private final Consumer<String, byte[]> consumer;
  private final SinkTaskContext context;
  private final Admin admin;
  private final Map<Integer, Long> controlTopicOffsets = Maps.newHashMap();
  private final Map<Integer, Long> committedOffsets = Maps.newHashMap();
  private final String producerId;

  Channel(
      String consumerGroupId,
      String transactionalId,
      IcebergSinkConfig config,
      KafkaClientFactory clientFactory,
      SinkTaskContext context) {
    this.controlTopic = config.controlTopic();
    this.connectGroupId = config.connectGroupId();
    this.context = context;

    this.producer = clientFactory.createProducer(transactionalId);
    this.consumer = clientFactory.createConsumer(consumerGroupId);
    this.admin = clientFactory.createAdmin();

    this.producerId = UUID.randomUUID().toString();
  }

  protected void send(Event event) {
    send(ImmutableList.of(event), ImmutableMap.of());
  }

  @SuppressWarnings("FutureReturnValueIgnored")
  protected void send(List<Event> events, Map<TopicPartition, Offset> sourceOffsets) {
    Map<TopicPartition, OffsetAndMetadata> offsetsToCommit = Maps.newHashMap();
    sourceOffsets.forEach((k, v) -> offsetsToCommit.put(k, new OffsetAndMetadata(v.offset())));

    List<ProducerRecord<String, byte[]>> recordList =
        events.stream()
            .map(
                event -> {
                  LOG.info("Sending event of type: {}", event.type().name());
                  byte[] data = AvroUtil.encode(event);
                  // key by producer ID to keep event order
                  return new ProducerRecord<>(controlTopic, producerId, data);
                })
            .collect(Collectors.toList());

    synchronized (producer) {
      for (int attempt = 0; attempt < MAX_TRANSACTION_ATTEMPTS; attempt++) {
        producer.beginTransaction();
        try {
          // NOTE: we shouldn't call get() on the future in a transactional context,
          // see docs for org.apache.kafka.clients.producer.KafkaProducer
          recordList.forEach(producer::send);
          if (!sourceOffsets.isEmpty()) {
            producer.sendOffsetsToTransaction(
                offsetsToCommit, KafkaUtils.consumerGroupMetadata(context));
          }
          producer.commitTransaction();
          return;
        } catch (Exception e) {
          if (e instanceof KafkaException kafkaException
              && isTransactionAbortable(kafkaException)) {
            abortTransaction(kafkaException);
            if (attempt == MAX_TRANSACTION_ATTEMPTS - 1) {
              throw kafkaException;
            }
          } else {
            try {
              producer.abortTransaction();
            } catch (Exception ex) {
              LOG.warn("Error aborting producer transaction", ex);
            }
            throw e;
          }
        }
      }
    }
  }

  protected abstract boolean receive(Envelope envelope);

  protected void consumeAvailable(Duration pollDuration) {
    ConsumerRecords<String, byte[]> records = consumer.poll(pollDuration);
    while (!records.isEmpty()) {
      for (ConsumerRecord<String, byte[]> record : records) {
        Long nextOffset = controlTopicOffsets.get(record.partition());
        // A rebalance can rewind the consumer to the committed offset, which can lag the in-memory
        // position. Skip already-processed records.
        if (nextOffset != null && record.offset() < nextOffset) {
          LOG.debug(
              "Skipping already-consumed control topic offset {} for partition {}",
              record.offset(),
              record.partition());
          continue;
        }

        // The consumer stores the offset of the next record to consume, so increment the record
        // offset by one and keep the highest position seen.
        controlTopicOffsets.merge(record.partition(), record.offset() + 1, Long::max);

        Event event = AvroUtil.decode(record.value());

        if (event.groupId().equals(connectGroupId)) {
          LOG.debug("Received event of type: {}", event.type().name());
          if (receive(new Envelope(event, record.partition(), record.offset()))) {
            LOG.info("Handled event of type: {}", event.type().name());
          }
        }
      }
      records = consumer.poll(pollDuration);
    }
  }

  protected Map<Integer, Long> controlTopicOffsets() {
    return controlTopicOffsets;
  }

  /**
   * Commits consumer offsets in a separate Kafka transaction on the coordinator's transactional
   * producer, committing a partition's offset only when it advances past the last committed value.
   * The producer uses a connector-stable {@code transactional.id}, so a newly elected coordinator's
   * {@code initTransactions()} bumps the producer epoch and fences a superseded coordinator, whose
   * offset commit then fails with a {@link org.apache.kafka.common.errors.ProducerFencedException}.
   *
   * <p>This transaction covers only the consumer offset commit, not the Iceberg table snapshot
   * commit. The snapshot commit runs outside any Kafka transaction, so a stale coordinator can
   * still land a snapshot in the window between the new coordinator's {@code initTransactions()}
   * and its own fenced offset commit; that case is guarded separately at the Iceberg level by the
   * {@code SnapshotAncestryValidator} offset validator, not by epoch fencing.
   */
  protected void commitConsumerOffsets() {
    Map<TopicPartition, OffsetAndMetadata> offsetsToCommit = Maps.newHashMap();
    Map<Integer, Long> skippedOffsets = Maps.newHashMap();
    controlTopicOffsets()
        .forEach(
            (partition, offsetToCommit) -> {
              Long lastCommittedOffset = committedOffsets.get(partition);
              if (lastCommittedOffset == null || offsetToCommit > lastCommittedOffset) {
                TopicPartition topicPartition = new TopicPartition(controlTopic, partition);
                offsetsToCommit.put(topicPartition, new OffsetAndMetadata(offsetToCommit));
              } else {
                skippedOffsets.put(partition, offsetToCommit);
              }
            });

    if (!skippedOffsets.isEmpty()) {
      LOG.debug(
          "Skipping consumer offset commit for partitions with non-increasing offsets; "
              + "local offsets {} are less than or equal to committed offsets {}",
          skippedOffsets,
          committedOffsets);
    }

    if (!offsetsToCommit.isEmpty()) {
      LOG.debug("Committing consumer offsets: {}", offsetsToCommit);
      synchronized (producer) {
        for (int attempt = 0; attempt < MAX_TRANSACTION_ATTEMPTS; attempt++) {
          producer.beginTransaction();
          try {
            producer.sendOffsetsToTransaction(offsetsToCommit, consumer.groupMetadata());
            producer.commitTransaction();
            break;
          } catch (Exception e) {
            if (e instanceof KafkaException kafkaException
                && isTransactionAbortable(kafkaException)) {
              abortTransaction(kafkaException);
              if (attempt == MAX_TRANSACTION_ATTEMPTS - 1) {
                throw kafkaException;
              }
            } else {
              // fenced producers are fatal and can't abort, so only non-fenced producers abort
              if (!isProducerFenced(e)) {
                abortTransaction();
              }
              throw e;
            }
          }
        }
      }
      offsetsToCommit.forEach(
          (topicPartition, metadata) ->
              committedOffsets.put(topicPartition.partition(), metadata.offset()));
    }
  }

  private static boolean isProducerFenced(Exception error) {
    return error instanceof ProducerFencedException
        || error instanceof InvalidProducerEpochException;
  }

  private void abortTransaction() {
    try {
      producer.abortTransaction();
    } catch (Exception e) {
      LOG.warn("Error aborting producer transaction", e);
    }
  }

  private static boolean isTransactionAbortable(Throwable error) {
    for (Throwable cause = error; cause != null; cause = cause.getCause()) {
      if (cause instanceof TransactionAbortableException) {
        return true;
      }
    }

    return false;
  }

  private void abortTransaction(KafkaException error) {
    try {
      producer.abortTransaction();
    } catch (Exception e) {
      if (error != e) {
        error.addSuppressed(e);
      }
      throw error;
    }
  }

  void start() {
    consumer.subscribe(ImmutableList.of(controlTopic));

    // initial poll with longer duration so the consumer will initialize...
    consumeAvailable(Duration.ofSeconds(1));
  }

  void stop() {
    LOG.info("Channel stopping");
    producer.close();
    consumer.close();
    admin.close();
  }
}
