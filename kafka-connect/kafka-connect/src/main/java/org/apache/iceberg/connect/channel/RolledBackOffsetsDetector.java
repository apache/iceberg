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
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.apache.iceberg.ContentFile;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.connect.IcebergSinkConfig;
import org.apache.iceberg.connect.events.AvroUtil;
import org.apache.iceberg.connect.events.DataWritten;
import org.apache.iceberg.connect.events.Event;
import org.apache.iceberg.connect.events.PayloadType;
import org.apache.iceberg.connect.events.TableReference;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.relocated.com.google.common.collect.Sets;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Logs an error when a table no longer contains files that the coordinator group has moved past,
 * which happens if the table is rolled back or its catalog is restored from a backup.
 */
class RolledBackOffsetsDetector {
  private static final Logger LOG = LoggerFactory.getLogger(RolledBackOffsetsDetector.class);
  private static final Duration POLL_DURATION = Duration.ofSeconds(1);
  private static final int MAX_EMPTY_POLLS = 5;

  private final IcebergSinkConfig config;
  private final KafkaClientFactory clientFactory;
  private final Map<String, Map<Integer, Long>> knownOffsets = Maps.newConcurrentMap();

  RolledBackOffsetsDetector(IcebergSinkConfig config, KafkaClientFactory clientFactory) {
    this.config = config;
    this.clientFactory = clientFactory;
  }

  boolean check(
      TableReference tableReference,
      Table table,
      Map<Integer, Long> tableOffsets,
      Map<Integer, Long> groupOffsets) {
    Map<Integer, Long> known = knownOffsets.put(key(tableReference, table), tableOffsets);
    if (known != null) {
      boolean movedBack =
          known.entrySet().stream()
              .anyMatch(e -> tableOffsets.getOrDefault(e.getKey(), -1L) < e.getValue());
      if (movedBack) {
        LOG.error(
            "Offsets of table {} moved back from {} to {}. Records committed in between are "
                + "missing from the table",
            tableReference.identifier(),
            known,
            tableOffsets);
      }

      return movedBack;
    }

    // a table restored to a state before the first commit has no offsets at all, so check every
    // partition that the group has committed
    Set<Integer> behind =
        groupOffsets.keySet().stream()
            .filter(p -> groupOffsets.get(p) > tableOffsets.getOrDefault(p, 0L))
            .collect(Collectors.toSet());
    if (!tableOffsets.keySet().containsAll(behind) && historyExpired(tableReference, table)) {
      // the offsets may have been removed with the expired snapshots, so they can't be compared
      LOG.warn(
          "Unable to check table {} for partitions without offsets, snapshot history is incomplete",
          tableReference.identifier());
      behind.retainAll(tableOffsets.keySet());
    }

    if (behind.isEmpty()) {
      return false;
    }

    try {
      return replay(tableReference, table, behind, tableOffsets, groupOffsets);
    } catch (RuntimeException e) {
      LOG.warn("Unable to check table {} for rolled back offsets", tableReference.identifier(), e);
      return false;
    }
  }

  void committed(TableReference tableReference, Table table, Map<Integer, Long> offsets) {
    knownOffsets.put(key(tableReference, table), offsets);
  }

  private String key(TableReference tableReference, Table table) {
    return tableReference.identifier() + "/" + table.uuid();
  }

  private boolean historyExpired(TableReference tableReference, Table table) {
    String branch = config.tableConfig(tableReference.identifier().toString()).commitBranch();
    Snapshot snapshot = branch == null ? table.currentSnapshot() : table.snapshot(branch);
    while (snapshot != null && snapshot.parentId() != null) {
      snapshot = table.snapshot(snapshot.parentId());
      if (snapshot == null) {
        return true;
      }
    }

    return false;
  }

  private boolean replay(
      TableReference tableReference,
      Table table,
      Set<Integer> partitions,
      Map<Integer, Long> tableOffsets,
      Map<Integer, Long> groupOffsets) {
    Set<TopicPartition> pending =
        partitions.stream()
            .map(p -> new TopicPartition(config.controlTopic(), p))
            .collect(Collectors.toSet());

    try (Consumer<String, byte[]> consumer =
        clientFactory.createConsumer(config.controlGroupIdPrefix() + UUID.randomUUID())) {
      consumer.assign(pending);
      Map<TopicPartition, Long> beginning = consumer.beginningOffsets(pending);
      pending.forEach(
          tp -> {
            long start = tableOffsets.getOrDefault(tp.partition(), 0L);
            if (beginning.get(tp) > start) {
              LOG.warn(
                  "Control topic {} no longer has offset {}, check of table {} is incomplete",
                  tp,
                  start,
                  tableReference.identifier());
              start = beginning.get(tp);
            }

            consumer.seek(tp, start);
          });

      Set<String> missingFiles = Sets.newHashSet();
      long missingRecords = 0;
      int emptyPolls = 0;
      while (!pending.isEmpty() && emptyPolls < MAX_EMPTY_POLLS) {
        ConsumerRecords<String, byte[]> records = consumer.poll(POLL_DURATION);
        emptyPolls = records.isEmpty() ? emptyPolls + 1 : 0;
        for (ConsumerRecord<String, byte[]> record : records) {
          if (record.offset() < groupOffsets.get(record.partition())) {
            for (ContentFile<?> file : files(record, tableReference, table)) {
              if (file.recordCount() > 0 && missingFiles.add(file.location())) {
                missingRecords += file.recordCount();
              }
            }
          }
        }

        pending.removeIf(tp -> consumer.position(tp) >= groupOffsets.get(tp.partition()));
      }

      if (!pending.isEmpty()) {
        LOG.warn(
            "Timed out reading {}, check of table {} is incomplete",
            pending,
            tableReference.identifier());
      }

      if (!missingFiles.isEmpty()) {
        LOG.error(
            "Table {} is behind the coordinator group: table offsets {}, group offsets {}. "
                + "{} files with {} records were sent for commit but are not in the table. "
                + "The table may have been rolled back or its catalog restored from a backup",
            tableReference.identifier(),
            tableOffsets,
            groupOffsets,
            missingFiles.size(),
            missingRecords);
      }

      return !missingFiles.isEmpty();
    }
  }

  private List<ContentFile<?>> files(
      ConsumerRecord<String, byte[]> record, TableReference tableReference, Table table) {
    Event event = AvroUtil.decode(record.value());
    if (!event.groupId().equals(config.connectGroupId())
        || event.payload().type() != PayloadType.DATA_WRITTEN) {
      return List.of();
    }

    DataWritten written = (DataWritten) event.payload();
    TableReference target = written.tableReference();
    if (!target.identifier().equals(tableReference.identifier())
        || (target.uuid() != null && !target.uuid().equals(table.uuid()))) {
      return List.of();
    }

    Stream<ContentFile<?>> dataFiles =
        written.dataFiles() == null ? Stream.empty() : written.dataFiles().stream().map(f -> f);
    Stream<ContentFile<?>> deleteFiles =
        written.deleteFiles() == null ? Stream.empty() : written.deleteFiles().stream().map(f -> f);
    return Stream.concat(dataFiles, deleteFiles).collect(Collectors.toList());
  }
}
