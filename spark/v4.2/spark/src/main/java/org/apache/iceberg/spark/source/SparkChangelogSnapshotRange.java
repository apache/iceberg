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
package org.apache.iceberg.spark.source;

import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.collect.Sets;
import org.apache.iceberg.spark.SparkReadConf;
import org.apache.iceberg.spark.SparkReadOptions;
import org.apache.iceberg.util.SnapshotUtil;
import org.apache.spark.sql.connector.catalog.ChangelogRange;

record SparkChangelogSnapshotRange(Long startSnapshotIdExclusive, Long endSnapshotIdInclusive) {
  static List<SparkChangelogSnapshotRange> fromOptions(Table table, SparkReadConf readConf) {
    Long startSnapshotId = readConf.startSnapshotId();
    Long endSnapshotId = readConf.endSnapshotId();
    Long startTimestamp = readConf.startTimestamp();
    Long endTimestamp = readConf.endTimestamp();

    Preconditions.checkArgument(
        startSnapshotId == null || startTimestamp == null,
        "Cannot set both %s and %s for changelogs",
        SparkReadOptions.START_SNAPSHOT_ID,
        SparkReadOptions.START_TIMESTAMP);

    Preconditions.checkArgument(
        endSnapshotId == null || endTimestamp == null,
        "Cannot set both %s and %s for changelogs",
        SparkReadOptions.END_SNAPSHOT_ID,
        SparkReadOptions.END_TIMESTAMP);

    Preconditions.checkArgument(
        startTimestamp == null || endTimestamp == null || startTimestamp < endTimestamp,
        "Cannot set %s to be greater than %s for changelogs",
        SparkReadOptions.START_TIMESTAMP,
        SparkReadOptions.END_TIMESTAMP);

    if (startTimestamp != null) {
      if (noSnapshotsAfter(table, startTimestamp)) {
        return List.of();
      }
      startSnapshotId = startSnapshotId(table, startTimestamp);
    }

    if (endTimestamp != null) {
      endSnapshotId = endSnapshotId(table, endTimestamp);
      if (noSnapshotsBetween(startSnapshotId, endSnapshotId)) {
        return List.of();
      }
    }

    return List.of(new SparkChangelogSnapshotRange(startSnapshotId, endSnapshotId));
  }

  static List<SparkChangelogSnapshotRange> fromContext(
      Table table, ChangelogRange changelogRange, boolean requiresRowLineage) {
    CommitRange range = CommitRange.from(changelogRange);
    List<SparkChangelogSnapshotRange> ranges = Lists.newArrayList();
    Set<Long> missingVersions = range.requiredVersions();
    Snapshot oldest = null;
    Snapshot latest = null;
    for (Snapshot snapshot : SnapshotUtil.currentAncestors(table)) {
      missingVersions.remove(snapshot.sequenceNumber());

      if (range.includes(snapshot)) {
        validateSnapshot(snapshot, requiresRowLineage);
        if (latest == null) {
          latest = snapshot;
        }

        oldest = snapshot;
      } else if (latest != null) {
        ranges.add(new SparkChangelogSnapshotRange(oldest.parentId(), latest.snapshotId()));
        latest = null;
      }
    }

    if (latest != null) {
      ranges.add(new SparkChangelogSnapshotRange(oldest.parentId(), latest.snapshotId()));
    }

    if (!missingVersions.isEmpty()) {
      throw new IllegalArgumentException(
          "Cannot find Iceberg snapshot with sequence number: "
              + missingVersions.iterator().next());
    }

    return ranges;
  }

  private static void validateSnapshot(Snapshot snapshot, boolean requiresRowLineage) {
    Preconditions.checkArgument(
        snapshot.sequenceNumber() > 0,
        "Cannot read Spark CDC from snapshot %s without a commit sequence number",
        snapshot.snapshotId());
    Preconditions.checkArgument(
        !requiresRowLineage || snapshot.firstRowId() != null,
        "Cannot read Spark CDC from snapshot %s without row lineage",
        snapshot.snapshotId());
  }

  private static long parseVersion(String version) {
    try {
      return Long.parseLong(version);
    } catch (NumberFormatException e) {
      throw new IllegalArgumentException("Invalid Iceberg snapshot sequence number: " + version, e);
    }
  }

  private record CommitRange(
      boolean byVersion, Long start, Long end, boolean startInclusive, boolean endInclusive) {
    CommitRange {
      Preconditions.checkArgument(
          end == null || start <= end, "Changelog start %s must not exceed end %s", start, end);
    }

    static CommitRange from(ChangelogRange range) {
      if (range instanceof ChangelogRange.VersionRange versions) {
        return new CommitRange(
            true,
            parseVersion(versions.startingVersion()),
            versions.endingVersion().map(SparkChangelogSnapshotRange::parseVersion).orElse(null),
            versions.startingBoundInclusive(),
            versions.endingBoundInclusive());
      } else if (range instanceof ChangelogRange.TimestampRange timestamps) {
        return new CommitRange(
            false,
            timestamps.startingTimestamp(),
            timestamps.endingTimestamp().orElse(null),
            timestamps.startingBoundInclusive(),
            timestamps.endingBoundInclusive());
      }

      return new CommitRange(false, null, null, true, true);
    }

    Set<Long> requiredVersions() {
      Set<Long> versions = Sets.newLinkedHashSet();
      if (byVersion) {
        versions.add(start);
        if (end != null) {
          versions.add(end);
        }
      }

      return versions;
    }

    boolean includes(Snapshot snapshot) {
      long commit =
          byVersion
              ? snapshot.sequenceNumber()
              : TimeUnit.MILLISECONDS.toMicros(snapshot.timestampMillis());
      return (start == null || commit > start || (commit == start && startInclusive))
          && (end == null || commit < end || (commit == end && endInclusive));
    }
  }

  private static boolean noSnapshotsAfter(Table table, long timestamp) {
    Snapshot currentSnapshot = table.currentSnapshot();
    return currentSnapshot == null || timestamp > currentSnapshot.timestampMillis();
  }

  private static boolean noSnapshotsBetween(Long startSnapshotId, Long endSnapshotId) {
    return (startSnapshotId == null && endSnapshotId == null)
        || (startSnapshotId != null && startSnapshotId.equals(endSnapshotId));
  }

  private static Long startSnapshotId(Table table, long startTimestamp) {
    Snapshot oldestSnapshotAfter = SnapshotUtil.oldestAncestorAfter(table, startTimestamp);
    if (oldestSnapshotAfter == null) {
      return null;
    } else if (oldestSnapshotAfter.timestampMillis() == startTimestamp) {
      return oldestSnapshotAfter.snapshotId();
    } else {
      return oldestSnapshotAfter.parentId();
    }
  }

  private static Long endSnapshotId(Table table, long endTimestamp) {
    Long endSnapshotId = null;
    for (Snapshot snapshot : SnapshotUtil.currentAncestors(table)) {
      if (snapshot.timestampMillis() <= endTimestamp) {
        endSnapshotId = snapshot.snapshotId();
        break;
      }
    }
    return endSnapshotId;
  }
}
