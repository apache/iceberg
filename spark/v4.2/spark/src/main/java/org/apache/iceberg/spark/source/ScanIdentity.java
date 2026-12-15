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
import java.util.UUID;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableList;
import org.apache.iceberg.types.Types;
import org.apache.spark.sql.connector.expressions.filter.PartitionPredicate;
import org.apache.spark.sql.types.StructType;

/**
 * The values that decide whether two scans are equal.
 *
 * <p>A batch keeps the identity of the scan that created it, so runtime filters applied to the scan
 * afterwards, including partition predicates added to it, do not change the batch's equality. Read
 * schemas are Spark types, which ignore field IDs.
 */
sealed interface ScanIdentity {

  record BatchQuery(
      String tableName,
      UUID tableUuid,
      Snapshot snapshot,
      String branch,
      StructType readSchema,
      String filtersDesc,
      List<PartitionPredicate> partitionPredicates,
      String runtimeFiltersDesc)
      implements ScanIdentity {
    public BatchQuery {
      partitionPredicates = ImmutableList.copyOf(partitionPredicates);
    }
  }

  record CopyOnWrite(
      String tableName,
      UUID tableUuid,
      Snapshot snapshot,
      String branch,
      StructType readSchema,
      String filtersDesc,
      List<PartitionPredicate> partitionPredicates,
      Set<String> filteredLocations)
      implements ScanIdentity {
    public CopyOnWrite {
      partitionPredicates = ImmutableList.copyOf(partitionPredicates);
    }
  }

  record IncrementalAppend(
      String tableName,
      UUID tableUuid,
      long startSnapshotId,
      Long endSnapshotId,
      StructType readSchema,
      String filtersDesc,
      List<PartitionPredicate> partitionPredicates,
      String runtimeFiltersDesc)
      implements ScanIdentity {
    public IncrementalAppend {
      partitionPredicates = ImmutableList.copyOf(partitionPredicates);
    }
  }

  record Staged(
      String tableName,
      UUID tableUuid,
      String taskSetId,
      StructType readSchema,
      long splitSize,
      int splitLookback,
      long openFileCost)
      implements ScanIdentity {}

  record Changelog(
      String tableName,
      UUID tableUuid,
      Types.StructType changelogSchema,
      StructType readSchema,
      String filtersDesc,
      Set<SparkChangelogSnapshotRange> ranges)
      implements ScanIdentity {}
}
