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

import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import org.apache.iceberg.IncrementalChangelogScan;
import org.apache.iceberg.PartitionScanTask;
import org.apache.iceberg.Partitioning;
import org.apache.iceberg.ScanTask;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.relocated.com.google.common.collect.Sets;
import org.apache.iceberg.spark.SparkReadConf;
import org.apache.iceberg.types.TypeUtil;
import org.apache.iceberg.types.Types;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.connector.expressions.Transform;

class SparkChangelogScan extends SparkPartitioningAwareScan<PartitionScanTask> {
  private final Long startSnapshotId;
  private final Long endSnapshotId;
  private final Set<Integer> groupingSourceIds;

  SparkChangelogScan(
      SparkSession spark,
      Table table,
      IncrementalChangelogScan scan,
      SparkReadConf readConf,
      Schema projection,
      List<Expression> filters,
      Set<Integer> groupingSourceIds) {

    super(
        spark,
        table,
        table.schema(),
        scan,
        readConf,
        projection,
        filters,
        Collections.emptyList(),
        null);
    this.startSnapshotId = readConf.startSnapshotId();
    this.endSnapshotId = readConf.endSnapshotId();
    this.groupingSourceIds = groupingSourceIds;
  }

  @Override
  protected Types.StructType computeGroupingKeyType() {
    if (groupingSourceIds.isEmpty()) {
      return Types.StructType.of();
    }

    Schema comparisonColumns = TypeUtil.select(projection(), groupingSourceIds);
    Types.StructType key = Partitioning.groupingKeyType(comparisonColumns, specs());
    if (key.fields().isEmpty()) {
      return key;
    }

    // Spark 4.2 rejects the entire grouping key when truncate adds a width argument.
    Transform[] transforms = toGroupingKeyTransforms(key);
    Set<Integer> truncateIds = Sets.newHashSet();
    for (int pos = 0; pos < transforms.length; pos++) {
      if ("truncate".equals(transforms[pos].name())) {
        truncateIds.add(key.fields().get(pos).fieldId());
      }
    }

    return truncateIds.isEmpty() ? key : TypeUtil.selectNot(key, truncateIds);
  }

  @Override
  protected long adjustSplitSize(List<? extends ScanTask> tasks, long splitSize) {
    return splitSize;
  }

  @Override
  protected Class<PartitionScanTask> taskJavaClass() {
    return PartitionScanTask.class;
  }

  @Override
  public String description() {
    return String.format(
        Locale.ROOT,
        "IcebergChangelogScan(table=%s, fromSnapshotId=%d, toSnapshotId=%d, filters=%s)",
        table(),
        startSnapshotId,
        endSnapshotId,
        filtersDesc());
  }

  @Override
  protected ScanIdentity identity() {
    return new ScanIdentity.Changelog(
        table().name(),
        table().uuid(),
        readSchema(),
        filtersDesc(),
        startSnapshotId,
        endSnapshotId,
        groupingSourceIds);
  }
}
