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
import java.util.Map;
import java.util.stream.Collectors;
import org.apache.iceberg.BaseScanTaskGroup;
import org.apache.iceberg.ChangelogScanTask;
import org.apache.iceberg.IncrementalChangelogScan;
import org.apache.iceberg.MetadataColumns;
import org.apache.iceberg.PartitionData;
import org.apache.iceberg.PartitionScanTask;
import org.apache.iceberg.ScanTaskGroup;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.spark.SparkReadConf;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.ArrayUtil;
import org.apache.iceberg.util.TableScanUtil;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.connector.expressions.Expressions;
import org.apache.spark.sql.connector.expressions.Transform;

class SparkChangelogScan extends SparkPartitioningAwareScan<PartitionScanTask> {
  private final Long startSnapshotId;
  private final Long endSnapshotId;
  private final ChangelogGrouping grouping;

  private List<ScanTaskGroup<PartitionScanTask>> ordinalTaskGroups = null;

  SparkChangelogScan(
      SparkSession spark,
      Table table,
      IncrementalChangelogScan scan,
      SparkReadConf readConf,
      Schema projection,
      List<Expression> filters,
      ChangelogGrouping grouping) {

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
    this.grouping = grouping;
  }

  @Override
  protected Types.StructType groupingKeyType() {
    if (grouping == ChangelogGrouping.NONE) {
      return Types.StructType.of();
    }

    Types.StructType partitionKeyType = super.groupingKeyType();
    if (!groupByChangeOrdinal()) {
      return partitionKeyType;
    }

    List<Types.NestedField> fields = Lists.newArrayList(partitionKeyType.fields());
    fields.add(MetadataColumns.CHANGE_ORDINAL);
    return Types.StructType.of(fields);
  }

  @Override
  protected Transform[] computeGroupingKeyTransforms() {
    Transform[] transforms = partitionKeyTransforms(super.groupingKeyType());
    if (groupByChangeOrdinal()) {
      return ArrayUtil.add(transforms, Expressions.identity(MetadataColumns.CHANGE_ORDINAL.name()));
    }

    return transforms;
  }

  @Override
  protected synchronized List<ScanTaskGroup<PartitionScanTask>> taskGroups() {
    if (!groupByChangeOrdinal()) {
      return super.taskGroups();
    }

    if (ordinalTaskGroups == null) {
      long splitSize = adjustSplitSize(tasks(), scan().targetSplitSize());
      Map<Integer, List<PartitionScanTask>> tasksByOrdinal =
          tasks().stream()
              .collect(Collectors.groupingBy(task -> ((ChangelogScanTask) task).changeOrdinal()));
      PartitionData keyTemplate = new PartitionData(groupingKeyType());
      List<ScanTaskGroup<PartitionScanTask>> plannedTaskGroups = Lists.newArrayList();

      for (Map.Entry<Integer, List<PartitionScanTask>> entry : tasksByOrdinal.entrySet()) {
        List<ScanTaskGroup<PartitionScanTask>> partitionGroups =
            TableScanUtil.planTaskGroups(
                entry.getValue(),
                splitSize,
                scan().splitLookback(),
                scan().splitOpenFileCost(),
                super.groupingKeyType());

        for (ScanTaskGroup<PartitionScanTask> group : partitionGroups) {
          PartitionData key = keyTemplate.copy();
          for (int pos = 0; pos < group.groupingKey().size(); pos++) {
            key.set(pos, group.groupingKey().get(pos, Object.class));
          }

          key.set(key.size() - 1, entry.getKey());
          plannedTaskGroups.add(new BaseScanTaskGroup<>(key, group.tasks()));
        }
      }

      this.ordinalTaskGroups = plannedTaskGroups;
      setEffectiveSplitTargetSize(plannedTaskGroups, splitSize);
    }

    return ordinalTaskGroups;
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
        grouping);
  }

  private boolean groupByChangeOrdinal() {
    return grouping == ChangelogGrouping.PARTITION_AND_ORDINAL
        && !super.groupingKeyType().fields().isEmpty()
        && super.groupingKeyType().field(MetadataColumns.CHANGE_ORDINAL.name()) == null
        && projection().findField(MetadataColumns.CHANGE_ORDINAL.name()) != null;
  }
}
