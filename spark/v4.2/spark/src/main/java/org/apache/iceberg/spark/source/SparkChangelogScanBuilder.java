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

import java.util.Arrays;
import java.util.List;
import org.apache.iceberg.IncrementalChangelogScan;
import org.apache.iceberg.Schema;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.spark.SparkSchemaUtil;
import org.apache.iceberg.types.Types;
import org.apache.spark.sql.connector.catalog.SupportsMetadataColumns;
import org.apache.spark.sql.connector.expressions.NamedReference;
import org.apache.spark.sql.connector.expressions.filter.Predicate;
import org.apache.spark.sql.connector.read.Scan;
import org.apache.spark.sql.connector.read.SupportsPushDownLimit;
import org.apache.spark.sql.connector.read.SupportsPushDownRequiredColumns;
import org.apache.spark.sql.connector.read.SupportsPushDownV2Filters;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.sql.util.CaseInsensitiveStringMap;

public class SparkChangelogScanBuilder extends BaseSparkScanBuilder
    implements SupportsPushDownV2Filters, SupportsPushDownRequiredColumns, SupportsPushDownLimit {

  private final SparkChangelogBase changelog;
  private final List<SparkChangelogSnapshotRange> ranges;
  private Schema readSchema = super.schema();

  SparkChangelogScanBuilder(SparkChangelogBase changelog, CaseInsensitiveStringMap options) {
    super(changelog.spark(), changelog.table(), changelog.changelogSchema(), options);
    this.changelog = changelog;
    this.ranges = SparkChangelogSnapshotRange.fromOptions(table(), readConf());
  }

  SparkChangelogScanBuilder(
      SparkChangelogBase changelog,
      CaseInsensitiveStringMap options,
      List<SparkChangelogSnapshotRange> ranges) {
    super(changelog.spark(), changelog.table(), changelog.changelogSchema(), options);
    this.changelog = changelog;
    this.ranges = ranges;
  }

  @Override
  public void pruneColumns(StructType requestedType) {
    if (changelog instanceof SupportsMetadataColumns) {
      super.pruneColumns(requestedType);
      this.readSchema = projectionWithMetadataColumns();
    } else {
      this.readSchema = SparkSchemaUtil.prune(schema(), requestedType, filter(), caseSensitive());
    }
  }

  @Override
  public Predicate[] pushPredicates(Predicate[] predicates) {
    List<Predicate> postScanPredicates = Lists.newArrayList();
    List<Predicate> pushable = Lists.newArrayList();

    for (Predicate predicate : predicates) {
      if (referencesOnlyDataColumns(predicate)) {
        pushable.add(predicate);
      } else {
        postScanPredicates.add(predicate);
      }
    }

    Predicate[] remainingPredicates = super.pushPredicates(pushable.toArray(new Predicate[0]));

    postScanPredicates.addAll(Arrays.asList(remainingPredicates));
    return postScanPredicates.toArray(new Predicate[0]);
  }

  private boolean referencesOnlyDataColumns(Predicate predicate) {
    Types.StructType data = table().schema().asStruct();
    for (NamedReference ref : predicate.references()) {
      String name = ref.fieldNames()[0];
      if ((caseSensitive() ? data.field(name) : data.caseInsensitiveField(name)) == null) {
        return false;
      }
    }

    return true;
  }

  @Override
  public Scan build() {
    ImmutableMap.Builder<SparkChangelogSnapshotRange, IncrementalChangelogScan> scans =
        ImmutableMap.builder();
    for (SparkChangelogSnapshotRange range : ranges) {
      scans.put(range, buildIcebergScan(range));
    }

    return new SparkChangelogScan(
        changelog, scans.buildOrThrow(), readConf(), readSchema, filters());
  }

  private IncrementalChangelogScan buildIcebergScan(SparkChangelogSnapshotRange range) {
    IncrementalChangelogScan scan =
        table()
            .newIncrementalChangelogScan()
            .caseSensitive(caseSensitive())
            .filter(filter())
            .project(readSchema)
            .metricsReporter(metricsReporter());

    if (range.startSnapshotIdExclusive() != null) {
      scan = scan.fromSnapshotExclusive(range.startSnapshotIdExclusive());
    }

    if (range.endSnapshotIdInclusive() != null) {
      scan = scan.toSnapshot(range.endSnapshotIdInclusive());
    }

    return configureSplitPlanning(scan);
  }
}
