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

import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;
import org.apache.iceberg.ChangelogUtil;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableSet;
import org.apache.iceberg.spark.SparkReadConf;
import org.apache.iceberg.types.Types;
import org.apache.spark.sql.connector.catalog.MetadataColumn;
import org.apache.spark.sql.connector.catalog.SupportsMetadataColumns;
import org.apache.spark.sql.connector.catalog.SupportsRead;
import org.apache.spark.sql.connector.catalog.TableCapability;
import org.apache.spark.sql.connector.read.ScanBuilder;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.sql.util.CaseInsensitiveStringMap;

public class SparkChangelogTable extends SparkChangelogBase
    implements org.apache.spark.sql.connector.catalog.Table, SupportsRead, SupportsMetadataColumns {

  public static final String TABLE_NAME = NAME;

  private static final Set<TableCapability> CAPABILITIES =
      ImmutableSet.of(TableCapability.BATCH_READ);

  private final Schema schema;
  private final Set<Integer> groupingSourceIds;

  public SparkChangelogTable(Table table) {
    this(table, ChangelogUtil.changelogSchema(table.schema()), Set.of());
  }

  private SparkChangelogTable(Table table, Schema schema, Set<Integer> groupingSourceIds) {
    super(table);
    this.schema = schema;
    this.groupingSourceIds = groupingSourceIds;
  }

  /**
   * Returns a copy grouped by the comparison columns, or {@code null} if grouping is disabled or no
   * partition spec uses a comparison column.
   */
  public SparkChangelogTable copyForChangelogView(Set<String> columns) {
    SparkReadConf readConf = new SparkReadConf(spark(), table());
    if (!readConf.preserveDataGrouping()) {
      return null;
    }

    Set<Integer> sourceIds =
        table().specs().values().stream()
            .flatMap(spec -> spec.fields().stream())
            .filter(field -> !field.transform().isVoid())
            .map(field -> schema.asStruct().field(field.sourceId()))
            .filter(Objects::nonNull)
            .filter(field -> field.type().isPrimitiveType() && columns.contains(field.name()))
            .map(Types.NestedField::fieldId)
            .collect(Collectors.toUnmodifiableSet());
    return sourceIds.isEmpty() ? null : new SparkChangelogTable(table(), schema, sourceIds);
  }

  @Override
  Schema changelogSchema() {
    return schema;
  }

  @Override
  public StructType schema() {
    return sparkSchema();
  }

  @Override
  public Set<TableCapability> capabilities() {
    return CAPABILITIES;
  }

  @Override
  public ScanBuilder newScanBuilder(CaseInsensitiveStringMap options) {
    return new SparkChangelogScanBuilder(spark(), table(), schema, options, groupingSourceIds);
  }

  @Override
  public MetadataColumn[] metadataColumns() {
    return new MetadataColumn[] {
      SparkMetadataColumns.SPEC_ID,
      SparkMetadataColumns.partition(table()),
      SparkMetadataColumns.FILE_PATH,
      SparkMetadataColumns.ROW_POSITION,
      SparkMetadataColumns.IS_DELETED,
    };
  }
}
