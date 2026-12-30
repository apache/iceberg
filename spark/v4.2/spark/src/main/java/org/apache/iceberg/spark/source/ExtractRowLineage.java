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
import java.util.function.Function;
import org.apache.iceberg.MetadataColumns;
import org.apache.iceberg.Schema;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.spark.SparkSchemaUtil;
import org.apache.iceberg.types.Types;
import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.catalyst.ProjectingInternalRow;
import org.apache.spark.sql.catalyst.expressions.GenericInternalRow;
import org.apache.spark.sql.types.StructType;
import scala.collection.JavaConverters;

class ExtractRowLineage implements Function<InternalRow, InternalRow> {
  private static final List<Types.NestedField> ROW_LINEAGE_COLUMNS =
      List.of(
          MetadataColumns.ROW_ID,
          MetadataColumns.LAST_UPDATED_SEQUENCE_NUMBER,
          MetadataColumns.LAST_UPDATED_TIMESTAMP);

  private final boolean rowLineageRequired;
  private final StructType rowLineageSchema;
  private final InternalRow emptyLineageRow;

  private ProjectingInternalRow cachedRowLineageProjection;

  ExtractRowLineage(Schema writeSchema) {
    Preconditions.checkArgument(writeSchema != null, "Write schema cannot be null");
    List<Types.NestedField> lineageColumns = Lists.newArrayList();
    for (Types.NestedField column : ROW_LINEAGE_COLUMNS) {
      if (writeSchema.findField(column.fieldId()) != null) {
        lineageColumns.add(column);
      }
    }

    this.rowLineageRequired = !lineageColumns.isEmpty();
    this.rowLineageSchema = SparkSchemaUtil.convert(new Schema(lineageColumns));
    this.emptyLineageRow = new GenericInternalRow(rowLineageSchema.size());
  }

  @Override
  public InternalRow apply(InternalRow meta) {
    // If row lineage is not required on write return a null row
    if (!rowLineageRequired) {
      return null;
    }

    // If metadata row is null but the write schema requires lineage, return an empty lineage row
    if (meta == null) {
      return emptyLineageRow;
    }

    ProjectingInternalRow metaProj = (ProjectingInternalRow) meta;
    // Use cached ordinals if they exist
    if (cachedRowLineageProjection == null) {
      this.cachedRowLineageProjection = rowLineageProjection(metaProj);
    }

    cachedRowLineageProjection.project(metaProj);
    return cachedRowLineageProjection;
  }

  private ProjectingInternalRow rowLineageProjection(ProjectingInternalRow metadataRow) {
    List<String> metadataFieldNames = List.of(metadataRow.schema().fieldNames());
    List<Object> rowLineageProjectionOrdinals = Lists.newArrayList();
    for (String fieldName : rowLineageSchema.fieldNames()) {
      int ordinal = metadataFieldNames.indexOf(fieldName);
      Preconditions.checkArgument(ordinal >= 0, "Expected to find %s in metadata row", fieldName);
      rowLineageProjectionOrdinals.add(ordinal);
    }

    return new ProjectingInternalRow(
        rowLineageSchema, JavaConverters.asScala(rowLineageProjectionOrdinals).toIndexedSeq());
  }
}
