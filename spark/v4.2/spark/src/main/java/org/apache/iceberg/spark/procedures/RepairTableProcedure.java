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
package org.apache.iceberg.spark.procedures;

import java.util.Iterator;
import java.util.function.Function;
import org.apache.iceberg.Table;
import org.apache.iceberg.actions.RepairTable;
import org.apache.iceberg.relocated.com.google.common.collect.Iterables;
import org.apache.iceberg.spark.actions.RepairTableSparkAction;
import org.apache.iceberg.spark.procedures.SparkProcedures.ProcedureBuilder;
import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.connector.catalog.Identifier;
import org.apache.spark.sql.connector.catalog.TableCatalog;
import org.apache.spark.sql.connector.catalog.procedures.BoundProcedure;
import org.apache.spark.sql.connector.catalog.procedures.ProcedureParameter;
import org.apache.spark.sql.connector.read.Scan;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.Metadata;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;

class RepairTableProcedure extends BaseProcedure {

  static final String NAME = "repair_table";

  private static final ProcedureParameter TABLE_PARAM =
      requiredInParameter("table", DataTypes.StringType);
  private static final ProcedureParameter DRY_RUN_PARAM =
      optionalInParameter("dry_run", DataTypes.BooleanType);
  private static final ProcedureParameter REPAIR_COLUMN_METRICS_PARAM =
      optionalInParameter("repair_column_metrics", DataTypes.BooleanType);

  private static final ProcedureParameter[] PARAMETERS =
      new ProcedureParameter[] {TABLE_PARAM, DRY_RUN_PARAM, REPAIR_COLUMN_METRICS_PARAM};

  private static final StructType OUTPUT_TYPE =
      new StructType(
          new StructField[] {
            new StructField(
                "repaired_manifests_count", DataTypes.IntegerType, false, Metadata.empty()),
            new StructField("repaired_entries_count", DataTypes.LongType, false, Metadata.empty())
          });

  public static ProcedureBuilder builder() {
    return new BaseProcedure.Builder<RepairTableProcedure>() {
      @Override
      protected RepairTableProcedure doBuild() {
        return new RepairTableProcedure(tableCatalog());
      }
    };
  }

  private RepairTableProcedure(TableCatalog tableCatalog) {
    super(tableCatalog);
  }

  @Override
  public BoundProcedure bind(StructType inputType) {
    return this;
  }

  @Override
  public ProcedureParameter[] parameters() {
    return PARAMETERS;
  }

  @Override
  public Iterator<Scan> call(InternalRow args) {
    ProcedureInput input = new ProcedureInput(spark(), tableCatalog(), PARAMETERS, args);
    Identifier tableIdent = input.ident(TABLE_PARAM);
    boolean dryRun = input.asBoolean(DRY_RUN_PARAM, false);
    Boolean repairColumnMetrics = input.asBoolean(REPAIR_COLUMN_METRICS_PARAM, null);

    Function<Table, Iterator<Scan>> repair =
        table -> {
          // bad metrics usually come from another engine, and a cached table can miss its commits
          table.refresh();
          RepairTableSparkAction action = actions().repairTable(table).repairFileMetrics();

          if (dryRun) {
            action.dryRun();
          }

          if (repairColumnMetrics != null) {
            action.option(
                RepairTableSparkAction.REPAIR_COLUMN_METRICS, repairColumnMetrics.toString());
          }

          RepairTable.Result result = action.execute();

          return asScanIterator(OUTPUT_TYPE, toOutputRow(result));
        };

    return dryRun ? withIcebergTable(tableIdent, repair) : modifyIcebergTable(tableIdent, repair);
  }

  private InternalRow toOutputRow(RepairTable.Result result) {
    return newInternalRow(Iterables.size(result.repairedManifests()), result.repairedEntryCount());
  }

  @Override
  public String name() {
    return NAME;
  }

  @Override
  public String description() {
    return "RepairTableProcedure";
  }
}
