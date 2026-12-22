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
package org.apache.iceberg.spark.actions;

import static org.apache.iceberg.MetadataTableType.POSITION_DELETES;
import static org.apache.spark.sql.functions.broadcast;
import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.lit;

import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.stream.IntStream;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileContent;
import org.apache.iceberg.MetadataTableType;
import org.apache.iceberg.MetadataTableUtils;
import org.apache.iceberg.PositionDeletesScanTask;
import org.apache.iceberg.PositionDeletesTable;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.Table;
import org.apache.iceberg.actions.RewritePositionDeleteFiles;
import org.apache.iceberg.actions.RewritePositionDeletesGroup;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.spark.PositionDeletesRewriteCoordinator;
import org.apache.iceberg.spark.ScanTaskSetManager;
import org.apache.iceberg.spark.SparkReadOptions;
import org.apache.iceberg.spark.SparkTableCache;
import org.apache.iceberg.spark.SparkTableUtil;
import org.apache.iceberg.spark.SparkValueConverter;
import org.apache.iceberg.spark.SparkWriteOptions;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.internal.SQLConf;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;

class SparkRewritePositionDeleteRunner
    extends SparkRewriteRunner<
        RewritePositionDeleteFiles.FileGroupInfo,
        PositionDeletesScanTask,
        DeleteFile,
        RewritePositionDeletesGroup> {

  private final SparkTableCache tableCache = SparkTableCache.get();
  private final ScanTaskSetManager taskSetManager = ScanTaskSetManager.get();
  private final PositionDeletesRewriteCoordinator coordinator =
      PositionDeletesRewriteCoordinator.get();

  SparkRewritePositionDeleteRunner(SparkSession spark, Table table) {
    // Disable Adaptive Query Execution as this may change the output partitioning of our write
    super(((org.apache.spark.sql.classic.SparkSession) spark).cloneSession(), table);
    this.spark().conf().set(SQLConf.ADAPTIVE_EXECUTION_ENABLED().key(), false);
  }

  @Override
  public String description() {
    return "BIN-PACK";
  }

  @Override
  public Set<DeleteFile> rewrite(RewritePositionDeletesGroup group) {
    String groupId = UUID.randomUUID().toString();
    Table deletesTable = MetadataTableUtils.createMetadataTableInstance(table(), POSITION_DELETES);
    try {
      tableCache.add(groupId, deletesTable);
      taskSetManager.stageTasks(deletesTable, groupId, group.fileScanTasks());

      doRewrite(groupId, group);

      return coordinator.fetchNewFiles(deletesTable, groupId);
    } finally {
      tableCache.remove(groupId);
      taskSetManager.removeTasks(deletesTable, groupId);
      coordinator.clearRewrite(deletesTable, groupId);
    }
  }

  protected void doRewrite(String groupId, RewritePositionDeletesGroup group) {
    // all position deletes are of the same partition, because they are in same file group
    Preconditions.checkArgument(!group.rewrittenDeleteFiles().isEmpty(), "Empty group");
    DeleteFile deleteFile = group.rewrittenDeleteFiles().iterator().next();
    Types.StructType partitionType = table().specs().get(deleteFile.specId()).partitionType();
    StructLike partition = deleteFile.partition();

    // read the deletes packing them into splits of the required size
    Dataset<Row> posDeletes =
        spark()
            .read()
            .format("iceberg")
            .option(SparkReadOptions.SCAN_TASK_SET_ID, groupId)
            .option(SparkReadOptions.SPLIT_SIZE, group.inputSplitSize())
            .option(SparkReadOptions.FILE_OPEN_COST, "0")
            .load(groupId);

    // keep only valid position deletes targeting live data files with data_sequence_number <=
    // delete_file_seq_num so that promoting rewritten deletes to maxRewrittenDataSequenceNumber
    // cannot resurrect inapplicable deletes for re-added data files
    StructType seqSchema =
        DataTypes.createStructType(
            new StructField[] {
              DataTypes.createStructField("_delete_file_path", DataTypes.StringType, false),
              DataTypes.createStructField("_delete_seq_num", DataTypes.LongType, false)
            });
    List<Row> seqRows =
        group.rewrittenDeleteFiles().stream()
            .map(f -> RowFactory.create(f.location(), f.dataSequenceNumber()))
            .toList();
    Dataset<Row> deleteSeqs = spark().createDataFrame(seqRows, seqSchema);
    Dataset<Row> withSeq =
        posDeletes.join(
            broadcast(deleteSeqs),
            posDeletes
                .col(PositionDeletesTable.DELETE_FILE_PATH)
                .equalTo(deleteSeqs.col("_delete_file_path")),
            "inner");

    Dataset<Row> dataFiles = dataFiles(partitionType, partition);
    Column joinCond =
        withSeq
            .col("file_path")
            .equalTo(dataFiles.col("file_path"))
            .and(withSeq.col("_delete_seq_num").geq(dataFiles.col("data_sequence_number")));
    Column[] outputColumns =
        Arrays.stream(posDeletes.columns()).map(withSeq::col).toArray(Column[]::new);
    Dataset<Row> validDeletes = withSeq.join(dataFiles, joinCond, "leftsemi").select(outputColumns);

    // write the packed deletes into new files where each split becomes a new file
    validDeletes
        .sortWithinPartitions("file_path", "pos")
        .write()
        .format("iceberg")
        .option(SparkWriteOptions.REWRITTEN_FILE_SCAN_TASK_SET_ID, groupId)
        .option(SparkWriteOptions.TARGET_DELETE_FILE_SIZE_BYTES, group.maxOutputFileSize())
        .mode("append")
        .save(groupId);
  }

  /** Returns live data file paths and data sequence numbers of specified partition */
  private Dataset<Row> dataFiles(Types.StructType partitionType, StructLike partition) {
    List<Types.NestedField> fields = partitionType.fields();
    Optional<Column> partitionCond =
        IntStream.range(0, fields.size())
            .mapToObj(
                i -> {
                  Type type = fields.get(i).type();
                  Object value = partition.get(i, type.typeId().javaClass());
                  Object convertedValue = SparkValueConverter.convertToSpark(type, value);
                  Column col = col("data_file.partition.`" + fields.get(i).name() + "`");
                  return col.eqNullSafe(lit(convertedValue));
                })
            .reduce(Column::and);
    Column liveDataCondition =
        col("status").notEqual(2).and(col("data_file.content").equalTo(FileContent.DATA.id()));
    Column filter = partitionCond.map(liveDataCondition::and).orElse(liveDataCondition);
    return SparkTableUtil.loadMetadataTable(spark(), table(), MetadataTableType.ENTRIES)
        .filter(filter)
        .select(
            col("data_file.file_path").as("file_path"),
            col("sequence_number").as("data_sequence_number"));
  }
}
