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
package org.apache.iceberg.hive;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.Map;
import java.util.Set;
import org.apache.hadoop.hive.common.StatsSetupConst;
import org.apache.hadoop.hive.metastore.api.Table;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SnapshotSummary;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.junit.jupiter.api.Test;

class TestHMSTablePropertyHelper {

  @Test
  void totalSizeRemovedWhenSnapshotSummaryHasNoTotal() {
    Snapshot snapshot = mock(Snapshot.class);
    when(snapshot.summary())
        .thenReturn(
            ImmutableMap.of(
                SnapshotSummary.TOTAL_DATA_FILES_PROP, "3",
                SnapshotSummary.TOTAL_RECORDS_PROP, "4"));
    TableMetadata metadata = mock(TableMetadata.class);
    when(metadata.currentSnapshot()).thenReturn(snapshot);

    Map<String, String> parameters = Maps.newHashMap();
    parameters.put(StatsSetupConst.NUM_FILES, "1");
    parameters.put(StatsSetupConst.ROW_COUNT, "2");
    parameters.put(StatsSetupConst.TOTAL_SIZE, "100");
    Table hmsTable = new Table();
    hmsTable.setParameters(parameters);

    HMSTablePropertyHelper.updateHmsTableForIcebergTable(
        "metadata-location", hmsTable, metadata, Set.of(), false, 0, null);

    assertThat(hmsTable.getParameters())
        .containsEntry(StatsSetupConst.NUM_FILES, "3")
        .containsEntry(StatsSetupConst.ROW_COUNT, "4")
        .doesNotContainKey(StatsSetupConst.TOTAL_SIZE);
  }
}
