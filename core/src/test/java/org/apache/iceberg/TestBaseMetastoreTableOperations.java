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
package org.apache.iceberg;

import static org.assertj.core.api.Assertions.assertThat;

import org.apache.iceberg.BaseMetastoreOperations.CommitStatus;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;

class TestBaseMetastoreTableOperations {

  private static final String TABLE_LOCATION = "file:/tmp/db/never_persisted";
  private static final String METADATA_LOCATION =
      TABLE_LOCATION + "/metadata/00000-uuid.metadata.json";

  private static final TableMetadata METADATA =
      TableMetadata.newTableMetadata(
          new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get())),
          PartitionSpec.unpartitioned(),
          TABLE_LOCATION,
          ImmutableMap.of(
              TableProperties.COMMIT_NUM_STATUS_CHECKS, "1",
              TableProperties.COMMIT_STATUS_CHECKS_MIN_WAIT_MS, "1",
              TableProperties.COMMIT_STATUS_CHECKS_MAX_WAIT_MS, "10",
              TableProperties.COMMIT_STATUS_CHECKS_TOTAL_WAIT_MS, "100"));

  /** Table operations for a table that was never persisted, so refresh yields null metadata. */
  private static class NeverPersistedTableOperations extends BaseMetastoreTableOperations {

    @Override
    protected String tableName() {
      return "db.never_persisted";
    }

    @Override
    public FileIO io() {
      return null;
    }

    @Override
    protected void doRefresh() {
      refreshFromMetadataLocation(null, 1);
    }
  }

  @Test
  void strictStatusCheckIsFailureWhenTableWasNeverPersisted() {
    NeverPersistedTableOperations ops = new NeverPersistedTableOperations();

    assertThat(ops.checkCommitStatusStrict(METADATA_LOCATION, METADATA))
        .isEqualTo(CommitStatus.FAILURE);
  }

  @Test
  void statusCheckIsUnknownWhenTableWasNeverPersisted() {
    NeverPersistedTableOperations ops = new NeverPersistedTableOperations();

    assertThat(ops.checkCommitStatus(METADATA_LOCATION, METADATA)).isEqualTo(CommitStatus.UNKNOWN);
  }

  @Test
  void strictStatusCheckIsUnknownWhenBaseLeftMetadataLog() {
    TableMetadata base = commit(rootKeepingTwoPreviousFiles(), "v1");
    TableMetadata ours = update(base);
    TableMetadata current = commit(commit(commit(atLocation(ours, "ours"), "v2"), "v3"), "v4");

    assertThat(new CommittedTableOperations(current).checkCommitStatusStrict("ours", ours))
        .isEqualTo(CommitStatus.UNKNOWN);
  }

  @Test
  void strictStatusCheckIsFailureWhenBaseIsInMetadataLog() {
    TableMetadata base = commit(rootKeepingTwoPreviousFiles(), "v1");
    TableMetadata ours = update(base);
    TableMetadata current = commit(commit(base, "v2"), "v3");

    assertThat(new CommittedTableOperations(current).checkCommitStatusStrict("ours", ours))
        .isEqualTo(CommitStatus.FAILURE);
  }

  private static TableMetadata rootKeepingTwoPreviousFiles() {
    return atLocation(
        TableMetadata.buildFrom(METADATA)
            .setProperties(ImmutableMap.of(TableProperties.METADATA_PREVIOUS_VERSIONS_MAX, "2"))
            .build(),
        "v0");
  }

  private static TableMetadata update(TableMetadata base) {
    return TableMetadata.buildFrom(base)
        .setProperties(ImmutableMap.of("built-on", base.metadataFileLocation()))
        .build();
  }

  private static TableMetadata commit(TableMetadata base, String location) {
    return atLocation(update(base), location);
  }

  private static TableMetadata atLocation(TableMetadata metadata, String location) {
    return TableMetadata.buildFrom(metadata)
        .discardChanges()
        .withMetadataLocation(location)
        .build();
  }

  private static class CommittedTableOperations extends BaseMetastoreTableOperations {
    private final TableMetadata committed;

    private CommittedTableOperations(TableMetadata committed) {
      this.committed = committed;
    }

    @Override
    protected String tableName() {
      return "db.tbl";
    }

    @Override
    public FileIO io() {
      return null;
    }

    @Override
    protected void doRefresh() {
      refreshFromMetadataLocation(committed.metadataFileLocation(), null, 1, location -> committed);
    }
  }
}
