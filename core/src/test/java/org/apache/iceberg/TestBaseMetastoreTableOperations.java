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
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.ByteBuffer;
import org.apache.iceberg.BaseMetastoreOperations.CommitStatus;
import org.apache.iceberg.encryption.BaseEncryptedKey;
import org.apache.iceberg.encryption.EncryptedKey;
import org.apache.iceberg.exceptions.ValidationException;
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

    private TableMetadata commitMetadata;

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

    @Override
    protected void doCommit(TableMetadata base, TableMetadata metadata) {
      this.commitMetadata = metadata;
    }
  }

  @Test
  void commitPrunesKeyNotReferenceBySnapshots() {
    NeverPersistedTableOperations ops = new NeverPersistedTableOperations();
    TableMetadata metadata =
        encryptionMetadataWithSnapshots()
            .addEncryptionKey(encryptedKey("file-key", "parent-key"))
            .addEncryptionKey(encryptedKey("parent-key", "table-key"))
            .addEncryptionKey(encryptedKey("unused-key", "missing-parent"))
            .build();

    ops.commit(null, metadata);

    assertThat(ops.commitMetadata.encryptionKeys())
        .extracting(EncryptedKey::keyId)
        .containsExactly("file-key", "parent-key");
  }

  @Test
  void commitRejectMissingSnapshotKeyBeforeWritingMetadata() {
    NeverPersistedTableOperations ops = new NeverPersistedTableOperations();
    TableMetadata metadata = encryptionMetadataWithSnapshots().build();
    assertThatThrownBy(() -> ops.commit(null, metadata))
        .isInstanceOf(ValidationException.class)
        .hasMessageContaining("snapshot 1 references missing key file-key");
    assertThat(ops.commitMetadata).isNull();
  }

  @Test
  void commitRejectsMissingParentOfReferencedKey() {
    NeverPersistedTableOperations ops = new NeverPersistedTableOperations();
    TableMetadata metadata =
        encryptionMetadataWithSnapshots()
            .addEncryptionKey(encryptedKey("file-key", "missing-parent"))
            .build();

    assertThatThrownBy(() -> ops.commit(null, metadata))
        .isInstanceOf(ValidationException.class)
        .hasMessageContaining("key file-key references missing parent key missing-parent");
    assertThat(ops.commitMetadata).isNull();
  }

  private static TableMetadata.Builder encryptionMetadataWithSnapshots() {

    return TableMetadata.buildFrom(METADATA)
        .upgradeFormatVersion(3)
        .setProperties(ImmutableMap.of(TableProperties.ENCRYPTION_TABLE_KEY, "table-key"))
        .addSnapshot(
            new BaseSnapshot(
                1L,
                1L,
                null,
                METADATA.lastUpdatedMillis(),
                DataOperations.APPEND,
                ImmutableMap.of(),
                METADATA.currentSchemaId(),
                TABLE_LOCATION + "manifest-list.avro",
                null,
                0L,
                1L,
                "file-key"));
  }

  private static EncryptedKey encryptedKey(String keyId, String parentId) {
    return new BaseEncryptedKey(keyId, ByteBuffer.allocate(1), parentId, ImmutableMap.of());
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
}
