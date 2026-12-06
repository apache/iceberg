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
package org.apache.iceberg.encryption;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.ByteBuffer;
import java.util.List;
import java.util.Map;
import org.apache.iceberg.inmemory.InMemoryFileIO;
import org.apache.iceberg.io.FileIO;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class TestTableEncryptionState {
  private final FileIO io = new InMemoryFileIO();
  private KeyManagementClient kmsClient;

  @BeforeEach
  void before() {
    this.kmsClient = new UnitestKMS();
    kmsClient.initialize(Map.of());
  }

  @Test
  void unencryptedTableUsesPlainFileIO() {
    TableEncryptionState encryption = new TableEncryptionState(io, kmsClient);

    assertThat(encryption.io()).isSameAs(io);
    assertThat(encryption.encryption()).isSameAs(PlaintextEncryptionManager.instance());
  }

  @Test
  void keepsKeysOfOpenTransactionsAcrossRepeatedUpdates() {
    TableEncryptionState encryption = new TableEncryptionState(io, kmsClient);
    encryption.useCatalogKeyId(UnitestKMS.MASTER_KEY_NAME1, null, List.of());
    String transactionKeyId = EncryptionTestHelpers.keyEncryptionKeyID(encryption.encryption());

    // the second update runs before the manager is created again
    encryption.useCatalogKeyId(UnitestKMS.MASTER_KEY_NAME1, null, List.of());
    encryption.useCatalogKeyId(UnitestKMS.MASTER_KEY_NAME1, null, List.of());

    assertThat(EncryptionUtil.encryptionKeys(encryption.encryption()))
        .containsKey(transactionKeyId);
  }

  @Test
  void fileIOUsesCommittedKeysOfLatestUpdate() {
    TableEncryptionState encryption = new TableEncryptionState(io, kmsClient);
    encryption.useCatalogKeyId(UnitestKMS.MASTER_KEY_NAME1, null, List.of());
    assertThat(encryption.io()).isInstanceOf(EncryptingFileIO.class);
    EncryptedKey committedKey =
        new BaseEncryptedKey(
            "committed-key", ByteBuffer.wrap(new byte[16]), UnitestKMS.MASTER_KEY_NAME1, Map.of());

    encryption.useCatalogKeyId(UnitestKMS.MASTER_KEY_NAME1, null, List.of(committedKey));

    EncryptionManager manager = ((EncryptingFileIO) encryption.io()).encryptionManager();
    assertThat(EncryptionUtil.encryptionKeys(manager)).containsKey("committed-key");
  }

  @Test
  void invalidCatalogDataKeyLengthDoesNotFallBackToPlaintext() {
    TableEncryptionState encryption = new TableEncryptionState(io, kmsClient);

    assertThatThrownBy(
            () -> encryption.useCatalogKeyId(UnitestKMS.MASTER_KEY_NAME1, "sixteen", List.of()))
        .isInstanceOf(NumberFormatException.class)
        .hasMessage("For input string: \"sixteen\"");
    assertThatThrownBy(encryption::io)
        .isInstanceOf(IllegalStateException.class)
        .hasMessageStartingWith("Invalid data key length");
  }

  @Test
  void clearKeyIdUsesPlainFileIO() {
    TableEncryptionState encryption = new TableEncryptionState(io, kmsClient);
    encryption.useCatalogKeyId(UnitestKMS.MASTER_KEY_NAME1, null, List.of());
    assertThat(encryption.io()).isInstanceOf(EncryptingFileIO.class);

    encryption.clearKeyId();

    assertThat(encryption.tableKeyId()).isNull();
    assertThat(encryption.io()).isSameAs(io);
  }

  @Test
  void newTableKeyIdDoesNotReplaceCatalogKeyId() {
    TableEncryptionState encryption = new TableEncryptionState(io, kmsClient);
    encryption.useCatalogKeyId(UnitestKMS.MASTER_KEY_NAME1, null, List.of());

    encryption.useNewTableKeyId(UnitestKMS.MASTER_KEY_NAME2, null);

    assertThat(encryption.tableKeyId()).isEqualTo(UnitestKMS.MASTER_KEY_NAME1);
  }

  @Test
  void encryptedTableRequiresKmsClient() {
    TableEncryptionState encryption = new TableEncryptionState(io, null);
    encryption.useNewTableKeyId(UnitestKMS.MASTER_KEY_NAME1, null);

    assertThatThrownBy(encryption::io)
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage(
            "Cannot create encryption manager without a key management client. Consider setting the 'encryption.kms-type' or 'encryption.kms-impl' catalog property");
  }
}
