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
    TableEncryptionState tableEncryption = new TableEncryptionState(() -> io, kmsClient);

    assertThat(tableEncryption.io()).isSameAs(io);
    assertThat(tableEncryption.encryption()).isSameAs(PlaintextEncryptionManager.instance());
  }

  @Test
  void fileIOIsCreatedOnFirstUse() {
    TableEncryptionState tableEncryption =
        new TableEncryptionState(
            () -> {
              throw new IllegalStateException("FileIO not available yet");
            },
            kmsClient);
    tableEncryption.useNewTableKeyId(UnitestKMS.MASTER_KEY_NAME1, null);
    tableEncryption.encryption();

    assertThatThrownBy(tableEncryption::io)
        .isInstanceOf(IllegalStateException.class)
        .hasMessage("FileIO not available yet");
  }

  @Test
  void keepsKeysOfOpenTransactionsAcrossRepeatedUpdates() {
    TableEncryptionState tableEncryption = new TableEncryptionState(() -> io, kmsClient);
    tableEncryption.useCatalogKeyId(UnitestKMS.MASTER_KEY_NAME1, null, List.of());
    String uncommittedKeyId =
        EncryptionTestHelpers.keyEncryptionKeyID(tableEncryption.encryption());

    // the second update runs before the manager is created again
    tableEncryption.useCatalogKeyId(UnitestKMS.MASTER_KEY_NAME1, null, List.of());
    tableEncryption.useCatalogKeyId(UnitestKMS.MASTER_KEY_NAME1, null, List.of());

    assertThat(EncryptionUtil.encryptionKeys(tableEncryption.encryption()))
        .containsKey(uncommittedKeyId);
  }

  @Test
  void fileIOUsesCommittedKeysOfLatestUpdate() {
    TableEncryptionState tableEncryption = new TableEncryptionState(() -> io, kmsClient);
    tableEncryption.useCatalogKeyId(UnitestKMS.MASTER_KEY_NAME1, null, List.of());
    FileIO before = tableEncryption.io();
    EncryptionManager writer = EncryptionTestHelpers.createEncryptionManager();
    EncryptedKey committedKey =
        EncryptionUtil.encryptionKeys(writer).get(EncryptionTestHelpers.keyEncryptionKeyID(writer));

    tableEncryption.useCatalogKeyId(UnitestKMS.MASTER_KEY_NAME1, null, List.of(committedKey));

    assertThat(tableEncryption.io()).isNotSameAs(before);
    EncryptionManager manager = ((EncryptingFileIO) tableEncryption.io()).encryptionManager();
    assertThat(EncryptionUtil.encryptionKeys(manager)).containsKey(committedKey.keyId());
  }

  @Test
  void usesCatalogDataKeyLength() {
    TableEncryptionState tableEncryption = new TableEncryptionState(() -> io, kmsClient);

    tableEncryption.useCatalogKeyId(UnitestKMS.MASTER_KEY_NAME1, "32", List.of());

    assertThat(dataKeyLengthOfNewFile(tableEncryption)).isEqualTo(32);
  }

  @Test
  void newTableUsesItsKeyIdAndDataKeyLength() {
    TableEncryptionState tableEncryption = new TableEncryptionState(() -> io, kmsClient);

    tableEncryption.useNewTableKeyId(UnitestKMS.MASTER_KEY_NAME1, "32");

    assertThat(tableEncryption.tableKeyId()).isEqualTo(UnitestKMS.MASTER_KEY_NAME1);
    assertThat(dataKeyLengthOfNewFile(tableEncryption)).isEqualTo(32);
  }

  @Test
  void invalidCatalogDataKeyLengthDoesNotFallBackToPlaintext() {
    TableEncryptionState tableEncryption = new TableEncryptionState(() -> io, kmsClient);

    assertThatThrownBy(
            () ->
                tableEncryption.useCatalogKeyId(UnitestKMS.MASTER_KEY_NAME1, "sixteen", List.of()))
        .isInstanceOf(NumberFormatException.class)
        .hasMessageContaining("sixteen");
    assertThat(tableEncryption.tableKeyId()).isEqualTo(UnitestKMS.MASTER_KEY_NAME1);
    assertThatThrownBy(tableEncryption::io)
        .isInstanceOf(IllegalStateException.class)
        .hasMessageStartingWith("Invalid data key length");
  }

  @Test
  void catalogEntryWithoutKeyIdUsesPlainFileIO() {
    TableEncryptionState tableEncryption = new TableEncryptionState(() -> io, kmsClient);
    tableEncryption.useCatalogKeyId(UnitestKMS.MASTER_KEY_NAME1, null, List.of());
    assertThat(tableEncryption.io()).isInstanceOf(EncryptingFileIO.class);

    tableEncryption.useCatalogKeyId(null, null, List.of());

    assertThat(tableEncryption.tableKeyId()).isNull();
    assertThat(tableEncryption.dataKeyLength()).isZero();
    assertThat(tableEncryption.io()).isSameAs(io);
  }

  @Test
  void newTableKeyIdIsIgnoredForUnencryptedCatalogEntry() {
    TableEncryptionState tableEncryption = new TableEncryptionState(() -> io, kmsClient);
    tableEncryption.useCatalogKeyId(null, null, List.of());

    tableEncryption.useNewTableKeyId(UnitestKMS.MASTER_KEY_NAME1, null);

    assertThat(tableEncryption.tableKeyId()).isNull();
    assertThat(tableEncryption.io()).isSameAs(io);
  }

  @Test
  void newTableKeyIdDoesNotReplaceCatalogKeyId() {
    TableEncryptionState tableEncryption = new TableEncryptionState(() -> io, kmsClient);
    tableEncryption.useCatalogKeyId(UnitestKMS.MASTER_KEY_NAME1, "32", List.of());

    tableEncryption.useNewTableKeyId(UnitestKMS.MASTER_KEY_NAME2, "16");

    assertThat(tableEncryption.tableKeyId()).isEqualTo(UnitestKMS.MASTER_KEY_NAME1);
    assertThat(tableEncryption.dataKeyLength()).isEqualTo(32);
  }

  @Test
  void encryptedTableRequiresKmsClient() {
    TableEncryptionState tableEncryption = new TableEncryptionState(() -> io, null);
    tableEncryption.useNewTableKeyId(UnitestKMS.MASTER_KEY_NAME1, null);

    assertThatThrownBy(tableEncryption::io)
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage(
            "Cannot create encryption manager without a key management client. Consider setting the 'encryption.kms-type' or 'encryption.kms-impl' catalog property");
  }

  private int dataKeyLengthOfNewFile(TableEncryptionState tableEncryption) {
    EncryptedOutputFile file = tableEncryption.encryption().encrypt(io.newOutputFile("file"));
    return ((NativeEncryptionKeyMetadata) file.keyMetadata()).encryptionKey().remaining();
  }
}
