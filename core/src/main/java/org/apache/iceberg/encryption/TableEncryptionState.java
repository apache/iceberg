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

import java.util.List;
import java.util.Map;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;

/**
 * Encryption of a catalog table: the {@link EncryptionManager} and {@link FileIO} for its table key
 * ID and encryption keys.
 *
 * <p>Each table operations instance of a catalog owns one. For a table that the catalog has an
 * entry for, the table key ID and data key length must come from the catalog, through {@link
 * #useCatalogKeyId(String, String, List)} or {@link #clearKeyId()}, not from metadata files, which
 * can be tampered with. See "Catalog security requirements" in docs/docs/encryption.md.
 *
 * <p>This class is not thread-safe.
 */
public final class TableEncryptionState {
  private final FileIO io;
  private final KeyManagementClient kmsClient;
  private String tableKeyId = null;
  private int dataKeyLength = 0;
  private List<EncryptedKey> keys = List.of();
  private EncryptionManager encryptionManager = null;
  private EncryptingFileIO encryptingIO = null;

  /**
   * @param io the table's FileIO, wrapped for encrypted tables; the caller manages its lifecycle
   * @param kmsClient the catalog's key management client, or null if none is configured
   */
  public TableEncryptionState(FileIO io, KeyManagementClient kmsClient) {
    this.io = io;
    this.kmsClient = kmsClient;
  }

  /**
   * Uses the table key ID and data key length that the catalog records for the table.
   *
   * <p>Keeps known encryption keys that the committed keys lack, because open transactions may
   * still need them.
   *
   * @param newTableKeyId the table key ID recorded by the catalog
   * @param newDataKeyLength the data key length recorded by the catalog, or null for the default
   * @param committedKeys the encryption keys of the table metadata that the catalog loaded
   * @throws NumberFormatException if the data key length is not a number
   */
  public void useCatalogKeyId(
      String newTableKeyId, String newDataKeyLength, List<EncryptedKey> committedKeys) {
    Preconditions.checkArgument(newTableKeyId != null, "Invalid table key ID: null");
    // set before parsing the length, so that a failed update can't leave the table unencrypted
    this.tableKeyId = newTableKeyId;
    this.dataKeyLength =
        newDataKeyLength != null
            ? Integer.parseInt(newDataKeyLength)
            : TableProperties.ENCRYPTION_DEK_LENGTH_DEFAULT;

    // after an earlier call discarded the manager, its keys are only in this.keys
    Iterable<EncryptedKey> knownKeys =
        encryptionManager != null
            ? EncryptionUtil.encryptionKeys(encryptionManager).values()
            : keys;
    Map<String, EncryptedKey> keysById = Maps.newLinkedHashMap();
    committedKeys.forEach(key -> keysById.put(key.keyId(), key));
    knownKeys.forEach(key -> keysById.putIfAbsent(key.keyId(), key));
    this.keys = List.copyOf(keysById.values());

    this.encryptionManager = null;
    this.encryptingIO = null;
  }

  /** Records that the catalog has no table key ID for the table, so its files are not encrypted. */
  public void clearKeyId() {
    this.tableKeyId = null;
    this.encryptionManager = null;
    this.encryptingIO = null;
  }

  /**
   * Uses the table key ID and data key length of a new table, each only if not already set.
   *
   * <p>Only for a table that the catalog has no entry for, such as a table being created.
   *
   * @param newTableKeyId the table key ID of the new table, or null if it is not encrypted
   * @param newDataKeyLength the data key length of the new table, or null for the default
   * @throws NumberFormatException if the data key length is used and is not a number
   */
  public void useNewTableKeyId(String newTableKeyId, String newDataKeyLength) {
    if (tableKeyId == null) {
      this.tableKeyId = newTableKeyId;
    }

    if (tableKeyId != null && dataKeyLength <= 0) {
      this.dataKeyLength =
          newDataKeyLength != null
              ? Integer.parseInt(newDataKeyLength)
              : TableProperties.ENCRYPTION_DEK_LENGTH_DEFAULT;
    }
  }

  /** Returns the table key ID, or null if the table is not encrypted. */
  public String tableKeyId() {
    return tableKeyId;
  }

  /**
   * Returns the table's encryption manager, or a plaintext manager if it is not encrypted.
   *
   * @throws IllegalArgumentException if the table is encrypted and no key management client is set
   */
  public EncryptionManager encryption() {
    if (tableKeyId == null) {
      return PlaintextEncryptionManager.instance();
    }

    if (encryptionManager == null) {
      Preconditions.checkArgument(
          kmsClient != null,
          "Cannot create encryption manager without a key management client. Consider setting the '%s' or '%s' catalog property",
          CatalogProperties.ENCRYPTION_KMS_TYPE,
          CatalogProperties.ENCRYPTION_KMS_IMPL);

      this.encryptionManager =
          EncryptionUtil.createEncryptionManager(
              keys,
              ImmutableMap.of(
                  TableProperties.ENCRYPTION_TABLE_KEY,
                  tableKeyId,
                  TableProperties.ENCRYPTION_DEK_LENGTH,
                  String.valueOf(dataKeyLength)),
              kmsClient);
    }

    return encryptionManager;
  }

  /**
   * Returns the table's FileIO, wrapped to encrypt and decrypt files if the table is encrypted.
   *
   * @throws IllegalArgumentException if the table is encrypted and no key management client is set
   */
  public FileIO io() {
    if (tableKeyId == null) {
      return io;
    }

    if (encryptingIO == null) {
      this.encryptingIO = EncryptingFileIO.combine(io, encryption());
    }

    return encryptingIO;
  }
}
