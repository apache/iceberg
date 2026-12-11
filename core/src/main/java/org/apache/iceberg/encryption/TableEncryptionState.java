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
import java.util.function.Supplier;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;

/**
 * Encryption state of a catalog table: its table key ID, data key length and encryption keys, and
 * the {@link EncryptionManager} and {@link FileIO} that use them.
 *
 * <p>Each table operations instance of a catalog owns one. Once the catalog has an entry for the
 * table, the table key ID and data key length come only from that entry, through {@link
 * #useCatalogKeyId(String, String, List)}, not from metadata files, which can be tampered with. See
 * <a href="https://iceberg.apache.org/docs/latest/encryption/#catalog-security-requirements">
 * Catalog security requirements</a>.
 *
 * <p>This class is not thread-safe.
 */
public final class TableEncryptionState {
  private final Supplier<FileIO> io;
  private final KeyManagementClient kmsClient;
  private boolean catalogHasEntry = false;
  private String tableKeyId = null;
  private int dataKeyLength = 0;
  private List<EncryptedKey> keys = List.of();
  private EncryptionManager encryptionManager = null;
  private EncryptingFileIO encryptingIO = null;

  /**
   * @param io supplies the table's FileIO, which {@link #io()} wraps for encrypted tables; called
   *     only when {@link #io()} is, and this class does not close the FileIO
   * @param kmsClient the catalog's key management client, or null if none is configured
   */
  public TableEncryptionState(Supplier<FileIO> io, KeyManagementClient kmsClient) {
    Preconditions.checkArgument(io != null, "Invalid FileIO supplier: null");
    this.io = io;
    this.kmsClient = kmsClient;
  }

  /**
   * Uses the table key ID and data key length that the catalog's entry for the table records.
   *
   * <p>Call this each time the catalog's entry is loaded, including when it has no table key ID.
   * Keeps keys that this object already holds but {@code committedKeys} lacks, because an open
   * transaction may still need them.
   *
   * @param catalogKeyId the table key ID recorded by the catalog, or null if the table is not
   *     encrypted
   * @param catalogDataKeyLength the data key length recorded by the catalog, or null for the
   *     default
   * @param committedKeys the encryption keys of the table metadata that the catalog loaded
   * @throws NumberFormatException if the table is encrypted and the data key length is not a number
   */
  public void useCatalogKeyId(
      String catalogKeyId, String catalogDataKeyLength, List<EncryptedKey> committedKeys) {
    this.catalogHasEntry = true;
    // set the key ID first, so that a malformed length can't leave the table unencrypted
    this.tableKeyId = catalogKeyId;
    this.dataKeyLength = catalogKeyId != null ? parseDataKeyLength(catalogDataKeyLength) : 0;

    // after an earlier call discarded the manager, its keys are only in this.keys
    Iterable<EncryptedKey> heldKeys =
        encryptionManager != null
            ? EncryptionUtil.encryptionKeys(encryptionManager).values()
            : keys;
    Map<String, EncryptedKey> keysById = Maps.newLinkedHashMap();
    committedKeys.forEach(key -> keysById.put(key.keyId(), key));
    heldKeys.forEach(key -> keysById.putIfAbsent(key.keyId(), key));
    this.keys = List.copyOf(keysById.values());

    this.encryptionManager = null;
    this.encryptingIO = null;
  }

  /**
   * Uses the table key ID and data key length of a table that the catalog has no entry for yet,
   * such as a table being created.
   *
   * <p>Does nothing once the catalog has an entry for the table or a table key ID is set.
   *
   * @param newTableKeyId the table key ID of the new table, or null if it is not encrypted
   * @param newTableDataKeyLength the data key length of the new table, or null for the default
   * @throws NumberFormatException if the key ID is used and the data key length is not a number
   */
  public void useNewTableKeyId(String newTableKeyId, String newTableDataKeyLength) {
    if (catalogHasEntry || tableKeyId != null || newTableKeyId == null) {
      return;
    }

    this.tableKeyId = newTableKeyId;
    this.dataKeyLength = parseDataKeyLength(newTableDataKeyLength);
  }

  /** Returns the table key ID, or null if the table is not encrypted. */
  public String tableKeyId() {
    return tableKeyId;
  }

  /** Returns the data key length in bytes, or 0 if the table is not encrypted. */
  public int dataKeyLength() {
    return dataKeyLength;
  }

  /**
   * Returns the table's encryption manager, or a plaintext manager if it is not encrypted.
   *
   * @throws IllegalArgumentException if the table is encrypted and no key management client is
   *     configured
   * @throws IllegalStateException if the table is encrypted and the data key length is invalid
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
   * @throws IllegalArgumentException if the table is encrypted and no key management client is
   *     configured
   * @throws IllegalStateException if the table is encrypted and the data key length is invalid
   */
  public FileIO io() {
    if (tableKeyId == null) {
      return io.get();
    }

    if (encryptingIO == null) {
      this.encryptingIO = EncryptingFileIO.combine(io.get(), encryption());
    }

    return encryptingIO;
  }

  private static int parseDataKeyLength(String length) {
    return length != null
        ? Integer.parseInt(length)
        : TableProperties.ENCRYPTION_DEK_LENGTH_DEFAULT;
  }
}
