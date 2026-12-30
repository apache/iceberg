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

import java.util.ArrayDeque;
import java.util.Deque;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.iceberg.encryption.EncryptedKey;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.relocated.com.google.common.collect.Sets;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Utility methods to prune unreferenced and validate referenced encryption key metadata attached to
 * a {@link TableMetadata} before a commit is applied.
 *
 * <p>Both methods operate purely on the in-memory {@link TableMetadata}; they do not require a
 * {@link org.apache.iceberg.io.FileIO} or {@link org.apache.iceberg.encryption.EncryptionManager}.
 */
public final class KeyMetadataUtil {

  private static final Logger LOG = LoggerFactory.getLogger(KeyMetadataUtil.class);

  private KeyMetadataUtil() {}

  /**
   * Removes encryption keys that are not referenced by any live snapshot (directly via a snapshot's
   * {@link Snapshot#keyId()} or transitively via the parent chain up to, but not including, the
   * table key).
   *
   * @param metadata the metadata about to be committed
   * @return the original metadata if nothing was pruned, otherwise a rebuilt metadata with the
   *     unreferenced keys removed
   */
  static TableMetadata pruneUnreferencedEncryptionKeys(TableMetadata metadata) {
    if (!hasEncryptionKeys(metadata)) {
      return metadata;
    }
    String tableKeyId = metadata.property(TableProperties.ENCRYPTION_TABLE_KEY, null);

    Map<String, EncryptedKey> keysById = indexKeysById(metadata.encryptionKeys());
    if (keysById == null) {
      // Invalid key metadata: do not attempt to prune, let validation surface the problem.
      return metadata;
    }

    Set<String> referencedKeyIds =
        collectReferencedKeyIds(metadata.snapshots(), keysById, tableKeyId);
    return removeUnreferencedKeys(metadata, referencedKeyIds);
  }

  /** True iff the table is on format v3+ with a non-blank table key and some key metadata. */
  private static boolean hasEncryptionKeys(TableMetadata metadata) {
    return metadata.encryptionKeys() != null && !metadata.encryptionKeys().isEmpty();
  }

  /**
   * Returns a {@code keyId -> EncryptedKey} map, or {@code null} if any key is blank or a duplicate
   * id is found (in which case validation will report the problem later).
   */
  private static Map<String, EncryptedKey> indexKeysById(List<EncryptedKey> encryptionKeys) {
    Map<String, EncryptedKey> keysById = Maps.newHashMap();
    for (EncryptedKey key : encryptionKeys) {
      String keyId = key.keyId();
      if (!hasKeyId(keyId) || keysById.putIfAbsent(keyId, key) != null) {
        return null;
      }
    }
    return keysById;
  }

  /**
   * Walks every live snapshot's key and its parent chain (excluding the table key) and returns the
   * set of all key ids that are still referenced.
   */
  private static Set<String> collectReferencedKeyIds(
      List<Snapshot> snapshots, Map<String, EncryptedKey> keysById, String tableKeyId) {
    Set<String> referenced = Sets.newHashSet();
    Deque<String> pending = new ArrayDeque<>();

    for (Snapshot snapshot : snapshots) {
      String keyId = snapshot.keyId();
      if (hasKeyId(keyId) && referenced.add(keyId)) {
        pending.addLast(keyId);
      }
    }

    while (!pending.isEmpty()) {
      EncryptedKey key = keysById.get(pending.removeFirst());
      if (key == null) {
        continue;
      }
      String parentId = key.encryptedById();
      if (hasKeyId(parentId) && !parentId.equals(tableKeyId) && referenced.add(parentId)) {
        pending.addLast(parentId);
      }
    }
    return referenced;
  }

  /** Rebuilds the metadata with all keys not in {@code referencedKeyIds} removed. */
  private static TableMetadata removeUnreferencedKeys(
      TableMetadata metadata, Set<String> referencedKeyIds) {
    TableMetadata.Builder builder = null;
    for (EncryptedKey key : metadata.encryptionKeys()) {
      if (referencedKeyIds.contains(key.keyId())) {
        continue;
      }
      LOG.info(
          "Pruning unreferenced encryption key {} from table metadata {}",
          key.keyId(),
          metadata.uuid());
      if (builder == null) {
        builder = TableMetadata.buildFrom(metadata);
      }
      builder.removeEncryptionKey(key.keyId());
    }
    return builder != null ? builder.build() : metadata;
  }

  /**
   * Validates the encryption key metadata attached to a table.
   *
   * <p>Checks that:
   *
   * <ul>
   *   <li>every {@link EncryptedKey} has a non-null, non-blank id;
   *   <li>key ids are unique;
   *   <li>every key's parent (except KEK) is present in {@link TableMetadata#encryptionKeys()};
   *   <li>every live snapshot's {@link Snapshot#keyId()} is present in {@link
   *       TableMetadata#encryptionKeys()}.
   * </ul>
   *
   * @param metadata the metadata about to be committed
   * @throws ValidationException if the encryption keys are invalid or reference a missing key
   */
  static void validateSnapshotEncryptionKeys(TableMetadata metadata) {
    if (!requiresEncryptionKeyValidation(metadata)) {
      return;
    }
    String tableKeyId = metadata.property(TableProperties.ENCRYPTION_TABLE_KEY, null);
    Set<String> keyIds = validateKeyIds(metadata.encryptionKeys());
    validateParentKeys(metadata.encryptionKeys(), keyIds, tableKeyId);
    validateSnapshotKeys(metadata.snapshots(), keyIds);
  }

  /** True iff the table is on format v3+ with a configured table key. */
  private static boolean requiresEncryptionKeyValidation(TableMetadata metadata) {
    return metadata.formatVersion() >= 3
        && hasKeyId(metadata.property(TableProperties.ENCRYPTION_TABLE_KEY, null));
  }

  /** Validates that all key ids are non-blank and unique; returns the set of key ids. */
  private static Set<String> validateKeyIds(List<EncryptedKey> encryptionKeys) {
    Set<String> keyIds = Sets.newHashSet();
    for (EncryptedKey key : encryptionKeys) {
      String keyId = key.keyId();
      ValidationException.check(hasKeyId(keyId), "Invalid encryption key metadata: blank key ID");
      ValidationException.check(
          keyIds.add(keyId), "Invalid encryption key metadata: duplicate key ID %s", keyId);
    }
    return keyIds;
  }

  private static void validateParentKeys(
      List<EncryptedKey> encryptionKeys, Set<String> keyIds, String tableKeyId) {
    for (EncryptedKey key : encryptionKeys) {
      String parentId = key.encryptedById();
      if (hasKeyId(parentId) && !tableKeyId.equals(parentId)) {
        ValidationException.check(
            keyIds.contains(parentId),
            "Invalid encryption key metadata: key %s references missing parent key %s",
            key.keyId(),
            parentId);
      }
    }
  }

  private static void validateSnapshotKeys(List<Snapshot> snapshots, Set<String> keyIds) {
    for (Snapshot snapshot : snapshots) {
      String keyId = snapshot.keyId();
      if (!hasKeyId(keyId)) {
        continue;
      }
      ValidationException.check(
          keyIds.contains(keyId),
          "Invalid encryption key metadata: snapshot %s references missing key %s",
          snapshot.snapshotId(),
          keyId);
    }
  }

  private static boolean hasKeyId(String keyId) {
    return keyId != null && !keyId.isBlank();
  }
}
