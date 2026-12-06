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

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.iceberg.encryption.EncryptedKey;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Utility methods to purge unreferenced and validate referenced encryption key metadata attached
 * to a {@link TableMetadata} before a commit is applied.
 *
 * <p>Both methods operate purely on the in-memory {@link TableMetadata} and the manifest lists
 * already attached to its snapshots (via {@link Snapshot#manifests()}); they do not require a
 * {@link org.apache.iceberg.io.FileIO} or {@link org.apache.iceberg.encryption.EncryptionManager}.
 *
 * <p>Invariants enforced by {@link #validateEncryptionKeys(TableMetadata)}:
 *
 * <ul>
 *   <li>every {@link EncryptedKey} has a non-null, non-empty id and non-empty key metadata;
 *   <li>key ids are unique;
 *   <li>every encryption key referenced by the manifests of a live snapshot exists in
 *       {@link TableMetadata#encryptionKeys()};
 *   <li>for each live snapshot, its <em>parent</em> snapshot's referenced encryption keys also
 *       exist (so the parent chain remains decryptable).
 * </ul>
 */
public final class KeyMetadataUtil {

  private static final Logger LOG = LoggerFactory.getLogger(KeyMetadataUtil.class);

  private KeyMetadataUtil() {}

  /**
   * Removes encryption keys that are no longer referenced by any live snapshot (or its immediate
   * parent) from the supplied table metadata.
   *
   * <p>A key is considered referenced if the same key metadata bytes appear on at least one
   * manifest of a live snapshot or of its immediate parent snapshot, as reported by
   * {@link Snapshot#manifests()}. Keys that are not referenced are dropped to avoid unbounded
   * growth of {@link TableMetadata#encryptionKeys()} over time.
   *
   * @param metadata the metadata about to be committed
   * @return the original metadata if nothing was purged, otherwise a rebuilt metadata with the
   *     unreferenced keys removed
   */
  public static TableMetadata purgeUnreferenceEncryptionKeys(TableMetadata metadata) {
    if (metadata == null
        || metadata.encryptionKeys() == null
        || metadata.encryptionKeys().isEmpty()) {
      return metadata;
    }

    Set<ByteBuffer> referencedKeys = referencedKeysAcrossSnapshots(metadata);

    List<EncryptedKey> retained = new ArrayList<>(metadata.encryptionKeys().size());
    for (EncryptedKey key : metadata.encryptionKeys()) {
      if (referencedKeys.contains(canonical(key.keyMetadata()))) {
        retained.add(key);
      } else {
        LOG.info(
            "Purging unreferenced encryption key {} from table metadata {}",
            key.keyId(),
            metadata.uuid());
      }
    }

    if (retained.size() == metadata.encryptionKeys().size()) {
      return metadata;
    }

    return TableMetadata.buildFrom(metadata).setEncryptionKeys(retained).build();
  }

  /**
   * Validates the encryption key metadata contained in the given table metadata.
   *
   * <p>Besides the structural checks on {@link TableMetadata#encryptionKeys()}, this verifies that
   * every key referenced by a live snapshot's manifests — and by its immediate parent snapshot's
   * manifests — is present in {@link TableMetadata#encryptionKeys()}.
   *
   * @param metadata the metadata about to be committed
   * @throws IllegalArgumentException if the encryption keys are invalid, a snapshot references a
   *     key not present in the table metadata encryption keys, or the parent snapshot of a live
   *     snapshot references a key not present in the table metadata encryption keys
   */
  public static void validateEncryptionKeys(TableMetadata metadata) {
    if (metadata == null || metadata.encryptionKeys() == null) {
      return;
    }

    Set<String> keyIds = new HashSet<>();
    Set<ByteBuffer> knownKeys = new HashSet<>();
    for (EncryptedKey key : metadata.encryptionKeys()) {
      Preconditions.checkArgument(key != null, "Encryption key must not be null");

      String keyId = key.keyId();
      Preconditions.checkArgument(
          keyId != null && !keyId.isEmpty(), "Encryption key id must not be null or empty");
      Preconditions.checkArgument(
          keyIds.add(keyId), "Duplicate encryption key id found: %s", keyId);

      ByteBuffer keyMetadata = key.keyMetadata();
      Preconditions.checkArgument(
          keyMetadata != null && keyMetadata.remaining() > 0,
          "Encryption key metadata must not be empty for key id: %s",
          keyId);

      knownKeys.add(canonical(keyMetadata));
    }

    Map<Long, Snapshot> snapshotsById = snapshotsById(metadata);

    for (Snapshot snapshot : metadata.snapshots()) {
      // 1. The snapshot's own encryption keys must exist.
      validateSnapshotKeys(snapshot, knownKeys);

      // 2. The parent snapshot's encryption keys must exist as well, so the parent chain is
      //    always decryptable.
      Long parentId = snapshot.parentId();
      if (parentId != null) {
        Snapshot parent = snapshotsById.get(parentId);
        if (parent != null) {
          validateSnapshotKeys(parent, knownKeys);
        }
      }
    }

    LOG.debug(
        "Validated {} encryption key(s) for table metadata {}",
        metadata.encryptionKeys().size(),
        metadata.uuid());
  }

  private static void validateSnapshotKeys(
      Snapshot snapshot, Set<ByteBuffer> knownKeys) {
    for (ManifestFile manifest : snapshot.manifests()) {
      ByteBuffer keyMetadata = manifest.keyMetadata();
      if (keyMetadata != null && keyMetadata.remaining() > 0) {
        Preconditions.checkArgument(
            knownKeys.contains(canonical(keyMetadata)),
            "Snapshot %s references encryption key (manifest %s) that is not present in the "
                + "table metadata encryption keys",
            snapshot.snapshotId(),
            manifest.path());
      }
    }
  }

  private static Set<ByteBuffer> referencedKeysAcrossSnapshots(TableMetadata metadata) {
    Set<ByteBuffer> referencedKeys = new HashSet<>();
    Map<Long, Snapshot> snapshotsById = snapshotsById(metadata);

    for (Snapshot snapshot : metadata.snapshots()) {
      referencedKeys.addAll(referencedKeysOfSnapshot(snapshot));

      Long parentId = snapshot.parentId();
      if (parentId != null) {
        Snapshot parent = snapshotsById.get(parentId);
        if (parent != null) {
          referencedKeys.addAll(referencedKeysOfSnapshot(parent));
        }
      }
    }
    return referencedKeys;
  }

  private static Set<ByteBuffer> referencedKeysOfSnapshot(Snapshot snapshot) {
    Set<ByteBuffer> keys = new HashSet<>();
    for (ManifestFile manifest : snapshot.manifests()) {
      ByteBuffer keyMetadata = manifest.keyMetadata();
      if (keyMetadata != null && keyMetadata.remaining() > 0) {
        keys.add(canonical(keyMetadata));
      }
    }
    return keys;
  }

  private static Map<Long, Snapshot> snapshotsById(TableMetadata metadata) {
    Map<Long, Snapshot> snapshotsById = new HashMap<>();
    for (Snapshot snapshot : metadata.snapshots()) {
      snapshotsById.put(snapshot.snapshotId(), snapshot);
    }
    return snapshotsById;
  }

  /** Normalizes a buffer so equality/hashCode is content-based regardless of position. */
  private static ByteBuffer canonical(ByteBuffer buffer) {
    ByteBuffer duplicate = buffer.duplicate();
    duplicate.rewind();
    return duplicate;
  }
}