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

import java.util.List;

/**
 * API for rotating the encryption keys of a table so that they no longer depend on a superseded
 * version of the table master key.
 *
 * <p>Only the keys reachable from the current snapshot are rotated. Older snapshots keep depending
 * on the previous keys until they are expired. Snapshots committed afterwards use the new key
 * encryption key.
 *
 * <p>{@link #apply()} returns the manifests that the current snapshot references once the keys are
 * rotated.
 */
public interface RotateEncryptionKeys extends PendingUpdate<List<ManifestFile>> {

  /**
   * An enum representing the lowest key that is regenerated. The keys above it are regenerated too,
   * the keys directly below it are re-wrapped under the new ones, and the keys further below are
   * left unchanged.
   */
  enum KeyRegenerationLevel {
    /** Regenerate the key encryption key without committing a new snapshot. */
    KEY_ENCRYPTION_KEY,
    /**
     * Regenerate the encryption key used for the snapshot and the keys above it, committing a new
     * snapshot without rewriting any manifest other than a root manifest.
     */
    SNAPSHOT_KEY,
    /**
     * Regenerate the manifest keys and the keys above them, replacing every manifest (default).
     *
     * <p>This operation rewrites the manifests itself unless the caller supplies the replacements
     * with {@link RotateEncryptionKeys#deleteManifest(ManifestFile)} and {@link
     * RotateEncryptionKeys#addManifest(ManifestFile)}.
     */
    MANIFEST_KEY
  }

  /**
   * Sets the lowest encryption key to regenerate.
   *
   * @param level the lowest key to regenerate
   * @return this for method chaining
   */
  RotateEncryptionKeys keyRegenerationLevel(KeyRegenerationLevel level);

  /**
   * Deletes a {@link ManifestFile manifest file} from the table.
   *
   * <p>Only allowed when the lowest key to regenerate is {@link KeyRegenerationLevel#MANIFEST_KEY}.
   * When manifests are deleted, the commit fails unless every manifest of the current snapshot is
   * deleted.
   *
   * @param manifest a manifest to delete
   * @return this for method chaining
   */
  RotateEncryptionKeys deleteManifest(ManifestFile manifest);

  /**
   * Adds a {@link ManifestFile manifest file}, encrypted with a newly generated key, to replace the
   * deleted manifests. The added manifests must contain the live files of the deleted manifests as
   * existing files.
   *
   * <p>Only allowed when the lowest key to regenerate is {@link KeyRegenerationLevel#MANIFEST_KEY}.
   * If the commit fails, the manifest is never deleted and it is up to the caller whether to delete
   * or reuse it.
   *
   * @param manifest a manifest to add
   * @return this for method chaining
   */
  RotateEncryptionKeys addManifest(ManifestFile manifest);
}
