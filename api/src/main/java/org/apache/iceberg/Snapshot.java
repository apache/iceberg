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

import java.io.Serializable;
import java.nio.ByteBuffer;
import java.util.List;
import java.util.Map;
import org.apache.iceberg.io.FileIO;

/**
 * A snapshot of the data in a table at a point in time.
 *
 * <p>A snapshot consist of one or more file manifests, and the complete table contents is the union
 * of all the data files in those manifests.
 *
 * <p>Snapshots are created by table operations, like {@link AppendFiles} and {@link RewriteFiles}.
 */
public interface Snapshot extends Serializable {
  /**
   * Return this snapshot's sequence number.
   *
   * <p>Sequence numbers are assigned when a snapshot is committed.
   *
   * @return a long sequence number
   */
  long sequenceNumber();

  /**
   * Return this snapshot's ID.
   *
   * @return a long ID
   */
  long snapshotId();

  /**
   * Return this snapshot's parent ID or null.
   *
   * @return a long ID for this snapshot's parent, or null if it has no parent
   */
  Long parentId();

  /**
   * Return this snapshot's timestamp.
   *
   * <p>This timestamp is the same as those produced by {@link System#currentTimeMillis()}.
   *
   * @return a long timestamp in milliseconds
   */
  long timestampMillis();

  /**
   * Return all {@link ManifestFile} instances for either data or delete manifests in this snapshot.
   *
   * @param io a {@link FileIO} instance used for reading files from storage
   * @return a list of ManifestFile
   */
  List<ManifestFile> allManifests(FileIO io);

  /**
   * Return a {@link ManifestFile} for each data manifest in this snapshot.
   *
   * @param io a {@link FileIO} instance used for reading files from storage
   * @return a list of ManifestFile
   */
  List<ManifestFile> dataManifests(FileIO io);

  /**
   * Return a {@link ManifestFile} for each delete manifest in this snapshot.
   *
   * @param io a {@link FileIO} instance used for reading files from storage
   * @return a list of ManifestFile
   */
  List<ManifestFile> deleteManifests(FileIO io);

  /**
   * Return the name of the {@link DataOperations data operation} that produced this snapshot.
   *
   * @return the operation that produced this snapshot, or null if the operation is unknown
   * @see DataOperations
   */
  String operation();

  /**
   * Return a string map of summary data for the operation that produced this snapshot.
   *
   * @return a string map of summary data.
   */
  Map<String, String> summary();

  /**
   * Return all data files added to the table in this snapshot.
   *
   * <p>The files returned include the following columns: file_path, file_format, partition,
   * record_count, and file_size_in_bytes. Data and file sequence number are populated. Other
   * columns will be null.
   *
   * @param io a {@link FileIO} instance used for reading files from storage
   * @return all data files added to the table in this snapshot.
   * @deprecated will be removed in 2.0.0; use SnapshotChanges#builderFor(Table) instead
   */
  @Deprecated
  Iterable<DataFile> addedDataFiles(FileIO io);

  /**
   * Return all data files removed from the table in this snapshot.
   *
   * <p>The files returned include the following columns: file_path, file_format, partition,
   * record_count, and file_size_in_bytes. Data and file sequence number are populated. Other
   * columns will be null.
   *
   * @param io a {@link FileIO} instance used for reading files from storage
   * @return all data files removed from the table in this snapshot.
   * @deprecated will be removed in 2.0.0; use SnapshotChanges#builderFor(Table) instead
   */
  @Deprecated
  Iterable<DataFile> removedDataFiles(FileIO io);

  /**
   * Return all delete files added to the table in this snapshot.
   *
   * <p>The files returned include the following columns: file_path, file_format, partition,
   * record_count, and file_size_in_bytes. Other columns will be null.
   *
   * @param io a {@link FileIO} instance used for reading files from storage
   * @return all delete files added to the table in this snapshot
   * @deprecated will be removed in 2.0.0; use SnapshotChanges#builderFor(Table) instead
   */
  @Deprecated
  default Iterable<DeleteFile> addedDeleteFiles(FileIO io) {
    throw new UnsupportedOperationException(
        this.getClass().getName() + " doesn't implement addedDeleteFiles");
  }

  /**
   * Return all delete files removed from the table in this snapshot.
   *
   * <p>The files returned include the following columns: file_path, file_format, partition,
   * record_count, and file_size_in_bytes. Other columns will be null.
   *
   * @param io a {@link FileIO} instance used for reading files from storage
   * @return all delete files removed from the table in this snapshot
   * @deprecated will be removed in 2.0.0; use SnapshotChanges#builderFor(Table) instead
   */
  @Deprecated
  default Iterable<DeleteFile> removedDeleteFiles(FileIO io) {
    throw new UnsupportedOperationException(
        this.getClass().getName() + " doesn't implement removedDeleteFiles");
  }

  /**
   * Return the location of this snapshot's manifest list, or null if this snapshot has no manifest
   * list.
   *
   * @return the location of the manifest list for this Snapshot
   */
  String manifestListLocation();

  /**
   * Return the location of this snapshot's root manifest, or null if it has no root manifest.
   *
   * @return the location of the root manifest for this snapshot
   */
  default String rootManifestLocation() {
    return null;
  }

  /**
   * Return the id of the schema used when this snapshot was created, or null if this information is
   * not available.
   *
   * @return schema id associated with this snapshot
   */
  default Integer schemaId() {
    return null;
  }

  /**
   * The row-id of the first newly added row in this snapshot. All rows added in this snapshot will
   * have a row-id assigned to them greater than this value. All rows with a row-id less than this
   * value were created in a snapshot that was added to the table (but not necessarily committed to
   * this branch) in the past.
   *
   * @return the first row-id to be used in this snapshot or null when row lineage is not supported
   */
  default Long firstRowId() {
    return null;
  }

  /**
   * The upper bound of number of rows with assigned row IDs in this snapshot. It can be used safely
   * to increment the table's `next-row-id` during a commit. It can be more than the number of rows
   * added in this snapshot and include some existing rows.
   *
   * <p>This field is optional but is required when the table version supports row lineage.
   *
   * @return the upper bound of number of rows with assigned row IDs in this snapshot or null if the
   *     value was not stored.
   */
  default Long addedRows() {
    return null;
  }

  /**
   * ID of the encryption key used to encrypt this snapshot's manifest list.
   *
   * @return a string key ID
   */
  default String keyId() {
    return null;
  }

  /**
   * The encrypted key metadata used to encrypt this snapshot's root manifest, or null if the root
   * manifest is not encrypted.
   *
   * @return the encrypted key metadata of the root manifest
   */
  default ByteBuffer encryptedKeyMetadata() {
    return null;
  }

  /**
   * The ID of the encryption key used to encrypt or wrap {@link #encryptedKeyMetadata()}, or null
   * if the key metadata is not encrypted by a table key.
   *
   * @return the ID of the key that encrypts the root manifest key metadata
   */
  default String encryptedById() {
    return null;
  }
}
