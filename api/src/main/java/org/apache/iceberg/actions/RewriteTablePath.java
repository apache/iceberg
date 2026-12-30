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
package org.apache.iceberg.actions;

import java.util.Map;
import java.util.concurrent.ExecutorService;
import org.apache.iceberg.Table;

/**
 * An action that rewrites the table's metadata files to a staging directory, replacing all source
 * prefixes in absolute paths with a specified target prefix. There are two modes:
 *
 * <ul>
 *   <li><b>Complete copy:</b> Rewrites all metadata files to the staging directory.
 *   <li><b>Incremental copy:</b> Rewrites a subset of metadata files to the staging directory,
 *       consisting of metadata files added since a specified start version and/or until end
 *       version. The start/end version is identified by the name of a metadata.json file, and all
 *       metadata files added before/after these file are marked for rewrite.
 * </ul>
 *
 * This action can be used as the starting point to fully or incrementally copy an Iceberg table
 * located under the source prefix to the target prefix.
 *
 * <p>The action returns the following:
 *
 * <ol>
 *   <li>The name of the latest metadata.json rewritten to staging location. After the files are
 *       copied, this will be the root of the copied table.
 *   <li>A 'copy-plan'. This is a list of all files added to the table between startVersion and
 *       endVersion, including their original and target paths under the target prefix. This list
 *       covers both original and rewritten files, allowing for copying a functioning version of the
 *       source table to the target prefix.
 * </ol>
 */
public interface RewriteTablePath extends Action<RewriteTablePath, RewriteTablePath.Result> {

  /**
   * Configure a source prefix that will be replaced by the specified target prefix in all paths
   *
   * @param sourcePrefix the source prefix to be replaced
   * @param targetPrefix the target prefix
   * @return this for method chaining
   */
  RewriteTablePath rewriteLocationPrefix(String sourcePrefix, String targetPrefix);

  /**
   * Configure source prefixes that will be replaced by their target prefixes in all paths.
   *
   * <p>No source or target prefix may equal or contain another prefix. The action fails if this is
   * combined with {@link #rewriteLocationPrefix(String, String)} or if the staging location equals
   * or contains a source prefix.
   *
   * @param prefixes map from each source prefix to the target prefix that replaces it
   * @return this for method chaining
   */
  default RewriteTablePath rewriteLocationPrefixes(Map<String, String> prefixes) {
    throw new UnsupportedOperationException(
        "This implementation does not support multiple location prefixes.");
  }

  /**
   * First metadata version to rewrite, identified by name of a metadata.json file in the table's
   * metadata log. It is optional, if provided then this action will only rewrite metadata files
   * added after this version.
   *
   * <p>Manifests added before this version are not rewritten, so snapshots that still reference
   * them keep the {@code manifest_length} recorded in the source table. That length does not match
   * the manifest at the target when the source and target prefixes differ in length, and readers
   * that validate the field will reject those manifest lists.
   *
   * @param startVersion name of a metadata.json file. For example,
   *     "00001-8893aa9e-f92e-4443-80e7-cfa42238a654.metadata.json".
   * @return this for method chaining
   */
  RewriteTablePath startVersion(String startVersion);

  /**
   * Last metadata version to rewrite, identified by name of a metadata.json file in the table's
   * metadata log. It is optional, if provided then this action will only rewrite metadata files
   * added before this file, including the file itself.
   *
   * @param endVersion name of a metadata.json file. For example,
   *     "00001-8893aa9e-f92e-4443-80e7-cfa42238a654.metadata.json".
   * @return this for method chaining
   */
  RewriteTablePath endVersion(String endVersion);

  /**
   * Custom staging location. It is optional. By default, staging location is a subdirectory under
   * table's metadata directory.
   *
   * @param stagingLocation the staging location
   * @return this for method chaining
   */
  RewriteTablePath stagingLocation(String stagingLocation);

  /**
   * Whether to create the file list.
   *
   * <p>The default value is true, which means the file list will be created. If set to false, the
   * file list will not be created.
   *
   * @param createFileList true to create the file list, false to skip it
   * @return this instance for method chaining
   */
  default RewriteTablePath createFileList(boolean createFileList) {
    return this;
  }

  /**
   * Table this table was last copied to. If provided, the action resumes from the target table's
   * current version instead of a {@link #startVersion(String) start version}.
   *
   * <p>The target table must be unchanged since it was last copied. The action fails if a start
   * version is also set, or if the target table is not a copy of this table under the target
   * prefix.
   *
   * @param targetTable the table this table was last copied to
   * @return this for method chaining
   */
  default RewriteTablePath targetTable(Table targetTable) {
    throw new UnsupportedOperationException(
        "This implementation does not support providing a target table.");
  }

  /**
   * Passes an alternative executor service that will be used for version file and manifest list
   * rewriting. If this method is not called, these operations will be performed sequentially.
   *
   * @param executorService an executor service to parallelize metadata rewriting
   * @return this for method chaining
   */
  default RewriteTablePath executeWith(ExecutorService executorService) {
    throw new UnsupportedOperationException(
        "This implementation does not support providing an ExecutorService.");
  }

  /** The action result that contains a summary of the execution. */
  interface Result {
    /** Staging location of rewritten files */
    String stagingLocation();

    /**
     * Result file list location. This file contains a listing of all files added to the table
     * between startVersion and endVersion, comma-separated. <br>
     * For each file, it will include the source path (either the original path in the table, or in
     * the staging location if rewritten), and the target path (under the new prefix).
     *
     * <p>Example file content:
     *
     * <pre><code>
     * sourcepath/datafile1.parquet,targetpath/datafile1.parquet
     * sourcepath/datafile2.parquet,targetpath/datafile2.parquet
     * stagingpath/manifest.avro,targetpath/manifest.avro
     * </code></pre>
     *
     * <br>
     * This allows for copying a functioning version of the table to the target prefix.
     */
    String fileListLocation();

    /** Name of latest metadata file version */
    String latestVersion();

    /** Number of delete files with rewritten paths. */
    default int rewrittenDeleteFilePathsCount() {
      return 0;
    }

    /** Number of manifest files with rewritten paths. */
    default int rewrittenManifestFilePathsCount() {
      return 0;
    }
  }
}
