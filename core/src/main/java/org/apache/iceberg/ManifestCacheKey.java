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

import java.util.Objects;

/**
 * Identifies a manifest in a cache by its location and the metadata it inherits from the manifest
 * list it was read from.
 *
 * <p>A manifest written by a transaction that has not been committed keeps its location when the
 * transaction retries, but inherits a new sequence number and first row ID, so a result that an
 * earlier attempt cached for it is not valid anymore.
 */
final class ManifestCacheKey {
  private final String location;
  private final long sequenceNumber;
  private final Long firstRowId;

  private ManifestCacheKey(String location, long sequenceNumber, Long firstRowId) {
    this.location = location;
    this.sequenceNumber = sequenceNumber;
    this.firstRowId = firstRowId;
  }

  static ManifestCacheKey of(ManifestFile manifest) {
    return new ManifestCacheKey(manifest.path(), manifest.sequenceNumber(), manifest.firstRowId());
  }

  String location() {
    return location;
  }

  @Override
  public boolean equals(Object other) {
    if (this == other) {
      return true;
    } else if (!(other instanceof ManifestCacheKey)) {
      return false;
    }

    ManifestCacheKey that = (ManifestCacheKey) other;
    return sequenceNumber == that.sequenceNumber
        && location.equals(that.location)
        && Objects.equals(firstRowId, that.firstRowId);
  }

  @Override
  public int hashCode() {
    return Objects.hash(location, sequenceNumber, firstRowId);
  }

  @Override
  public String toString() {
    return location + " (sequence number " + sequenceNumber + ", first row ID " + firstRowId + ")";
  }
}
