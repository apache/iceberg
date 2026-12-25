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
package org.apache.iceberg.flink.sink;

import java.util.Locale;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import javax.annotation.Nullable;
import org.apache.flink.annotation.Internal;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableOperations;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.relocated.com.google.common.annotations.VisibleForTesting;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.relocated.com.google.common.base.Strings;

@Internal
public class ManifestOutputFileFactory {
  // Users could define their own flink manifests directory by setting this value in table
  // properties.
  @VisibleForTesting static final String FLINK_MANIFEST_LOCATION = "flink.manifests.location";
  @Nullable private final Supplier<Table> tableSupplier;
  @Nullable private final FileIO io;
  @Nullable private final String metadataLocation;
  private final Map<String, String> props;
  private final String flinkJobId;
  private final String operatorUniqueId;
  private final int subTaskId;
  private final long attemptNumber;
  private final AtomicInteger fileCount = new AtomicInteger(0);
  @Nullable private final String suffix;

  ManifestOutputFileFactory(
      Supplier<Table> tableSupplier,
      Map<String, String> props,
      String flinkJobId,
      String operatorUniqueId,
      int subTaskId,
      long attemptNumber,
      @Nullable String suffix) {
    this.tableSupplier = Preconditions.checkNotNull(tableSupplier, "Table supplier is null");
    this.io = null;
    this.metadataLocation = null;
    this.props = props;
    this.flinkJobId = flinkJobId;
    this.operatorUniqueId = operatorUniqueId;
    this.subTaskId = subTaskId;
    this.attemptNumber = attemptNumber;
    this.suffix = suffix;
  }

  ManifestOutputFileFactory(
      FileIO io,
      String metadataLocation,
      Map<String, String> props,
      String flinkJobId,
      String operatorUniqueId,
      int subTaskId,
      long attemptNumber,
      @Nullable String suffix) {
    this.tableSupplier = null;
    this.io = Preconditions.checkNotNull(io, "FileIO is null");
    this.metadataLocation =
        Preconditions.checkNotNull(metadataLocation, "Metadata location is null");
    this.props = props;
    this.flinkJobId = flinkJobId;
    this.operatorUniqueId = operatorUniqueId;
    this.subTaskId = subTaskId;
    this.attemptNumber = attemptNumber;
    this.suffix = suffix;
  }

  private String generatePath(long checkpointId) {
    return FileFormat.AVRO.addExtension(
        String.format(
            Locale.ROOT,
            "%s-%s-%05d-%d-%d-%05d%s",
            flinkJobId,
            operatorUniqueId,
            subTaskId,
            attemptNumber,
            checkpointId,
            fileCount.incrementAndGet(),
            suffix != null ? "-" + suffix : ""));
  }

  public OutputFile create(long checkpointId) {
    String flinkManifestDir = props.get(FLINK_MANIFEST_LOCATION);
    String path = generatePath(checkpointId);

    String newManifestFullPath;
    if (!Strings.isNullOrEmpty(flinkManifestDir)) {
      newManifestFullPath = String.format("%s/%s", stripTrailingSlash(flinkManifestDir), path);
    } else if (metadataLocation != null) {
      newManifestFullPath = String.format("%s/%s", stripTrailingSlash(metadataLocation), path);
    } else {
      // User don't specify any flink manifest directory, so just use the default metadata path.
      TableOperations ops = ((HasTableOperations) tableSupplier.get()).operations();
      newManifestFullPath = ops.metadataFileLocation(path);
    }

    FileIO fileIO = io != null ? io : tableSupplier.get().io();
    return fileIO.newOutputFile(newManifestFullPath);
  }

  private static String stripTrailingSlash(String path) {
    String result = path;
    while (result.endsWith("/")) {
      result = result.substring(0, result.length() - 1);
    }
    return result;
  }
}
