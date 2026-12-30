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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.entry;
import static org.assertj.core.api.Assumptions.assumeThat;

import java.io.File;
import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.apache.iceberg.avro.Avro;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.avro.DataWriter;
import org.apache.iceberg.data.avro.PlannedDataReader;
import org.apache.iceberg.deletes.PositionDelete;
import org.apache.iceberg.deletes.PositionDeleteWriter;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.DeleteSchemaUtil;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableList;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.relocated.com.google.common.collect.Iterables;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.util.ContentFileUtil;
import org.apache.iceberg.util.Pair;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

public class TestRewriteTablePathUtil extends TestBase {

  @Test
  public void testStagingPathPreservesDirectoryStructure() {
    assumeThat(formatVersion)
        .as("Path rewriting does not depend on the format version")
        .isEqualTo(3);

    String sourcePrefix = "/source/table";
    String stagingDir = "/staging/";

    // Two files with same name but different paths
    String file1 = "/source/table/hash1/delete_0_0_0.parquet";
    String file2 = "/source/table/hash2/delete_0_0_0.parquet";

    String stagingPath1 = RewriteTablePathUtil.stagingPath(file1, sourcePrefix, stagingDir);
    String stagingPath2 = RewriteTablePathUtil.stagingPath(file2, sourcePrefix, stagingDir);

    // Should preserve directory structure to avoid conflicts
    assertThat(stagingPath1)
        .startsWith(stagingDir)
        .isEqualTo("/staging/hash1/delete_0_0_0.parquet")
        .isNotEqualTo(stagingPath2);
    assertThat(stagingPath2)
        .startsWith(stagingDir)
        .isEqualTo("/staging/hash2/delete_0_0_0.parquet");
  }

  @Test
  public void testStagingPathBackwardCompatibility() {
    assumeThat(formatVersion)
        .as("Path rewriting does not depend on the format version")
        .isEqualTo(3);

    // Test that the deprecated method still works
    String originalPath = "/some/path/file.parquet";
    String sourcePrefix = "/some/path";
    String stagingDir = "/staging/";

    String result = RewriteTablePathUtil.stagingPath(originalPath, sourcePrefix, stagingDir);

    assertThat(result).isEqualTo("/staging/file.parquet");
  }

  @Test
  public void testStagingPathWithComplexPaths() {
    assumeThat(formatVersion)
        .as("Path rewriting does not depend on the format version")
        .isEqualTo(3);

    String sourcePrefix = "/warehouse/db/table";
    String stagingDir = "/tmp/staging/";

    String filePath = "/warehouse/db/table/data/year=2023/month=01/part-00001.parquet";
    String result = RewriteTablePathUtil.stagingPath(filePath, sourcePrefix, stagingDir);

    assertThat(result).isEqualTo("/tmp/staging/data/year=2023/month=01/part-00001.parquet");
  }

  @Test
  public void testStagingPathWithNoMiddlePart() {
    assumeThat(formatVersion)
        .as("Path rewriting does not depend on the format version")
        .isEqualTo(3);

    // Test case where file is directly under source prefix (no middle directory structure)
    String sourcePrefix = "/source/table";
    String stagingDir = "/staging/";
    String fileDirectlyUnderPrefix = "/source/table/file.parquet";

    String newMethodResult =
        RewriteTablePathUtil.stagingPath(fileDirectlyUnderPrefix, sourcePrefix, stagingDir);
    assertThat(newMethodResult).isEqualTo("/staging/file.parquet");
  }

  @Test
  public void testRelativize() {
    assumeThat(formatVersion)
        .as("Path rewriting does not depend on the format version")
        .isEqualTo(3);

    // Normal case: path is under prefix
    assertThat(RewriteTablePathUtil.relativize("/a/b/c", "/a")).isEqualTo("b/c");
    assertThat(RewriteTablePathUtil.relativize("/a/b", "/a")).isEqualTo("b");

    // Edge case: path equals prefix exactly (issue #15172)
    assertThat(RewriteTablePathUtil.relativize("/a", "/a")).isEqualTo("");
    assertThat(RewriteTablePathUtil.relativize("s3://bucket/warehouse", "s3://bucket/warehouse"))
        .isEqualTo("");

    // Trailing separator variations - all combinations should work
    assertThat(RewriteTablePathUtil.relativize("/a/", "/a")).isEqualTo("");
    assertThat(RewriteTablePathUtil.relativize("/a/", "/a/")).isEqualTo("");
    assertThat(RewriteTablePathUtil.relativize("/a", "/a/")).isEqualTo("");
  }

  @Test
  public void testRelativizeInvalid() {
    assumeThat(formatVersion)
        .as("Path rewriting does not depend on the format version")
        .isEqualTo(3);

    // Path does not start with prefix
    assertThatThrownBy(() -> RewriteTablePathUtil.relativize("/other/path", "/source/table"))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("does not start with");

    // Overlapping names: /table-old should NOT match prefix /table
    assertThatThrownBy(() -> RewriteTablePathUtil.relativize("/table-old/data", "/table"))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("does not start with");
  }

  @Test
  public void testNewPath() {
    assumeThat(formatVersion)
        .as("Path rewriting does not depend on the format version")
        .isEqualTo(3);

    // Normal case: path is under prefix
    assertThat(RewriteTablePathUtil.newPath("/src/data/file.parquet", "/src", "/tgt"))
        .isEqualTo("/tgt/data/file.parquet");

    // Trailing separator on path
    assertThat(RewriteTablePathUtil.newPath("/src/data/", "/src", "/tgt")).isEqualTo("/tgt/data/");

    // Both path and prefix with trailing separator - result preserves target format
    assertThat(RewriteTablePathUtil.newPath("/src/", "/src/", "/tgt")).isEqualTo("/tgt");
  }

  @Test
  public void testNewPathEqualsPrefix() {
    assumeThat(formatVersion)
        .as("Path rewriting does not depend on the format version")
        .isEqualTo(3);

    // Issue #15172: path equals prefix (e.g., write.data.path = table location)
    // Result preserves the target prefix format (no trailing separator added)
    assertThat(RewriteTablePathUtil.newPath("/src", "/src", "/tgt")).isEqualTo("/tgt");

    // S3 paths - storage migration scenario
    assertThat(
            RewriteTablePathUtil.newPath(
                "s3://bucket/warehouse/db/table",
                "s3://bucket/warehouse/db/table",
                "s3://bucket-dr/warehouse/db/table"))
        .isEqualTo("s3://bucket-dr/warehouse/db/table");
  }

  @Test
  public void testNewPathTrailingSeparatorCombinations() {
    assumeThat(formatVersion)
        .as("Path rewriting does not depend on the format version")
        .isEqualTo(3);

    // All combinations of trailing separators should work consistently
    // Path equals prefix - result preserves target format
    assertThat(RewriteTablePathUtil.newPath("/src", "/src", "/tgt")).isEqualTo("/tgt");
    assertThat(RewriteTablePathUtil.newPath("/src/", "/src", "/tgt")).isEqualTo("/tgt");
    assertThat(RewriteTablePathUtil.newPath("/src", "/src/", "/tgt")).isEqualTo("/tgt");
    assertThat(RewriteTablePathUtil.newPath("/src/", "/src/", "/tgt")).isEqualTo("/tgt");

    // Path under prefix - all should preserve relative structure
    assertThat(RewriteTablePathUtil.newPath("/src/data", "/src", "/tgt")).isEqualTo("/tgt/data");
    assertThat(RewriteTablePathUtil.newPath("/src/data", "/src/", "/tgt")).isEqualTo("/tgt/data");

    // Target with trailing separator - preserved when path equals prefix
    assertThat(RewriteTablePathUtil.newPath("/src", "/src", "/tgt/")).isEqualTo("/tgt/");
    assertThat(RewriteTablePathUtil.newPath("/src/data", "/src", "/tgt/")).isEqualTo("/tgt/data");
  }

  @Test
  public void testNewPathInvalid() {
    assumeThat(formatVersion)
        .as("Path rewriting does not depend on the format version")
        .isEqualTo(3);

    // Path does not start with source prefix
    assertThatThrownBy(() -> RewriteTablePathUtil.newPath("/other/path", "/src", "/tgt"))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("does not start with");

    // Overlapping names: /table-old should NOT match prefix /table
    assertThatThrownBy(() -> RewriteTablePathUtil.newPath("/table-old/data", "/table", "/tgt"))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("does not start with");
  }

  @Test
  public void testNewPathBackupRestore() {
    assumeThat(formatVersion)
        .as("Path rewriting does not depend on the format version")
        .isEqualTo(3);

    // Backup: rewriting to a subdirectory of the original location
    assertThat(RewriteTablePathUtil.newPath("/table/data/file.parquet", "/table", "/table/backup"))
        .isEqualTo("/table/backup/data/file.parquet");
    assertThat(RewriteTablePathUtil.newPath("/table", "/table", "/table/backup"))
        .isEqualTo("/table/backup");

    // Restore: rewriting from subdirectory to parent
    assertThat(
            RewriteTablePathUtil.newPath(
                "/table/backup/data/file.parquet", "/table/backup", "/table"))
        .isEqualTo("/table/data/file.parquet");
    assertThat(RewriteTablePathUtil.newPath("/table/backup", "/table/backup", "/table"))
        .isEqualTo("/table");
  }

  @Test
  public void testReplacePathsTreatsPrefixAsLiteral() {
    assumeThat(formatVersion)
        .as("Path rewriting does not depend on the format version")
        .isEqualTo(3);

    // The '.' in the prefix is a literal character, not a regex wildcard; a location matching the
    // prefix literally is rewritten to the target.
    String sourcePrefix = "s3://bucket/warehouse.db/table";
    String targetPrefix = "s3://bucket/restored.db/table";
    TableMetadata metadata =
        TableMetadata.newTableMetadata(
            SCHEMA, PartitionSpec.unpartitioned(), sourcePrefix, ImmutableMap.of());

    assertThat(RewriteTablePathUtil.replacePaths(metadata, sourcePrefix, targetPrefix).location())
        .isEqualTo(targetPrefix);
  }

  @Test
  public void testReplacePathsRejectsRegexOnlyPrefixMatch() {
    assumeThat(formatVersion)
        .as("Path rewriting does not depend on the format version")
        .isEqualTo(3);

    // Read as a regex, "warehouse.db" would match "warehouseXdb" ('.' matches 'X'). As a literal
    // prefix it must not, so a location that only matches under regex semantics is rejected.
    String sourcePrefix = "s3://bucket/warehouse.db/table";
    String targetPrefix = "s3://bucket/restored.db/table";
    TableMetadata metadata =
        TableMetadata.newTableMetadata(
            SCHEMA,
            PartitionSpec.unpartitioned(),
            "s3://bucket/warehouseXdb/table",
            ImmutableMap.of());

    assertThatThrownBy(
            () -> RewriteTablePathUtil.replacePaths(metadata, sourcePrefix, targetPrefix))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("does not start with");
  }

  @Test
  public void testReplacePathsTargetWithDollarSign() {
    assumeThat(formatVersion)
        .as("Path rewriting does not depend on the format version")
        .isEqualTo(3);

    // '$1' in the target is a literal path segment, not a regex replacement group reference
    // (which previously threw IndexOutOfBoundsException: No group 1).
    String sourcePrefix = "s3://bucket/db/table";
    String targetPrefix = "s3://bucket/cost$1/table";
    TableMetadata metadata =
        TableMetadata.newTableMetadata(
            SCHEMA, PartitionSpec.unpartitioned(), sourcePrefix, ImmutableMap.of());

    assertThat(RewriteTablePathUtil.replacePaths(metadata, sourcePrefix, targetPrefix).location())
        .isEqualTo(targetPrefix);
  }

  @Test
  public void testReplacePathsSourceWithUnbalancedBracket() {
    assumeThat(formatVersion)
        .as("Path rewriting does not depend on the format version")
        .isEqualTo(3);

    // An unbalanced '[' in the prefix would be an invalid regex (PatternSyntaxException); as a
    // literal it matches itself.
    String sourcePrefix = "s3://bucket/db/table[0";
    String targetPrefix = "s3://bucket/db/restored";
    TableMetadata metadata =
        TableMetadata.newTableMetadata(
            SCHEMA, PartitionSpec.unpartitioned(), sourcePrefix, ImmutableMap.of());

    assertThat(RewriteTablePathUtil.replacePaths(metadata, sourcePrefix, targetPrefix).location())
        .isEqualTo(targetPrefix);
  }

  @Test
  public void testReplacePathsSourceWithCharacterClass() {
    assumeThat(formatVersion)
        .as("Path rewriting does not depend on the format version")
        .isEqualTo(3);

    // '[0]' is a valid regex character class matching '0', so as a regex it silently missed the
    // real directory "table[0]" (while matching an unrelated "table0"); as a literal prefix it
    // must match "table[0]".
    String sourcePrefix = "s3://bucket/db/table[0]";
    String targetPrefix = "s3://bucket/db/restored";
    TableMetadata metadata =
        TableMetadata.newTableMetadata(
            SCHEMA, PartitionSpec.unpartitioned(), sourcePrefix, ImmutableMap.of());

    assertThat(RewriteTablePathUtil.replacePaths(metadata, sourcePrefix, targetPrefix).location())
        .isEqualTo(targetPrefix);
  }

  @Test
  public void testReplacePathsWithTrailingSeparatorInPrefix() {
    assumeThat(formatVersion)
        .as("Path rewriting does not depend on the format version")
        .isEqualTo(3);

    // A source prefix with a trailing separator still matches the table location.
    String location = "s3://bucket/warehouse/table";
    TableMetadata metadata =
        TableMetadata.newTableMetadata(
            SCHEMA, PartitionSpec.unpartitioned(), location, ImmutableMap.of());

    TableMetadata replaced =
        RewriteTablePathUtil.replacePaths(metadata, location + "/", "s3://bucket/restored/table");
    assertThat(replaced.location()).isEqualTo("s3://bucket/restored/table");
  }

  @Test
  void replacePathsRewritesRootManifestLocation() {
    assumeThat(formatVersion)
        .as("Path rewriting does not depend on the format version")
        .isEqualTo(3);

    String rootManifestPath = "/metadata/root-manifest.parquet";
    String sourcePrefix = "s3://bucket/warehouse/table";
    String targetPrefix = "s3://bucket/restored/table";
    String sourceRootManifest = sourcePrefix + rootManifestPath;
    String targetRootManifest = targetPrefix + rootManifestPath;
    TableMetadata metadata =
        TableMetadata.newTableMetadata(
            SCHEMA, PartitionSpec.unpartitioned(), sourcePrefix, ImmutableMap.of());
    Snapshot snapshot =
        new BaseSnapshot(
            1 /* sequenceNumber */,
            1L /* snapshotId */,
            null /* parentId */,
            System.currentTimeMillis(),
            DataOperations.APPEND,
            null /* summary */,
            metadata.currentSchemaId(),
            null /* manifestList */,
            sourceRootManifest,
            null /* firstRowId */,
            null /* addedRows */,
            null /* keyId */);
    TableMetadata withRootManifest =
        TableMetadata.buildFrom(metadata).addSnapshot(snapshot).build();

    TableMetadata replaced =
        RewriteTablePathUtil.replacePaths(withRootManifest, sourcePrefix, targetPrefix);

    assertThat(replaced.snapshot(snapshot.snapshotId()).rootManifestLocation())
        .isEqualTo(targetRootManifest);
  }

  @Test
  public void testNewPathTableRename() {
    assumeThat(formatVersion)
        .as("Path rewriting does not depend on the format version")
        .isEqualTo(3);

    // Rename /tableX to /table (target is substring of source name)
    assertThat(RewriteTablePathUtil.newPath("/tableX/data/file.parquet", "/tableX", "/table"))
        .isEqualTo("/table/data/file.parquet");
    assertThat(RewriteTablePathUtil.newPath("/tableX", "/tableX", "/table")).isEqualTo("/table");
    assertThat(RewriteTablePathUtil.newPath("/tableX/metadata/v1.json", "/tableX", "/table"))
        .isEqualTo("/table/metadata/v1.json");

    // Rename /table to /tableX (source is substring of target name)
    assertThat(RewriteTablePathUtil.newPath("/table/data/file.parquet", "/table", "/tableX"))
        .isEqualTo("/tableX/data/file.parquet");
    assertThat(RewriteTablePathUtil.newPath("/table", "/table", "/tableX")).isEqualTo("/tableX");
  }

  @Test
  public void testCombinePaths() {
    assumeThat(formatVersion)
        .as("Path rewriting does not depend on the format version")
        .isEqualTo(3);

    // Normal case: adds separator between base and relative path
    assertThat(RewriteTablePathUtil.combinePaths("/base", "relative/path"))
        .isEqualTo("/base/relative/path");

    // Base already has trailing separator - no double separator
    assertThat(RewriteTablePathUtil.combinePaths("/base/", "relative/path"))
        .isEqualTo("/base/relative/path");

    // Empty relative path - returns absolutePath unchanged (no trailing separator added)
    // This preserves the original path format when combining with empty relative
    assertThat(RewriteTablePathUtil.combinePaths("/base", "")).isEqualTo("/base");
    assertThat(RewriteTablePathUtil.combinePaths("/base/", "")).isEqualTo("/base/");

    // S3 paths
    assertThat(RewriteTablePathUtil.combinePaths("s3://bucket/prefix", "data/file.parquet"))
        .isEqualTo("s3://bucket/prefix/data/file.parquet");
    assertThat(RewriteTablePathUtil.combinePaths("s3://bucket/prefix", ""))
        .isEqualTo("s3://bucket/prefix");

    // Single-level relative path
    assertThat(RewriteTablePathUtil.combinePaths("/base", "file.parquet"))
        .isEqualTo("/base/file.parquet");
  }

  @Test
  public void testFileName() {
    assumeThat(formatVersion)
        .as("Path rewriting does not depend on the format version")
        .isEqualTo(3);

    // Normal file paths
    assertThat(RewriteTablePathUtil.fileName("/path/to/file.parquet")).isEqualTo("file.parquet");
    assertThat(RewriteTablePathUtil.fileName("/a/b/c/data.json")).isEqualTo("data.json");

    // S3 paths
    assertThat(RewriteTablePathUtil.fileName("s3://bucket/warehouse/file.avro"))
        .isEqualTo("file.avro");

    // File directly at root
    assertThat(RewriteTablePathUtil.fileName("/file.txt")).isEqualTo("file.txt");

    // No separator (just filename)
    assertThat(RewriteTablePathUtil.fileName("file.parquet")).isEqualTo("file.parquet");
  }

  @Test
  void rewriteDataManifestCopiesEntriesAfterStartSequenceNumber() throws IOException {
    assumeThat(formatVersion)
        .as("Sequence numbers require format version 2+")
        .isGreaterThanOrEqualTo(2);

    // FILE_A predates the start; FILE_B is a later compaction with an old data sequence number
    ManifestFile manifest =
        writeManifest(
            3L,
            manifestEntry(ManifestEntry.Status.EXISTING, 1L, 1L, 1L, FILE_A),
            manifestEntry(ManifestEntry.Status.EXISTING, 3L, 1L, 3L, FILE_B),
            manifestEntry(ManifestEntry.Status.DELETED, 3L, 3L, 3L, FILE_C));

    RewriteTablePathUtil.RewriteResult<DataFile> result =
        RewriteTablePathUtil.rewriteDataManifest(
            manifest,
            2L,
            Set.of(2L),
            Files.localOutput(temp.resolve("rewritten.avro").toFile()),
            table.io(),
            formatVersion,
            table.specs(),
            RewriteTablePathUtil.PrefixMapping.of("/path/to/", "/path/new/"));

    assertThat(result.copyPlan())
        .containsExactly(Pair.of(FILE_B.location(), "/path/new/data-b.parquet"));
  }

  @Test
  void rewriteDataManifestFallsBackToSnapshotIdsWithoutFileSequenceNumber() throws IOException {
    assumeThat(formatVersion)
        .as("Sequence numbers require format version 2+")
        .isGreaterThanOrEqualTo(2);

    ManifestFile manifest =
        writeManifest(
            2L,
            manifestEntry(ManifestEntry.Status.EXISTING, 1L, 1L, null, FILE_A),
            manifestEntry(ManifestEntry.Status.EXISTING, 2L, 1L, null, FILE_B));

    RewriteTablePathUtil.RewriteResult<DataFile> result =
        RewriteTablePathUtil.rewriteDataManifest(
            manifest,
            5L,
            Set.of(1L),
            Files.localOutput(temp.resolve("rewritten.avro").toFile()),
            table.io(),
            formatVersion,
            table.specs(),
            RewriteTablePathUtil.PrefixMapping.of("/path/to/", "/path/new/"));

    assertThat(result.copyPlan())
        .containsExactly(Pair.of(FILE_B.location(), "/path/new/data-b.parquet"));
  }

  @Test
  void rewriteDataManifestDecidesTiedSequenceNumbersBySnapshot() throws IOException {
    assumeThat(formatVersion)
        .as("Sequence numbers require format version 2+")
        .isGreaterThanOrEqualTo(2);

    // FILE_B was committed outside the start version at the start's sequence number
    ManifestFile manifest =
        writeManifest(
            3L,
            manifestEntry(ManifestEntry.Status.EXISTING, 1L, 2L, 2L, FILE_A),
            manifestEntry(ManifestEntry.Status.EXISTING, 3L, 2L, 2L, FILE_B));

    RewriteTablePathUtil.RewriteResult<DataFile> result =
        RewriteTablePathUtil.rewriteDataManifest(
            manifest,
            2L,
            Set.of(1L),
            Files.localOutput(temp.resolve("rewritten.avro").toFile()),
            table.io(),
            formatVersion,
            table.specs(),
            RewriteTablePathUtil.PrefixMapping.of("/path/to/", "/path/new/"));

    assertThat(result.copyPlan())
        .containsExactly(Pair.of(FILE_B.location(), "/path/new/data-b.parquet"));
  }

  @Test
  void rewriteDeleteManifestCopiesEntriesAfterStartSequenceNumber() throws IOException {
    assumeThat(formatVersion)
        .as("Delete files require format version 2+")
        .isGreaterThanOrEqualTo(2);

    ManifestFile manifest =
        writeManifest(
            2L,
            manifestEntry(ManifestEntry.Status.EXISTING, 1L, 1L, 1L, FILE_A_DELETES),
            manifestEntry(ManifestEntry.Status.EXISTING, 2L, 2L, 2L, FILE_A_EQUALITY_DELETES));

    RewriteTablePathUtil.RewriteResult<DeleteFile> result =
        RewriteTablePathUtil.rewriteDeleteManifest(
            manifest,
            1L,
            Set.of(1L),
            Files.localOutput(temp.resolve("rewritten.avro").toFile()),
            table.io(),
            formatVersion,
            table.specs(),
            RewriteTablePathUtil.PrefixMapping.of("/path/to/", "/path/new/"),
            "/staging/",
            ImmutableMap.of());

    assertThat(result.copyPlan())
        .containsExactly(
            Pair.of(
                FILE_A_EQUALITY_DELETES.location(), "/path/new/data-a-equality-deletes.parquet"));
  }

  @Test
  void rewriteDataManifestKeepsDataSequenceNumberOfAddedEntry() throws IOException {
    assumeThat(formatVersion)
        .as("Sequence numbers require format version 2+")
        .isGreaterThanOrEqualTo(2);

    table.newAppend().appendFile(FILE_A).commit();
    long startSequenceNumber = table.currentSnapshot().sequenceNumber();
    table.newAppend().appendFile(FILE_C).commit();
    long appendSequenceNumber = table.currentSnapshot().sequenceNumber();
    // FILE_B replaces FILE_A with the data sequence number at which the rewrite started
    table
        .newRewrite()
        .deleteFile(FILE_A)
        .addFile(FILE_B)
        .dataSequenceNumber(startSequenceNumber)
        .commit();
    assertThat(table.currentSnapshot().sequenceNumber()).isGreaterThan(appendSequenceNumber);

    Map<String, Long> dataSequenceNumbers = Maps.newHashMap();
    for (ManifestFile manifest : table.currentSnapshot().dataManifests(table.io())) {
      OutputFile output =
          Files.localOutput(
              FileFormat.AVRO.addExtension(
                  temp.resolve("junit" + System.nanoTime()).toFile().toString()));
      RewriteTablePathUtil.rewriteDataManifest(
          manifest,
          0L,
          Set.of(),
          output,
          table.io(),
          formatVersion,
          table.specs(),
          RewriteTablePathUtil.PrefixMapping.of("/path/to/", "/path/new/"));

      try (ManifestReader<DataFile> reader =
          ManifestFiles.read(rewrittenManifest(manifest, output), table.io(), table.specs())) {
        for (ManifestEntry<DataFile> rewritten : reader.liveEntries()) {
          dataSequenceNumbers.put(rewritten.file().location(), rewritten.dataSequenceNumber());
        }
      }
    }

    assertThat(dataSequenceNumbers)
        .as("An added entry should keep its data sequence number")
        .containsOnly(
            entry("/path/new/data-b.parquet", startSequenceNumber),
            entry("/path/new/data-c.parquet", appendSequenceNumber));
  }

  @Test
  void rewriteDeleteManifestKeepsDataSequenceNumberOfAddedEntry() throws IOException {
    assumeThat(formatVersion)
        .as("Delete files require format version 2+")
        .isGreaterThanOrEqualTo(2);

    table.newAppend().appendFile(FILE_A).commit();
    table.newRowDelta().addDeletes(FILE_A_EQUALITY_DELETES).commit();
    long startSequenceNumber = table.currentSnapshot().sequenceNumber();
    table.newAppend().appendFile(FILE_B).commit();
    // the delete file is replaced by one that keeps its data sequence number
    table
        .newRewrite()
        .deleteFile(FILE_A_EQUALITY_DELETES)
        .addFile(FILE_B_EQUALITY_DELETES, startSequenceNumber)
        .commit();
    assertThat(table.currentSnapshot().sequenceNumber()).isGreaterThan(startSequenceNumber);

    Map<String, Long> dataSequenceNumbers = Maps.newHashMap();
    for (ManifestFile manifest : table.currentSnapshot().deleteManifests(table.io())) {
      OutputFile output =
          Files.localOutput(
              FileFormat.AVRO.addExtension(
                  temp.resolve("junit" + System.nanoTime()).toFile().toString()));
      RewriteTablePathUtil.rewriteDeleteManifest(
          manifest,
          0L,
          Set.of(),
          output,
          table.io(),
          formatVersion,
          table.specs(),
          RewriteTablePathUtil.PrefixMapping.of("/path/to/", "/path/new/"),
          "/staging/",
          ImmutableMap.of());

      try (ManifestReader<DeleteFile> reader =
          ManifestFiles.readDeleteManifest(
              rewrittenManifest(manifest, output), table.io(), table.specs())) {
        for (ManifestEntry<DeleteFile> rewritten : reader.liveEntries()) {
          dataSequenceNumbers.put(rewritten.file().location(), rewritten.dataSequenceNumber());
        }
      }
    }

    assertThat(dataSequenceNumbers)
        .as("An added entry should keep its data sequence number")
        .containsOnly(entry("/path/new/data-b-equality-deletes.parquet", startSequenceNumber));
  }

  // the rewritten manifest as the manifest list of the copied table tracks it
  private ManifestFile rewrittenManifest(ManifestFile source, OutputFile rewritten) {
    InputFile input = rewritten.toInputFile();
    ManifestFile copy = source.copy();
    ((StructLike) copy).set(0, input.location());
    ((StructLike) copy).set(1, input.getLength());
    return copy;
  }

  @Test
  void rewriteDataManifestWithoutStartSequenceNumberSkipsStartSnapshots() throws IOException {
    table.newFastAppend().appendFile(FILE_A).commit();
    long startSnapshotId = table.currentSnapshot().snapshotId();
    table.newFastAppend().appendFile(FILE_B).commit();
    table.rewriteManifests().clusterBy(file -> "all").commit();
    ManifestFile manifest =
        Iterables.getOnlyElement(table.currentSnapshot().dataManifests(table.io()));

    RewriteTablePathUtil.RewriteResult<DataFile> result =
        RewriteTablePathUtil.rewriteDataManifest(
            manifest,
            0L,
            Set.of(startSnapshotId),
            Files.localOutput(temp.resolve("rewritten.avro").toFile()),
            table.io(),
            formatVersion,
            table.specs(),
            RewriteTablePathUtil.PrefixMapping.of("/path/to/", "/path/new/"));

    assertThat(result.copyPlan())
        .containsExactly(Pair.of(FILE_B.location(), "/path/new/data-b.parquet"));
  }

  @Test
  public void testRewritingMultiplePositionDeleteEntriesWithinManifestFile() throws IOException {
    assumeThat(formatVersion)
        .as("Delete files only work for format version 2")
        .isGreaterThanOrEqualTo(2);

    String sourcePrefix = "/path/to/";
    String stagingDir = "/staging/";
    String targetPrefix = "/path/new/";

    ManifestFile manifest =
        writeDeleteManifest(formatVersion, 1000L, FILE_A_DELETES, FILE_B_DELETES);

    OutputFile output =
        Files.localOutput(
            FileFormat.AVRO.addExtension(
                temp.resolve("junit" + System.nanoTime()).toFile().toString()));
    RewriteTablePathUtil.RewriteResult<DeleteFile> deleteFileRewriteResult =
        RewriteTablePathUtil.rewriteDeleteManifest(
            manifest,
            0L,
            Set.of(),
            output,
            table.io(),
            formatVersion,
            table.specs(),
            RewriteTablePathUtil.PrefixMapping.of(sourcePrefix, targetPrefix),
            stagingDir,
            ImmutableMap.of());

    assertThat(deleteFileRewriteResult.toRewrite()).hasSize(2);
    assertThat(deleteFileRewriteResult.rewrittenManifestLengths())
        .as("recorded length should be keyed by source path and match the rewritten manifest")
        .containsExactly(entry(manifest.path(), output.toInputFile().getLength()));
  }

  // A position delete entry that is not rewritten (e.g. a DELETED entry not copied to the target)
  // is absent from the measured-size map and must keep its original file_size_in_bytes.
  @Test
  public void testRewriteDeleteManifestFallsBackToOriginalSizeForDeletedEntries()
      throws IOException {
    assumeThat(formatVersion)
        .as("Delete files only work for format version 2+")
        .isGreaterThanOrEqualTo(2);

    String sourcePrefix = "/path/to/";
    String targetPrefix = "/path/new/";
    String stagingDir = "/staging/";

    // FILE_A_DELETES is live, so its rewritten size is measured and supplied; FILE_B_DELETES is a
    // DELETED entry, absent from the size map.
    ManifestFile manifest = deleteManifestWithLiveAndDeletedEntry(FILE_A_DELETES, FILE_B_DELETES);

    long measuredSizeForA = 9999L;
    OutputFile output =
        Files.localOutput(
            FileFormat.AVRO.addExtension(
                temp.resolve("junit" + System.nanoTime()).toFile().toString()));
    RewriteTablePathUtil.rewriteDeleteManifest(
        manifest,
        0L,
        Set.of(),
        output,
        table.io(),
        formatVersion,
        table.specs(),
        RewriteTablePathUtil.PrefixMapping.of(sourcePrefix, targetPrefix),
        stagingDir,
        ImmutableMap.of(FILE_A_DELETES.location(), measuredSizeForA));

    InputFile rewrittenInput = output.toInputFile();
    ManifestFile rewritten =
        new GenericManifestFile(
            rewrittenInput.location(),
            rewrittenInput.getLength(),
            SPEC.specId(),
            ManifestContent.DELETES,
            0L,
            0L,
            1000L,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null);
    int seen = 0;
    try (ManifestReader<DeleteFile> reader =
        ManifestFiles.readDeleteManifest(rewritten, table.io(), table.specs())) {
      for (ManifestEntry<DeleteFile> entry : reader.entries()) {
        seen++;
        if (entry.status() == ManifestEntry.Status.DELETED) {
          assertThat(entry.file().fileSizeInBytes())
              .as("DELETED entry should fall back to its original size")
              .isEqualTo(FILE_B_DELETES.fileSizeInBytes());
        } else {
          assertThat(entry.file().fileSizeInBytes())
              .as("Live entry should use the measured rewritten size")
              .isEqualTo(measuredSizeForA);
        }
      }
    }

    assertThat(seen).as("Both the live and deleted entries should be present").isEqualTo(2);
  }

  private ManifestFile deleteManifestWithLiveAndDeletedEntry(DeleteFile live, DeleteFile deleted)
      throws IOException {
    OutputFile manifestFile =
        Files.localOutput(
            FileFormat.AVRO.addExtension(
                temp.resolve("junit" + System.nanoTime()).toFile().toString()));
    ManifestWriter<DeleteFile> writer =
        ManifestFiles.writeDeleteManifest(formatVersion, SPEC, manifestFile, 1000L);
    try {
      writer.add(live);
      writer.delete(deleted, 1, null);
    } finally {
      writer.close();
    }

    return writer.toManifestFile();
  }

  @Test
  public void testRewriteManifestListStampsMeasuredManifestLengths() throws IOException {
    table.newFastAppend().appendFile(FILE_A).commit();
    table.newFastAppend().appendFile(FILE_B).commit();
    Snapshot snapshot = table.currentSnapshot();
    List<ManifestFile> manifests = snapshot.allManifests(table.io());
    assertThat(manifests).hasSize(2);
    ManifestFile measured = manifests.get(0);
    ManifestFile unmeasured = manifests.get(1);

    String manifestPath = measured.path();
    String sourcePrefix = manifestPath.substring(0, manifestPath.lastIndexOf("/metadata/"));
    String targetPrefix = sourcePrefix + "/relocated";
    String stagingDir = temp.resolve("staging").toString();
    String outputPath = temp.resolve("rewritten-list-" + System.nanoTime() + ".avro").toString();

    long rewrittenLength = measured.length() + 4242L;

    RewriteTablePathUtil.RewriteResult<ManifestFile> result =
        RewriteTablePathUtil.rewriteManifestList(
            snapshot,
            table.io(),
            formatVersion,
            ImmutableMap.of(measured.path(), rewrittenLength),
            ImmutableMap.of(),
            RewriteTablePathUtil.PrefixMapping.of(sourcePrefix, targetPrefix),
            stagingDir,
            outputPath);

    List<ManifestFile> rewritten = ManifestLists.read(table.io().newInputFile(outputPath));
    assertThat(rewritten).hasSize(2);
    Map<String, Long> lengthByPath =
        rewritten.stream().collect(Collectors.toMap(ManifestFile::path, ManifestFile::length));

    String measuredTargetPath =
        RewriteTablePathUtil.newPath(measured.path(), sourcePrefix, targetPrefix);
    String unmeasuredTargetPath =
        RewriteTablePathUtil.newPath(unmeasured.path(), sourcePrefix, targetPrefix);
    assertThat(lengthByPath)
        .as("measured manifest should take the mapped length, keyed by its source path")
        .containsEntry(measuredTargetPath, rewrittenLength);
    assertThat(lengthByPath)
        .as("unmeasured manifest should keep its source length")
        .containsEntry(unmeasuredTargetPath, unmeasured.length());

    assertThat(result.toRewrite())
        .as("only manifests with a measured length should be rewritten")
        .extracting(ManifestFile::path)
        .containsExactly(measured.path());
    assertThat(result.copyPlan())
        .as("the copy plan should cover the staged copy of that manifest only")
        .containsExactly(
            Pair.of(
                RewriteTablePathUtil.stagingPath(measured.path(), sourcePrefix, stagingDir),
                measuredTargetPath));
  }

  @Test
  void rewriteManifestListStampsTargetLengthsOfManifestsItDoesNotCopy() {
    table.newFastAppend().appendFile(FILE_A).commit();
    Snapshot snapshot = table.currentSnapshot();
    ManifestFile manifest = Iterables.getOnlyElement(snapshot.allManifests(table.io()));
    String sourcePrefix = manifest.path().substring(0, manifest.path().lastIndexOf("/metadata/"));
    String outputPath = temp.resolve("rewritten-list-" + System.nanoTime() + ".avro").toString();
    long targetLength = manifest.length() + 4242L;

    RewriteTablePathUtil.RewriteResult<ManifestFile> result =
        RewriteTablePathUtil.rewriteManifestList(
            snapshot,
            table.io(),
            formatVersion,
            ImmutableMap.of(),
            ImmutableMap.of(manifest.path(), targetLength),
            RewriteTablePathUtil.PrefixMapping.of(sourcePrefix, sourcePrefix + "/relocated"),
            temp.resolve("staging").toString(),
            outputPath);

    assertThat(ManifestLists.read(table.io().newInputFile(outputPath)))
        .extracting(ManifestFile::length)
        .as("the manifest should take its length at the target")
        .containsExactly(targetLength);
    assertThat(result.copyPlan()).as("the manifest should not be copied").isEmpty();
  }

  @Test
  public void testRewriteDataManifestRecordsRewrittenLength() throws IOException {
    table.newFastAppend().appendFile(FILE_A).appendFile(FILE_B).commit();
    ManifestFile manifest = table.currentSnapshot().allManifests(table.io()).get(0);

    OutputFile output =
        Files.localOutput(
            FileFormat.AVRO.addExtension(
                temp.resolve("junit" + System.nanoTime()).toFile().toString()));
    RewriteTablePathUtil.RewriteResult<DataFile> result =
        RewriteTablePathUtil.rewriteDataManifest(
            manifest,
            0L,
            Set.of(),
            output,
            table.io(),
            formatVersion,
            table.specs(),
            RewriteTablePathUtil.PrefixMapping.of("/path/to/", "/path/new/"));

    assertThat(result.rewrittenManifestLengths())
        .as("recorded length should be keyed by source path and match the rewritten manifest")
        .containsExactly(entry(manifest.path(), output.toInputFile().getLength()));
  }

  @Test
  public void testRewriteResultAppendMergesManifestLengths() {
    assumeThat(formatVersion)
        .as("Path rewriting does not depend on the format version")
        .isEqualTo(3);

    RewriteTablePathUtil.RewriteResult<DataFile> first = new RewriteTablePathUtil.RewriteResult<>();
    first.addRewrittenManifestLength("/path/to/m1.avro", 10L);
    RewriteTablePathUtil.RewriteResult<DataFile> second =
        new RewriteTablePathUtil.RewriteResult<>();
    second.addRewrittenManifestLength("/path/to/m2.avro", 20L);

    assertThat(first.append(second).rewrittenManifestLengths())
        .containsExactlyInAnyOrderEntriesOf(
            ImmutableMap.of("/path/to/m1.avro", 10L, "/path/to/m2.avro", 20L));
    assertThat(first.rewrittenManifestLengths()).isUnmodifiable();
  }

  @Test
  void rewritePositionDeleteRejectsRowData() {
    assumeThat(formatVersion)
        .as("Path rewriting does not depend on the format version")
        .isEqualTo(3);

    // Simulates a position delete file written by 1.11 or earlier, which could carry the deleted
    // row.
    Schema posDeleteSchema = DeleteSchemaUtil.posDeleteReadSchema(SCHEMA);
    GenericRecord deleteRecord = GenericRecord.create(posDeleteSchema);
    deleteRecord.set(0, "/source/table/data/file.parquet");
    deleteRecord.set(1, 0L);
    deleteRecord.set(2, GenericRecord.create(SCHEMA));

    DeleteFile deleteFile =
        FileMetadata.deleteFileBuilder(PartitionSpec.unpartitioned())
            .ofPositionDeletes()
            .withPath("/source/table/data/deletes.parquet")
            .withFileSizeInBytes(10)
            .withRecordCount(1)
            .build();

    assertThatThrownBy(
            () ->
                RewriteTablePathUtil.rewritePositionDelete(
                    deleteFile,
                    Files.localOutput(java.io.File.createTempFile("junit", null, temp.toFile())),
                    table.io(),
                    PartitionSpec.unpartitioned(),
                    "/source/table",
                    "/target/table",
                    new RowCarryingReaderWriter(deleteRecord)))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("Cannot rewrite position delete file with row data for");
  }

  @Test
  void rewritePositionDeleteWith2FieldReader() throws IOException {
    assumeThat(formatVersion)
        .as("Path rewriting does not depend on the format version")
        .isEqualTo(3);

    File sourceFile =
        new File(
            FileFormat.AVRO.addExtension(
                temp.resolve("source-pos-deletes-" + System.nanoTime()).toString()));
    OutputFile sourceOutput = Files.localOutput(sourceFile);

    String sourcePrefix = temp.toAbsolutePath().toString();
    String targetPrefix = temp.resolve("target").toAbsolutePath().toString();
    String dataFilePath = sourcePrefix + "/data/file.parquet";

    try (PositionDeleteWriter<Void> writer =
        Avro.writeDeletes(sourceOutput)
            .createWriterFunc(DataWriter::create)
            .overwrite()
            .withSpec(PartitionSpec.unpartitioned())
            .buildPositionWriter()) {
      writer.write(PositionDelete.<Void>create().set(dataFilePath, 0L));
    }

    OutputFile targetOutput =
        Files.localOutput(
            FileFormat.AVRO.addExtension(
                temp.resolve("target-pos-deletes-" + System.nanoTime()).toString()));

    // Reader that projects only 2 fields (file_path + pos), simulating an impl that omits row data
    RewriteTablePathUtil.PositionDeleteReaderWriter twoFieldReaderWriter =
        new RewriteTablePathUtil.PositionDeleteReaderWriter() {
          @Override
          public CloseableIterable<Record> reader(
              InputFile inputFile, FileFormat format, PartitionSpec spec) {
            return Avro.read(inputFile)
                .project(DeleteSchemaUtil.pathPosSchema())
                .createResolvingReader(PlannedDataReader::create)
                .build();
          }

          @Override
          public PositionDeleteWriter<Record> writer(
              OutputFile outputFile, FileFormat format, PartitionSpec spec, StructLike partition)
              throws IOException {
            return Avro.writeDeletes(outputFile)
                .createWriterFunc(DataWriter::create)
                .overwrite()
                .withSpec(spec)
                .buildPositionWriter();
          }
        };

    DeleteFile deleteFile =
        FileMetadata.deleteFileBuilder(PartitionSpec.unpartitioned())
            .ofPositionDeletes()
            .withFormat(FileFormat.AVRO)
            .withPath(sourceFile.getAbsolutePath())
            .withFileSizeInBytes(sourceFile.length())
            .withRecordCount(1)
            .build();

    RewriteTablePathUtil.rewritePositionDelete(
        deleteFile,
        targetOutput,
        table.io(),
        PartitionSpec.unpartitioned(),
        sourcePrefix,
        targetPrefix,
        twoFieldReaderWriter);

    List<Record> records = Lists.newArrayList();
    try (CloseableIterable<Record> reader =
        Avro.read(targetOutput.toInputFile())
            .project(DeleteSchemaUtil.pathPosSchema())
            .createResolvingReader(PlannedDataReader::create)
            .build()) {
      reader.forEach(records::add);
    }

    assertThat(records).hasSize(1);
    Record record = records.get(0);
    assertThat(record.get(0)).asString().startsWith(targetPrefix).endsWith("data/file.parquet");
    assertThat(record.get(1)).isEqualTo(0L);
  }

  private static Stream<Arguments> emptyPrefixes() {
    Map<String, String> nullSource = Maps.newHashMap();
    nullSource.put(null, "s3://x/t");
    Map<String, String> nullTarget = Maps.newHashMap();
    nullTarget.put("s3://b/t", null);
    return Stream.of(
        Arguments.of(null, "Invalid location prefixes: null"),
        Arguments.of(ImmutableMap.of(), "Invalid location prefixes: {}"),
        Arguments.of(ImmutableMap.of("", "s3://x/t"), "Invalid source prefix: ''"),
        Arguments.of(nullSource, "Invalid source prefix: 'null'"),
        Arguments.of(
            ImmutableMap.of("s3://b/t", ""),
            "Invalid target prefix for source prefix s3://b/t: ''"),
        Arguments.of(nullTarget, "Invalid target prefix for source prefix s3://b/t: 'null'"));
  }

  @ParameterizedTest
  @MethodSource("emptyPrefixes")
  void prefixMappingRejectsEmptyPrefixes(Map<String, String> prefixes, String message) {
    assumeThat(formatVersion)
        .as("Path rewriting does not depend on the format version")
        .isEqualTo(3);

    assertThatThrownBy(() -> RewriteTablePathUtil.PrefixMapping.of(prefixes))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage(message);
  }

  private static Stream<Arguments> overlappingPrefixes() {
    return Stream.of(
        Arguments.of(
            ImmutableMap.of("s3://b/t", "s3://b/t"),
            "Invalid location prefixes: source prefix s3://b/t overlaps target prefix s3://b/t"),
        Arguments.of(
            ImmutableMap.of("/wh/t", "/wh/t/"),
            "Invalid location prefixes: source prefix /wh/t overlaps target prefix /wh/t/"),
        Arguments.of(
            ImmutableMap.of("/wh/t", "/wh/t/backup"),
            "Invalid location prefixes: source prefix /wh/t overlaps target prefix /wh/t/backup"),
        Arguments.of(
            ImmutableMap.of("s3://b/t", "s3://x/t", "s3://b/t/", "s3://y/t"),
            "Invalid location prefixes: source prefix s3://b/t overlaps source prefix s3://b/t/"),
        Arguments.of(
            ImmutableMap.of("s3://b/t", "s3://x/t", "s3://b/t/data", "s3://y/t"),
            "Invalid location prefixes: source prefix s3://b/t overlaps source prefix s3://b/t/data"),
        Arguments.of(
            ImmutableMap.of("s3://a/t", "s3://x/t", "s3://b/t", "s3://x/t"),
            "Invalid location prefixes: target prefix s3://x/t overlaps target prefix s3://x/t"),
        Arguments.of(
            ImmutableMap.of("s3://a/t", "s3://x/t", "s3://b/t", "s3://x/t/data"),
            "Invalid location prefixes: target prefix s3://x/t overlaps target prefix s3://x/t/data"),
        Arguments.of(
            ImmutableMap.of("hdfs://nn/t", "s3://b/t/copy", "s3://b/t", "s3://x/t"),
            "Invalid location prefixes: source prefix s3://b/t overlaps target prefix s3://b/t/copy"),
        Arguments.of(
            ImmutableMap.of("s3://a/t", "s3://x", "s3://x/t", "s3://y/t"),
            "Invalid location prefixes: source prefix s3://x/t overlaps target prefix s3://x"));
  }

  @ParameterizedTest
  @MethodSource("overlappingPrefixes")
  void prefixMappingRejectsOverlappingPrefixes(Map<String, String> prefixes, String message) {
    assumeThat(formatVersion)
        .as("Path rewriting does not depend on the format version")
        .isEqualTo(3);

    assertThatThrownBy(() -> RewriteTablePathUtil.PrefixMapping.of(prefixes))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage(message);
  }

  @Test
  void prefixMappingRewritesPathsUnderEachSourcePrefix() {
    assumeThat(formatVersion)
        .as("Path rewriting does not depend on the format version")
        .isEqualTo(3);

    RewriteTablePathUtil.PrefixMapping prefixes =
        RewriteTablePathUtil.PrefixMapping.of(
            ImmutableMap.of(
                "s3://b/t", "s3://dr/t",
                "s3://b/t-data", "s3://dr/t-data",
                "hdfs://nn/meta/t", "s3://dr/t-metadata"));

    assertThat(prefixes.newPath("s3://b/t")).isEqualTo("s3://dr/t");
    assertThat(prefixes.newPath("s3://b/t/data/f.parquet")).isEqualTo("s3://dr/t/data/f.parquet");
    assertThat(prefixes.newPath("s3://b/t-data/f.parquet")).isEqualTo("s3://dr/t-data/f.parquet");
    assertThat(prefixes.newPath("hdfs://nn/meta/t/v1.metadata.json"))
        .isEqualTo("s3://dr/t-metadata/v1.metadata.json");
  }

  @Test
  void prefixMappingRejectsPathOutsideSourcePrefixes() {
    assumeThat(formatVersion)
        .as("Path rewriting does not depend on the format version")
        .isEqualTo(3);

    RewriteTablePathUtil.PrefixMapping prefixes =
        RewriteTablePathUtil.PrefixMapping.of(
            ImmutableMap.of("s3://b/t", "s3://dr/t", "s3://b/t-data", "s3://dr/t-data"));

    assertThatThrownBy(() -> prefixes.newPath("s3://b/t2/f.parquet"))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage(
            "Path s3://b/t2/f.parquet does not start with any of [s3://b/t/, s3://b/t-data/]");
  }

  @Test
  void prefixMappingStagesEachSourcePrefixApart() {
    assumeThat(formatVersion)
        .as("Path rewriting does not depend on the format version")
        .isEqualTo(3);

    RewriteTablePathUtil.PrefixMapping prefixes =
        RewriteTablePathUtil.PrefixMapping.of(
            ImmutableMap.of("hdfs://nn2/t", "s3://dr/t", "hdfs://nn1/t", "s3://dr/t-nn1"));

    assertThat(prefixes.stagingPath("hdfs://nn1/t/metadata/v1.metadata.json", "/staging/"))
        .as("Staging directories follow the sorted source prefixes, not the map order")
        .isEqualTo("/staging/0/metadata/v1.metadata.json");
    assertThat(prefixes.stagingPath("hdfs://nn2/t/metadata/v1.metadata.json", "/staging/"))
        .isEqualTo("/staging/1/metadata/v1.metadata.json");
  }

  @Test
  void prefixMappingRoundTripsThroughSerialization() throws IOException, ClassNotFoundException {
    assumeThat(formatVersion)
        .as("Path rewriting does not depend on the format version")
        .isEqualTo(3);

    RewriteTablePathUtil.PrefixMapping prefixes =
        RewriteTablePathUtil.PrefixMapping.of(
            ImmutableMap.of("s3://b/t", "s3://dr/t", "s3://imports/t", "s3://dr/t-imported"));
    String path = "s3://imports/t/dt=1/000000_0";

    RewriteTablePathUtil.PrefixMapping javaCopy = TestHelpers.roundTripSerialize(prefixes);
    RewriteTablePathUtil.PrefixMapping kryoCopy =
        TestHelpers.KryoHelpers.roundTripSerialize(prefixes);

    assertThat(javaCopy.newPath(path)).isEqualTo(prefixes.newPath(path));
    assertThat(javaCopy.stagingPath(path, "/staging/"))
        .isEqualTo(prefixes.stagingPath(path, "/staging/"));
    assertThat(kryoCopy.newPath(path)).isEqualTo(prefixes.newPath(path));
    assertThat(kryoCopy.stagingPath(path, "/staging/"))
        .isEqualTo(prefixes.stagingPath(path, "/staging/"));
    assertThatThrownBy(() -> javaCopy.newPath("s3://other/f"))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Path s3://other/f does not start with any of [s3://b/t/, s3://imports/t/]");
    assertThatThrownBy(() -> kryoCopy.newPath("s3://other/f"))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Path s3://other/f does not start with any of [s3://b/t/, s3://imports/t/]");
  }

  @Test
  void replacePathsRewritesEachLocationUnderItsOwnPrefix() {
    assumeThat(formatVersion)
        .as("Path rewriting does not depend on the format version")
        .isEqualTo(3);

    TableMetadata metadata =
        TableMetadata.newTableMetadata(
            SCHEMA,
            PartitionSpec.unpartitioned(),
            "s3://b/t",
            ImmutableMap.of(
                TableProperties.WRITE_DATA_LOCATION, "s3://data/t",
                TableProperties.WRITE_METADATA_LOCATION, "hdfs://nn/meta/t"));
    RewriteTablePathUtil.PrefixMapping prefixes =
        RewriteTablePathUtil.PrefixMapping.of(
            ImmutableMap.of(
                "s3://b/t", "s3://dr/t",
                "s3://data/t", "s3://dr/t-data",
                "hdfs://nn/meta/t", "s3://dr/t-metadata"));

    TableMetadata replaced = RewriteTablePathUtil.replacePaths(metadata, prefixes);

    assertThat(replaced.location()).isEqualTo("s3://dr/t");
    assertThat(replaced.properties())
        .containsEntry(TableProperties.WRITE_DATA_LOCATION, "s3://dr/t-data")
        .containsEntry(TableProperties.WRITE_METADATA_LOCATION, "s3://dr/t-metadata");
  }

  @Test
  void rewritePositionDeleteRewritesRowsUnderEachSourcePrefix() throws IOException {
    assumeThat(formatVersion)
        .as("Path rewriting does not depend on the format version")
        .isEqualTo(3);

    String tablePrefix = temp.resolve("table").toAbsolutePath().toString();
    DeleteFile deleteFile =
        writeAvroPositionDeletes(
            tablePrefix + "/data/deletes.avro",
            ImmutableList.of(
                Pair.of("/a/t/f1.parquet", 0L),
                Pair.of("/a/t/f1.parquet", 1L),
                Pair.of("/b/t/f2.parquet", 0L)));
    RewriteTablePathUtil.PrefixMapping prefixes =
        RewriteTablePathUtil.PrefixMapping.of(
            ImmutableMap.of(
                tablePrefix,
                temp.resolve("target").toAbsolutePath().toString(),
                "/a/t",
                "/c/t",
                "/b/t",
                "/z/t"));
    OutputFile output = Files.localOutput(temp.resolve("rewritten-deletes.avro").toFile());

    RewriteTablePathUtil.rewritePositionDelete(
        deleteFile,
        output,
        table.io(),
        PartitionSpec.unpartitioned(),
        prefixes,
        new AvroPositionDeleteReaderWriter());

    assertThat(readAvroPositionDeletes(output.toInputFile()))
        .containsExactly(
            Pair.of("/c/t/f1.parquet", 0L),
            Pair.of("/c/t/f1.parquet", 1L),
            Pair.of("/z/t/f2.parquet", 0L));
  }

  @Test
  void rewritePositionDeleteWritesRowsInTargetPrefixOrder() throws IOException {
    assumeThat(formatVersion)
        .as("Path rewriting does not depend on the format version")
        .isEqualTo(3);

    String tableLocation = temp.resolve("b/t").toAbsolutePath().toString();
    String dataLocation = temp.resolve("data/t").toAbsolutePath().toString();
    String tableTarget = temp.resolve("dr/t").toAbsolutePath().toString();
    String dataTarget = temp.resolve("dr/t-data").toAbsolutePath().toString();
    DeleteFile deleteFile =
        writeAvroPositionDeletes(
            tableLocation + "/data/deletes.avro",
            ImmutableList.of(
                Pair.of(tableLocation + "/data/f1.parquet", 0L),
                Pair.of(dataLocation + "/f2.parquet", 0L)));
    RewriteTablePathUtil.PrefixMapping prefixes =
        RewriteTablePathUtil.PrefixMapping.of(
            ImmutableMap.of(tableLocation, tableTarget, dataLocation, dataTarget));
    OutputFile output = Files.localOutput(temp.resolve("rewritten-deletes.avro").toFile());

    RewriteTablePathUtil.rewritePositionDelete(
        deleteFile,
        output,
        table.io(),
        PartitionSpec.unpartitioned(),
        prefixes,
        new AvroPositionDeleteReaderWriter());

    assertThat(readAvroPositionDeletes(output.toInputFile()))
        .as("Rows should stay sorted although t-data sorts before t")
        .containsExactly(
            Pair.of(dataTarget + "/f2.parquet", 0L), Pair.of(tableTarget + "/data/f1.parquet", 0L));
  }

  @Test
  void rewriteDeleteManifestRewritesReferencesUnderTheirOwnPrefix() throws IOException {
    assumeThat(formatVersion)
        .as("Delete files only work for format version 2+")
        .isGreaterThanOrEqualTo(2);

    DataFile dataFile =
        DataFiles.builder(SPEC).copy(FILE_A).withPath("/b/t/data/f.parquet").build();
    DeleteFile deleteFile =
        FileMetadata.deleteFileBuilder(SPEC)
            .copy(newDeletes(dataFile))
            .withPath("/a/t/data/deletes")
            .build();
    ManifestFile manifest = writeDeleteManifest(formatVersion, 1000L, deleteFile);
    OutputFile output =
        Files.localOutput(
            FileFormat.AVRO.addExtension(
                temp.resolve("junit" + System.nanoTime()).toFile().toString()));
    RewriteTablePathUtil.PrefixMapping prefixes =
        RewriteTablePathUtil.PrefixMapping.of(ImmutableMap.of("/a/t", "/x/t", "/b/t", "/y/t"));

    RewriteTablePathUtil.rewriteDeleteManifest(
        manifest,
        0L,
        Set.of(),
        output,
        table.io(),
        formatVersion,
        table.specs(),
        prefixes,
        "/staging/",
        ImmutableMap.of());

    try (ManifestReader<DeleteFile> reader =
        ManifestFiles.readDeleteManifest(
            rewrittenManifest(manifest, output), table.io(), table.specs())) {
      DeleteFile rewritten = Iterables.getOnlyElement(reader);
      assertThat(rewritten.location()).isEqualTo("/x/t/data/deletes");
      assertThat(ContentFileUtil.referencedDataFileLocation(rewritten))
          .isEqualTo("/y/t/data/f.parquet");
    }
  }

  private static DeleteFile writeAvroPositionDeletes(
      String location, List<Pair<String, Long>> deletes) throws IOException {
    File file = new File(location);
    try (PositionDeleteWriter<Record> writer =
        new AvroPositionDeleteReaderWriter()
            .writer(
                Files.localOutput(file), FileFormat.AVRO, PartitionSpec.unpartitioned(), null)) {
      for (Pair<String, Long> delete : deletes) {
        writer.write(PositionDelete.<Record>create().set(delete.first(), delete.second()));
      }
    }

    return FileMetadata.deleteFileBuilder(PartitionSpec.unpartitioned())
        .ofPositionDeletes()
        .withFormat(FileFormat.AVRO)
        .withPath(file.getAbsolutePath())
        .withFileSizeInBytes(file.length())
        .withRecordCount(deletes.size())
        .build();
  }

  private static List<Pair<String, Long>> readAvroPositionDeletes(InputFile file)
      throws IOException {
    List<Pair<String, Long>> rows = Lists.newArrayList();
    try (CloseableIterable<Record> reader =
        new AvroPositionDeleteReaderWriter()
            .reader(file, FileFormat.AVRO, PartitionSpec.unpartitioned())) {
      for (Record record : reader) {
        rows.add(Pair.of(record.get(0).toString(), (Long) record.get(1)));
      }
    }

    return rows;
  }

  private static class AvroPositionDeleteReaderWriter
      implements RewriteTablePathUtil.PositionDeleteReaderWriter {
    @Override
    public CloseableIterable<Record> reader(
        InputFile inputFile, FileFormat format, PartitionSpec spec) {
      return Avro.read(inputFile)
          .project(DeleteSchemaUtil.pathPosSchema())
          .createResolvingReader(PlannedDataReader::create)
          .build();
    }

    @Override
    public PositionDeleteWriter<Record> writer(
        OutputFile outputFile, FileFormat format, PartitionSpec spec, StructLike partition)
        throws IOException {
      return Avro.writeDeletes(outputFile)
          .createWriterFunc(DataWriter::create)
          .overwrite()
          .withSpec(spec)
          .buildPositionWriter();
    }
  }

  /** Returns one position delete record that carries row data, as 1.11 and earlier could write. */
  private static class RowCarryingReaderWriter
      implements RewriteTablePathUtil.PositionDeleteReaderWriter {
    private final Record record;

    RowCarryingReaderWriter(Record record) {
      this.record = record;
    }

    @Override
    public CloseableIterable<Record> reader(
        InputFile inputFile, FileFormat format, PartitionSpec spec) {
      return CloseableIterable.withNoopClose(ImmutableList.of(record));
    }

    @Override
    public PositionDeleteWriter<Record> writer(
        OutputFile outputFile, FileFormat format, PartitionSpec spec, StructLike partition) {
      throw new AssertionError("Should not open a writer for a file that carries row data");
    }
  }
}
