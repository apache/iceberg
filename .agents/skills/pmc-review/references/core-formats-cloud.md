<!--
  Licensed to the Apache Software Foundation (ASF) under one
  or more contributor license agreements.  See the NOTICE file
  distributed with this work for additional information
  regarding copyright ownership.  The ASF licenses this file
  to you under the Apache License, Version 2.0 (the
  "License"); you may not use this file except in compliance
  with the License.  You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

  Unless required by applicable law or agreed to in writing,
  software distributed under the License is distributed on an
  "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
  KIND, either express or implied.  See the License for the
  specific language governing permissions and limitations
  under the License.
-->

## 5. Core, file formats, cloud, and build

Scope: rules tagged core, formats, cloud, or build. Cross-cutting rules are in SKILL.md; public-API rules are in api-spec-rest.md.

### Consensus rules (3+ PMC members)

- [PMC-5.1] **Make resource lifecycles explicit: null-safe, idempotent `close()`; clients owned by the FileIO or catalog, not created per stream; no JVM shutdown hooks** — members: rdblue, nastra, danielcweeks, singhpk, aokolnychyi — `CloseableGroup`, `IoUtils.closeQuietlyV2`; executors only when enabled.
  Why: "`fileIO` could be null at this point if initialization failed and close is called immediately" — nastra

- [PMC-5.2] **Scan planning and metrics are per-scan contracts: refinements return new scans, `ScanMetrics` is not shared across refinements, and planning honors `filter()`, `shouldIgnoreResiduals()`, and `isCaseSensitive()`** — members: rdblue, aokolnychyi, nastra — Count delete files and deleted entries separately; `TableScanContext` holds options; cache evaluators per spec.
  Why: "what we report here will function as a contract, so we should get it right the first time around" — rdblue

- [PMC-5.3] **Key StructLike data with `StructLikeMap`, `StructLikeSet`, `PartitionMap`, or `PartitionSet`, or compare with `StructLikeWrapper`; never a plain `Map`/`Set` or `Objects.equals`** — members: rdblue, aokolnychyi, RussellSpitzer — Hash with `JavaHashes.struct(...)` because `StructLike` has no hash.
  Why: "We shouldn't use a regular map with `StructLike` keys." — aokolnychyi

- [PMC-5.4] **Metrics and bounds must be provably correct or omitted: null means "not collected", never under-cover a range, key by field ID, and drop untrustworthy bounds rather than fail the write** — members: rdblue, szehon, stevenzwu — Check `MetricsUtil`, `ParquetUtil.fileMetrics`; `containsKey`, not `value != null`; bloom filters hash with the file's Parquet type; `Float.isNaN` for NaN bounds; malformed geometry drops column bounds.
  Why: "Dropping the box is safe where throwing is not, because metrics are optional." — szehon

- [PMC-5.5] **Declare dependency versions in `gradle/libs.versions.toml`, with no version ranges and no inline versions in `build.gradle`** — members: nastra, rdblue, pvary — `libs.*` references so Dependabot works; `compileOnly` for Hadoop; relocate only bundled packages, under `org.apache.iceberg.relocated`.
  Why: "this should be referencing the version defined in `libs.versions.toml`" — nastra

- [PMC-5.6] **Keep LICENSE and NOTICE equal to what the runtime jar actually bundles** — members: rdblue, danielcweeks, nastra, RussellSpitzer, amogh — Trace entries in the shaded jar (`zipgrep`, relocations, runtime-deps); exclude provided and test-only deps; no versions in license text; the same fix in every runtime bundle (Spark, Flink, Kafka Connect); update LICENSE and NOTICE in the change that adds the dependency.
  Why: "We need to verify this addition is captured in LICENSE/NOTICE files." — danielcweeks

- [PMC-5.7] **Review every new build dependency or plugin for license, purpose, and jar-size impact before adding it** — members: singhpk, RussellSpitzer, pvary, danielcweeks — Check SPDX versus copyright; prefer an existing library; no new Hadoop deps.
  Why: "I've grown very paranoid of adding things to the build with all the supply chain attacks lately" — RussellSpitzer

- [PMC-5.8] **Walk nested Parquet and ORC schemas with `ParquetTypeVisitor`, `TypeWithSchemaVisitor`, or `OrcSchemaWithTypeVisitor`; never assign field IDs to columns that lack them** — members: rdblue, pvary, danielcweeks — Columns without IDs are ignored; apply name mapping once; use `Type.isVariantType()` for variant checks.
  Why: "we need to use an implementation of `TypeWithSchemaVisitor`, since we can have a array<struct<...>>" — pvary

- [PMC-5.9] **Treat locations as opaque strings: no `java.net.URI` parsing, and prefix matches must respect the `/` boundary** — members: danielcweeks, rdblue, stevenzwu — Check `LocationUtil`, `RelativePathUtil`, `S3URI`, `ADLSLocation`; relativize only when the prefix is followed by `/`; listings and deletes rebuild full `s3://bucket/key` locations.
  Why: "we strictly avoid URI because there are issues with how it parses paths." — danielcweeks

- [PMC-5.10] **Retry only known transient failures, with low counts; make bulk deletes best-effort and leave batching to FileIO** — members: danielcweeks, rdblue, amogh (older), aokolnychyi (older) — `SupportsBulkOperations`; `Tasks.foreach(...).retry(...)`; report failures at the end; retry on throttling or 503, not on NotFound; default retry flags to false.
  Why: "The compounding effect of high retry values has a multiplicative effect for the overall job." — danielcweeks

### Specialist rules (1–2 members, correctness-critical or emphatic)

- [PMC-5.11] **Nothing runs after `TableOperations.commit`; keep commit validations as independent `if` checks; walk ancestry with `SnapshotUtil`; any commit-skipping shortcut must be provably safe** — rdblue, aokolnychyi — Check `SnapshotProducer`, `MergingSnapshotProducer`, `BaseOverwriteFiles`.
  Why: "Anything after the `commit` call creates a risk that the result of a successful commit is hidden by an error in the later code." — rdblue

- [PMC-5.12] **File cleanup is reachability-based: branches, tags, staged, and detached snapshots keep their files; never delete when analysis failed; fail on incompatible options instead of falling back** — amogh — Check `RemoveSnapshots`, `IncrementalFileCleanup`, `FileCleanupStrategy`, `ManifestFilterManager`; refs are retained unless explicitly expired.
  Why: "Snapshot IDs are guaranteed to be unique but not necessarily monotonically increasing" — amogh

- [PMC-5.13] **Concurrent deletes are always validated in commit conflict checks; mirror sibling validators such as `validateNoConflictingDeletes` and `validateFromSnapshot`** — aokolnychyi (older) — Check `MergingSnapshotProducer` and `ReplacePartitions`/`OverwriteFiles` consistency.
  Why: "validating concurrent deletes is required to avoid corrupting the table." — aokolnychyi

- [PMC-5.14] **Gate version-specific behavior centrally: v2+ features check `formatVersion >= 2` with a clear error for v1 tables, and the check covers every write path** — rdblue, danielcweeks — Use named constants (`ManifestWriter.UNASSIGNED_SEQ`, not `-1`); v4 checks must cover `appendManifests()` or files are silently dropped.
  Why: "Files written by Iceberg must always conform to the Iceberg spec." — rdblue

- [PMC-5.15] **Route metadata changes through `TableMetadata.Builder` and `MetadataUpdate`: new operations add to `changes`, `apply()` returns the final state, and transition checks live in the builders** — rdblue, nastra — Requirements belong in `UpdateRequirements`; Immutables-based builders mirror `TableMetadata.Builder`.
  Why: "Instead, this needs to add a change to `changes`. That way it is sent to REST services." — rdblue

- [PMC-5.16] **Hold decrypted keys no longer than needed, and keep key metadata opaque until `EncryptingFileIO`; KMS key properties in metadata.json (`kms-type`, `kms-impl`) stay consistent across catalogs** — rdblue, singhpk — Check `unwrapKey` caching with time eviction; test tampered and bad-AAD cases.
  Why: "Callers should not hold on to the key any longer than needed." — rdblue

- [PMC-5.17] **Format logic stays in the format model (`ParquetFormatModel`); engines go through `FormatModelRegistry`, not per-format switches, and apply delete filters themselves** — pvary, rdblue — Surface unsupported types through the format's capability list instead of hiding them in engine code.
  Why: "There should not be any FileFormat related thing here. ParquetFormatModel should contain this logic as this is parquet specific." — pvary

- [PMC-5.18] **Table properties are hints and must not carry correctness information** — RussellSpitzer — Anything a reader needs for correctness belongs in metadata or the snapshot.
  Why: "Table properties are hints and must not carry correctness information (PR 11620)." — RussellSpitzer

- [PMC-5.19] **Metadata tables stay correct under partition evolution: an indeterminate partition match is ROWS_MIGHT_MATCH, and new columns go last** — szehon — Check `PartitionsTable`, `BaseFilesTable`, `ManifestEvaluator` use with evolved specs.
  Why: "small risk some user is selecting some columns by position... put it in the middle only if there's a compelling reason." — szehon
