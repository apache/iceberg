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

## Core, file formats, cloud, and build

Scope: rules tagged core, formats, cloud, or build, plus rules whose subject is core code. Cross-cutting style, naming, docs, and public-API rules sit in the other areas.

### Consensus rules (3+ PMC members)

- **Keep per-row and per-file hot paths free of streams, boxing, copies, and repeated checks; build evaluators, specs, and projections once, outside the loop** — members: rdblue, amogh, aokolnychyi, pvary, singhpk — Check `DeleteFileIndex`, `BaseFile`, `BaseFileScanTask`, `DeleteFilter`, `TrackedFileStruct`; per-spec `LoadingCache<Integer, ManifestEvaluator>`; back perf claims with JMH.
  Why: "It is called in a tight loop and our previous profiling showed that all this cost adds up at scale." — aokolnychyi

- **Reuse existing utilities and shared bases instead of copying logic or adding dependencies** — members: rdblue, amogh, aokolnychyi, pvary, nastra, RussellSpitzer, singhpk, stevenzwu, szehon, danielcweeks — Check `Tasks.foreach`, `ParallelIterable`, `PropertyUtil`, `SnapshotUtil`, `TypeUtil`, `ByteBuffers.toByteArray`, `DateTimeUtil`, `LocationUtil`, `ContentFileUtil`, `CatalogUtil.deleteFiles`, `DeleteFileSet`, `DynConstructors`/`DynClasses`; relocated Guava only, no commons-lang3.
  Why: "We should reuse as much as possible" — amogh

- **Validate at entry points with `Preconditions`; messages are capitalized, name the offending value, and state what is wrong** — members: rdblue, nastra, RussellSpitzer, stevenzwu, singhpk, amogh, aokolnychyi, szehon, danielcweeks — Use `checkArgument` for inputs and `checkState` for internal state; `Invalid X: null` or `Cannot <op>: <reason>`; `%s` args, not concatenation; IAE over NPE; no class or variable names in messages.
  Why: "it indicates that a wrong argument was passed in a clearer way than a NPE" — nastra

- **Never swallow or silently skip a failure: rethrow the original exception, wrap IO errors with their cause, and fail instead of logging and continuing** — members: rdblue, aokolnychyi, danielcweeks, singhpk, szehon — No `catch` that returns false or null; `UncheckedIOException`; `ExceptionUtil.runSafely`; `closeQuietly` only for cleanup that must not mask the real failure.
  Why: "In Iceberg, you should never suppress an exception that was caught. You can add context, but always wrap the exception." — rdblue

- **On unknown commit state, throw `CommitStateUnknownException` and delete nothing; throw `CommitFailedException` only when refresh-and-retry is safe** — members: rdblue, danielcweeks, aokolnychyi (older), RussellSpitzer (older), pvary (older) — Only `CommitFailedException` triggers cleanup of data files, manifests, and metadata.json in `SnapshotProducer`; treat a 5xx on commit as unknown; `NotFoundException` only for files, `NoSuchTableException`/`NoSuchNamespaceException` for catalog objects; drop operations are idempotent.
  Why: "I am strongly against deleting files when we are not sure of the state." — RussellSpitzer

- **Return `Iterable`/`CloseableIterable` lazily instead of `Stream`, `List`, or callbacks, and close every iterable you open** — members: rdblue, aokolnychyi, pvary, szehon — try-with-resources or `finally`; `CloseableGroup` for several resources; `ParallelIterable` in planning.
  Why: "Iterable provides something that can be iterated over multiple times ... does not need to load anything into memory." — rdblue

- **Make resource lifecycles explicit: null-safe, idempotent `close()`; clients owned by the FileIO or catalog, not created per stream; no JVM shutdown hooks** — members: rdblue, nastra, danielcweeks, singhpk, aokolnychyi — `CloseableGroup`, `IoUtils.closeQuietlyV2`; executors only when enabled.
  Why: "`fileIO` could be null at this point if initialization failed and close is called immediately" — nastra

- **Keep shared mutable state minimal: publish lazy fields with `volatile` and double-checked locking, use `ConcurrentMap` for shared maps, and merge results after the parallel phase** — members: amogh, szehon, singhpk, rdblue, nastra, danielcweeks — Init lazy fields to null; use the `client()` accessor, not the field, after serde; no `synchronized` where collection is single-threaded.
  Why: "we should try to keep that state small where we can" — amogh

- **Scan planning and metrics are per-scan contracts: refinements return new scans, `ScanMetrics` is not shared across refinements, and planning honors `filter()`, `shouldIgnoreResiduals()`, and `isCaseSensitive()`** — members: rdblue, aokolnychyi, nastra — Count delete files and deleted entries separately; `TableScanContext` holds options; cache evaluators per spec.
  Why: "what we report here will function as a contract, so we should get it right the first time around" — rdblue

- **Key StructLike data with `StructLikeMap`, `StructLikeSet`, `PartitionMap`, or `PartitionSet`, or compare with `StructLikeWrapper`; never a plain `Map`/`Set` or `Objects.equals`** — members: rdblue, aokolnychyi, RussellSpitzer — Hash with `JavaHashes.struct(...)` because `StructLike` has no hash.
  Why: "We shouldn't use a regular map with `StructLike` keys." — aokolnychyi

- **Keep configuration small and in the owning layer: table properties only for options every engine uses; engine options under an engine prefix; file IO options in `XxxProperties`; kebab-case with units; default off; every property needs a consumer** — members: rdblue, aokolnychyi, danielcweeks, nastra, amogh, stevenzwu, RussellSpitzer — Check `TableProperties`, `SparkSQLProperties`, `S3FileIOProperties`, `GCPProperties`, `AzureProperties`; wrap `Map<String,String>` in `XxxProperties.from(...)`; reuse an existing property (for example `commit.manifest.min-count-to-merge`) before adding one; fix the root cause rather than add a workaround flag.
  Why: "Table properties are used for more generally useful options." — rdblue

- **Add nothing until a caller in the change needs it; delete unused methods, overloads, and wrappers** — members: rdblue, nastra, danielcweeks, pvary, stevenzwu, amogh — Reject interfaces with one implementation, wrappers that only mirror a client, empty managers, and config without a consumer.
  Why: "We can always expose more, but it's hard to go the other way." — rdblue

- **Keep core and format classes package-private by default; make a type public only when a caller outside the package needs it** — members: rdblue, amogh, aokolnychyi, danielcweeks, nastra, pvary, RussellSpitzer, stevenzwu, singhpk — Prefer a public interface over a package-private implementation; use `@Internal` or `@VisibleForTesting` when unavoidable; no Hadoop, Guava, Jackson, Avro, or HTTP types in public signatures. (Cross-ref the api area.)
  Why: "Let's keep all of this package-private until we need to expose it." — rdblue

- **Log at the right level: INFO for normal flow, WARN only for recoverable problems someone should act on, no per-call logs, no log-and-rethrow** — members: rdblue, amogh, stevenzwu — Log configuration once at `initialize`; pass the exception as the cause, not `toString()`.
  Why: "WARN is reserved for problems that someone should know about that are recoverable." — rdblue

- **Metrics and bounds must be provably correct or omitted: null means "not collected", never under-cover a range, and key by field ID** — members: rdblue, szehon, stevenzwu — Check `MetricsUtil`, `ParquetUtil.fileMetrics`; `containsKey`, not `value != null`; bloom filters hash with the file's Parquet type; `Float.isNaN` for NaN bounds.
  Why: "Dropping the box is safe where throwing is not, because metrics are optional." — szehon

- **Declare dependency versions in `gradle/libs.versions.toml` (or `versions.props`), with no version ranges and no inline versions in `build.gradle`** — members: nastra, rdblue, pvary — `libs.*` references so Dependabot works; `compileOnly` for Hadoop; relocate only bundled packages, under `org.apache.iceberg.relocated`.
  Why: "this should be referencing the version defined in `libs.versions.toml`" — nastra

- **Keep LICENSE and NOTICE equal to what the runtime jar actually bundles** — members: rdblue, danielcweeks, nastra, RussellSpitzer, amogh — Trace entries in the shaded jar (`zipgrep`, relocations, runtime-deps); exclude provided and test-only deps; no versions in license text; the same fix in every runtime bundle (Spark, Flink, Kafka Connect); update LICENSE and NOTICE in the change that adds the dependency.
  Why: "We need to verify this addition is captured in LICENSE/NOTICE files." — danielcweeks

- **Review every new build dependency or plugin for license, purpose, and jar-size impact before adding it** — members: singhpk, RussellSpitzer, pvary, danielcweeks — Check SPDX versus copyright; prefer an existing library; no new Hadoop deps.
  Why: "I've grown very paranoid of adding things to the build with all the supply chain attacks lately" — RussellSpitzer

- **Walk nested Parquet and ORC schemas with `ParquetTypeVisitor` or `TypeWithSchemaVisitor`; never assign field IDs to columns that lack them** — members: rdblue, pvary, danielcweeks — Columns without IDs are ignored; apply name mapping once; use `Type.isVariantType()` for variant checks.
  Why: "we need to use an implementation of `TypeWithSchemaVisitor`, since we can have a array<struct<...>>" — pvary

- **Treat locations as opaque strings: no `java.net.URI` parsing, and prefix matches must respect the `/` boundary** — members: danielcweeks, rdblue, stevenzwu — Check `LocationUtil`, `RelativePathUtil`, `S3URI`, `ADLSLocation`; relativize only when the prefix is followed by `/`; listings and deletes rebuild full `s3://bucket/key` locations.
  Why: "we strictly avoid URI because there are issues with how it parses paths." — danielcweeks

- **Retry only known transient failures, with low counts; make bulk deletes best-effort and leave batching to FileIO** — members: danielcweeks, rdblue, amogh (older), aokolnychyi (older) — `SupportsBulkOperations`; `Tasks.foreach(...).retry(...)`; report failures at the end; retry on throttling or 503, not on NotFound; default retry flags to false.
  Why: "The compounding effect of high retry values has a multiplicative effect for the overall job." — danielcweeks

### Specialist rules (1–2 members, correctness-critical or emphatic)

- **Nothing runs after `TableOperations.commit`; keep commit validations as independent `if` checks; walk ancestry with `SnapshotUtil`; any commit-skipping shortcut must be provably safe** — rdblue, aokolnychyi — Check `SnapshotProducer`, `MergingSnapshotProducer`, `BaseOverwriteFiles`.
  Why: "Anything after the `commit` call creates a risk that the result of a successful commit is hidden by an error in the later code." — rdblue

- **File cleanup is reachability-based: branches, tags, staged, and detached snapshots keep their files; never delete when analysis failed; fail on incompatible options instead of falling back** — amogh — Check `RemoveSnapshots`, `IncrementalFileCleanup`, `FileCleanupStrategy`, `ManifestFilterManager`; refs are retained unless explicitly expired.
  Why: "Snapshot IDs are guaranteed to be unique but not necessarily monotonically increasing" — amogh

- **Concurrent deletes are always validated in commit conflict checks; mirror sibling validators such as `validateNoConflictingDeletes` and `validateFromSnapshot`** — aokolnychyi (older) — Check `MergingSnapshotProducer` and `ReplacePartitions`/`OverwriteFiles` consistency.
  Why: "validating concurrent deletes is required to avoid corrupting the table." — aokolnychyi

- **Use `null`, not `Optional`, for absent values; add no new `Optional` return types** — aokolnychyi, rdblue — Applies to Spark filter conversion and builders too.
  Why: "Iceberg historically uses null instead of `Optional`" — aokolnychyi

- **Serialize only through `XxxParser.toJson`/`fromJson`; never add Jackson annotations; omit absent optional fields; tolerate unknown fields** — rdblue, nastra — Check `JsonUtil` helpers (`getStringOrNull`), round-trip tests in `TestXxxParser`.
  Why: "Because Iceberg is a library, we can't use annotations... users are in control of the final classpath." — rdblue

- **Gate version-specific behavior centrally: v2+ features check `formatVersion >= 2` with a clear error for v1 tables, and the check covers every write path** — rdblue, danielcweeks — Use named constants (`ManifestWriter.UNASSIGNED_SEQ`, not `-1`); v4 checks must cover `appendManifests()` or files are silently dropped.
  Why: "Files written by Iceberg must always conform to the Iceberg spec." — rdblue

- **Route metadata changes through `TableMetadata.Builder` and `MetadataUpdate`: new operations add to `changes`, `apply()` returns the final state, and transition checks live in the builders** — rdblue, nastra — Requirements belong in `UpdateRequirements`; Immutables-based builders mirror `TableMetadata.Builder`.
  Why: "Instead, this needs to add a change to `changes`. That way it is sent to REST services." — rdblue

- **Hold decrypted keys no longer than needed, and keep key metadata opaque until `EncryptingFileIO`; KMS key properties in metadata.json stay consistent across catalogs** — rdblue, singhpk — Check `unwrapKey` caching with time eviction; test tampered and bad-AAD cases.
  Why: "Callers should not hold on to the key any longer than needed." — rdblue

- **Credentials are catalog-scoped and bounded (session token plus expiry); providers and HTTP clients are reused, not rebuilt per refresh** — danielcweeks, singhpk — The credential provider belongs on the FileIO; no `AuthSession.EMPTY`-style defaults.
  Why: "very dangerous from a security posture to expose unbounded credentials." — danielcweeks

- **Format logic stays in the format model (`ParquetFormatModel`); engines go through `FormatModelRegistry`, not per-format switches, and apply delete filters themselves** — pvary, rdblue — Surface unsupported types through the format's capability list instead of hiding them in engine code.
  Why: "There should not be any FileFormat related thing here. ParquetFormatModel should contain this logic as this is parquet specific." — pvary

- **Match Parquet physical types: INT96 readers key off the physical type, millisecond time is INT32 and multiplied, and filters use the file's Parquet type** — rdblue — Check `GenericParquetReaders` and `ParquetBloomRowGroupFilter`.
  Why: "Millisecond time must be stored as an INT32 according to the spec" — rdblue

- **Table properties are hints and must not carry correctness information** — RussellSpitzer — Anything a reader needs for correctness belongs in metadata or the snapshot.
  Why: "Table properties are hints and must not carry correctness information (PR 11620)." — RussellSpitzer

- **Metadata tables stay correct under partition evolution: an indeterminate partition match is ROWS_MIGHT_MATCH, and new columns go last** — szehon — Check `PartitionsTable`, `BaseFilesTable`, `ManifestEvaluator` use with evolved specs.
  Why: "small risk some user is selecting some columns by position... put it in the middle only if there's a compelling reason." — szehon
