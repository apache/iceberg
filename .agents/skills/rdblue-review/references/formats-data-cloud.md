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

## 6. File formats, data, and cloud modules

### Rules

- [BLUE-6.1] **Config constant naming** (~80) — `-impl` suffix for keys naming dynamically loaded classes; `_PREFIX` on prefix constants; reuse `CatalogProperties` constants.
- [BLUE-6.2] **Catalog exceptions** (~46) — `CommitFailedException` only when refresh-and-retry makes sense: not for lock timeout, interrupt, or a read-only tag. Map PermissionDenied to NotAuthorized, not NoSuchX. Never wrap in bare `RuntimeException`. Why: "`CommitFailedException` is used to trigger a table refresh and a retry."
- [BLUE-6.3] **Metrics and filters** (~46) — Suppress null/value counts for fields inside lists/maps. Key metrics by table-schema name (`findColumnName`), not the file alias. Never use values altered by the JVM time zone. NaN bounds use `Float.isNaN`, not `isFinite`. `notIn` uses set difference. Prefer `null` over empty maps for missing metrics. Example: `PR 4831 ParquetBloomRowGroupFilter.java` — "I think that this needs to use the Parquet type from the file, not the Iceberg type."
- [BLUE-6.4] **Reflection and utilities** (~42) — `DynConstructors`/`DynFields`/`DynMethods` use `buildStatic`, not `invoke(null)`; `ExceptionUtil.castAndThrow`; don't run non-planning work on the job-planning worker pool. Why: "It helps us avoid logic like this everywhere." Example: `PR 1767 aws S3OutputStream` — "Iceberg has `PropertyUtil.propertyAsInt` for this situation."
- [BLUE-6.5] **Dependencies and NOTICE** (~68) — Copied NOTICE text is indented with `| `. Exclude `com.google.code.findbugs:jsr305` (use stephenc `findbugs-annotations`). GPL is a release blocker. No cloud SDKs in non-cloud modules; prefer a new module (`iceberg-bigquery`) over growing `iceberg-gcp`. Gradle `api` only when types appear in the public API.
- [BLUE-6.6] **Build and CI (legacy)** (~40) — Relocated packages are never called "shaded". Runtime jar has no classifier. CI relies on default Scala/Flink versions and tests minor versions only. Don't gate artifacts behind properties. Why: "This makes Flink testing very expensive."
- [BLUE-6.7] **Visibility for format readers and writers** (~36) — Expose Parquet readers/writers through plural factory methods (`fixedBuffers`, `int96Timestamps`). No `protected` constructors without subclasses.
- [BLUE-6.8] **Byte and value handling in hot paths** (~36) — Static caches (`decimalsByScale`); allocate once per call; move reusable wrappers out of predicates; honor `arrayOffset()`, `position()`, `remaining()`; `ByteBuffer.wrap(array, off, len)` instead of copying; vectorized readers fill vectors passed in and use separate loops rather than `if` inside a loop. Why: "I would rather not introduce object allocation for every conversion." Example: `PR 1648 parquet ParquetAvro` — "Can you add a static cache for these?"
- [BLUE-6.9] **Parquet nested lists and variant** (~32) — One `ParquetSchemaUtil` helper determines the element type for 2- vs 3-level lists; check `isRepetition(REPEATED)`; handle 2-level lists at a higher level. Variant: missing in a required context becomes `Variants.ofNull()`; keep `MISSING` distinct from variant-null; one `PhysicalType` conversion method using `switch`. Example: `PR 12512 ParquetVariantReaders` — "This should be filled in with `Variants.ofNull()`."
- [BLUE-6.10] **Parquet read/write: match physical type, reuse readers** (~28) — INT96 readers key off the physical type. Millisecond time must be INT32 and multiplied. Filters use the file's Parquet type. Readers return a valid reader or throw, never `Optional`. Name factories `create`. Reuse `GenericRecord`/`RecordReader`. Write-side changes belong in their own PR. Why: "The INT96 timestamp reader is used when the underlying type is INT96." Example: `PR 11904 GenericParquetReaders.java` — "Millisecond time must be stored as an INT32 according to the spec".
- [BLUE-6.11] **Delete readers and DeleteFilter: cheap first, no per-row overhead** (~28) — Apply position deletes before equality deletes. Use a `null` predicate, not `t -> false`. Return the original iterable when there are no deletes. Never ignore deletes because there are too many. Take an injected `ExecutorService` (null is serial), not table properties. Example: `PR 6527 DeleteFilter.java` — "Looks like a correctness bug. This can't ignore deletes if there are too many."
- [BLUE-6.12] **Encryption** (~18) — Call `encryptingOutputFile()` only when the output is used. Example: `PR 6762 BaseFileWriterFactory.java` — "I don't think it should be called unless it is going to be used."
- [BLUE-6.13] **Locking is correct under failure, skew, and concurrency** (~18; legacy, Dynamo PRs #1823-#2034) — Conditional delete/put keyed by owner UUID. Store the wait interval in the lock row (no clock skew). `unlock` returns boolean and never throws. Named daemon threads shut down on `close()`. Unlock failures must not mask the real failure or cause duplicate appends. Why: "Correctness is the most important concern and I think clock skew is a significant problem." Example: `PR 1823 aws DynamoLockManager` — "A lock manager should only release a lock if it is still held."
- [BLUE-6.14] **Cloud storage ranges** (~18) — HTTP range end is `position + length - 1`. Example: `PR 4608 S3InputStream.java` — "I think this needs to use `position + length - 1`."
- [BLUE-6.15] **Resource lifecycle** (~16) — Constructors never throw `IOException`; stream creation goes in a static factory. Iterables return `CloseableIterator`s that propagate close. Why: "Throwing exceptions in constructors can easily leak streams and other resources." Example: `PR 1189 orc OrcIterable` — "This needs to be a `CloseableIterator` to avoid leaking an open file."
- [BLUE-6.16] **Builders** (~16) — Mutually exclusive setters (`createReaderFunc` vs `createBatchedReaderFunc`) check each other and throw. Transformations are config methods, not extra `build` args. Why: "That way there is no ambiguous behavior and the user gets an error." Example: `PR 1189 orc ORC` — "This should validate that `createReaderFunc` hasn't also been called."
- [BLUE-6.17] **Format models** (~14) — No subclass hierarchies. Use `Void` when there is no engine schema.
- [BLUE-6.18] **Shared contracts and evolution** (~54) — Don't broaden shared contracts (`DynConstructors`). Deprecate before making a public class package-private; never-public classes can just be removed. Land `TableMetadata` structure before API additions. Why: "There's no need to break compatibility."
- [BLUE-6.19] **Field IDs and name mapping** (~30) — Either reassign all column IDs or use the name mapping, never both. Why: "Iceberg should either reassign all column IDs or use the mappings, not both." Example: `PR 989 orc ORCSchemaUtil` — "ORC should not assign column IDs when one is missing."

### Strong opinions / one-offs worth keeping

- [BLUE-6.20] `PR 1587 nessie`: catalogs never delete data on user action: "We garbage collect it later."
- [BLUE-6.21] `PR 16793 DynClasses.java`: do not swallow `NoClassDefFoundError` into "class not found".
- [BLUE-6.22] `PR 7992 revapi.yml`: generated `Immutable*` classes must not live in `api`.
- [BLUE-6.23] `PR 3813 S3OutputStream.java`: wrap `NoSuchAlgorithmException` in a `RuntimeException` with context, not an `IOException` "because it was convenient."
- [BLUE-6.24] `PR 5096 S3FileIO.java`: access-point mapping moves out of `S3URI`; the class only reports what was parsed.
