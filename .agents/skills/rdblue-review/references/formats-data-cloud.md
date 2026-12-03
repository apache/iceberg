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

## File formats, data, and cloud modules

### Rules

- **Naming: no `get` prefix, specific verbs, kebab-case config keys** (~80) — Getters use field-style names (`client()`, `uri()`) or a specific verb (`find`, `fetch`, `load`, `parse`, `generate`). Config keys are kebab-case with units (`-ms`), reuse `CatalogProperties` constants, `-impl` for dynamically loaded classes, `_PREFIX` on prefix constants. Booleans `isX`. Why: "`get` is almost never valuable..." Example: `PR 11039 bigquery Catalog` — "Configuration in Iceberg should use `-` to separate words rather than `_`."
- **Public API: add defaults, keep overloads, deprecate before removing** (~54) — Never add a `.palantir/revapi.yml` exception. New interface methods get default implementations matching prior behavior (or throw `UnsupportedOperationException`). Keep old constructors as delegating overloads. Deprecate with a target version before making a public class package-private; never-public classes can just be removed. Don't broaden shared contracts (`DynConstructors`). Land `TableMetadata` structure before API additions. Why: "There's no need to break compatibility." Example: `PR 11904 .palantir/revapi.yml` — "the new methods should have default implementations that match the previous behavior".
- **Code style** (~55) — Blank line after control-flow blocks; `this.` only when assigning a field; no `final` on locals; braces always; `} catch` on the same line; no wildcard or static imports; no `@author`; never use the value of `++`; `switch` on enums. Why: "We avoid wildcard imports because it isn't clear where symbols are coming from." Example: `PR 723 arrow ArrowSchemaUtil` — "we don't use `final`, we let the compiler infer it."
- **Catalog exceptions and commit semantics** (~46) — `CommitFailedException` only when refresh-and-retry makes sense (not lock timeout, interrupt, read-only tag). `NoSuchTableException`/`NoSuchNamespaceException` for catalog objects; `NotFoundException` only for files. Drop operations are idempotent. Map PermissionDenied to NotAuthorized, not NoSuchX. Never wrap in bare `RuntimeException`. If the commit succeeded, report success. Why: "`CommitFailedException` is used to trigger a table refresh and a retry." Example: `PR 11039 bigquery BigQueryClientImpl` — "`NotFoundException` is used for files, not for catalog objects."
- **Metrics and filters must be provably correct or omitted** (~46) — Suppress null/value counts for fields inside lists/maps. Key metrics by field ID and table-schema name (`findColumnName`), not file alias. Never use values altered by JVM time zone. NaN bounds use `Float.isNaN`, not `isFinite`. Bloom filters hash with the file's Parquet type, not the read type. `notIn` uses set difference. Test filter logic against a counterexample. Example: `PR 4831 ParquetBloomRowGroupFilter.java` — "I think that this needs to use the Parquet type from the file, not the Iceberg type."
- **Use existing utilities** (~42) — `Tasks.foreach(...).retry(...).executeWith(...)` for parallel work (not parallel streams or the job-planning worker pool); `DynConstructors`/`DynFields`/`DynMethods` (`buildStatic`, not `invoke(null)`); `PropertyUtil`; `ExceptionUtil.castAndThrow`; `CloseableGroup`; `ByteBuffers`; `DateTimeUtil`; `Comparators`; Iceberg's relocated Guava. Why: "It helps us avoid logic like this everywhere." Example: `PR 1767 aws S3OutputStream` — "Iceberg has `PropertyUtil.propertyAsInt` for this situation."
- **Dependencies, LICENSE, and NOTICE: minimal and accurate** (~68) — LICENSE lists only code actually bundled or copied, never test-only deps; no versions in license files; update every runtime bundle's LICENSE; copied NOTICE text is indented with `| `. Exclude `com.google.code.findbugs:jsr305` (use stephenc `findbugs-annotations`). New deps need a stated purpose and jar-size impact. Hadoop deps are `compileOnly`. No cloud SDKs in non-cloud modules; prefer a new module (`iceberg-bigquery`) over growing `iceberg-gcp`. Gradle `api` only when types appear in the public API. Why: "Versions get stale and should not be included in the license files." Example: `PR 1870 LICENSE` — "Since this is just used as a test dependency, there is no need."
- **Keep diffs to one concern** (~38) — Revert whitespace, reformatting, renames, reorders, and unrelated build or import edits. Move NOTICE edits and unrelated work to a separate PR. Why: "We try to avoid such changes to prevent commit conflicts." Example: `PR 11039 build.gradle` — "Nit: unnecessary change."
- **Error messages: problem first, specific values, no identifiers** (~43) — `Cannot <action>: <reason>`, sentence case, no trailing punctuation, no "we/you". Include the offending value. Describe user-set config ("Lock table name is required"), not variable names. Say "unsupported", not "unknown". Why: "users aren't familiar with Iceberg code internal details". Example: `PR 7412 BigLakeCatalog.java` — "Cannot rename table %s to %s: database must match".
- **Build and CI: versions in `versions.props`, lean matrices** (~40) — Versions live in `versions.props`. Relocate only bundled packages, under `org.apache.iceberg.relocated`, never "shaded". Runtime jar has no classifier. CI relies on default Scala/Flink versions and tests minor versions only. Don't gate artifacts behind properties. Why: "This makes Flink testing very expensive." Example: `PR 935 build.gradle` — "This shouldn't specify the version." (CI rules: older PRs, verify.)
- **Minimal visibility; factory methods over public classes** (~36) — Default to package-private; go public only with demonstrated need. Expose Parquet readers/writers through plural factory methods (`fixedBuffers`, `int96Timestamps`). Avoid `protected` constructors without subclasses. Example: `PR 1573 aws S3OutputStream` — "Is there any need to make this class public?"
- **No per-value allocation, copies, or branches in hot paths** (~36) — Static caches (`decimalsByScale`); allocate once per call; move reusable wrappers out of predicates. Use `ByteBuffers.toByteArray`, never bare `.array()`; honor `arrayOffset()`, `position()`, `remaining()`; `ByteBuffer.wrap(array, off, len)` instead of copying. Vectorized readers fill vectors passed in and use separate loops rather than `if` inside a loop. Why: "I would rather not introduce object allocation for every conversion." Example: `PR 1648 parquet ParquetAvro` — "Can you add a static cache for these?"
- **Parquet nested lists and variant** (~32) — One `ParquetSchemaUtil` helper determines the element type for 2- vs 3-level lists; check `isRepetition(REPEATED)`; handle 2-level lists at a higher level. Variant: missing in a required context becomes `Variants.ofNull()`; keep `MISSING` distinct from variant-null; one `PhysicalType` conversion method using `switch`. Example: `PR 12512 ParquetVariantReaders` — "This should be filled in with `Variants.ofNull()`."
- **Use visitors; never invent field IDs** (~30) — Reuse `ParquetTypeVisitor`, `TypeWithSchemaVisitor`, `OrcSchemaWithTypeVisitor` instead of ad-hoc recursion or behavior flags. Columns without IDs are ignored, not assigned IDs. Apply name mapping once so filters never see it. Why: "Iceberg should either reassign all column IDs or use the mappings, not both." Example: `PR 989 orc ORCSchemaUtil` — "ORC should not assign column IDs when one is missing."
- **Parquet read/write: match physical type, reuse readers** (~28) — INT96 readers key off the physical type. Millisecond time must be INT32 and multiplied. Readers return a valid reader or throw, never `Optional`. Name factories `create`. Reuse `GenericRecord`/`RecordReader`. Write-side changes belong in their own PR. Why: "The INT96 timestamp reader is used when the underlying type is INT96." Example: `PR 11904 GenericParquetReaders.java` — "Millisecond time must be stored as an INT32 according to the spec".
- **Delete readers and DeleteFilter: cheap first, no per-row overhead** (~28) — Apply position deletes before equality deletes. Use a `null` predicate, not `t -> false`. Return the original iterable when there are no deletes. Never ignore deletes because there are too many. Take an injected `ExecutorService` (null is serial), not table properties. Example: `PR 6527 DeleteFilter.java` — "Looks like a correctness bug. This can't ignore deletes if there are too many."
- **Javadoc states the contract, not internals** (~26) — `<p>` between paragraphs; accurate `@return`; no descriptions of another component's internals ("could get stale really easily"); no personal pronouns or `@author`. Example: `PR 2001 parquet ParquetWriter` — "After calling close, the length is exact."
- **Locking is correct under failure, skew, and concurrency** (~18; older Dynamo PRs #1823-#2034, verify) — Conditional delete/put keyed by owner UUID. Store the wait interval in the lock row (no clock skew). `unlock` returns boolean and never throws. Named daemon threads shut down on `close()`. Why: "Correctness is the most important concern and I think clock skew is a significant problem." Example: `PR 1823 aws DynamoLockManager` — "A lock manager should only release a lock if it is still held."
- **Encryption and key metadata** (~18) — `ByteBuffers.toByteArray`, not `.array()`. `Preconditions.checkState` for invalid combinations. Call `encryptingOutputFile()` only when the output is used. Example: `PR 6762 BaseFileWriterFactory.java` — "I don't think it should be called unless it is going to be used."
- **Cloud storage specifics: full locations, transient-only retry** (~18) — Listings and deletes reconstruct `s3://bucket/key`, not bare keys. HTTP range end is `position + length - 1`. Avoid `java.net.URI`; parse manually. Keep `S3URI` a plain parser. Retry on throttling/503, not NotFound. Why: "I think this needs to reconstruct a URI rather than returning just the key." Example: `PR 4608 S3InputStream.java` — "I think this needs to use `position + length - 1`."
- **Resource lifecycle** (~16) — Constructors never throw `IOException`. Stream creation goes in a static factory. Iterables return `CloseableIterator`s that propagate close. `close()` is idempotent. Why: "Throwing exceptions in constructors can easily leak streams and other resources." Example: `PR 1189 orc OrcIterable` — "This needs to be a `CloseableIterator` to avoid leaking an open file."
- **Logging: config once, no log-and-rethrow** (~14) — Log configuration once at initialize. Don't WARN on expected conditions. The method that rethrows does not log. Example: `PR 7412 BigLakeCatalog.java` — "No need to log this."
- **Format models and registry stay out of format modules** (~14) — Engines apply delete filters, not readers. No subclass hierarchies. Use `Void` when there is no engine schema. Why: "The delete filter extracts information from each row... It can and should be applied by engines." Example: `PR 12298 parquet ParquetFormatModel` — "I don't think that the delete filter should be part of this interface."
- **Builders and null** (~16) — Mutually exclusive setters (`createReaderFunc` vs `createBatchedReaderFunc`) check each other and throw. Transformations are config methods, not extra `build` args. Use `null`, not `""` or `Optional`, for absent values. Why: "That way there is no ambiguous behavior and the user gets an error." Example: `PR 1189 orc ORC` — "This should validate that `createReaderFunc` hasn't also been called."
- **Dead code and over-engineering** (~28) — Delete unused methods, fields, params, and commented-out code. Prefer null over empty maps for missing metrics. Remove interfaces or wrappers that only mirror a client. Example: `PR 723 arrow VectorizedArrowReader` — "Doesn't look like this is used anywhere?"

### Strong opinions / one-offs worth keeping

- `PR 1197 data GenericOrcWriter`: values passed into Iceberg come back out unmodified; calendars and time zones belong to the engine.
- `PR 1587 nessie`: catalogs never delete data on user action: "We garbage collect it later."
- `PR 1823 aws`: unlock failures must not mask the real failure or cause duplicate appends.
- `PR 16793 DynClasses.java`: do not swallow `NoClassDefFoundError` into "class not found".
- `PR 7992 revapi.yml`: generated `Immutable*` classes must not live in `api`.
- `PR 3813 S3OutputStream.java`: wrap `NoSuchAlgorithmException` in a `RuntimeException` with context, not an `IOException` "because it was convenient."
- `PR 3561 REST spec`: "Merging properties can be retried, but overwriting could easily drop properties that were added concurrently."
- `PR 6598 versions.props`: jsr305 must be banned, replaced by stephenc's reimplementation.
- `PR 3414 CONTRIBUTING.md`: no issue numbers or `[WIP]` in PR titles; use draft PRs.
- `PR 5096 S3FileIO.java`: access-point mapping moves out of `S3URI`; the class only reports what was parsed.

### Signature phrasing

- "Nit:" / "Minor:" / "Style:"
- "Why does this need to be public?"
- "Is this needed?" / "Where is this used?"
- "to avoid commit conflicts" / "unnecessary code churn"
- "We typically avoid ..." / "The convention ... is"
- "What about ...?" / "How about ...?"
- "I don't think this should ..."
- "Up to you whether to change this or not."
