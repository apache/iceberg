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

## Core implementation
### Rules
- **Keep control-flow and layout style exact.** (~195) Blank line after every `if/for/try/catch` block; no blank line first in a method; `} else {` on one line; no static imports; `this.` only when assigning a field; private static helpers at the bottom of the file.
  Why: "In Iceberg, there should be an empty newline between a control flow block and the following statement."
  Example: `PR 5199 CatalogHandlers.java` — "Nit: we like to keep a newline separating control flow blocks from the following statements."

- **Name methods without `get`.** (~168) Use `find`/`fetch`/`load`/`create`; `is`/`has` for booleans (`exists`, not `isExists`); verbs for setters; full words; `Base` not `Abstract`; acronym casing `DVInfo`, `FileIO`, only `ID` in camel case.
  Why: "The convention used in Iceberg is to drop the `get` from getter method names so that they look normal when called from other languages, like Scala."
  Example: `PR 2146 CatalogUtil.java` — "use of `get` when a more descriptive verb would be better. For example, `find` implies that it may not be found."

- **Keep unrelated edits out of the PR.** (~159) Reject whitespace, reformatting, import, rename, and reordering churn; ask for a separate PR unless the change fixes the bug.
  Why: "We try to avoid changes that are non-functional and can cause commit conflicts between pull requests and while cherry-picking commits."
  Example: `PR 524 MergingSnapshotProducer.java` — "Please revert non-functional changes like this. These tend to cause needless git commit conflicts."

- **Write errors as "Cannot <action>: <value>" or "Invalid <thing>: <value>".** (~152) Sentence case; no trailing punctuation, "please", "because", or "!"; no class, method, or variable names; include the offending value via `%s` args, not concatenation.
  Why: "We try to be direct."
  Example: `PR 1618 CatalogUtil.java` — "We try to be direct and omit phrases like 'please make sure'. A better error message is `Cannot load FileIO, missing no-arg constructor: %s`."

- **Validate early and never swallow failures.** (~143) `Preconditions` with a message, one check per condition. Retry-sensitive validations go in `apply()`; don't validate in constructors that run on table load. Wrap IO and SQL failures with the cause (`UncheckedIOException`, `UncheckedSQLException`); never return false or null from a catch. Fail on null metadata instead of defaulting to 0 or -1.
  Why: "In Iceberg, you should never suppress an exception that was caught. You can add context, but always wrap the exception."
  Example: `PR 695 SnapshotManager.java` — "Validations that can be violated on retry need to be done here [apply] instead of in the configuration methods."

- **Reuse existing utilities and narrow input types.** (~135) Check `TypeUtil`, `SnapshotUtil`, `PropertyUtil`, `Conversions`, `ByteBuffers.toByteArray`, `Pair`, `Objects.hash`. No new Guava. Compare partitions with `StructLikeWrapper`, never `Objects.equals`. Helpers take only what they use (`FileIO`, `Schema`, `properties`), not `TableOperations`, `Table`, or `TableMetadata`.
  Why: "The main factor in not using Guava functions is that we don't want to leak Guava in the Iceberg API."
  Example: `PR 1618 CatalogUtil.java` — "we only need `properties` here ... changes to table metadata won't need to affect this class."

- **Route metadata changes through `TableMetadata.Builder` and `MetadataUpdate`.** (~131) New operations add to `changes`; no new operation methods on `TableMetadata`; `apply()` returns the final state; builders own transition checks. Prefer hand-written classes over Immutables.
  Why: "Instead, this needs to add a change to `changes`. That way it is sent to REST services."
  Example: `PR 10755 TableMetadata.java` — "This is not the right way to update `hasChanges`. Instead, this needs to add a change to `changes`."

- **Document purpose and contract, not implementation.** (~126) Javadoc states what the caller gets, with `@param`/`@return`/`@throws`, `<p>` between paragraphs, `{@code}` not backticks. No "we"/"I", no restated code, no stale lists. Mark bare boolean args with an inline comment. Reject em-dashes and over-explained generated prose.
  Why: "Lists like this aren't a good idea because they get stale very easily."
  Example: `PR 16100 TrackedFileAdapters.java` — "This leaks implementation details. The first sentence is all that is needed."

- **Keep the API surface package-private.** (~107) New classes, constructors, builders, and helpers stay package-private unless a caller outside the package needs them; prefer a public interface with a package-private implementation; no public impl classes added for tests; never leak Guava, Jackson, Avro, HTTP, or Hadoop types through public signatures.
  Why: "Let's keep all of this package-private until we need to expose it."
  Example: `PR 1815 PartitionData.java` — "This should not be public. The public interface is `StructLike`."

- **Defer extras and drop abstractions that don't pay for themselves.** (~118) Every new class, property, overload, or flag needs a caller in this change. Remove wrapper classes, factories, two-mode APIs, and TODOs. Merge properties where one can express the other (0 disables).
  Why: "We can always expose more, but it's hard to go the other way."
  Example: `PR 1213 BaseTaskWriter.java` — "I don't see much value in this class [WrappedFileAppender] ... Otherwise, I think we should remove this class."

- **Preserve binary and API compatibility.** (~71) Keep released signatures (`Collection` to `List`, new required constructor args, class to interface all break callers). Add overloads rather than changing them. Deprecate with the removal release ("will be removed in ..."). New interface methods get default implementations; unsupported config methods throw rather than silently ignore.
  Why: "That's not a binary-compatible change."
  Example: `PR 1946 Avro.java` — "This is going to break existing uses of `createWriterFunc` in projects that build on Iceberg."

- **Keep the commit path order-safe.** (~104) Nothing after `TableOperations.commit`. Validations are independent `if`s. A conflict-detection filter is an optimization, not a switch that disables a check. Walk snapshot parents via `SnapshotUtil`, not history. Expiration throws when manifests can't be read rather than skipping deletes. On unknown commit state, don't delete files.
  Why: "Anything after the `commit` call creates a risk that the result of a successful commit is hidden by an error in the later code."
  Example: `PR 14947 SnapshotProducer.java` — "I'm -1 on this change. First, there should be no code following the `TableOperations.commit` call."

- **Prefer lazy, closeable iteration; close what you open.** (~83) Return `Iterable`/`CloseableIterable`, not `Stream`, `Optional`, or `List`; one stream call per line, and skip streams where a loop is clearer; `null` over `Optional`; close every `CloseableIterable` via try-with-resources or in `finally`; use `ByteBuffer` over `byte[]` and never `ByteBuffer.array()`.
  Why: "`Iterable` provides something that can be iterated over multiple times ... does not need to load anything into memory."
  Example: `PR 3195 DeleteFileIndex.java` — "Would `Iterable<DeleteFile>` work instead? That would make this lazy."

- **Serialize through `XxxParser.toJson/fromJson`.** (~61) No Jackson annotations; kebab-case keys; optional fields written only when present; arrays, not unmodifiable lists, in `Serializable` classes (Kryo). Add round-trip tests. Mostly 2018-2020 PRs, but AGENTS.md still requires it.
  Why: "Because Iceberg is a library, we can't use annotations... users are in control of the final classpath."
  Example: `PR 4537 BlobMetadata.java` — "That's why we always serialize with a `SomethingParser` class."

- **Honor the spec on write; gate by format version.** (~64) v2-only features check `formatVersion >= 2` with a clear error for v1. Spec-validity checks run on write, not on read (be permissive on read). Reuse existing field IDs for the same concept. Partition spec ID null means unpartitioned; check `spec.isUnpartitioned()`, never default to 0.
  Why: "Files written by Iceberg must always conform to the Iceberg spec."
  Example: `PR 1373 TableMetadataParser.java` — "add a check here that the table is v1. That way, we fail to read a table and force recovery if a v2 table doesn't have an order list."

- **v4 tracked-file code keeps tracking state explicit.** (~74) Tracking info is never null; sub-structs are typed classes; adapters only convert interfaces; filter before mutating rows; unknown stats are `null` behind `hasX()` accessors; project `MetadataColumns.ROW_POSITION`; reuse wrapper and array instances.
  Why: "I'd like to keep inheritance as simple as possible."
  Example: `PR 16958 V4ManifestReader.java` — "I think the default should be to return only live files."

- **Encryption keys live only as long as needed.** (~52) No decrypted keys held by managers, files, or parsers; cache in `unwrapKey` with time eviction; add a `FileIO` method instead of instanceof or casts; zero-length streams must be authenticated; test tampered and bad-AAD cases.
  Why: "The `EncryptionManager` should work with any version of the table and should not have mutable state based on the `TableMetadata` or `Snapshot`."
  Example: `PR 7770 KeyEncryptionKey.java` — "Callers should not hold on to the key any longer than needed."

- **Scan planning and metrics are per-scan contracts.** (~50) Refinements return new scans; `ScanMetrics` is not shared across refinements; options live in `TableScanContext`; count delete files and deleted entries separately; prefer `ParallelIterable` over raw `Tasks`.
  Why: "what we report here will function as a contract, so we should get it right the first time around."
  Example: `PR 5268 ManifestGroup` — "Delete files and deleted files are distinct."

- **REST and catalog contracts stay thin and explicit.** (~45) The server decides defaults; required plan and fetch endpoints (no per-endpoint fallback); `UnsupportedOperationException` for unsupported endpoints; `dropNamespace` returns false when nothing happens; REST property names drop the redundant `rest-` prefix.
  Why: "We don't want new REST catalog features that require gracefully falling back for every single endpoint. That's needless complexity."
  Example: `PR 15595 RESTTableScan.java` — "I think it should be required and planning should fail if task fetching is not supported."

- **Keep hot loops free of checks and allocation.** (~59) Decide configuration before the loop; no per-row flags, `Preconditions`, copies, or boxing; cache per spec ID; no static pools in core; synchronize shared lazy loads.
  Why: "I'd rather duplicate a little bit more code than have the object creation in a tight loop."
  Example: `PR 1963 ValueWriters.java` — "the class structure here tries too hard to avoid duplication of these 8 lines and ends up causing an unnecessary performance slow down."

- **Config belongs in the right layer.** (~79) Mirror sibling names (`write.*`, `io.*`) in kebab-case; keep Hadoop- and engine-specific settings out of `TableProperties` and core; per-scan or per-action options beat table properties; every new property needs a consumer.
  Why: "Table properties are used for more generally useful options."
  Example: `PR 4307 TableProperties.java` — "I think it should be an option on the `DeleteOrphanFiles` action"

- **Test the behavior the change adds.** (~37) Assert observable results, not internal state; keep test-only code in `src/test`; no test-only constructors; cover failure modes.
  Why: "Anything that is shared between tests and production is not being tested for correctness."
  Example: `PR 220 TypeToSchema.java` — "this should include a test for a multi-byte character. I typically use U+2603."

- **Methods do exactly what their names say.** (~30) Return values instead of mutating state or taking out-parameters; split concerns.
  Why: "Assuming how this is going to be called and when it will be used creates undocumented assumptions in the code that can be nasty bugs later on."
  Example: `PR 16958 V4ManifestReader.java` — "If this is filtering by partition, then it should do just that."

- **Log at the right level.** (~30) INFO for normal flow; WARN only for recoverable problems; no per-call logs; pass the exception as cause, not `toString()`.
  Why: "WARN is reserved for problems that someone should know about that are recoverable."
  Example: `PR 15111 HadoopFileIO.java` — "We don't typically use debug."

### Strong opinions / one-offs worth keeping
- `PR 12298`: "I am very strongly against the use of `ServiceLoader`. It is an anti-pattern." Load plugins by configured class name with reflection instead.
- `PR 11180`: "I would prefer to stop using Immutables. This library has caused quite a few annoying issues and affected how code is structured."
- `PR 3231`: "an attacker can replace a file with a 0-length stream to effectively delete data while bypassing authentication checks."
- `PR 1046`: "Iceberg tables can allow reading data that is imported, but should _never_ write data that cannot be read by a generic implementation."
- `PR 15461`: "I definitely prefer not serializing FileIO per task."
- `PR 15006`: "It is not correct to silently modify commits, even if we think we're doing the right thing" (dedup of v2 deletes).

### Signature phrasing
- "Nit:" / "Minor:" / "Style:" (prefix for small points)
- "Can you ...?" / "Could you ...?"
- "What about ...?" / "How about ...?"
- "I think ..." / "I don't think ..."
- "We typically ..." / "We usually ..." / "We try to avoid ..."
- "Is this necessary?" / "Is this needed?"
- "Why ...?" / "Why not ...?"
- "+1 for ..." / "Same here."
