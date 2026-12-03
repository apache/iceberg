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

## Engine integrations (Spark, Flink, MR/Hive, Kafka Connect)

Counts are approximate totals of merged input themes. Much evidence is from low-numbered PRs; rules marked (legacy) need checking against current code.

### Rules

- **Keep the diff to one concern: revert whitespace, import, rename, reorder, and drive-by edits; put other engine versions, WAP, and MERGE vs DELETE in separate PRs; land the newest engine version first** (~210).
  Why: "We try to avoid non-functional changes like this because they can cause commit conflicts."
  Example: `PR 1558 FlinkCatalogFactory.java` — "These changes seem unrelated to loading hive-site.xml. Could you remove them?"

- **Match style: blank line after control-flow blocks; wrap arguments with 4-space continuation; no `final` locals; `this.` only when assigning fields; one import per line, no wildcards** (~163).
  Why: "Iceberg doesn't use `final` because it is unlikely that this actually helps."
  Example: `PR 1815 FlinkCatalog.java` — "please add empty lines after control flow blocks like `if`, `try`, `while`, and `for`."

- **Messages: "Cannot (action): (reason)" or "Invalid (thing): (value)", problem first, with the value and table; no trailing punctuation; `Preconditions.checkArgument(cond, "... %s", arg)`. Logs never dump property maps; one INFO commit log in `BaseMetastoreTableOperations#commit`** (~130).
  Why: "Error messages in Iceberg aim to be direct and simple, rather than using full sentences and punctuation."
  Example: `PR 14515 Coordinator.java` — "Cannot commit to %s: expected offsets %s changed to %s"

- **Assertions and test data: exact values; compare `asStruct()` or objects, not `toString`; assert real state (table unchanged after a failed MERGE); distinct values so replaced and unchanged rows differ; prefer `assertThatThrownBy` over legacy `AssertHelpers`** (~130).
  Why: "Anything asserted here is over-matching the existing implementation and limits our ability to make changes later."
  Example: `PR 2021 TestMergeIntoTable.java` — "Can you also assert that the contents of the table are unchanged?"

- **Name by intent: no `get`/`is` prefix (use `load`, `create`, `wrap`, `find`, `planFiles`); full words, no `ctx`; positive booleans and `...Enabled`; units in names** (~112). `get` is fine only for singletons or bean getters.
  Why: "`get` rarely gives the context about what is happening"
  Example: `PR 2166 Spark3Util.java` — "`get` doesn't add any value. How about `distributionModeFor`"

- **Tests live in the owning module; engine suites check integration, not core features (`DeleteFilter`) or Spark's own parser; keep setup cheap (one catalog or format unless under test, parameterize, `@Before`); helpers go in utility classes** (~92).
  Why: "We want to catch problems as close to the source as possible."
  Example: `PR 15514 TestSparkReaderDeletes.java` — "I don't see why it is necessary to run this test of a core feature (`DeleteFilter`) in Spark."

- **Procedures and actions mirror the table API: argument names match (`branch`, `to`), new params last; resolve identifiers via `Spark3Util.catalogAndIdentifier`; a `/` means a path table; no Scala `Seq` in public Java APIs; never delete files through Spark jobs** (~83).
  Why: "Using Spark to delete files can easily result in too high of a request rate, which causes S3 to throttle"
  Example: `PR 1783 IcebergSource.java` — "If there is a `/`, then it's a path. That's a really simple rule to follow."

- **Public surface and docs: package-private by default; no public constructors or boolean-argument methods added for tests; one-sentence Javadoc on purpose, not mechanics** (~70).
  Why: "I'm concerned about people trying to use it later to filter."
  Example: `PR 7637 SparkWriteRequirements.java` — "Does this need to be public or can it be package-private?"

- **Hive (legacy): table identity from HMS state (table-type property), not new `TableMetadata` props; config keys without `hive.` prefix; fall back to old behavior rather than new failure modes; `HiveClientPool.run`; detect connection failures via `getCause()`; never raise HMS threads to hide leaks; reflection via `DynMethods`/`DynConstructors` with `orNoop()`** (~102).
  Why: "Needing to increase the number of threads used by the Hive MetaStore is a red flag that this may be leaking Hive connections."
  Example: `PR 1495 HiveTableOperations.java` — "make it so that the table is Iceberg if and only if the table property is there."

- **Spark extensions and Catalyst rules: match with extractors inside the rule body, not on node arity; return the original plan for non-Iceberg relations; take the session from rule injection, not `SparkSession.active`; don't create nodes when nothing changed** (~66).
  Why: "it now depends on the number of arguments in `MergeIntoTable`. If Spark changes, then this rule would break."
  Example: `PR 1986 AlignMergeIntoTable.scala` — "avoid creating a new node if it is the same."

- **One behavior per test method; add a new method rather than extending one; no `Thread.sleep`, use `waitUntilAfter`** (~64).
  Why: "Each test method is run independently so you see more of the failures that way."
  Example: `PR 1769 TestRollbackToTimestampProcedure.java` — "Can we use a `waitUntilAfter(...)` method instead?"

- **Row-level DELETE/UPDATE/MERGE: honor `write.distribution-mode` via `DistributionMode.fromName`; NONE or RANGE only when requested; sort the merged output, not the joined data; share one scan between plans; leave join choices to Spark** (~60).
  Why: "Iceberg should provide stats for CBO and join logic in Spark"
  Example: `PR 3661 SparkWriteConf.java` — "let's defer to the user's explicit request, since this is the delete mode."

- **Config: kebab-case keys; session confs `spark.sql.iceberg.*` in `SparkSQLProperties`; positive `...-enabled` flags; no option without a use case. Precedence: Iceberg defaults < table property < write option; for reads, session overrides read option overrides table** (~58).
  Why: "Config properties are more surface area to support."
  Example: `PR 7 IcebergSource.java` — "order of precedence should be: Iceberg defaults, Table configuration, Write options"

- **Reuse Iceberg utilities: `PropertyUtil`, `TableProperties` constants, `DateTimeUtil`, `SnapshotUtil`, `Pair`, `Tasks`; move Spark/Flink duplicates into shared helpers; no new Apache commons or Guava** (~56).
  Why: "We try to avoid using `StringUtils` and other commons classes because we don't want to leak the dependency."
  Example: `PR 3817 FlinkSplitGenerator.java` — "Please use `Tasks` for parallelism like the Spark code, not Java parallelism."

- **LICENSE and NOTICE list only what the runtime jar bundles (check relocations and runtime-deps.txt); never bundle provided Spark/Flink deps; GPL is a release blocker** (~55).
  Why: "When building a LICENSE and NOTICE, we need to use the classes actually in the Jar file."
  Example: `PR 12095 spark-runtime/NOTICE` — "Spark is not included in the runtime bundle -- I just double checked the Jar."

- **Flink sources and sinks: document iterator contracts; start positions exclusive unless stated; fail when a start timestamp cannot be satisfied; upsert deletes use equality fields only; hash distribution only if partition fields are a subset of equality fields** (~55).
  Why: "`props` should not be used because it can't capture the correct logic for selecting configuration with precedence"
  Example: `PR 4329 ContinuousSplitPlannerImpl.java` — "I think it should be exclusive unless t0 == t1."

- **Failure handling and commit state: keep the original exception type; `finally` cleanup with a `threw` flag; no broad `catch (Exception)`; `Tasks.foreach(...).run(fn, IOException.class)` with explicit failure behavior; no Spark accumulators for file state; diff snapshot IDs against refreshed metadata** (~54).
  Why: "it alters the exception by discarding its type. Callers can no longer catch exceptions and handle errors."
  Example: `PR 1957 BaseDataReader.java` — "attach it as suppressed, then throw the original unmodified."

- **Spark function catalog: `iceberg.*` functions only in `system`; return `UTF8String`; one `isNullAt` check; SQL type names in errors; don't wrap functions to dodge `StaticInvoke`** (~53).
  Why: "I don't think it is a good idea to trick Spark"
  Example: `PR 5305 BaseCatalog.java` — "I recommend `system` since that's what we use for stored procedures."

- **Flink state and threading: check `isRunning` after taking the checkpoint lock; `volatile` for cross-thread state; release in `dispose`; never ignore `offer()`; wrappers return Iceberg internal values via `schema.accessorForField`** (~51).
  Why: "the mailbox queue ... cannot be used to hold state because that state would not be checkpointed"
  Example: `PR 1793 StreamingReaderOperator.java` — "the split will be silently dropped"

- **Filter conversion never throws or changes semantics: Spark returns `null` for unconvertible predicates and never pushes IN with null; Flink (legacy) returns `Optional.empty()`. AGENTS.md prefers null over Optional, so add no new Optionals** (~46).
  Why: "Conversion failure should prevent pushdown and should never cause the query to fail with an exception."
  Example: `PR 8446 SparkFilters.java` — "This should return null, not throw an exception."

- **Catalogs and write paths: no-arg constructor, then `initialize(name, Map)`; load via `CatalogUtil.loadCatalog`; config flows application to catalog to table, not through Hadoop `Configuration`; task code takes `FileIO` from the table** (~46).
  Why: "We try to avoid using Hadoop classes in Iceberg APIs because they are hard to remove."
  Example: `PR 985 IcebergInputFormat.java` — "Why does this create a new `HadoopFileIO`? The table's `FileIO` should work fine."

- **Scan builders: use public scan APIs (`table.newBatchScan()`, `planFiles()`); aggregate pushdown must be provably correct or abort** (~45).
  Why: "this could return different results depending on whether stats are present in the file metadata."
  Example: `PR 6622 SparkScanBuilder.java` — "You should be able to use `table.newBatchScan()` and do this entirely with the public interfaces."

- **Spark views: rewrite identifiers before temp-view substitution; check rules validate SQL only, runtime checks go in Exec nodes; no recursive rule calls; reject `format-version`, `location`, and `provider` properties** (~44).
  Why: "Check rules are intended to ensure that SQL is correct and valid, not to check the execution"
  Example: `PR 9423 RewriteViewCommands.scala` — "by the time the check rules run, the analyzer would have substituted temporary views"

- **Branch and namespace semantics are strict: reading a nonexistent branch is an error; `main` equals no branch; `dropNamespace` returns true if anything was dropped** (~37).
  Why: "The most natural consequence of reading a branch that doesn't exist is to get an error."
  Example: `PR 6965 TestMerge.java` — "should fail right away with a 'Branch does not exist: %s' error"

- **Streaming reads: keep planning separate from consuming; skip `replace` snapshots; limit by tasks, not files; sort manifests, not data files, for deterministic order** (~32).
  Why: "I think we need to separate planning splits from consuming them."
  Example: `PR 796 StreamingReader.java` — "Should this use a maximum number of files or a maximum number of tasks?"

- **Per-row hot paths: precompute accessors in the constructor; no per-row allocation; decode dictionaries eagerly; no streams in loops** (~30).
  Why: "This method is called in a tight loop, so for performance any preparation that can be done in advance should be."
  Example: `PR 1272 FlinkParquetWriters.java` — "this getter should be created in the constructor and stored as an instance field."

- **Name mapping, residuals, nulls (legacy InputFormat): use the table's name mapping, never an ephemeral `MappingUtil.create`; residuals applied by default, skipping is opt-in; fail in `getSplits`; `null`, not `-1`, for absent values** (~27).
  Why: "The InputFormat should default to applying residuals because that is what users expect."
  Example: `PR 931 IcebergInputFormat.java` — "-1 until this is reverted."

- **Date and time: convert directly to int days and long micros via `DateTimeUtil`; never via String, `java.sql` types, or a time zone** (~25).
  Why: "Date/time values must be converted directly and not via string. Conversions like this will lead to time zone bugs."
  Example: `PR 1326 HiveIcebergFilterFactory.java` — "This shouldn't convert to a string."

- **Serialization: default Java serialization for `Serializable` fields; never ship a `Table` to tasks (use `SerializableTable`); arrays, not `List`, in commit messages; round-trip tests must fail if state is dropped** (~23).
  Why: "`Table` is not serializable."
  Example: `PR 1565 TestTableLoader.java` — "This would still pass if the underlying `Configuration` were just set to null and not serialized at all."

- **Kafka Connect (two PRs only, provisional): append-only first; reuse core utilities; don't `split` on `.`; Iceberg schemas with field IDs converted to Avro** (~22).
  Why: "much easier to get this in if we focused on the append use case first."
  Example: `PR 8701 CommitCompletePayload.java` — "We typically prefer to define Iceberg schemas with field IDs and convert them to Avro"

### Strong opinions / one-offs worth keeping

- `PR 2210` (Spark import): identity partitions only, no inference. "Inferring too much seems like it would lead to bad data to me."
- `PR 1393` (Flink catalog): never infer schema changes by diffing names. "Guessing which one was intended by the user is not okay because it would corrupt data."

### Signature phrasing

- "Nit:" / "Minor:"
- "How about ...?" / "What about ...?"
