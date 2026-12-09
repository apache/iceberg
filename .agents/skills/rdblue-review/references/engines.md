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

## 5. Engine integrations (Spark, Flink, MR/Hive, Kafka Connect)

Counts are approximate totals of merged input themes. Much evidence is from low-numbered PRs; rules marked (legacy) need checking against current code.

### Rules

- [BLUE-5.1] **Identifiers: a `/` means a path table; no Scala `Seq` in public Java APIs** (~83).
  Example: `PR 1783 IcebergSource.java` — "If there is a `/`, then it's a path. That's a really simple rule to follow."

- [BLUE-5.2] **Write option precedence: Iceberg defaults < table property < write option** (~58).
  Example: `PR 7 IcebergSource.java` — "order of precedence should be: Iceberg defaults, Table configuration, Write options"

- [BLUE-5.3] **Hive (legacy): config keys without a `hive.` prefix; fall back to old behavior rather than new failure modes; `HiveClientPool.run`; detect connection failures via `getCause()`; never raise HMS threads to hide leaks; reflection via `DynMethods`/`DynConstructors` with `orNoop()`** (~102).
  Why: "Needing to increase the number of threads used by the Hive MetaStore is a red flag that this may be leaking Hive connections."

- [BLUE-5.4] **Spark extensions and Catalyst rules: match with extractors inside the rule body, not on node arity; return the original plan for non-Iceberg relations; take the session from rule injection, not `SparkSession.active`; don't create nodes when nothing changed** (~66).
  Why: "it now depends on the number of arguments in `MergeIntoTable`. If Spark changes, then this rule would break."
  Example: `PR 1986 AlignMergeIntoTable.scala` — "avoid creating a new node if it is the same."

- [BLUE-5.5] **Row-level DELETE/UPDATE/MERGE: resolve `write.distribution-mode` via `DistributionMode.fromName`; sort the merged output, not the joined data; share one scan between plans; leave join choices to Spark** (~60).
  Why: "Iceberg should provide stats for CBO and join logic in Spark"
  Example: `PR 3661 SparkWriteConf.java` — "let's defer to the user's explicit request, since this is the delete mode."

- [BLUE-5.6] **Flink sources and sinks: document iterator contracts; start positions exclusive unless stated; fail when a start timestamp cannot be satisfied; upsert deletes use equality fields only; hash distribution only if partition fields are a subset of equality fields** (~55).
  Why: "`props` should not be used because it can't capture the correct logic for selecting configuration with precedence"
  Example: `PR 4329 ContinuousSplitPlannerImpl.java` — "I think it should be exclusive unless t0 == t1."

- [BLUE-5.7] **Failure handling: `finally` cleanup with a `threw` flag; no broad `catch (Exception)`; add cleanup failures as suppressed; `Tasks.foreach(...).run(fn, IOException.class)` with explicit failure behavior; no Spark accumulators for file state; diff snapshot IDs against refreshed metadata** (~54).
  Example: `PR 1957 BaseDataReader.java` — "attach it as suppressed, then throw the original unmodified."

- [BLUE-5.8] **Spark function catalog: `iceberg.*` functions only in the `system` namespace; return `UTF8String`; one `isNullAt` check; SQL type names in errors; don't wrap functions to dodge `StaticInvoke`** (~53).
  Why: "I don't think it is a good idea to trick Spark"
  Example: `PR 5305 BaseCatalog.java` — "I recommend `system` since that's what we use for stored procedures."

- [BLUE-5.9] **Flink state and threading: `volatile` for cross-thread state; release in `dispose`; never ignore `offer()`; the mailbox queue never holds state; wrappers return Iceberg internal values via `schema.accessorForField`** (~51).
  Why: "the mailbox queue ... cannot be used to hold state because that state would not be checkpointed"
  Example: `PR 1793 StreamingReaderOperator.java` — "the split will be silently dropped"

- [BLUE-5.10] **Catalogs: no-arg constructor, then `initialize(name, Map)`; load via `CatalogUtil.loadCatalog`; config flows application to catalog to table, not through Hadoop `Configuration`** (~46).
  Why: "We try to avoid using Hadoop classes in Iceberg APIs because they are hard to remove."

- [BLUE-5.11] **Scan builders: use public scan APIs (`table.newBatchScan()`, `planFiles()`); aggregate pushdown must be provably correct for every file or abort** (~45).
  Why: "this could return different results depending on whether stats are present in the file metadata."
  Example: `PR 6622 SparkScanBuilder.java` — "You should be able to use `table.newBatchScan()` and do this entirely with the public interfaces."

- [BLUE-5.12] **Spark views: rewrite identifiers before temp-view substitution; no recursive rule calls** (~44).
  Example: `PR 9423 RewriteViewCommands.scala` — "by the time the check rules run, the analyzer would have substituted temporary views"

- [BLUE-5.13] **Branch semantics are strict: reading a nonexistent branch or tag is an error; `main` equals no branch** (~37).
  Why: "The most natural consequence of reading a branch that doesn't exist is to get an error."
  Example: `PR 6965 TestMerge.java` — "should fail right away with a 'Branch does not exist: %s' error"

- [BLUE-5.14] **Streaming reads: keep planning separate from consuming; skip `replace` snapshots; limit by tasks, not files; sort manifests, not data files, for deterministic order** (~32).
  Why: "I think we need to separate planning splits from consuming them."
  Example: `PR 796 StreamingReader.java` — "Should this use a maximum number of files or a maximum number of tasks?"

- [BLUE-5.15] **Name mapping and residuals (legacy InputFormat): use the table's name mapping, never an ephemeral `MappingUtil.create`; residuals applied by default, skipping is opt-in; fail in `getSplits`** (~27).
  Why: "The InputFormat should default to applying residuals because that is what users expect."
  Example: `PR 931 IcebergInputFormat.java` — "-1 until this is reverted."

- [BLUE-5.16] **Flink filter conversion (legacy) returns `Optional.empty()` for unconvertible predicates.** Keep it as is, but add no new `Optional`s.

- [BLUE-5.17] **Per-row readers decode dictionaries eagerly** (~30).

- [BLUE-5.18] **Kafka Connect (provisional): don't `split` table names on `.`** (~22).
