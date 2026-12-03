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

## Engine integrations (Spark, Flink, Hive/MR, Kafka Connect)

### Consensus rules (3+ PMC members)

- **Keep engine-only settings out of `TableProperties`, `CatalogProperties`, and core; give them an engine prefix and parse them in the engine's config class.** — members: aokolnychyi, RussellSpitzer, rdblue, rdblue_core, stevenzwu, danielcweeks — check: Spark session keys live under `spark.sql.iceberg.*` in `SparkSQLProperties`, Spark table-level keys under `write.spark.`, Spark options parsed in `SparkReadConf`/`SparkWriteConf` via `.defaultValue(...).parse()`, Flink options in `FlinkConfigOptions`/`FlinkWriteOptions`; a new property with only engine consumers is rejected; boolean flags are positive `...-enabled` and default off; Hive keys stay out of `TableProperties`.
  Why: "These properties don't effect any engines except for Spark so they probably need a prefix" — RussellSpitzer.

- **Land engine changes on the newest Spark/Flink version first, backport in a separate PR, and keep the version copies identical.** — members: rdblue, nastra, szehon-ho, stevenzwu, amogh-jahagirdar, RussellSpitzer — check: `spark/v3.5`, `v4.0`, `v4.1` and Flink version copies of the same class match (`git diff --no-index` between version dirs); only the latest three Flink versions are supported; one engine version per backport PR.
  Why: "Please keep the three module copies identical" — szehon-ho.

- **Precompute per-class state once in engine readers, writers, and operators (accessors/`FieldGetter`s, writer parallelism, evaluators), and keep per-row code free of streams, boxing, and per-row allocation.** — members: pvary, rdblue, aokolnychyi, szehon-ho, stevenzwu — check: no `FieldGetter`, `Accessor`, or parallelism computation inside the per-row method; no `Stream` in row loops; no new `Map`/`List` per row.
  Why: "This method is called in a tight loop, so for performance any preparation that can be done in advance should be." — rdblue.

- **Use `Tasks.foreach(...)` (or `Tasks.range`) for parallel split, file, and manifest work in engine code, not Java parallel streams or ad hoc thread pools.** — members: rdblue, pvary, aokolnychyi, szehon-ho, danielcweeks — check: `Tasks.foreach(...).executeWith(...)` with retry and failure handling; `ParallelIterable` for lazy parallel iteration.
  Why: "Please use `Tasks` for parallelism like the Spark code, not Java parallelism." — rdblue.

- **Keep Spark actions and procedures off the driver: no collected file lists, no file deletes through Spark jobs, and read partitions and files from metadata tables or DataFrame joins.** — members: aokolnychyi, RussellSpitzer, rdblue, szehon-ho — check: `PARTITIONS`/`FILES`/`MANIFESTS` tables used instead of manifest reads on the driver; deletes go through `deleteWith`/`FileIO` bulk deletes; entry data joined rather than `collect()` plus broadcast.
  Why: "Using Spark to delete files can easily result in too high of a request rate, which causes S3 to throttle" — rdblue.

- **Document each new engine option with its real default on the engine's docs page, and link existing option tables instead of copying them.** — members: pvary, szehon-ho, stevenzwu, nastra-nontest — check: the value appears in the `Default` column; `docs/docs/spark-configuration.md` or `flink-*.md` gets the new row; no reformatting of existing tables.
  Why: "Pls. don't reformat the table, just add your new configs. This way it is hard to review" — pvary.

- **Document Spark read/write option precedence, with table properties as the lowest-precedence source.** — members: rdblue, aokolnychyi, szehon-ho — check: `SparkReadConf`/`SparkWriteConf` resolution matches the documented order (the read-side order itself is contested; see "Don't flag" in SKILL.md).
  Why: "it may be confusing to user. Worth to add a documentation about it, listing the precedence" — szehon-ho.

- **Name procedure and action arguments to mirror the table API and sibling procedures; add new parameters last; take arrays, not comma-separated strings; leave unset arguments null.** — members: rdblue, aokolnychyi, szehon-ho — check: argument names match `RewriteDataFiles`/`table.updateX()` names; `ActionsProvider` method name equals the action name; table resolved via `Spark3Util.catalogAndIdentifier` and the procedure catalog is checked to be a `tableCatalog`; result is one list of pairs, not parallel counts.
  Why: "`RewriteDeletes` -> `RewriteDeleteFiles` to match `RewriteDataFiles`" — aokolnychyi.

- **Never ship a live `Table` to tasks or operators; pass `SerializableTable` (or `SerializableTable.copyOf`) for read-only use.** — members: rdblue, stevenzwu, aokolnychyi (older) — check: Flink operators and Spark task closures capture only `SerializableTable`; `Table` fields are not Kryo- or Java-serialized.
  Why: "sink needs to be serializable. Iceberg `Table` is not serializable. There is a read-only `SerializableTable`." — stevenzwu.

- **Trace Flink restart, concurrent-checkpoint, and aligned/unaligned checkpoint interleavings step by step in committers and coordinators; check `isRunning` after taking the checkpoint lock.** — members: pvary, stevenzwu, rdblue — check: `IcebergFilesCommitter`/`DynamicCommitter` commit only data up to the current checkpoint id; `resetToCheckpoint` does not interleave with message handling; retried committables are deduplicated by job id.
  Why: "What happens if the job fails when trying to commit C1, starts to run again, and creates C2 with different jobId" — pvary.

- **Derive commit outcome from Iceberg table state, throw `CommitStateUnknownException` when it is unclear, and never delete data files on unknown state.** (older) — members: aokolnychyi, RussellSpitzer, pvary — check: only `CommitFailedException` triggers cleanup in `SnapshotProducer`; Flink checkpoint or job variables are not used to infer success; one retry layer only.
  Why: "Duplicating data is less critical than loosing it." — aokolnychyi.

- **Keep Hadoop types out of engine task and catalog paths: take `FileIO` from the `Table`, pass config from catalog or table properties, and do not construct `HadoopFileIO` or use Hadoop `Path`.** — members: rdblue, RussellSpitzer, danielcweeks — check: `new HadoopFileIO` or `Configuration` passed to task code is rejected; no new Hadoop dependency in engine modules.
  Why: "Why does this create a new `HadoopFileIO`? The table's `FileIO` should work fine." — rdblue.

- **Keep engine classes package-private, or `@Internal`/`@Experimental` where Flink or Spark forces public visibility; add no public constructor or boolean-flag method for tests.** — members: rdblue, pvary, stevenzwu — check: each new `public` in `flink/` or `spark/` has a caller outside its package or an `@Internal` annotation; API classes stay separate from operator packages.
  Why: "Every public method should be handled as an API, unless it is marked with `@Internal`" — pvary.

- **In Spark view code, validate SQL only in analyzer check rules, do runtime checks in Exec nodes, and do not shadow Spark's own checks.** — members: rdblue, szehon-ho, nastra-nontest — check: view check rules reject `ALTER VIEW ... AS` and view properties Spark owns (`format-version`, `location`, `provider`); temp-object checks match Spark V1 output; persisted view metadata is not silently rewritten.
  Why: "Check rules are intended to ensure that SQL is correct and valid, not to check the execution" — rdblue.

- **Reject unknown, contradictory, or no-op engine options with `Preconditions.checkArgument` and never silently ignore them.** (older) — members: RussellSpitzer, aokolnychyi, szehon-ho — check: option parsing validates against `validOptions()` and names the valid values; checks run at the setter or in `doExecute` for table-state-dependent options.
  Why: "I have a personal dislike of noop options" — RussellSpitzer.

### Specialist rules (1–2 members, correctness-critical or emphatic)

- **Spark filter conversion returns `null` for unsupported predicates and never throws or pushes an `IN` with null.** — aokolnychyi, rdblue — check: `SparkFilters`-style converters return `null`, not `Optional` or an exception; `Expressions` built only for convertible predicates.
  Why: "Conversion failure should prevent pushdown and should never cause the query to fail with an exception." — rdblue.

- **Aggregate and other pushdown must be provably correct for every file, or abort; scan through public APIs (`table.newBatchScan()`, `planFiles()`).** — rdblue — check: pushdown is disabled when results depend on whether file metadata carries stats.
  Why: "this could return different results depending on whether stats are present in the file metadata." — rdblue.

- **Check coupled Spark confs before relying on stats or AQE behavior.** — singhpk234, aokolnychyi — check: NDV stats used only when `spark.sql.cbo.enabled` is set; AQE skew flag checked before disabling a distribution requirement; compaction clones the session with AQE off; tests cover with and without AQE.
  Why: "NDV can't be used for non CBO cases, do we need to couple this flag by checking cbo is enabled" — singhpk234.

- **Catalyst rules match on extractors inside the rule body, take the session from rule injection, return the original plan for non-Iceberg relations, and do not create nodes when nothing changed.** — rdblue — check: no matching on `MergeIntoTable` arity; no `SparkSession.active`.
  Why: "it now depends on the number of arguments in `MergeIntoTable`. If Spark changes, then this rule would break." — rdblue.

- **Writes add no sort or shuffle the user did not request; fanout writers and adaptive split size are opt-in.** — aokolnychyi, rdblue — check: `SparkWriteConf` distribution and ordering come from `write.distribution-mode`; no implicit local sort.
  Why: "They would get a super expensive local sort and spill without explicitly enabling fanout writers." — aokolnychyi.

- **Flink operator state uses `SimpleVersionedSerializer` with a version int; never Kryo or Java serialization for committed state.** — stevenzwu, pvary — check: a version field is written and read in the serializer; old versions remain readable.
  Why: "In the past, we have always made sure, that users can upgrade their job to a newer Iceberg version without dropping the state." — pvary.

- **Flink stateful operators get an explicit `uid` equal to the operator name, including the table name or a `uidSuffix`.** — stevenzwu — check: `.uid(...)` set on the committer and writer operators.
  Why: "committer is a stateful operator, we should probably explicitly set uid." — stevenzwu.

- **Convert Spark and Flink date and time values directly to int days and long micros with `DateTimeUtil`; never through a String, `java.sql` types, or a time zone.** — rdblue — check: no `toString()` or `Timestamp.valueOf` in value converters.
  Why: "Date/time values must be converted directly and not via string. Conversions like this will lead to time zone bugs." — rdblue.

- **Kafka Connect treats `ByteBuffer` as binary bytes, never as a variant, and converts Iceberg schemas with field IDs to Avro; append-only first.** — danielcweeks, rdblue — check: `RecordConverter` does not map `ByteBuffer` to variant; fails on unknown types.
  Why: "We should assume binary data is just bytes." — danielcweeks.

- **Hive: a table is Iceberg only if the table-type property is set; keep the existing commit and check-status logic intact.** — rdblue, szehon-ho — check: `HiveTableOperations` identifies the table by HMS table-type property; a client reporting NO_LOCK for a table without it throws.
  Why: "we should keep the existing logic as much as possible, as it is quite delicate and we don't want to re-introduce bugs" — szehon-ho.

- **Delete files are written with the partition spec of the data files they delete from.** (older) — aokolnychyi — check: delete writers in `SparkPositionDeletesRewrite`-style code take the spec from the data row, not the table default.
  Why: "we must write delete files using the spec of the data files we delete from." — aokolnychyi.

- **Register Spark functions only in the `system` namespace and return `UTF8String`.** — rdblue — check: `iceberg.*` functions are not visible from other namespaces; no wrapper that dodges `StaticInvoke`.
  Why: "I recommend `system` since that's what we use for stored procedures." — rdblue.

- **Streaming reads keep planning separate from consuming, skip `replace` snapshots, and limit batches by tasks rather than files.** — rdblue — check: `StreamingReader`-style code plans splits in one step and consumes them in another; `replace` snapshots are skipped.
  Why: "I think we need to separate planning splits from consuming them." — rdblue.

- **Reading a branch or tag that does not exist fails immediately; `main` is equivalent to no branch.** — rdblue — check: error message names the ref, e.g. "Branch does not exist: %s".
  Why: "The most natural consequence of reading a branch that doesn't exist is to get an error." — rdblue.
