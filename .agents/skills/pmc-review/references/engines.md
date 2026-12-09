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

## 6. Engine integrations (Spark, Flink, Hive/MR, Kafka Connect)

### Consensus rules (3+ PMC members)

- [PMC-6.1] **Parse engine settings in the engine's config class: Spark session keys under `spark.sql.iceberg.*` in `SparkSQLProperties`, Spark table-level keys under `write.spark.`, Spark options in `SparkReadConf`/`SparkWriteConf` via `.defaultValue(...).parse()`, Flink options in `FlinkConfigOptions`/`FlinkWriteOptions`.** — members: aokolnychyi, RussellSpitzer, rdblue, stevenzwu, danielcweeks — check: a new property with only engine consumers is rejected from `TableProperties`/`CatalogProperties`; boolean flags are positive `...-enabled`; Hive keys stay out of `TableProperties`.
  Why: "These properties don't effect any engines except for Spark so they probably need a prefix" — RussellSpitzer.

- [PMC-6.2] **Land engine changes on the newest Spark/Flink version first, backport in a separate PR, and keep the version copies identical.** — members: rdblue, nastra, szehon-ho, stevenzwu, amogh-jahagirdar, RussellSpitzer — check: `spark/v3.5`, `v4.0`, `v4.1` and Flink version copies of the same class match (`git diff --no-index` between version dirs); only the latest three Flink versions are supported; one engine version per backport PR.
  Why: "Please keep the three module copies identical" — szehon-ho.

- [PMC-6.3] **Keep Spark actions and procedures off the driver: no collected file lists, no file deletes through Spark jobs, and read partitions and files from metadata tables or DataFrame joins.** — members: aokolnychyi, RussellSpitzer, rdblue, szehon-ho — check: `PARTITIONS`/`FILES`/`MANIFESTS` tables used instead of manifest reads on the driver; deletes go through `deleteWith`/`FileIO` bulk deletes; entry data joined rather than `collect()` plus broadcast.
  Why: "Using Spark to delete files can easily result in too high of a request rate, which causes S3 to throttle" — rdblue.

- [PMC-6.4] **Document Spark read/write option precedence, with table properties as the lowest-precedence source.** — members: rdblue, aokolnychyi, szehon-ho — check: `SparkReadConf`/`SparkWriteConf` resolution matches the documented order (the read-side order itself is contested; see "Don't flag" in SKILL.md).
  Why: "it may be confusing to user. Worth to add a documentation about it, listing the precedence" — szehon-ho.

- [PMC-6.5] **Name procedure and action arguments to mirror the table API and sibling procedures; add new parameters last; take arrays, not comma-separated strings; leave unset arguments null.** — members: rdblue, aokolnychyi, szehon-ho — check: argument names match `RewriteDataFiles`/`table.updateX()` names; `ActionsProvider` method name equals the action name; table resolved via `Spark3Util.catalogAndIdentifier` and the procedure catalog is checked to be a `tableCatalog`; result is one list of pairs, not parallel counts.
  Why: "`RewriteDeletes` -> `RewriteDeleteFiles` to match `RewriteDataFiles`" — aokolnychyi.

- [PMC-6.6] **Never ship a live `Table` to tasks or operators; pass `SerializableTable` (or `SerializableTable.copyOf`) for read-only use.** — members: rdblue, stevenzwu, aokolnychyi (older) — check: Flink operators and Spark task closures capture only `SerializableTable`; `Table` fields are not Kryo- or Java-serialized.
  Why: "sink needs to be serializable. Iceberg `Table` is not serializable. There is a read-only `SerializableTable`." — stevenzwu.

- [PMC-6.7] **Trace Flink restart, concurrent-checkpoint, and aligned/unaligned checkpoint interleavings step by step in committers and coordinators; check `isRunning` after taking the checkpoint lock.** — members: pvary, stevenzwu, rdblue — check: `IcebergFilesCommitter`/`DynamicCommitter` commit only data up to the current checkpoint id; `resetToCheckpoint` does not interleave with message handling; retried committables are deduplicated by job id.
  Why: "What happens if the job fails when trying to commit C1, starts to run again, and creates C2 with different jobId" — pvary.

- [PMC-6.8] **Derive commit outcome from Iceberg table state, never from Flink checkpoint or job variables, and keep one retry layer.** (older) — members: aokolnychyi, RussellSpitzer, pvary — check: unknown state follows `PMC-2.2`.
  Why: "Duplicating data is less critical than loosing it." — aokolnychyi.

- [PMC-6.9] **Keep Hadoop types out of engine task and catalog paths: take `FileIO` from the `Table`, pass config from catalog or table properties, and do not construct `HadoopFileIO` or use Hadoop `Path`.** — members: rdblue, RussellSpitzer, danielcweeks — check: `new HadoopFileIO` or `Configuration` passed to task code is rejected; no new Hadoop dependency in engine modules.
  Why: "Why does this create a new `HadoopFileIO`? The table's `FileIO` should work fine." — rdblue.

- [PMC-6.10] **In Spark view code, validate SQL only in analyzer check rules, do runtime checks in Exec nodes, and do not shadow Spark's own checks.** — members: rdblue, szehon-ho, nastra-nontest — check: view check rules reject `ALTER VIEW ... AS` and view properties Spark owns (`format-version`, `location`, `provider`); temp-object checks match Spark V1 output; persisted view metadata is not silently rewritten.
  Why: "Check rules are intended to ensure that SQL is correct and valid, not to check the execution" — rdblue.

- [PMC-6.11] **Reject unknown, contradictory, or no-op engine options with `Preconditions.checkArgument` and never silently ignore them.** (older) — members: RussellSpitzer, aokolnychyi, szehon-ho — check: option parsing validates against `validOptions()` and names the valid values; checks run at the setter or in `doExecute` for table-state-dependent options. Options that older versions accepted fall under `PMC-2.6` and are not rejected.
  Why: "I have a personal dislike of noop options" — RussellSpitzer.

### Specialist rules (1–2 members, correctness-critical or emphatic)

- [PMC-6.12] **Spark filter conversion returns `null` for unsupported predicates and never throws or pushes an `IN` with null.** — aokolnychyi, rdblue — check: `SparkFilters`-style converters return `null`, not `Optional` or an exception; `Expressions` built only for convertible predicates.
  Why: "Conversion failure should prevent pushdown and should never cause the query to fail with an exception." — rdblue.

- [PMC-6.13] **Check coupled Spark confs before relying on stats or AQE behavior.** — singhpk234, aokolnychyi — check: NDV stats used only when `spark.sql.cbo.enabled` is set; AQE skew flag checked before disabling a distribution requirement; compaction clones the session with AQE off; tests cover with and without AQE.
  Why: "NDV can't be used for non CBO cases, do we need to couple this flag by checking cbo is enabled" — singhpk234.

- [PMC-6.14] **Writes add no sort or shuffle the user did not request; fanout writers and adaptive split size are opt-in.** — aokolnychyi, rdblue — check: `SparkWriteConf` distribution and ordering come from `write.distribution-mode`; no implicit local sort.
  Why: "They would get a super expensive local sort and spill without explicitly enabling fanout writers." — aokolnychyi.

- [PMC-6.15] **Flink operator state uses `SimpleVersionedSerializer` with a version int; never Kryo or Java serialization for committed state.** — stevenzwu, pvary — check: a version field is written and read in the serializer; old versions remain readable.
  Why: "In the past, we have always made sure, that users can upgrade their job to a newer Iceberg version without dropping the state." — pvary.

- [PMC-6.16] **Flink stateful operators get an explicit `uid` equal to the operator name, including the table name or a `uidSuffix`.** — stevenzwu — check: `.uid(...)` set on the committer and writer operators.
  Why: "committer is a stateful operator, we should probably explicitly set uid." — stevenzwu.

- [PMC-6.17] **Kafka Connect treats `ByteBuffer` as binary bytes, never as a variant, and converts Iceberg schemas with field IDs to Avro; append-only first.** — danielcweeks, rdblue — check: `RecordConverter` does not map `ByteBuffer` to variant; fails on unknown types.
  Why: "We should assume binary data is just bytes." — danielcweeks.

- [PMC-6.18] **Hive: a table is Iceberg only if the table-type property is set; keep the existing commit and check-status logic intact.** — rdblue, szehon-ho — check: `HiveTableOperations` identifies the table by HMS table-type property; a client reporting NO_LOCK for a table without it throws.
  Why: "we should keep the existing logic as much as possible, as it is quite delicate and we don't want to re-introduce bugs" — szehon-ho.

- [PMC-6.19] **Delete files are written with the partition spec of the data files they delete from.** (older) — aokolnychyi — check: delete writers in `SparkPositionDeletesRewrite`-style code take the spec from the data row, not the table default.
  Why: "we must write delete files using the spec of the data files we delete from." — aokolnychyi.

