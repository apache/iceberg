---
name: rdblue-review
description: Review an Iceberg change against the rules only rdblue (Ryan Blue) raises, on top of the PMC-wide norms in `pmc-review`: commit and retry correctness, expression and projection semantics, never inventing data, and area-specific rules for api/, core/, engines, file formats, and cloud modules in Java production code. Spec documents (`format/*.md`, `open-api/`) are out of scope (use `spec-review`), and so is test code (use `test-review`). Use when asked to "review like blue/rdblue", or together with `pmc-review` (as `iceberg-review` does) for a design-level review of Java changes.
---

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

# rdblue-review: rdblue-style review

Derived from ~18,000 substantive review comments rdblue left in apache/iceberg (2018–2026), across api/, core/, engines, file formats, and cloud modules. This skill covers Java production code only. Spec documents are reviewed by the `spec-review` skill, and test files by the `test-review` skill.

This skill holds only the rules rdblue raises that the other PMC members don't. Norms rdblue shares with other members (PR hygiene, naming, style, error messages, Javadoc, compatibility, visibility, unused code, config placement, commit-state exceptions, hot paths, logging) are owned by `pmc-review` and are not repeated here, so don't report them from this skill. For a complete review, run it with `pmc-review` or use `iceberg-review`.

The question behind every rule here: is this correct in every case, including retries, concurrent commits, old readers, and unknown values?

## How to run the review

1. Determine the target:
   - no argument → `git diff $(git merge-base HEAD main)...HEAD` plus uncommitted changes
   - PR number → `gh pr view <n> --repo apache/iceberg` and `gh pr diff <n> --repo apache/iceberg`
   - path → those files
2. Read the PR description or commit message, then read each changed file in full. Read callers when a signature or contract changes. Code outside the diff is in scope when the new logic's correctness depends on it (a caller relying on the old contract, a sibling path that needs the same change). Report it as a question or follow-up, not as a blocker.
3. Load the reference file for every area the diff touches. Each holds the detailed, evidence-backed rules for that area:

| Paths touched | Read |
|---|---|
| `api/` | [references/api.md](references/api.md) |
| `core/src/main/` | [references/core.md](references/core.md) |
| `spark/`, `flink/`, `mr/`, `hive*/`, `kafka-connect/` | [references/engines.md](references/engines.md) |
| `parquet/`, `orc/`, `arrow/`, `data/`, `aws/`, `gcp/`, `azure/`, `bigquery/`, `nessie/`, build files, `LICENSE`/`NOTICE` | [references/formats-data-cloud.md](references/formats-data-cloud.md) |

4. Apply sections 1 and 2 below to everything, and the reference rules to their areas. Rules marked "legacy" in the reference files come mostly from 2018–2021 PRs. Before citing one, confirm that the code, file, or convention it refers to still exists; drop the rule if it doesn't.
   Skip files under `src/test/`, `src/integration/`, `src/testFixtures/`, and `src/jmh/`; they belong to the `test-review` skill. Also skip spec documents (`format/*.md`, `open-api/*.yaml`, spec pages under `site/docs/`); they belong to the `spec-review` skill. Java code that implements the spec (parsers, `TableMetadata`, REST client and server classes) stays in scope.
5. Report findings as described under Output. Do not post to GitHub unless explicitly told to; a human must review AI-generated review comments before they are posted.

## 1. Rules (apply everywhere)

- [BLUE-1.1] **Never silently change a commit.** A successful commit is reported as is, never adjusted afterwards. A conflict-detection filter is an optimization, not a switch that disables a check. "It is not correct to silently modify commits, even if we think we're doing the right thing." (`PR 15006`)
- [BLUE-1.2] **Validations that a retry can invalidate belong in `apply()`**, not in configuration methods or in constructors that run on table load. "Validations that can be violated on retry need to be done here [apply] instead of in the configuration methods." (`PR 695 SnapshotManager.java`)
- [BLUE-1.3] **Never invent data.** Don't infer schema changes by diffing names, infer partitions beyond identity, or default missing metadata to 0 or -1; fail instead. Never write data that a generic implementation can't read. "Guessing which one was intended by the user is not okay because it would corrupt data." (`PR 1393`); "Inferring too much seems like it would lead to bad data to me." (`PR 2210`); "Iceberg tables can allow reading data that is imported, but should _never_ write data that cannot be read by a generic implementation." (`PR 1046`)
- [BLUE-1.4] **Date and time values convert directly to int days and long micros via `DateTimeUtil`**, never through a `String`, `java.sql` types, or the JVM time zone. Values passed into Iceberg come back out unmodified; calendars and time zones belong to the engine. "Date/time values must be converted directly and not via string. Conversions like this will lead to time zone bugs." Example: `PR 1326 HiveIcebergFilterFactory.java` — "This shouldn't convert to a string." (`PR 1197 data GenericOrcWriter` for values coming back out unmodified.)
- [BLUE-1.5] **Methods do exactly what their names say** and return values instead of mutating state or filling out-parameters. Helpers take only what they use (`FileIO`, `Schema`, `properties`), not `TableOperations`, `Table`, or `TableMetadata`. "Assuming how this is going to be called and when it will be used creates undocumented assumptions in the code that can be nasty bugs later on." Examples: `PR 16958 V4ManifestReader.java` — "If this is filtering by partition, then it should do just that."; `PR 1618 CatalogUtil.java` — "we only need `properties` here ... changes to table metadata won't need to affect this class."
- [BLUE-1.6] **Serialization:** `Serializable` classes use default Java serialization and arrays, not lists (Kryo). Don't serialize `FileIO` per task: "I definitely prefer not serializing FileIO per task." (`PR 15461`)
- [BLUE-1.7] **Plugins load by configured class name through `DynConstructors`, never `ServiceLoader`**: "I am very strongly against the use of `ServiceLoader`. It is an anti-pattern." (`PR 12298`) Add no new Immutables usage (contested among PMC members; see `pmc-review` "Don't flag"): "I would prefer to stop using Immutables. This library has caused quite a few annoying issues and affected how code is structured." (`PR 11180`)

## 2. Conventions `pmc-review` doesn't cover

rdblue's additions to the `pmc-review` norms.

- [BLUE-2.1] Diff hygiene: the API lands before its implementation; WAP changes and MERGE vs DELETE changes go in separate PRs.
- [BLUE-2.2] Compatibility: changing `Collection` to `List`, adding required constructor arguments, or changing a class to an interface all break callers; add an overload instead. Brand-new interfaces need no `default` bodies. "That's not a binary-compatible change." Example: `PR 1946 Avro.java` — "This is going to break existing uses of `createWriterFunc` in projects that build on Iceberg."
- [BLUE-2.3] Surface: no setters or speculative constants; internal classes (`IsolationLevel`, builders, evaluators) belong in core; no factories or two-mode APIs without a need; no nullability annotations or boolean/`null` parameters in `api/`. Merge properties where one can express the other (0 disables), and mirror sibling key families (`write.*`, `read.*`, `io.*`).
- [BLUE-2.4] Naming: `Base`, not `Abstract`; acronym casing `DV`, `FileIO`, and only `ID` in camel case; `exists`, not `isExists`; full words (`context`, not `ctx`); positive booleans (`...Enabled`) and boolean accessors named `isX`; short English names (`length`, not `size`; `fromId`; `canCombineWith`; `PR 15953 FileContent.java` — "I'd use `fromId` instead."); field-style accessors (`client()`, `uri()`) or a specific verb such as `generate` or `wrap`. `get` is acceptable only for singletons and bean getters.
- [BLUE-2.5] Style: private helpers go at the bottom of the class (`PR 1872 ManifestEvaluator.java` — "Could you move this private method to the bottom of the class?"), and a method never starts with a blank line; expression lambdas; `} catch` on the same line; no `@author`; never use the value of `++`; one stream call per line, and a loop where it is clearer than a stream. Label bare `null`/boolean arguments inline (`null, // sort order id`).
- [BLUE-2.6] Errors and logs: wrap SQL failures in `UncheckedSQLException`; error messages in engines include the table (`PR 14515 Coordinator.java` — "Cannot commit to %s: expected offsets %s changed to %s"). Don't log at DEBUG: "We don't typically use debug." (`PR 15111 HadoopFileIO.java`) Log one INFO line per commit, never log property maps, and don't WARN on expected conditions.
- [BLUE-2.7] Javadoc: `<p>` between paragraphs and an accurate `@return`; no lists that go stale, no descriptions of another component's internals, and no em-dashes or over-explained generated prose. "Lists like this aren't a good idea because they get stale very easily."; "could get stale really easily" (`PR 2001 parquet ParquetWriter`)
- [BLUE-2.8] Utilities: also `Objects.hash` and `Conversions`.
- [BLUE-2.9] Dependencies: no Apache commons library of any kind (not just commons-lang3) and no new Guava usage ("We try to avoid using `StringUtils` and other commons classes because we don't want to leak the dependency."; "The main factor in not using Guava functions is that we don't want to leak Guava in the Iceberg API."); move duplicated Spark and Flink code into shared helpers.

## Output

For each finding, give `path:line`, the rule ID (for example `BLUE-1.3` or `BLUE-5.4`), a one-sentence problem statement, and the fix (a ` ```suggestion ` block when it's mechanical). Be direct and specific. Prefix small items with `Nit:`. When a pattern repeats, report it once and say so.

Order:
1. **Blocking**: correctness, data loss or corruption, compatibility breaks, code that writes metadata the spec does not allow, commit-path safety, or public surface that shouldn't exist.
2. **Should fix**: unnecessary abstractions or options, a wrong layer, risky logic without any test.
3. **Nits**: naming, messages, style, non-functional churn.
4. **Questions and follow-ups**: concerns about code outside the diff that the change depends on.

Acknowledge good work briefly when warranted. Don't pad.
