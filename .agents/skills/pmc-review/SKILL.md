---
name: pmc-review
description: Review an Iceberg Java change against what the PMC members who most heavily review the Java codebase collectively ask for: compatibility and public surface, spec and REST precision, commit-path and planning correctness, engine integration, build and licensing, PR hygiene, naming, and errors in production code. Test code is out of scope (use `test-review`). Use for a general "PMC-level" review of any apache/iceberg change, or before opening a PR.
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

# pmc-review

Derived from ~53,000 substantive review comments in apache/iceberg (2018–2026) by the 10 PMC members who most heavily review the Java codebase. Each was profiled individually, and then the rules were merged across members:

rdblue, nastra, aokolnychyi, pvary, RussellSpitzer, stevenzwu, amogh-jahagirdar, szehon-ho, danielcweeks, singhpk234.

Rules are ranked by **how many of those 10 members independently raise them**. A rule with 8–10 members behind it is a project norm. A specialist rule comes from one or two members but protects correctness.

## How to run the review

1. Determine the target:
   - no argument → `git diff $(git merge-base HEAD main)...HEAD` plus uncommitted changes
   - PR number → `gh pr view <n> --repo apache/iceberg` and `gh pr diff <n> --repo apache/iceberg`
   - path → those files
2. Read the PR description, then read each changed file in full. Read callers when a signature or contract changes.
3. Load the reference file for every area the diff touches:

| Paths touched | Read |
|---|---|
| `api/`, `format/*.md`, `open-api/`, `core/.../rest/` | [references/api-spec-rest.md](references/api-spec-rest.md) |
| `core/src/main/`, `parquet/`, `orc/`, `arrow/`, `data/`, `aws/`, `gcp/`, `azure/`, `bigquery/`, build files, `LICENSE`/`NOTICE` | [references/core-formats-cloud.md](references/core-formats-cloud.md) |
| `spark/`, `flink/`, `mr/`, `hive*/`, `kafka-connect/`, engine docs | [references/engines.md](references/engines.md) |
| always (PR hygiene, naming, errors, style, docs) | [references/general.md](references/general.md) |

4. Skip test files (`src/test/`, `src/integration/`, `src/testFixtures/`, `src/jmh/`); they belong entirely to the `test-review` skill. A missing test for risky production logic may still be reported as a single Should-fix finding, without reviewing test code.
5. Report findings as described under Output. Do not post to GitHub unless explicitly told to; a human must review AI-generated review comments before they are posted.

## Project norms (raised by 8–10 of the 10 members)

These hold across every area. Check them on every review.

1. **One concern per PR.** Revert whitespace, import, rename, reorder, and drive-by edits. Split refactors, behavior changes, and API or spec additions into their own PRs. Engine backports go separately, newest version first. (10)
2. **Never break released API or binary compatibility.** New interface methods get `default` bodies, old overloads delegate to the new ones, and removals are deprecated first, naming the removal release and the replacement. Avoid `.palantir/revapi.yml` exceptions. (10)
3. **Package-private by default.** Add no public member without a caller outside its package in this change. No `Table`/`Catalog`/`Snapshot` additions, and nothing public for tests. Use `@Internal` or a `*Util` class in the owning module. (9–10)
4. **Reuse existing utilities and shared bases** instead of copying logic or adding dependencies: `PropertyUtil`, `TypeUtil`, `SnapshotUtil`, `Tasks.foreach`, `Pair`, `ByteBuffers`, `DateTimeUtil`, `LocationUtil`, `Dyn*`, and relocated Guava. (10)
5. **Add no unused code.** Every new public member, flag, property, overload, or class needs a caller in this change. Delete unused methods and wrappers. (9)
6. **Validate with `Preconditions` at entry points**, one condition per call, naming the offending value. Never swallow an exception: keep the original type, and wrap IO failures with the cause. (9)
7. **No `get` prefix.** Use the bare noun or `find`/`fetch`/`load`/`parse`/`create`. Spell words out, put units in names, and make names match behavior. (9)
8. **Style.** Put a blank line after every control-flow block and keep `} else {` on one line. Use `this.` only when assigning a field. No `final` locals, wildcard imports, inline fully-qualified names, or static imports outside the checkstyle allowlist. (9)
9. **Javadoc states the caller's contract.** The first sentence is the goal, followed by null handling, defaults, exceptions, and ownership. Don't name fields, caches, or algorithms. Delete comments that restate code, narrate history or the PR, say "we"/"I", or read as AI-generated, and file an issue rather than leave a TODO. (8–9)

## Strong cross-area expectations (5–7 members)

- **Error messages** use the form `Cannot <action>: <reason>` / `Invalid <thing>: <value>`. Use sentence case, `%s` arguments, and no trailing punctuation or class or variable names.
- **Commit path:** on unknown commit state, throw `CommitStateUnknownException` and delete nothing. Use `CommitFailedException` only when refresh-and-retry is safe, and nothing after `TableOperations.commit` may fail.
- **Config stays small and in the owning layer.** `TableProperties` is only for options every engine uses. Engine options take an engine prefix and live in `SparkSQLProperties`/`SparkReadConf`/`SparkWriteConf`/`FlinkConfigOptions`. FileIO settings go in `*FileIOProperties`.
- **Spec and REST text** states requirements once, with no rationale, how-to, or engine behavior. Use RFC 2119 keywords deliberately and one term per concept. Wire changes stay readable by released clients. Normative changes need a dev-list vote and land in their own PR.
- **REST status codes:** 409 for conflicts and already-exists, 404 only for a missing path resource, and 422 for semantically invalid input. A 5xx on commit means the outcome is unknown.
- **Hot paths** (per row or per file) have no streams, boxing, copies, or repeated checks. Build evaluators, accessors, and projections once.
- **Shared state** stays minimal. Publish lazy fields with `volatile` and double-checked locking, and use `ConcurrentMap` for shared maps.
- **LICENSE/NOTICE** list exactly what the runtime jar bundles, verified against the built jar.
- **Engines:** land the newest Spark/Flink version first, backport separately, and keep the copies identical.

## Output

For each finding, give `path:line`, a one-sentence problem statement, and the fix (a ` ```suggestion ` block when it's mechanical). Tag it with the norm or rule it violates and, when useful, the members who hold that view ("raised by rdblue, nastra, danielcweeks"), so the author knows it isn't one person's taste. When a pattern repeats, report it once.

Order:
1. **Blocking**: correctness (commit path, deletes, metrics and evaluators, planning), data loss, compatibility breaks, spec violations, security (fail-open auth or signing), or public surface that shouldn't exist.
2. **Should fix**: wrong layer or config placement, risky logic with no test, unneeded abstractions, docs that don't match code.
3. **Nits**: naming, messages, style, churn.

Don't pad. If the change is clean, say so in one line.

## Don't flag: these members disagree

These are contested among the 10 members. Don't report either choice as a defect. At most, ask a question if the PR is inconsistent with nearby code.

- **Default body for a new interface method:** throw `UnsupportedOperationException`, or delegate to existing behavior.
- **Unsupported REST endpoint:** fall back for older servers, or fail.
- **Unknown values on read:** map to `UNKNOWN`, or fail explicitly.
- **OpenAPI discriminators:** `oneOf`, or `type: string` with `anyOf`.
- **Spec detail:** keep it sparse, or spell out writer and catalog expectations.
- **Immutables:** generated value classes or hand-written ones.
- **Where validation runs:** in the constructor, or at write and `apply()` time with permissive reads.
- **Failures inside metrics reporters:** catch and continue, or fail.
- **Engine behavior as a table property with an override, or as a per-scan or per-action option.**
- **Spark read-config precedence** (session conf vs read option).
- **Unconvertible pushed filters:** drop silently, or warn or fail.
- **Write distribution defaults:** performant, or only what the user requested.
- **Configurable vs hard-coded timeouts.**
- **TODO in code vs a tracking issue** for deferred work.
- **`@return` on one-line Javadoc.**
