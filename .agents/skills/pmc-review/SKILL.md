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
2. Read the PR description, then read each changed file in full. Read callers when a signature or contract changes. Code outside the diff is in scope when the new logic's correctness depends on it (a caller relying on the old contract, a sibling path that needs the same change). Report it as a question or follow-up, not as a blocker.
3. Load the reference file for every area the diff touches:

| Paths touched | Read |
|---|---|
| `api/`, `format/*.md`, `open-api/`, `core/.../rest/` | [references/api-spec-rest.md](references/api-spec-rest.md) |
| `core/src/main/`, `parquet/`, `orc/`, `arrow/`, `data/`, `aws/`, `gcp/`, `azure/`, `bigquery/`, build files, `LICENSE`/`NOTICE` | [references/core-formats-cloud.md](references/core-formats-cloud.md) |
| `spark/`, `flink/`, `mr/`, `hive*/`, `kafka-connect/`, engine docs | [references/engines.md](references/engines.md) |

4. Skip test files (`src/test/`, `src/integration/`, `src/testFixtures/`, `src/jmh/`); they belong entirely to the `test-review` skill. A missing test for risky production logic may still be reported as a single Should-fix finding, without reviewing test code.
5. Report findings as described under Output. Do not post to GitHub unless explicitly told to; a human must review AI-generated review comments before they are posted.

## 1. Project norms (raised by 8–10 of the 10 members)

These hold across every area. Check them on every review.

- [PMC-1.1] **One concern per PR.** Revert whitespace, import, rename, reorder, and drive-by edits. Split refactors, behavior changes, and API or spec additions into their own PRs. Every hunk serves the commit subject: no reflowed tables or reordered methods. (10)
  Why: "We try to avoid changes that are non-functional and can cause commit conflicts between pull requests and while cherry-picking commits." — rdblue
- [PMC-1.2] **Never break released API or binary compatibility.** New interface methods get `default` bodies, old overloads and constructors delegate to the new ones (for example `FileScanTaskParser`), and removals are deprecated first: `@deprecated since X, will be removed in Y; use {@link ...} instead`. Avoid boolean-flag overloads and `.palantir/revapi.yml` exceptions. (10)
  Why: "All newly added methods should have default implementations throwing an exception." — aokolnychyi
- [PMC-1.3] **Package-private by default.** Add no public member without a caller outside its package in this change. No `Table`/`Catalog`/`Snapshot`/`ContentFile` additions, and nothing public for tests: no public `@VisibleForTesting` hooks. Prefer a public interface over a package-private implementation, and use `@Internal` or a `*Util` class in the owning module. Parsers expose only `toJson`/`fromJson`. In engines, every public method is an API unless marked `@Internal`; use `@Internal`/`@Experimental` where Flink or Spark forces public visibility, and keep API classes separate from operator packages. (9–10)
  Why: "We shouldn't expose internal complexity through the API unless it is really needed." — rdblue; "Every public method should be handled as an API, unless it is marked with `@Internal`" — pvary
- [PMC-1.4] **Reuse existing utilities and shared bases** instead of copying logic or adding dependencies: `PropertyUtil`, `TypeUtil`, `SnapshotUtil`, `Pair`, `ByteBuffers`, `DateTimeUtil`, `LocationUtil`, `ContentFileUtil`, `CatalogUtil.deleteFiles`, `DeleteFileSet`, `ParallelIterable`, `Dyn*`/`DynClasses`, and relocated Guava. Parallel work uses `Tasks.foreach(...).executeWith(...)` (or `Tasks.range`) with retry and failure handling, not parallel streams or ad hoc thread pools. No commons-lang3. (10)
  Why: "We should reuse as much as possible" — amogh-jahagirdar; "Please use `Tasks` for parallelism like the Spark code, not Java parallelism." — rdblue
- [PMC-1.5] **Add no unused code.** Every new public member, flag, property, overload, or class needs a caller in this change. Delete unused methods and wrappers, interfaces with one implementation, empty managers, and wrappers that only mirror a client. (9)
  Why: "We can always expose more, but it's hard to go the other way." — rdblue
- [PMC-1.6] **Validate with `Preconditions` at entry points**, one condition per call, naming the offending value: `checkArgument` for inputs, `checkState` for internal state, and an `IllegalArgumentException` rather than an NPE. Never swallow an exception: keep the original type, wrap IO failures with the cause (`UncheckedIOException`), never return `false` or `null` from a `catch`, and don't append `getMessage()` when the cause is already chained. Use `ExceptionUtil.runSafely`, and `closeQuietly` only for cleanup that must not mask the real failure. (9)
  Why: "In Iceberg, you should never suppress an exception that was caught. You can add context, but always wrap the exception." — rdblue; "it indicates that a wrong argument was passed in a clearer way than a NPE" — nastra
- [PMC-1.7] **No `get` prefix.** Use the bare noun (`valueCount()`) or `find`/`fetch`/`load`/`parse`/`create`; `fetch` only for real I/O, `with` only on builders. Spell words out (`Class`, not `Clazz`), put units in names (`-ms`, `Millis`, `Nanos`), and make names match behavior and siblings (`RewriteDeleteFiles` mirrors `RewriteDataFiles`). (9)
  Why: "The convention used in Iceberg is to drop the `get` from getter method names so that they look normal when called from other languages, like Scala." — rdblue
- [PMC-1.8] **Style.** Put a blank line after every control-flow block and keep `} else {` on one line. Use `this.` only when assigning a field, and 4-space continuation. No `final` locals, wildcard imports, inline fully-qualified names, or static imports outside the checkstyle allowlist. Run `./gradlew spotlessApply`. (9)
  Why: "We usually add a new line after the blocks (the most annoying review comment which I also get all the time)" — pvary
- [PMC-1.9] **Javadoc states the caller's contract.** The first sentence is the goal, followed by null handling, defaults, exceptions, and ownership, with `@param`, `@return`, and `@throws` on public and interface methods. Use `{@code}`, not backticks, and no Javadoc on private helpers. Don't name fields, caches, helpers, or algorithms, and don't restate the signature. Delete comments that restate code, narrate history or the PR, say "we"/"I", or read as AI-generated, along with `System.out.println` and commented-out code. (8–9)
  Why: "Javadoc documents the method contract. this describes the implementation behavior" — stevenzwu; "AI generated comments are a bit confusing IMO, so let's omit this one here as well" — nastra

## 2. Strong cross-area expectations

- [PMC-2.1] **Error messages** use the form `Cannot <action>: <reason>` / `Invalid <thing>: <value>` (`Preconditions.checkArgument(location != null, "Invalid location: null")`). Use sentence case, `%s` arguments rather than concatenation, and no trailing punctuation, "please", "because", or class or variable names. Name the user-set property, not the Java field. (8)
  Why: "it should be readable to users (not Iceberg developers). Hence, variable or class name shouldn't be exposed." — stevenzwu
- [PMC-2.2] **Commit state:** on unknown commit state, including a 5xx on commit, throw `CommitStateUnknownException` and delete nothing. Use `CommitFailedException` only when refresh-and-retry is safe; only it triggers cleanup of data files, manifests, and metadata.json in `SnapshotProducer`. `NotFoundException` is for files; `NoSuchTableException`/`NoSuchNamespaceException` are for catalog objects. Drop operations are idempotent. (5)
  Why: "I am strongly against deleting files when we are not sure of the state." — RussellSpitzer
- [PMC-2.3] **Config stays small and in the owning layer.** `TableProperties` is only for options every engine uses. Engine options take an engine prefix and live in `SparkSQLProperties`/`SparkReadConf`/`SparkWriteConf`/`FlinkConfigOptions`. FileIO settings go in `S3FileIOProperties`, `GCPProperties`, `AzureProperties`, and similar, and a `Map<String,String>` is wrapped in `XxxProperties.from(...)`. Keys are kebab-case with units, new features default off, and every property needs a consumer. Reuse an existing property (for example `commit.manifest.min-count-to-merge`) before adding one, and fix the root cause rather than add a workaround flag. (7)
  Why: "Table properties are used for more generally useful options." — rdblue
- [PMC-2.4] **Hot paths** (per row or per file) have no streams, boxing, copies, or repeated checks. Build evaluators, accessors, `FieldGetter`s, and projections once, outside the loop, and allocate no `Map`/`List` per row. Cache evaluators per spec (`LoadingCache<Integer, ManifestEvaluator>`). Watch `DeleteFileIndex`, `BaseFile`, `BaseFileScanTask`, `DeleteFilter`, and `TrackedFileStruct`. Back performance claims with JMH. (5)
  Why: "It is called in a tight loop and our previous profiling showed that all this cost adds up at scale." — aokolnychyi
- [PMC-2.5] **Shared state** stays minimal. Publish lazy fields with `volatile` and double-checked locking, initialized to null, and use the `client()` accessor rather than the field after deserialization. Use `ConcurrentMap` for shared maps, no `synchronized` where collection is single-threaded, and merge results after the parallel phase. (6)
  Why: "we should try to keep that state small where we can" — amogh-jahagirdar
- [PMC-2.6] **New validations and failures don't break inputs that worked before.** When a change adds a validation or a new failure, list the inputs that worked before and now fail (metadata written by other engines, objects created through the API, properties left over from older versions), and treat each one as a compatibility regression.
- [PMC-2.7] **Unsupported paths throw `UnsupportedOperationException` with a message**, never return `null` or silently ignore: unhandled visitor types, `else` branches for unknown update types or op codes, and config methods that cannot be honored. (4)
  Why: "Rather than returning null, shouldn't this throw an `UnsupportedOperationException`?" — rdblue
- [PMC-2.8] **Absent values are `null`**, never `-1`, `""`, or a new `Optional` return type, including in Spark filter conversion and builders. (4)
  Why: "Iceberg historically uses null instead of `Optional`" — aokolnychyi
- [PMC-2.9] **Return `Iterable`/`CloseableIterable` lazily** instead of `Stream`, `List`, or callbacks, and close every iterable you open (try-with-resources or `finally`; `CloseableGroup` for several resources). Use `ByteBuffer`, and `ByteBuffers.toByteArray` rather than `ByteBuffer.array()`. (4)
  Why: "Iterable provides something that can be iterated over multiple times ... does not need to load anything into memory." — rdblue
- [PMC-2.10] **Simplify control flow:** flip negations, return early, use switch expressions (`case X ->` on exhaustive enums without `default`) and pattern-matching `instanceof`, avoid nested ternaries, and inline single-use locals and helpers. (7)
  Why: "Negation is always harder to read." — aokolnychyi
- [PMC-2.11] **Logging:** INFO for normal flow, WARN only for recoverable problems someone should act on. Log configuration once at `initialize`. No per-call logs, no log-and-rethrow; pass the exception as the cause, not `toString()`. (6)
  Why: "WARN is reserved for problems that someone should know about that are recoverable." — rdblue
- [PMC-2.12] **User-visible changes are documented once:** the real default goes in the Default column of the existing option table (for example `docs/docs/spark-configuration.md` or `flink-*.md`), existing tables are linked rather than copied, and docs diffs only add rows or sentences. (5)
  Why: "Pls. don't reformat the table, just add your new configs. This way it is hard to review" — pvary

## 3. PR title, description, and commits

From AGENTS.md. Skip anything that doesn't apply to the target (for example a path with no PR or commits).

- [PMC-3.1] **Title** follows `Module: Description` (`Core: Fix ...`, `Spark: Add ...`, `Docs: Update ...`), with no issue numbers or `[WIP]`; use a draft PR instead. ("no issue numbers or `[WIP]` in PR titles; use draft PRs" — rdblue, `PR 3414 CONTRIBUTING.md`)
- [PMC-3.2] **Description** is one paragraph under 120 words: the problem, the approach, and anything a reviewer wouldn't guess from the diff, plus the issue link and the test plan. It never restates the diff: no file-by-file walkthrough, per-method summaries, "Changes made" checklist, "Summary"/"Background"/"Motivation"/"Testing" headings, or emoji.
- [PMC-3.3] **Commit messages** describe what changed and why, not implementation details.
- [PMC-3.4] **AI Disclosure.** Flag a missing AI Disclosure block only when there's evidence that AI generated the change: a `Generated-by:` token in a commit message, or the author saying so in the PR or a comment. Never infer AI use from code style or wording. When the block is present, check that it has all four fields (Model, Platform/Tool, Human Oversight, Prompt Summary), with `[unknown - human to fill in]` for unknown values, and that it names the specific generated parts rather than only saying AI was used. When it says AI was used, the commit messages carry a `Generated-by:` token.

## Output

For each finding, give `path:line`, a one-sentence problem statement, and the fix (a ` ```suggestion ` block when it's mechanical). Tag it with the rule ID it violates (for example `PMC-1.3` or `PMC-6.7`) and, when useful, the members who hold that view ("raised by rdblue, nastra, danielcweeks"), so the author knows it isn't one person's taste. When a pattern repeats, report it once.

Order:
1. **Blocking**: correctness (commit path, deletes, metrics and evaluators, planning), data loss, compatibility breaks, spec violations, security (fail-open auth or signing), or public surface that shouldn't exist.
2. **Should fix**: wrong layer or config placement, risky logic with no test, unneeded abstractions, docs that don't match code, a missing AI Disclosure when there is evidence for one.
3. **Nits**: naming, messages, style, churn, PR title and description format.
4. **Questions and follow-ups**: concerns about code outside the diff that the change depends on.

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
