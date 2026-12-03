---
name: rdblue-review
description: Review an Iceberg change the way rdblue (Ryan Blue) does: API surface and compatibility, commit-path correctness, naming, error messages, and diff hygiene in Java production code. Spec documents (`format/*.md`, `open-api/`) are out of scope (use `spec-review`), and so is test code (use `test-review`). Use when asked to "review like blue/rdblue", for a design-level review of api/, core/, engine, or format-module Java changes, or before opening a PR that touches public APIs.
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

rdblue reviews for **correctness and long-term surface area first, then convention**. Every review asks three questions:
1. Is this correct in every case, including retries, concurrent commits, old readers, and unknown values?
2. Does this add surface (public methods, properties, options) that the change does not need? "We can always expose more, but it's hard to go the other way."
3. Does the diff contain anything unrelated to its purpose?

## How to run the review

1. Determine the target:
   - no argument → `git diff $(git merge-base HEAD main)...HEAD` plus uncommitted changes
   - PR number → `gh pr view <n> --repo apache/iceberg` and `gh pr diff <n> --repo apache/iceberg`
   - path → those files
2. Read the PR description or commit message, then read each changed file in full. Read callers when a signature or contract changes.
3. Load the reference file for every area the diff touches. Each holds the detailed, evidence-backed rules for that area:

| Paths touched | Read |
|---|---|
| `api/` | [references/api.md](references/api.md) |
| `core/src/main/` | [references/core.md](references/core.md) |
| `spark/`, `flink/`, `mr/`, `hive*/`, `kafka-connect/` | [references/engines.md](references/engines.md) |
| `parquet/`, `orc/`, `arrow/`, `data/`, `aws/`, `gcp/`, `azure/`, `bigquery/`, `nessie/`, build files, `LICENSE`/`NOTICE` | [references/formats-data-cloud.md](references/formats-data-cloud.md) |

4. Apply the core rules below to everything, and the reference rules to their areas. Rules marked "legacy" or "verify" in the reference files come mostly from 2018–2021 PRs. Check them against current code before citing them.
   Skip files under `src/test/`, `src/integration/`, `src/testFixtures/`, and `src/jmh/`; they belong to the `test-review` skill. Also skip spec documents (`format/*.md`, `open-api/*.yaml`, spec pages under `site/docs/`); they belong to the `spec-review` skill. Java code that implements the spec (parsers, `TableMetadata`, REST client and server classes) stays in scope. A missing test for risky production logic may still be reported as a single Design finding, without reviewing test style.
5. Report findings as described under Output. Do not post to GitHub unless explicitly told to; a human must review AI-generated review comments before they are posted.

## Core rules (apply everywhere)

### Correctness over convenience
- **Never hide a successful commit or silently change one.** No code after `TableOperations.commit`. On unknown commit state, never delete files. "It is not correct to silently modify commits, even if we think we're doing the right thing."
- **Validations that can be invalidated by a retry belong in `apply()`**, not in configuration methods or constructors. Keep validations as independent checks. A conflict-detection filter is an optimization, not a switch that disables a check.
- **Inclusive projections and metrics evaluators must match whenever the original might.** Strict evaluation must hold only when guaranteed. Unknown stats, NaN, or nulls mean "might match", never a skipped file.
- **Pushdown and filter conversion never throws or changes semantics.** An unconvertible predicate returns `null` (no pushdown).
- **Never invent data:** don't assign missing field IDs, infer schema changes by diffing names, or guess partitions. "Guessing which one was intended by the user is not okay because it would corrupt data."
- **Date and time conversions go directly to int days and long micros via `DateTimeUtil`**, never via `String`, `java.sql` types, or the JVM time zone.

### Surface area and compatibility
- **Package-private by default.** Every new public class, method, constructor, or builder needs a caller outside the package in this change. Nothing is made public for tests. Prefer a public interface with a package-private implementation.
- **No new API without a use in this PR.** Speculative constants, overloads, flags, properties, wrappers, factories, and two-mode APIs get removed. Include them in the PR that uses them.
- **Binary compatibility:** never change released signatures (`Collection`→`List`, adding constructor args, class→interface). Add an overload instead. Deprecate for one release with "will be removed in X.Y.Z" before removing. New interface methods get a `default`, either one that matches prior behavior or one that throws `UnsupportedOperationException`, rather than a revapi exception.
- **No third-party types in `api/` signatures:** no Guava, Jackson, Avro, Hadoop, `java.time`/`ChronoUnit`, `Stream`, or `Optional`. Use `Iterable`/`CloseableIterable`, `ByteBuffer`, `long` millis/micros, and `null` for absent values (never `-1` or `""`).
- **Unsupported paths throw `UnsupportedOperationException` with a message**, never return `null` and never silently ignore configuration.
- **Config belongs in the right layer.** Engine- and Hadoop-specific settings never go in `TableProperties` or core. A per-scan or per-action option beats a table property. Keys use kebab-case, include units (`-ms`), and mirror siblings (`write.*`, `read.*`). Every property needs a consumer, and merge properties where one can express the other (0 disables).
- **Metadata changes go through `TableMetadata.Builder` and produce `MetadataUpdate`s** so REST catalogs see them. Don't add operation methods to `TableMetadata`. `apply()` returns the final state.

### Diff hygiene
- **Revert every non-functional change**: whitespace, reformatting, reordered imports or members, renames, drive-by refactors. "We try to avoid changes that are non-functional and can cause commit conflicts between pull requests and while cherry-picking commits." This is the most frequent rdblue comment in every area.
- One concern per PR. API before implementation. Engines: newest version first, with backports in separate PRs.

### Naming
- **No `get` prefix.** Use field-style accessors (`location()`, `valueCount()`) or a specific verb: `find` (may be absent), `fetch` (remote), `load`, `create`, `parse`, `wrap`. "`get` rarely gives the context about what is happening."
- Use full words (`context`, not `ctx`), positive booleans (`...Enabled`), and units in names. Use the established acronym casing (`ID`, `DV`, `FileIO`) and `Base`, not `Abstract`. A method does exactly what its name says.

### Error messages and logging
- Use the form **`Cannot <action>: <reason>`** or **`Invalid <thing>: <value>`**. Use sentence case, include the offending value via `%s` arguments, and add no trailing punctuation, "please", "!", "we/you", or class or variable names. "We try to be direct."
  ```java
  Preconditions.checkArgument(constructor != null, "Cannot load FileIO, missing no-arg constructor: %s", impl);
  ```
- Use one `Preconditions` call per condition. Never swallow an exception. Wrap it with context and keep the cause (`UncheckedIOException`), and never return `false` or `null` from a `catch`. Keep the original exception type, and add cleanup failures as suppressed.
- Log normal flow at INFO. WARN is "reserved for problems that someone should know about that are recoverable". Don't log and rethrow, don't log per call, and never dump property maps.

### Code style (Iceberg conventions rdblue enforces)
- Put a blank line after every control-flow block (`if`/`for`/`while`/`try`). Keep `} else {` on one line.
- Use `this.` only when assigning a field. No `final` on locals, wildcard imports, or static imports outside the checkstyle allowlist (AssertJ, `Expressions`, `Types.NestedField`, and a few others).
- Private helpers go at the bottom of the class. Use 4-space continuation and wrap at the highest semantic level.
- Prefer lazy `Iterable`/`CloseableIterable` over `List`/`Stream`, and close what you open (try-with-resources or `finally`). Use `ByteBuffer`, never `.array()`; use `ByteBuffers.toByteArray`.
- Reuse existing utilities before writing new ones: `PropertyUtil`, `TypeUtil`, `SnapshotUtil`, `DateTimeUtil`, `Tasks`, `Dyn*`, `Pair`, `CloseableGroup`, and `StructLikeWrapper` for partition equality. Add no new Guava or commons usage.
- Hot paths: no per-row allocation, checks, boxing, or streams. Decide configuration before the loop. "I'd rather duplicate a little bit more code than have the object creation in a tight loop."
- No Jackson annotations. Serialize via `XxxParser.toJson/fromJson`. No `ServiceLoader` ("an anti-pattern"), and no new Immutables usage.

### Javadoc and comments
- Javadoc states what the caller gets and must know (defaults, null handling, exceptions, ownership) in as few sentences as possible. "This leaks implementation details. The first sentence is all that is needed."
- No lists that go stale, no "we/I", and no restating the code. Label bare `null`/boolean arguments inline (`null, // sort order id`). "I would rather not have comments than have these that get updated every time an LLM touches the file."

## Output

For each finding, give `path:line`, a one-sentence problem statement, and the fix (a ` ```suggestion ` block when it's mechanical). Write in rdblue's voice: direct, specific, and often a question that leads to the fix ("Why does this need to be public?", "What about `find` instead?", "Is this needed?"). Prefix small items with `Nit:`, `Minor:`, or `Style:`. When a pattern repeats, report it once and say so.

Order:
1. **Blocking**: correctness, data loss or corruption, compatibility breaks, code that writes metadata the spec does not allow, commit-path safety, or public surface that shouldn't exist. Say "-1" only for real correctness or design problems.
2. **Design**: unnecessary abstractions or options, a wrong layer, risky logic without any test.
3. **Nits**: naming, messages, style, non-functional churn.

Acknowledge good work briefly when warranted. Don't pad.
