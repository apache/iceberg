---
name: test-review
description: Review test code in an Iceberg change against the combined test-review feedback of the 10 PMC members who most heavily review the Java codebase: whether tests prove the change, exception and AssertJ usage, parameterization and format versions, test placement, edge cases, one behavior per test, flakiness and resources, fixtures and expected values, and diff hygiene in src/test, src/integration, src/testFixtures, and src/jmh. It has the final say on test conventions for the other Iceberg review skills.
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

# test-review

Built from the test-code review feedback of the 10 PMC members who most heavily review the Iceberg Java codebase: rdblue, nastra, aokolnychyi, pvary, RussellSpitzer, stevenzwu, amogh-jahagirdar, szehon-ho, danielcweeks, and singhpk234. Every rule in [references/rules.md](references/rules.md) lists the members who raise it.

**Precedence when members disagree:**
1. AGENTS.md and checkstyle decide.
2. Otherwise, the majority of the members who expressed a view decides.
3. Otherwise the topic is contested and goes under "Don't flag".

Other Iceberg review skills (`pmc-review`, `rdblue-review`, `iceberg-review`) leave test conventions to this skill.

## How to run the review

1. Get the diff (no argument → `git diff $(git merge-base HEAD main)...HEAD` plus uncommitted changes; PR number → `gh pr diff <n> --repo apache/iceberg`; path → those files).
2. Keep only test files: paths under `src/test/`, `src/integration/`, `src/testFixtures/`, or `src/jmh/`, or named `Test*.java` or `*TestBase.java`. If none changed, say so and stop.
3. Read each changed test file in full, not just the hunk, so you know the class's base classes, parameterization, and existing conventions. Also read the production change the tests are meant to cover.
4. **For a bug fix, check that the new test fails without the fix** (`TST-1.2`). When you can, create a separate worktree (`git worktree add`) at the merge base, copy the changed test files into it, run the single test there (`./gradlew :<module>:test --tests "<Class>.<method>"`), and remove the worktree. Never stash or revert files in the main working tree: other review skills may be reading it in parallel. Report the result either way.
5. Apply the checklist in [references/rules.md](references/rules.md), sections 1–13. Skip anything checkstyle already enforces (listed at the top of the rules); CI reports it anyway.
6. Report findings (see Output). Don't post to GitHub unless explicitly told to; a human must review AI-generated review comments before they're posted.

## The rules most often raised (8–10 members each)

- (TST-1.1) **Assert the exact end state**: exact values, `containsExactly`, full-object or full-JSON equality, exact counts. Never `> 0` or a bare `isEmpty()`. (10)
- (TST-1.2) **A bug-fix test must fail without the fix.** "This passes for me even without the fix." (8)
- (TST-7.1) **Cover the sibling and non-happy cases**: `isNull` next to `isNotNull`, `notIn` next to `in`, empty inputs, NaN positions, boundaries, missing table or namespace, negative config. (8)
- (TST-8.1, TST-8.3) **One behavior per test method**, and **new behavior gets a new test** rather than changes to an existing one. "It's a red flag when existing test cases are changed to add new functionality." (8)
- (TST-9.1) **No `Thread.sleep`.** Wait on the real condition with Awaitility `atMost(...)` or `TestHelpers.waitUntilAfter`. (8)
- (TST-12.2) **Revert unrelated test edits**: renames, reorders, reformatting, swaps like `isEqualTo(1)` to `isOne()`, loosened timeouts. (8)
- (TST-13.1, TST-13.3) **Name tests for the behavior, without a `test` prefix**, and keep new test classes and methods package-private. (8)

## Output

For each finding, give `path:line`, the rule ID (for example `TST-2.1`), a one-sentence problem statement, and the fix, as a ` ```suggestion ` block when it's mechanical. Report a repeated pattern once with "same in N other places". Prefix minor items with `nit:`.

Group findings as:
- **Blocking**: the test doesn't prove the change (fails without the fix, vacuous or missing assertions), a flakiness risk, coverage removed silently, a test in the wrong module or suite, or a test-only hook added to production code.
- **Should fix**: weak AssertJ usage, missing edge cases, parameterization or matrix size, fixtures or expected values built with the code under test, setup noise.
- **Nit**: naming, comments, structure, small style issues.

If the tests are fine, say so in one line.

## Don't flag

The contested topics are listed at the end of [references/rules.md](references/rules.md), together with how each settled conflict was decided. Don't report either side of a contested topic as a defect.
