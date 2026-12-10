---
name: test-review
description: 'Review test code in an Iceberg change against the combined test-review feedback of the 10 PMC members who most heavily review the Java codebase: whether tests prove the change, exception and AssertJ usage, parameterization and format versions, test placement, edge cases, one behavior per test, flakiness and resources, fixtures and expected values, and diff hygiene in src/test, src/integration, src/testFixtures, and src/jmh. It has the final say on test conventions for the other Iceberg review skills.'
license: Apache-2.0
---

# test-review

Built from the test-code review feedback of the 10 PMC members who most heavily review the Iceberg Java codebase: rdblue, nastra, aokolnychyi, pvary, RussellSpitzer, stevenzwu, amogh-jahagirdar, szehon-ho, danielcweeks, and singhpk234. Every rule in [references/rules.md](references/rules.md) lists the members who raise it.

**Precedence when members disagree:**
1. AGENTS.md and checkstyle decide.
2. Otherwise, the majority of the members who expressed a view decides.
3. Otherwise the topic is contested and goes under "Don't flag".

Other Iceberg review skills (`pmc-review`, `rdblue-review`, `iceberg-review`) leave test conventions to this skill.

## How to run the review

1. Resolve the target as described in `iceberg-review` Step 1 (`.agents/skills/iceberg-review/SKILL.md`), unless the caller already passed the diff and a checkout path. Read files from that checkout path, not from whatever branch is checked out.
2. Keep only test files: paths under `src/test/`, `src/integration/`, `src/testFixtures/`, or `src/jmh/`, or named `Test*.java` or `*TestBase.java`. If none changed, say so and stop.
3. Read each changed test file in full, not just the hunk, so you know the class's base classes, parameterization, and existing conventions. Also read the production change the tests are meant to cover.
4. **For a bug fix, check that the new test fails without the fix** (`TST-1.2`). When you can, run `git worktree prune`, then create a separate worktree (`git worktree add`) at the merge base with `<upstream>/main`, handling an existing path the same way as `iceberg-review` Step 1, copy the changed test files from the checkout path into it, run the single test there (`./gradlew :<module>:test --tests "<Class>.<method>"`), and remove the worktree. Spark modules other than the default 4.2 exist only with `-DsparkVersions=<v>`, and their paths are `:iceberg-spark:iceberg-spark-<v>_2.13` and `:iceberg-spark:iceberg-spark-extensions-<v>_2.13`, for example `./gradlew -DsparkVersions=4.1 :iceberg-spark:iceberg-spark-extensions-4.1_2.13:test --tests "<Class>.<method>"`. Never stash or revert files in the main working tree: other review skills may be reading it in parallel. Only a test that compiles and then fails (on an assertion or the expected exception) proves the fix. If it doesn't compile at the merge base, for example because it uses API or fixtures the PR adds, the check is inconclusive: report that, not a pass. A test that passes there is a `BLOCKING` `TST-1.2` finding. Report the result either way.
5. Apply the checklist in [references/rules.md](references/rules.md), sections 1–13. Skip anything checkstyle already enforces (listed at the top of the rules); CI reports it anyway.
6. Report findings (see Output). Don't post to GitHub unless explicitly told to; a human must review AI-generated review comments before they're posted.

## The rules most often raised (8–10 members each)

Check these first: `TST-1.1`, `TST-1.2`, `TST-7.1`, `TST-8.1`, `TST-8.3`, `TST-9.1`, `TST-12.2`, `TST-13.1`, `TST-13.3`.

## Output

Report each finding on one line:

`SEVERITY | path:line | rule ID | problem (one sentence) | fix (one sentence)`

SEVERITY is `BLOCKING`, `SHOULD-FIX`, `NIT`, or `QUESTION`. A mechanical fix can follow its line as a ` ```suggestion ` block. Report a repeated pattern once and add "same in N other places" to the problem. If there are no findings, return `NONE`.

Example rule ID: `TST-2.1`.

Severity:
- `BLOCKING`: the test doesn't prove the change (fails without the fix, vacuous or missing assertions), a flakiness risk, coverage removed silently, a test in the wrong module or suite, or a test-only hook added to production code.
- `SHOULD-FIX`: weak AssertJ usage, missing edge cases, parameterization or matrix size, fixtures or expected values built with the code under test, setup noise.
- `NIT`: naming, comments, structure, small style issues.
- `QUESTION`: concerns about code outside the diff that the change depends on.

## Don't flag

The contested topics are listed at the end of [references/rules.md](references/rules.md), together with how each settled conflict was decided. Don't report either side of a contested topic as a defect.
