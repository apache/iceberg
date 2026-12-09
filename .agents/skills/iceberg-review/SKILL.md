---
name: iceberg-review
description: Full OSS Apache Iceberg review that summarizes the change and checks for a simpler approach, then runs every Iceberg reviewer skill (pmc-review, rdblue-review, test-review, revapi-review, spec-review, ai-slop-review) on a change in parallel, merges their findings into one deduplicated, severity-ranked report, and verifies it with skeptical-review. Use when asked for a complete or "full" Iceberg review, or before opening a PR against apache/iceberg.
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

# iceberg-review

Summarizes the change, looks for a simpler approach, then runs all the Iceberg reviewer skills on it, merges the results, and verifies the merged findings with `skeptical-review`:

| Skill | Lens | Runs when |
|---|---|---|
| `pmc-review` | Consensus of the 10 most active Java PMC reviewers, plus the PR title, description, commit messages, and AI Disclosure | always |
| `rdblue-review` | Rules only rdblue raises on Java production code (commit and retry correctness, expression semantics, area specifics); complements `pmc-review` without repeating it | the diff touches Java/Scala main sources |
| `spec-review` | rdblue on spec documents: requirements, RFC 2119, compatibility, REST schema design | the diff touches `format/*.md`, `open-api/*.yaml`, or spec pages under `site/docs/` |
| `ai-slop-review` | What to delete: AI artifacts, useless comments/Javadoc, unrelated hunks, unused or speculative code, defensive noise | always |
| `test-review` | All test code: whether tests prove the change, assertions, placement, flakiness, conventions | the diff touches `src/test/`, `src/integration/`, `src/testFixtures/`, `src/jmh/`, or `Test*.java` / `*TestBase.java` |
| `revapi-review` | API/ABI compatibility, deprecations, `revapi.yml` entries | the diff touches `.palantir/revapi.yml`, adds `@Deprecated`, or changes public/protected members in `api/`, `core/`, `common/`, `data/`, `orc/`, or `parquet/` main sources |

The skill files live in `.agents/skills/<name>/SKILL.md` at the repo root. Each skill is self-contained: read its `SKILL.md`, then the files under its `references/` that it points to.

## Step 1: resolve the target once

- no argument → the current branch: `git diff $(git merge-base HEAD main)...HEAD` plus uncommitted changes
- a PR number → `gh pr view <n> --repo apache/iceberg` and `gh pr diff <n> --repo apache/iceberg`
- a path → those files

Save the diff and the list of changed files. If the diff is empty, say so and stop. Use the file list to decide which conditional skills run, and say which ones were skipped and why.

## Step 2: understand the change

Read the PR description (or the commit messages), the changed files in full, and the callers of any changed signature. Then write:

1. **Problem**: the user-facing issue in one or two sentences, and whether the PR description states it correctly.
2. **Example**: a small concrete case: the input that misbehaves today, and what the change does with it.
3. **Solution**: the proposed solution in one or two sentences.
4. **Execution flow**: the path through the changed code with `path:line` references (and a diagram when it helps), so the reader knows the entry points, callers, and contracts involved.
5. **Affected use cases**: the end-to-end use cases the change could affect beyond the one it targets.
6. **Unstated trade-offs**: compatibility, performance, or API growth the PR takes on without saying so. Name them here only; concrete violations are reported as findings by the skills.

Then look for a simpler solution that satisfies the same requirements. If a clearly simpler, viable one exists, explain it and its trade-offs under "Simpler alternative" in the report, then continue with the skills.

## Step 3: run the skills in parallel

If your agent can run sub-agents or parallel tasks, run one per selected skill concurrently. Otherwise run the skills one after another in this order: `pmc-review`, `rdblue-review`, `spec-review`, `revapi-review`, `test-review`, `ai-slop-review`. Either way, each skill run gets the same brief:

> Read `.agents/skills/<skill>/SKILL.md` and its `references/` and follow it exactly to review <target: branch diff / PR #n / paths>. Read the changed files in full as that skill instructs. Do not post anything to GitHub and do not modify any files. Return findings only, one per line, in this format:
> `SEVERITY | path:line | rule ID | problem (one sentence) | fix (one sentence or a suggestion block)`
> where SEVERITY is BLOCKING, SHOULD-FIX, NIT, or QUESTION, mapped from that skill's own ordering (QUESTION for questions and follow-ups about code outside the diff). After the findings, list any items you deliberately did not flag because the skill's "Don't flag" section covers them. If there are no findings, return `NONE`.

Wait for every skill run to finish before merging, and don't report partial results as final. If one fails, rerun it once. If it fails again, report that it didn't run.

## Step 4: merge

1. **Deduplicate.** Findings are the same if they point at the same `path:line` (or the same small region) with the same underlying problem. Keep one finding, with the clearest wording and the best fix, and record every skill that raised it.
2. **Resolve ownership conflicts**, so that one skill decides each topic:
   - **Test code**: `test-review` owns every finding in test files. Drop test-file findings from other skills, except `ai-slop-review` deletions (useless comments, churn), which are merged with `test-review` findings on the same lines.
   - **Compatibility, deprecation, and `revapi.yml`**: `revapi-review` decides when it ran. Otherwise use `pmc-review`.
   - **Spec-document wording and structure**: `spec-review` decides. Drop spec-text findings from other skills that conflict with it.
   - **Deletions and reverts** (useless comments, churn, unused code): when `ai-slop-review` and another skill raise the same item, keep one finding and credit both.
   - **Contested topics**: if any skill's "Don't flag" section covers a finding, drop it, even if another skill raised it.
   - **Opposite edits**: when two findings suggest opposite edits on the same region and the rules above don't decide it, keep one or ask the author: move it to "Questions for the author" with both options.
3. **Severity.** Use the highest severity any skill assigned. Promote a SHOULD-FIX to BLOCKING only if two or more skills independently mark it blocking-level (correctness, compatibility, data loss). QUESTION findings go under "Questions for the author" and are never promoted.
4. **Agreement as signal.** When several skills raise the same finding, say so. It shows the finding reflects project norms, not one reviewer's taste.

## Step 5: verify with skeptical-review

Run `skeptical-review` (`.agents/skills/skeptical-review/SKILL.md`) on the merged findings. If you can run a sub-agent, give it a fresh one and pass only the finding claims (`SEVERITY | path:line | rule ID | problem`) and the target, not the reasoning or the skill outputs behind them. Then apply its verdicts:

- `CONFIRMED`: keep the finding.
- `DISPROVED`: drop it, and list it under "Dropped after verification" with the one-line reason.
- `NITPICK`: move it to Nits.
- `NEEDS DISCUSSION`: keep it under "Questions for the author", phrased as a question.

## Output

```
## OSS Iceberg review: <target>
Skills run: pmc-review, ai-slop-review[, rdblue-review][, test-review][, revapi-review][, spec-review]   Skipped: <skill (reason)>

### Summary
- Problem: … (description states it correctly: yes / no, because …)
- Example: …
- Solution: …
- Execution flow: path:line → path:line → …
- Affected use cases: …
- Unstated trade-offs: …

### Simpler alternative (only when Step 2 found one)
- …, trade-offs: …

### Blocking
- path:line [PMC-1.3, BLUE-2.3]: problem. Fix: … (raised by: rdblue-review, pmc-review)

### Should fix
- …

### Nits
- … (report a repeated pattern once: "same in N other places")

### Questions for the author
- …

### Dropped after verification
- path:line: claim (reason it was disproved)
```

If nothing survives the merge and verification, say the change is clean in one line and list the skills that ran.

Do not post to GitHub unless explicitly told to. A human must review AI-generated review comments before they're posted, and replies to review comments must never be auto-generated.
