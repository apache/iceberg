---
name: iceberg-review
description: 'Full OSS Apache Iceberg review that summarizes the change and checks for a simpler approach, then runs every Iceberg reviewer skill (pmc-review, rdblue-review, test-review, revapi-review, spec-review, ai-slop-review) on a change in parallel, merges their findings into one deduplicated, severity-ranked, numbered report, and verifies it with skeptical-review. Afterwards, "check <n>, …" re-verifies findings and "post <n>, …" posts them to the PR as one review. Use when asked for a complete or "full" Iceberg review, or before opening a PR against apache/iceberg.'
license: Apache-2.0
---

# iceberg-review

Summarizes the change, looks for a simpler approach, then runs all the Iceberg reviewer skills on it, merges the results, and verifies the merged findings with `skeptical-review`:

| Skill | Lens | Runs when |
|---|---|---|
| `pmc-review` | Consensus of the 10 most active Java PMC reviewers, plus the PR title, description, commit messages, and AI Disclosure | always |
| `rdblue-review` | Rules only rdblue raises on Java production code (commit and retry correctness, expression semantics, area specifics); complements `pmc-review` without repeating it | the diff touches Java/Scala main sources, build files, or `LICENSE`/`NOTICE` |
| `spec-review` | rdblue on spec documents: requirements, RFC 2119, compatibility, REST schema design | the diff touches `format/*.md`, `open-api/*.yaml`, or spec pages under `site/docs/` |
| `ai-slop-review` | What to delete: AI artifacts, useless comments/Javadoc, unrelated hunks, unused or speculative code, defensive noise | always |
| `test-review` | All test code: whether tests prove the change, assertions, placement, flakiness, conventions | the diff touches `src/test/`, `src/integration/`, `src/testFixtures/`, `src/jmh/`, or `Test*.java` / `*TestBase.java` |
| `revapi-review` | API/ABI compatibility, deprecations, `revapi.yml` entries | the diff touches `.palantir/revapi.yml`, adds `@Deprecated`, or changes public/protected members in `api/`, `core/`, `common/`, `data/`, `orc/`, or `parquet/` main sources |

The skill files live in `.agents/skills/<name>/SKILL.md` at the repo root. Each skill is self-contained: read its `SKILL.md`, then the files under its `references/` that it points to.

## Step 1: resolve the target once

`<upstream>` is the remote that points at apache/iceberg (`git remote -v`; often `apache`, `upstream`, or `origin`). Run `git fetch <upstream> main` first so the base isn't stale.

- no argument → the current branch, including uncommitted changes: `git diff $(git merge-base HEAD <upstream>/main)`. Untracked files don't appear in it; add any that `git status` lists. The checkout path is the current checkout.
- a PR number → `gh pr view <n> --repo apache/iceberg` and `gh pr diff <n> --repo apache/iceberg` for the description and the diff. Check out the PR head in its own worktree, so files are read from the PR and not from the local branch:
  ```
  git worktree prune
  sha=$(gh pr view <n> --repo apache/iceberg --json headRefOid -q .headRefOid)
  git fetch <upstream> "$sha"
  git cat-file -e "$sha^{commit}"
  git worktree add --detach ../iceberg-pr-<n> "$sha"
  ```
  GitHub serves PR head commits by SHA from the base repository, including PRs from forks. Only if that fetch fails, run `git fetch <upstream> pull/<n>/head` as a separate command; some setups reject that refspec, so never chain it into the same command. `git cat-file` confirms the exact head commit is present before the worktree is created.
  `git worktree prune` clears entries left by interrupted runs. If `../iceberg-pr-<n>` already exists, reuse it when `git -C ../iceberg-pr-<n> rev-parse HEAD` equals `$sha` and `git -C ../iceberg-pr-<n> status --porcelain` is empty. If it is a worktree at another commit, remove it with `git worktree remove --force ../iceberg-pr-<n>` and add it again. If it isn't a worktree of this repository, stop and ask rather than delete it.
  The checkout path is `../iceberg-pr-<n>`. Remove it with `git worktree remove ../iceberg-pr-<n>` after the review, including when the review stops early.
- a path → those files; the checkout path is the current checkout.

**Later rounds.** When the target was reviewed before and the earlier report is available, review only what changed since then: the diff from the `Reviewed at` commit of the earlier report to the new head (`git diff <earlier-sha> <new-sha>`), plus the earlier findings. Report each earlier finding as fixed, still open, or no longer applicable, and run the skills only on the new diff. If the earlier commit is no longer an ancestor of the head (after a rebase or force-push), review the whole change again.

Save the diff, the list of changed files, and the checkout path, and pass all three to every later step and sub-run, including `skeptical-review`. If the diff is empty, say so and stop. Use the file list to decide which conditional skills run, and say which ones were skipped and why.

## Step 2: understand the change

Read the PR description (or the commit messages), the changed files in full from the checkout path, and the callers of any changed signature. Then write:

1. **Problem**: the user-facing issue in one or two sentences, and whether the PR description states it correctly.
2. **Example**: a small concrete case: the input that misbehaves today, and what the change does with it.
3. **Solution**: the proposed solution in one or two sentences.
4. **Execution flow**: the path through the changed code with `path:line` references (and a diagram when it helps), so the reader knows the entry points, callers, and contracts involved.
5. **Affected use cases**: the end-to-end use cases the change could affect beyond the one it targets.
6. **Unstated trade-offs**: compatibility, performance, or API growth the PR takes on without saying so. Name them here only; concrete violations are reported as findings by the skills.

Then look for a simpler solution that satisfies the same requirements. If a clearly simpler, viable one exists, explain it and its trade-offs under "Simpler alternative" in the report, then continue with the skills.

## Step 3: run the skills in parallel

If your agent can run sub-agents or parallel tasks, run one per selected skill concurrently. Otherwise run the skills one after another in this order: `pmc-review`, `rdblue-review`, `spec-review`, `revapi-review`, `test-review`, `ai-slop-review`. Either way, each skill run gets the same brief:

> Read `.agents/skills/<skill>/SKILL.md` and its `references/` and follow it to review <target: branch diff / PR #n / paths>. The diff is <diff>; read files from <checkout path>. The change is summarized below, with its execution flow: build on it and read code only to check a specific finding, rather than re-tracing the change. <Step 2 summary and execution flow>. Do not post anything to GitHub, do not modify files, and don't run Gradle or create worktrees: if the skill asks for a build check (test-review `TST-1.2`, revapi-review step 3), list the exact command after your findings under `CHECKS:` instead. Return findings in the format defined in the skill's Output section. After the findings, list any items you deliberately did not flag because the skill's "Don't flag" section covers them.

If your agent lets you pick a model per sub-agent, run `ai-slop-review` on a smaller, cheaper model; it is mostly pattern matching.

Wait for every skill run to finish before merging, and don't report partial results as final. If one fails, rerun it once. If it fails again, report that it didn't run.

## Step 4: run build checks one at a time

Run the `CHECKS:` commands from Step 3 serially in the checkout path, never in parallel, since Gradle runs compete for the daemon and its locks:
- revapi-review: `./gradlew revapi` (or the module task), compared with the `revapi.yml` diff as revapi-review step 3 describes.
- test-review: the fail-without-fix check from test-review step 4 (`TST-1.2`), in its own worktree at the merge base. A test that doesn't compile there is inconclusive, not a failure: report it as such.

Spark modules other than the default 4.2 exist only with `-DsparkVersions=<v>`, and their paths are `:iceberg-spark:iceberg-spark-<v>_2.13` and `:iceberg-spark:iceberg-spark-extensions-<v>_2.13`, for example `./gradlew -DsparkVersions=4.1 :iceberg-spark:iceberg-spark-extensions-4.1_2.13:test --tests "<Class>.<method>"`.

Report each result as a finding in the same line format, with the owning skill's rule ID and severity, and include it in the merge. If a check can't run, say so in the report.

## Step 5: merge

1. **Deduplicate.** Findings are the same if they point at the same `path:line` (or the same small region) with the same underlying problem. Keep one finding, with the clearest wording and the best fix, and record every skill that raised it.
2. **Resolve ownership conflicts**, so that one skill decides each topic:
   - **Test code**: `test-review` owns every finding in test files. Drop test-file findings from other skills, except `ai-slop-review` deletions (useless comments, churn), which are merged with `test-review` findings on the same lines.
   - **Compatibility, deprecation, and `revapi.yml`**: `revapi-review` decides when it ran. Otherwise use `pmc-review`.
   - **Spec-document wording and structure**: `spec-review` decides. Drop spec-text findings from other skills that conflict with it.
   - **Deletions and reverts** (useless comments, churn, unused code): when `ai-slop-review` and another skill raise the same item, keep one finding and credit both.
   - **Contested topics**: if any skill's "Don't flag" section covers a finding, drop it, even if another skill raised it.
   - **Opposite edits**: when two findings suggest opposite edits on the same region and the rules above don't decide it, keep one or ask the author: move it to "Questions for the author" with both options.
3. **Severity.** Use the highest severity any skill assigned, but keep BLOCKING only when two or more skills raised the finding or `skeptical-review` returns `CONFIRMED` for it in Step 6; otherwise make it SHOULD-FIX. QUESTION findings go under "Questions for the author".
4. **Agreement as signal.** When several skills raise the same finding, say so. It shows the finding reflects project norms, not one reviewer's taste.

## Step 6: verify with skeptical-review

Run `skeptical-review` (`.agents/skills/skeptical-review/SKILL.md`) on the merged BLOCKING and SHOULD-FIX findings only; NIT and QUESTION findings are reported unverified. Skip this step when nothing is above NIT. If you can run sub-agents, give each finding its own fresh verifier, in parallel, and pass only the finding claims (`SEVERITY | path:line | rule ID | problem`) and the target (the diff and the checkout path), not the reasoning or the skill outputs behind them. Then apply its verdicts:

- `CONFIRMED`: keep the finding.
- `DISPROVED`: drop it, and list it under "Dropped after verification" with the one-line reason.
- `NITPICK`: move it to Nits.
- `NEEDS DISCUSSION`: keep it under "Questions for the author", phrased as a question.

## Step 7: follow-ups on numbered findings

After the report, the user may refer to findings by number.

**Check `<n>`, ….** Run Step 6 on those findings, including nits and questions, against the `Reviewed at` commit, since the numbers and `path:line` refer to it, and show the updated entries. If the PR worktree was removed, recreate it once at that commit as in Step 1, not per verifier. Say if the PR head has moved since.

**Post `<n>`, ….** Post only the named findings to the reviewed PR; for a branch target, ask for the PR number. `<skills version>` is `git log -1 --format=%h -- AGENTS.md .agents/skills` in the checkout the skills were read from, plus `-dirty` if `git status --porcelain` on those paths prints anything.

1. If the PR head is no longer the `Reviewed at` commit, say so and ask whether to review the new commits first. Skip findings that already have an `iceberg-review` comment with the same rule IDs on the same line.
2. Write each finding as an inline comment to the author: `[🤖 + 🧑][<severity>]`, the problem and the fix, a `suggestion` block when the fix is mechanical, and the footer `<sub>iceberg-review <skills version> finding <number> · <rule IDs></sub>`, without ` · <rule IDs>` when there are none. Phrase a QUESTION as a question, and put code and annotations in backticks so `@Test` doesn't mention a user. Keep the footer exact: it identifies these comments when replies and reactions are later collected as feedback on each rule.
3. Anchor each comment to the finding's line on the new side (`RIGHT`), or the old side (`LEFT`) for a removed line, with `start_line` for a range. Put findings on lines outside the diff or on the PR description at the top of the review body, with their `path:line`.
4. End the review body with the full report in a collapsed `<details>` block, summarized as `iceberg-review <skills version> report at <short SHA>: posted <numbers> of <total>`, so unposted findings are tracked too. Mark each finding `(posted)` or `(not posted)`, adding the user's reason if they gave one. If the body would exceed GitHub's 65,536-character limit, leave out the report's Summary.
5. Show the user the comments and body. After they confirm, write the review JSON with `jq` to a temporary file outside the repository: `commit_id` (the `Reviewed at` SHA), `event: "COMMENT"` (never `APPROVE` or `REQUEST_CHANGES`), `body`, and `comments` (`path`, `line`, `side`, `body`). Post it with `gh api repos/apache/iceberg/pulls/<n>/reviews --method POST --input <file>`, delete the file, and report the review URL.

## Output

```
## OSS Iceberg review: <target>
Reviewed at: <head commit SHA>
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
- [1] path:line [PMC-1.3, BLUE-2.3]: problem. Fix: … (raised by: rdblue-review, pmc-review)

### Should fix
- [2] path:line [rule ID]: problem. Fix: … (raised by: …)

### Nits
- [3] path:line [rule ID]: problem. Fix: … (report a repeated pattern once: "same in N other places")

### Questions for the author
- [4] path:line [rule ID]: question

### Dropped after verification
- [5] path:line [rule ID]: claim (severity before verification; reason it was disproved)
```

Number every finding, in every section, with one sequence in report order, so the user can refer to it in Step 7. Every finding keeps its number, `path:line`, and rule IDs in every section, including findings moved between sections by `skeptical-review`. In a later round, earlier findings keep their numbers and new findings continue after the highest one. Findings without a code location, such as on the PR description, use `PR description` in place of `path:line`.

If nothing survives the merge and verification, say the change is clean in one line and list the skills that ran.

Do not post to GitHub except through Step 7, for the findings the user names. A human must review AI-generated review comments before they're posted, and replies to review comments must never be auto-generated.
