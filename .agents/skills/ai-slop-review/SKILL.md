---
name: ai-slop-review
description: Find and remove AI slop in an Iceberg change: comments and Javadoc that add nothing, AI-sounding prose, unrelated or churny diff hunks, speculative or unused code, defensive noise, and over-engineering. Distilled from what the active Java PMC reviewers ask contributors to delete. Use before opening a PR, after AI-assisted coding, or when asked to "deslop" or trim a diff. Not for correctness, API design, or test assertion style.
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

# ai-slop-review

Distilled from about 3,000 review comments by the 10 most active Java PMC reviewers: rdblue, nastra, aokolnychyi, pvary, RussellSpitzer, stevenzwu, amogh-jahagirdar, szehon-ho, danielcweeks, and singhpk234. It includes every comment of theirs that explicitly calls out AI, LLM, or agent output.

**Scope:** only things a reviewer would ask you to **delete, revert, or shorten**. Correctness, API design, and test assertion quality belong to the other review skills (`pmc-review`, `rdblue-review`, `test-review`, `revapi-review`, `spec-review`). If a finding needs new code or a design change, it isn't slop.

Why it matters: "Including unnecessary changes increases what needs to be reviewed (or in this case scrolled past) and that can cause things to be missed." (rdblue). "We try to avoid changes that are non-functional and can cause commit conflicts between pull requests and while cherry-picking commits." (rdblue). "Feel free to use AI as much as you like, but make sure to review the code yourself before requesting a review from others." (pvary)

## How to run

1. Get the diff (no argument → `git diff $(git merge-base HEAD main)...HEAD` plus uncommitted changes; PR number → `gh pr diff <n> --repo apache/iceberg`; path → those files). Read the PR description or commit message to learn the stated purpose.
2. Go through **every hunk** and ask: is this line needed for the stated purpose? Then apply the checklist below.
3. Report findings (see Output). With `--fix`, apply only deletions and reverts that are clearly mechanical, and leave anything that needs judgment as a finding. Don't post to GitHub unless explicitly told to.

## Checklist

### 1. AI tells: delete or rewrite on sight
- [SLOP-1.1] **Em dashes (`—`), arrows (`→`), and other typography** in comments or Javadoc. "AI artifacts like `—` are a red flag for me that indicates the comment was not edited for correctness and clarity." (rdblue)
- [SLOP-1.2] **Over-documentation**: multi-paragraph Javadoc on simple methods, rationale dumps, or comments that enumerate every case. "It's the LLM's tendency to over-document, but that's not a good practice. It just means more churn when code is modified." (rdblue)
- [SLOP-1.3] **Generated comments that are confusing or vague.** "AI generated comments are a bit confusing IMO, so let's omit this one here as well." (nastra) "I'd remove these comments as well. They seem AI generated, hard to maintain, just for a test class (low value), fairly obvious." (szehon-ho)
- [SLOP-1.4] **Changes made only because a tool or LLM suggested them**, with no stated reason. "I don't think switching this to a `CopyOnWriteArrayList` is the right approach just because an LLM flagged this as being a good idea to do." (nastra) Every non-obvious change needs a reason in the PR description.
- [SLOP-1.5] **Fully-qualified class names inline, `var`, and unnatural boilerplate.** "nit: AI? Why are we including full packages?" (pvary)
- [SLOP-1.6] **Unrealistic or arbitrary example values** in tests and docs, such as a delete type that doesn't fit the scenario. They mislead the next reader and the next LLM. (amogh-jahagirdar, rdblue)
- [SLOP-1.7] **Wording carried over from rejected earlier revisions** of a spec or doc. "This is also probably AI picking up prior revisions of the spec." (danielcweeks)

### 2. Comments: delete unless they say something the code can't *(all 10 members)*
- [SLOP-2.1] **They restate the code, name, condition, or next line.** Examples: `// Check if table exists` before `tableExists()`, `/** Returns X. */` on `x()`, `// partition` after an argument, a comment describing the `synchronized` keyword. "This just restates the method name, can we drop it?" (amogh-jahagirdar) "No need for comments on self-explanatory code." (nastra)
- [SLOP-2.2] **They narrate the change, history, or the PR.** Examples: "this was failing before the fix from PR #N", "regression test for …", "THIS ASSERTION SHOULD FAIL WITH CURRENT BUGGY CODE", "previously we …". "We'd like to avoid any 'discussion' comments unless they really clarify something." (RussellSpitzer)
- [SLOP-2.3] **They're section banners or test narration**, such as `// ---- helper methods ----`, `// create a separate table for this test`, or `// We expect a Runtime exception`.
- [SLOP-2.4] **They describe internals** that will change on the next refactor, such as lists of everything an adapter produces or step-by-step mechanics. "I would rather not have comments than have these that get updated every time an LLM touches the file." (rdblue)
- [SLOP-2.5] **They're `TODO`s.** "We should either get it done or decide not to, not just leave a TODO." (rdblue) Track deferred work in an issue. "It's best to not use the codebase as a tracker." (danielcweeks)
- [SLOP-2.6] **It's commented-out code**, a `System.out.println`, or a leftover experiment. "Not needed, I was trying something." (amogh-jahagirdar)
- [SLOP-2.7] **The useful comment has a narrating half.** Keep the *why* and delete the rest. "The first half of this restates the line below. Can we keep just the part about keeping the table's layout?" (amogh-jahagirdar)

### 3. Javadoc: purpose and caller contract only *(rdblue, RussellSpitzer, pvary, stevenzwu, szehon-ho, amogh-jahagirdar, danielcweeks, nastra)*
- [SLOP-3.1] **No Javadoc on private methods** or on methods where nothing is surprising. "Let's remove unnecessary Javadoc. Nothing here is surprising." (rdblue) "This method is private, and it is fairly straightforward to read the code." (pvary)
- [SLOP-3.2] **No implementation details or internal state changes.** "Javadoc comments should describe the function or purpose of a class or method, not restate its implementation. Only describe what is needed to understand how to use the component." (rdblue)
- [SLOP-3.3] **No tags that repeat the signature**: an `@param x` that says "the x", an `@return` that repeats the summary, `@return this for method chaining` on a method that doesn't chain. "Redundant javadoc, for these we usually just do a one liner, no annotation." (RussellSpitzer)
- [SLOP-3.4] **No cross-references to sibling methods, lists of enum values, or credit lines.** "No need to cross-reference. Just define what this one does." (danielcweeks)
- [SLOP-3.5] **No unrelated Javadoc rewrites** in files the PR otherwise doesn't touch. "Please remove unrelated Javadoc changes." (rdblue)

### 4. Diff churn: revert anything non-functional *(all 10 members, rdblue most often)*
- [SLOP-4.1] **Whitespace-only hunks**: added or removed blank lines, re-wrapped arguments, re-indented continuations, re-aligned `@param`, trailing spaces, an added EOF newline, a blank line at the start of a method. "Nit: unnecessary whitespace change." (rdblue, about 200 times)
- [SLOP-4.2] **Reformatted markdown, spec, or doc tables.** Change only the affected rows, and don't re-pad columns. "Please revert the rest of the changes so this diff doesn't include the entire table." (rdblue)
- [SLOP-4.3] **Renames of variables, methods, constants, tests, or classes** that aren't part of the change. "We don't want to introduce code churn just to rename things." (rdblue)
- [SLOP-4.4] **Reordered or moved code**: arguments, imports, list entries, methods. "Why reorder these types? It would be fewer changes if you didn't move this." (rdblue) "Can you please move methods in a way so that they don't cause unnecessary diffs?" (nastra)
- [SLOP-4.5] **Drive-by refactors, IDE or static-analysis fixes, new deprecations, visibility changes, or edits to unrelated files.** "Do not introduce unrelated changes to the PR. If you want to make optimizations like this you need another PR, especially if you are just implementing automated suggestions from static analysis or the IDE." (RussellSpitzer)
- [SLOP-4.6] **Edits to existing tests or call sites that still work.** "Also no need to update this test." (rdblue) "Generally we try to avoid updating existing tests for no particular reason." (nastra)
- [SLOP-4.7] **Leftovers from a rebase, local experiments, or unrelated build, workflow, or `gradle.properties` changes.** "Probably a leftover from a rebase." (nastra)
- [SLOP-4.8] **Engine changes in every version at once.** Change the latest Spark or Flink version first and backport separately.

### 5. Speculative and unused code: delete it *(rdblue, nastra, pvary, stevenzwu, danielcweeks, aokolnychyi, RussellSpitzer, amogh-jahagirdar, szehon-ho)*
- [SLOP-5.1] **Methods, fields, parameters, overloads, constants, imports, builder setters, or classes with no caller in this PR.** "This isn't used. Can we add it when the use is added?" (rdblue) "The Iceberg project typically tries to only add things to APIs that are needed for current use cases." (nastra)
- [SLOP-5.2] **Code left dead by the change**, such as unused private fields, constructor arguments, return values, or utilities. "Shouldn't we remove the dead code then instead of fixing it?" (RussellSpitzer)
- [SLOP-5.3] **Options, config knobs, or "future" extension points** with no current use case. "Is there a use case for it, or is this speculative?" (rdblue)
- [SLOP-5.4] **Widened visibility or added annotations nothing needs**: `public` or `protected` without a caller, `@Internal` on a package-private class, `@Nullable` added only as documentation, deprecations in test code. "This is test code, so there's no need to deprecate anything." (nastra)

### 6. Defensive noise: remove checks that can't fail *(rdblue, danielcweeks, stevenzwu, nastra, aokolnychyi, szehon-ho, amogh-jahagirdar, singhpk234)*
- [SLOP-6.1] **Null checks, `Preconditions`, or `instanceof` checks that upstream code or the type already guarantees.** Examples: `key != null && key instanceof …`, a check the callee repeats, validation of internal-only values. "There's no need to check using `instanceof` … we can assume that here." (rdblue)
- [SLOP-6.2] **Unreachable branches or `default` cases**, and duplicate conditions. "This branch is unreachable." (szehon-ho)
- [SLOP-6.3] **Catching an exception just to re-wrap it in the same type.** "There is no need to wrap an `IllegalArgumentException` in a different `IllegalArgumentException`." (rdblue)
- [SLOP-6.4] **Retries, backoff, caches, or thread-safety for a single operation or a single-threaded path.** "Unregister is a single operation, so why do we have retry with exponential backoff? … Overall, seems unnecessary and over complicated." (danielcweeks)
- [SLOP-6.5] **Redundant calls**: `table.refresh()` after the same instance committed, reloading a table just returned by `create`, manual temp cleanup that `@TempDir` already handles.
- [SLOP-6.6] **Log lines that announce a call, echo config, or duplicate the caller's logging.** "All this is doing is logging that this method was called." (rdblue)

### 7. Over-engineering: use the simplest thing that works *(rdblue, danielcweeks, nastra, aokolnychyi, amogh-jahagirdar, pvary, szehon-ho, RussellSpitzer, stevenzwu)*
- [SLOP-7.1] **Wrapper classes, layers, factories, or builders where existing code works.** "It feels like unnecessary wrapping of the Dyn classes we already support." (danielcweeks) "I feel like we're overcomplicating this." (danielcweeks, amogh-jahagirdar)
- [SLOP-7.2] **Premature extraction of shared helpers or base classes.** Duplicate code until the common shape is proven, then refactor in a follow-up. (nastra, aokolnychyi, pvary)
- [SLOP-7.3] **Heavyweight mechanisms for simple needs**: Immutables or `@Value.Parameter` for trivial classes, `ServiceLoader` or `DynMethods` where a direct call works, lambdas where comparing an enum is enough.
- [SLOP-7.4] **Copies and allocations the contract doesn't need**: `new ArrayList<>(Arrays.asList(…))`, redundant `toString()`, `new HashMap<>()` placeholders, `String.format` inside `Preconditions`.
- [SLOP-7.5] **Intermediate variables used once.** Inline them. "Redundant local var, just return?" (aokolnychyi)
- [SLOP-7.6] **Tests that duplicate existing coverage**: a new class for one test, re-testing a callee, a parameterized test that ignores its parameter. "This runs the same test 8 times." (pvary)

### 8. Verbose naming and prose *(rdblue, szehon-ho, amogh-jahagirdar, stevenzwu, aokolnychyi, danielcweeks, nastra, RussellSpitzer)*
- [SLOP-8.1] **Names with redundant context**: a `get` prefix, type suffixes (`Map`, `List`), a class or package name repeated in member names (`HttpClient` prefixes inside `TestHTTPClient`, `Iceberg` inside Iceberg classes), `fromContentTypeId` where `fromId` is clear. "Try to be specific with names, but avoid unnecessary context." (rdblue)
- [SLOP-8.2] **Wordy messages, logs, and docs.** State the problem first. Drop filler ("please", "ability to", "maybe", "(s)", "Note that"), personal pronouns ("we", "I", "you"), trailing punctuation, and an echoed `e.getMessage()` when `e` is already the cause. "We try to keep error messages small, so we avoid unnecessary punctuation and words." (rdblue)
- [SLOP-8.3] **Docs or spec text that restates something defined elsewhere.** Link to it instead. "This restates the definition. I'd remove it." (rdblue) "It says 'no promotion' four different ways." (danielcweeks)
- [SLOP-8.4] **Style noise**: `this.` on reads, `final` on locals, `throws Exception` that isn't needed, `{}` blocks in arrow-switch cases, needless casts or `@SuppressWarnings`.

## Output

List findings grouped by checklist section. For each, give `path:line`, the rule ID (for example `SLOP-2.1`), what to delete or revert, and a one-line reason. Use a ` ```suggestion ` block for the replacement, which is often empty. Report a repeated pattern once with "same in N other places". End with a one-line count: `N hunks to revert, M comments/Javadoc to delete, K unused items`.

Severity: slop is never blocking. Use **Should fix** for unrelated hunks, unused code, and AI artifacts, and **Nit** for everything else. If nothing is found, say so in one line.

## Don't flag
- Comments that explain a **non-obvious why**, such as an invariant, a workaround for an external bug, or a performance reason. "AI comment but I think it's useful context, it's not super obvious why we have this separate test without this comment." (amogh-jahagirdar)
- Javadoc on **public API** that states the caller contract (nulls, defaults, exceptions, ownership). That's required, not slop.
- Reformatting that **spotless requires** for lines the PR legitimately changed.
- Refactors that the change actually needs, and that the PR description calls out.
