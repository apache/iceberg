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

## Cross-cutting: PR hygiene, naming, error messages, code style, Javadoc and docs

Sources: 10 PMC members (nastra, rdblue, amogh-jahagirdar, aokolnychyi, danielcweeks, pvary, RussellSpitzer, singhpk234, stevenzwu, szehon-ho). rdblue's four profiles count as one member.

### Consensus rules (3+ PMC members)

- **Keep one concern per PR: revert whitespace, import, rename, reorder and drive-by edits; backports go in their own PR, newest engine version first.** — rdblue, nastra, amogh-jahagirdar, aokolnychyi, pvary, RussellSpitzer, stevenzwu, szehon-ho, danielcweeks, singhpk234 — Check: every hunk serves the commit subject; no reflowed tables or reordered methods.
  Why: "We try to avoid changes that are non-functional and can cause commit conflicts between pull requests and while cherry-picking commits." — rdblue

- **Name without a `get` prefix; use `find`, `fetch`, `load`, `parse`, `create`, or the bare noun; no abbreviations, units in names, and names that match siblings.** — rdblue, nastra, amogh-jahagirdar, aokolnychyi, danielcweeks, pvary, RussellSpitzer, stevenzwu, szehon-ho — Check: `valueCount()` not `getValueCount()`; `Class` not `Clazz`; `-ms` or `Millis`; `RewriteDeleteFiles` mirrors `RewriteDataFiles`.
  Why: "The convention used in Iceberg is to drop the `get` from getter method names so that they look normal when called from other languages, like Scala." — rdblue

- **Style: blank line after every control-flow block, `} else {` on one line, `this.` only when assigning a field, no `final` on locals, 4-space continuation, then `./gradlew spotlessApply`.** — rdblue, nastra, aokolnychyi, pvary, amogh-jahagirdar, stevenzwu, szehon-ho, RussellSpitzer, danielcweeks — Check: a control-flow block followed directly by a statement; `final` added to a local.
  Why: "We usually add a new line after the blocks (the most annoying review comment which I also get all the time)" — pvary

- **Delete comments that restate code, narrate history or the PR, use "we"/"I", or read as AI-generated; file an issue rather than leave a TODO.** — nastra, amogh-jahagirdar, szehon-ho, rdblue, pvary, danielcweeks, RussellSpitzer, singhpk234, stevenzwu — Check: `TODO`, `System.out.println`, commented-out code in the diff.
  Why: "AI generated comments are a bit confusing IMO, so let's omit this one here as well" — nastra

- **Javadoc states the contract: first sentence is the goal, then what callers must know (null, defaults, exceptions, ownership). No internals (fields, caches, helpers, algorithms), no restated signatures, `{@code}` not backticks, no Javadoc on private helpers.** — rdblue, amogh-jahagirdar, aokolnychyi, danielcweeks, nastra, pvary, RussellSpitzer, stevenzwu, szehon-ho — Check: `@param`, `@return`, `@throws` on public and interface methods.
  Why: "Javadoc documents the method contract. this describes the implementation behavior" — stevenzwu

- **Add no unused code: every new public member, flag, property, or class needs a caller in this change.** — rdblue, nastra, danielcweeks, stevenzwu, pvary, RussellSpitzer, singhpk234, aokolnychyi, amogh-jahagirdar — Check: new members on `Table`/`Catalog`; config properties with no consumer; empty wrappers.
  Why: "We can always expose more, but it's hard to go the other way." — rdblue

- **Error messages: `Cannot <action>: <reason>` or `Invalid <thing>: <value>`; sentence case; no trailing punctuation; values via `%s`; no class, method, or variable names. Validate first with `Preconditions`, one check per condition.** — rdblue, nastra, aokolnychyi, stevenzwu, RussellSpitzer, amogh-jahagirdar, singhpk234, danielcweeks — Check: `Preconditions.checkArgument(location != null, "Invalid location: null")`; `checkState` for state; no "please" or "because"; name the user-set property, not the Java field.
  Why: "it should be readable to users (not Iceberg developers). Hence, variable or class name shouldn't be exposed." — stevenzwu

- **Simplify control flow: flip negations, switch expressions and pattern-matching `instanceof`, no nested ternaries, inline single-use locals and helpers.** — nastra, amogh-jahagirdar, aokolnychyi, RussellSpitzer, stevenzwu, szehon-ho, pvary — Check: `case X ->` on exhaustive enums without `default`; early return.
  Why: "Negation is always harder to read." — aokolnychyi

- **Log at the right level and never swallow exceptions: WARN only for recoverable problems, keep the original exception type, wrap IO failures with the cause.** — rdblue, singhpk234, stevenzwu, aokolnychyi, amogh-jahagirdar, RussellSpitzer — Check: `catch` blocks that drop the cause; `getMessage()` appended when the cause is chained.
  Why: "In Iceberg, you should never suppress an exception that was caught. You can add context, but always wrap the exception." — rdblue

- **Document user-visible changes once: defaults go in the Default column, link the existing option table, and never reformat an existing table.** — nastra, pvary, szehon-ho, RussellSpitzer, singhpk234 — Check: docs diffs only add rows or sentences.
  Why: "Pls. don't reformat the table, just add your new configs. This way it is hard to review" — pvary

### Specialist rules (1–2 members, correctness-critical or emphatic)
