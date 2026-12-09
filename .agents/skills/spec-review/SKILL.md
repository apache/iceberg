---
name: spec-review
description: Review changes to Iceberg specification documents the way Ryan Blue (rdblue) reviews them: requirements and valid states instead of procedures, precise RFC 2119 wording, one source of truth per rule, forward/backward compatibility, version gating, consistent terminology, minimal REST schemas, and minimal spec diffs. Use for any change to format/*.md (table, view, UDF, expressions, puffin, index specs), open-api/rest-catalog-open-api.yaml, or spec pages under site/docs/. Java code that implements the spec is out of scope (use rdblue-review / pmc-review).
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

# spec-review

Distilled mostly from rdblue's 1,406 review comments on Iceberg spec documents (2019–2026): `format/spec.md` (703), `open-api/rest-catalog-open-api.yaml` (328), the site spec pages, and the UDF, expressions, puffin, view, index, and mumbling specs. Where other PMC members back the same rule, they're named.

**Scope:** spec text only, meaning `format/*.md`, `open-api/*.yaml`, and spec pages under `site/docs/`. The Java that implements the spec (parsers, `TableMetadata`, REST classes) belongs to `rdblue-review` and `pmc-review`. Generic AI-slop cleanup belongs to `ai-slop-review`.

rdblue's governing principles:
- "The job of the spec is to be clear, not painfully exact. … Being concise aids clarity."
- "We're not describing behavior, we are setting requirements for behavior."
- "The spec should not state how you can go from one state to another, it defines what valid states are."
- "Over-specifying often leads to conflicts and is something that we avoid." / "We can always add it later."
- REST: "It's always better to have fewer options. … Remember that making this more complicated makes it harder to implement correctly!"

## How to run the review

1. Get the diff (no argument → `git diff $(git merge-base HEAD main)...HEAD -- format open-api site/docs`; PR number → `gh pr diff <n> --repo apache/iceberg`). Read the PR description to learn which feature or version this targets.
2. Read every touched section **in full**, plus the sections it refers to. Many findings are "this is already stated in section X" or "this belongs in section Y".
3. Apply the core checklist below to every change. Then load the references the diff needs:
   - `open-api/` changes → [references/rest-spec.md](references/rest-spec.md)
   - changes to types, stats and bounds, defaults, row lineage, deletes/DVs/Puffin, locations, views, UDFs, expressions, or indexes → [references/topics.md](references/topics.md)
4. Check the process: a substantive spec or REST change needs a dev-list discussion or vote linked from the PR. Typo fixes and reordering for readability don't. Spec examples (hash values, encodings) need tests proving the reference implementation produces them.
5. Report findings (see Output). Don't post to GitHub unless explicitly told to.

## Core checklist (all specs)

### 1. Requirements and valid states, not narrative
- [SPEC-1.1] **State what must be true, not how to get there.** Remove "if X then you must Y" recipes, update procedures, "immutable" or "must not change" bans, and walkthroughs of how a writer moves between states. Replace them with invariants: "A valid table … must …". "We want to avoid statements like 'if X then you must Y' because those are rigid and must be completely correct." (rdblue, about 25 comments)
- [SPEC-1.2] **The spec isn't user-facing and doesn't describe Iceberg Java.** Remove "Iceberg tracks/does/generates…", Java release numbers, implementation class names, and links to user docs. When recording legacy behavior, write "old versions of the reference implementation …". "There are things required by this spec and there are implementations." (rdblue)
- [SPEC-1.3] **No engine or service behavior the spec can't enforce.** How engines use indexes, time-travel semantics, function resolution, isolation levels, and authorization policy are left out. Recommendations go to Appendix F "Implementation Notes", labeled as recommendations. "This spec determines what a valid index is …, not how engines use those indexes." (rdblue; also RussellSpitzer, danielcweeks)
- [SPEC-1.4] **No proposal framing, rationale, history, or future plans.** Remove "Background and Motivation", "Future" sections, and "TBD". "This should not have a 'future' section." / "Either it is future work or we should finish it." (rdblue)
- [SPEC-1.5] **Don't specify what can't be defined correctly yet**, such as hashing geometry or an XZ2 transform with only a paper link. Leave it out and add it later.

### 2. Precise normative language *(rdblue; sungwy, amogh-jahagirdar, pvary, stevenzwu, danielcweeks agree)*
- [SPEC-2.1] **Use RFC 2119 keywords deliberately.** `must` is a real requirement, `must not` a prohibition ("This should be 'must not' because it is a requirement, not a guarantee."), and `should` a recommendation that is labeled as one. Drop `may`, because anything not required already is. Don't use "will" to define behavior. "The use of MAY, SHOULD, and MUST in this PR is distracting. … Many can be removed because things that are not required are automatically 'may'."
- [SPEC-2.2] **One option only.** "A spec should not specify two options." Pick `null` or omission, one encoding, one example.
- [SPEC-2.3] **Omittable means optional.** "If it can be omitted, then it must be optional."
- [SPEC-2.4] **"must equal" only when someone validates it.** "'must equal' makes me think that this is going to be validated."
- [SPEC-2.5] **Don't call previously valid behavior "undefined".** Write "writers should not produce …", or say what readers may do, so existing tables don't break.
- [SPEC-2.6] **Remove "left to implementations to define".** Say who is responsible ("the responsibility of catalogs"). "That makes me uneasy because it is saying 'do whatever you want'."
- [SPEC-2.7] **Define invalid or unsupported input explicitly**: fail vs ignore, and only when the column is requested. If you write "reject", define it.

### 3. Say it once, in the section that owns it *(rdblue ~35+; danielcweeks, stevenzwu, amogh-jahagirdar agree)*
- [SPEC-3.1] **No restated definitions, formulas, or conclusions.** Link to the section instead. "This restates the definition. I'd remove it." / "We don't need to restate the formula above with variable names." / "Just 'must be ignored' -- no need to state conclusions." / "There shouldn't be two places to update."
- [SPEC-3.2] **Put each rule in the section that enforces it**: schema-evolution rules in Schema Evolution, upgrade behavior in the upgrade section or Appendix E, v1 handling in a "working with v1 tables" section. "This is a requirement for schema evolution, not constraints. I'd relocate it to that section."
- [SPEC-3.3] **Fold core metadata into the main spec.** Don't create a separate document or a new appendix when a section or appendix already fits (for example, name-mapping serialization goes in Appendix C).
- [SPEC-3.4] **Reuse existing wording for parallel constructs.** A view, UDF, or index spec copies the table spec's sentences for properties, `format-version`, atomic swap, and optimistic concurrency, and links to them.
- [SPEC-3.5] **Cross-reference with named links** (`See [Section Name]`), never "see below".
- [SPEC-3.6] **Don't restate other specs.** Reference Parquet or RFCs instead of copying them.

### 4. Compatibility *(rdblue; danielcweeks, nastra, singhpk234 agree)*
- [SPEC-4.1] **Ask what old readers and writers do with each new field, type, or transform.** Check:
  - Fields old readers need stay required.
  - New metadata needed for correctness is version-gated.
  - Purely informational additions are forward-compatible and need no Appendix E entry.
  - Anything that isn't forward-compatible is called out in Appendix E.
- [SPEC-4.2] **Unknown things must be ignored** (stats-only types, transforms, constraints, `operation-type`), and the text says so, so values can be added later. Writers must still preserve existing data.
- [SPEC-4.3] **Never invalidate existing tables or rewrite old snapshots or IDs.** Keep fallbacks that old readers can use. Examples: populate `source-id` with the first of `source-ids`, not `-1`; always write `first-row-id`; keep writing `current-snapshot-id` for v2.
- [SPEC-4.4] **Readers of v(N) accept v(N−1) metadata.** Whatever v1 omits is optional when reading as v2. List each new field's read default and write behavior.

### 5. Versions: mention them once *(rdblue ~45; stevenzwu, danielcweeks, amogh-jahagirdar agree)*
- [SPEC-5.1] **Mention a version once, where the feature is defined**, and use a "valid from" or version column in type and field tables rather than footnotes. "We don't really want people thinking about versions all the time in parts of the spec that explain how things work."
- [SPEC-5.2] **The body describes the current spec.** Describe by available metadata ("before content stats were introduced …") rather than by version number. Don't put "v4" in term definitions. Don't pretend something existed before it did. Leave v1–v3 wording alone.
- [SPEC-5.3] **`required` refers to writers**, so say that once in a general section, not in each row. Use separate read and write requirement columns only when they actually differ.

### 6. Terminology and naming *(rdblue; amogh-jahagirdar, stevenzwu, szehon-ho, danielcweeks, HonahX agree)*
- [SPEC-6.1] **Use one term per concept, defined before use, and reuse spec vocabulary:**
  - "location" not "path"
  - "optional" not "nullable"
  - "field ID" not column name
  - "current schema" not "latest"
  - "constant" not "literal"
  - "tight" not "exact"
  - "equivalent" not "compatible"
  - "version" not "index snapshot"
  - avoid "transaction"
  - "manifest" only for table manifest files
- [SPEC-6.2] **JSON keys, property names, and enum values use kebab-case.** Property hierarchy uses `.` and words use `-` (`version.history.num-entries`). Operation values are lower case. Write `SQL`, not `Sql`.
- [SPEC-6.3] **JSON types are specific in serialization tables** (`JSON int`, `JSON long`, `JSON string`, not "number"). Quote string examples, and write `1` rather than `"1"` for ints.
- [SPEC-6.4] **Name the exact field** when several share a name (`snapshot_id` vs `modified_snapshot_id`), and mark inherited fields.

### 7. Structure and formatting *(rdblue ~55; danielcweeks, stevenzwu agree)*
- [SPEC-7.1] **Open each spec or section with what the object is and its critical attributes, then storage and mechanics.** Define first, then combine. Put important fields first (bounds, `tight_bounds`, counts) and type-specific ones last. Exceptions get their own paragraph.
- [SPEC-7.2] **Tables follow the existing structure.** The requirement and version columns come first (`_required_`/`_optional_`), then field ID, name, and type, and the description column comes last. Description cells are short and don't restate the type. Long text goes into notes directly after the table or at the end of the section. No headings inside tables or tabs, no bold text as a heading, no embedded URLs.
- [SPEC-7.3] **Prose:**
  - sentence case
  - no "we" or "I" ("It is unclear who 'we' is.")
  - no "(s)"
  - "can" rather than "could"
  - "if missing, assumed to be X" rather than "Default is X"
  - merge bullets that state one rule
  - small inline examples
- [SPEC-7.4] **Markdown:** put a blank line after headings and before lists, or lists won't render. Don't use h5 when h4 is enough. Use fixed-width font only for literal identifiers.

### 8. Minimal spec diffs *(rdblue; all 10 Java PMC reviewers raise this)*
- [SPEC-8.1] **Don't realign or re-pad existing tables.** Change only the affected rows, and leave no trailing whitespace in the last column of new tables. "I think it's better to not alter table formatting to avoid larger than necessary spec changes. That helps preserve history so we can go back to when something changed (other than whitespace)."
- [SPEC-8.2] **Split changes to heading levels or table-of-contents structure into a separate PR**, along with unrelated wording edits and drive-by clarifications of older versions.

## Output

For each finding, give the `file:line` (or the section heading), the rule ID (for example `SPEC-2.1` or `SPEC-9.4`), a one-sentence problem statement, and the fix. Prefer a ` ```suggestion ` block with the exact replacement wording. Prefix small items with `Nit:`.

Order:
1. **Blocking**: breaks compatibility or invalidates existing tables, ambiguous or conflicting requirements, two options, undefined behavior for real inputs, or normative changes without a dev-list discussion.
2. **Should fix**: procedures instead of states, restated or misplaced rules, version noise, wrong terminology, over-specification, engine behavior in the spec.
3. **Nits**: prose, formatting, and table churn.

If the change is clean, say so in one line.

## Don't flag (contested)
- How much writer and catalog expectation to spell out. rdblue, RussellSpitzer, and amogh-jahagirdar want a sparse spec, while singhpk234 asks for explicit writer and catalog expectations.
- MUST vs SHOULD for reader refusal of unknown restrictions (stevenzwu vs danielcweeks).
- "Not supported" vs "undefined behavior" wording for unsupported variant or vector cases (RussellSpitzer vs wgtmac).
