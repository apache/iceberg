---
name: revapi-review
description: Review an Iceberg change for API/ABI compatibility and for the quality of `.palantir/revapi.yml` accepted-break entries, following the project's semantic-versioning and deprecation rules and what PMC members have enforced in RevAPI reviews. Use when a diff touches public classes in iceberg-api, -core, -common, -data, -orc, or -parquet, adds or edits `revapi.yml` entries, deprecates or removes public members, or when `./gradlew revapi` fails.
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

# revapi-review

Combines two sources:
- the API stability guide (`site/docs/contribute.md`, the "Semantic Versioning", "Deprecation Notices", and "Adding new functionality without breaking APIs" sections) and the RevAPI setup in `build.gradle`;
- 275 review comments on RevAPI from 13 PMC members across 126 PRs, 213 of them on `.palantir/revapi.yml` itself. The members are nastra, rdblue, RussellSpitzer, aokolnychyi, amogh-jahagirdar, Fokko, pvary, szehon-ho, stevenzwu, singhpk234, danielcweeks, kevinjqliu, and jackye1995.

**Default stance: a new `revapi.yml` entry is a finding until proven otherwise.** "Rather than revapi exceptions, we should add default implementations." (rdblue) "We shouldn't be breaking the API when introducing new methods." (nastra)

## 1. Ground rules from the docs

| Modules | Guarantee |
|---|---|
| `iceberg-api` | Deprecate for **one major release** before removing. Backward-compatible changes are fine within a major version. |
| `iceberg-common`, `iceberg-core`, `iceberg-data`, `iceberg-orc`, `iceberg-parquet` | Deprecate for **one minor release** before removing. |
| all other modules (Spark, Flink, AWS, GCP, …) | Make a good-faith effort at a minor-release deprecation cycle. Committers decide when that's too hard. |

- [REV-1.1] RevAPI checks exactly the `REVAPI_PROJECTS` in `build.gradle` (api, core, parquet, orc, common, data), comparing against `revapi { oldVersion = "<last release>" }`. Run it with `./gradlew revapi`. The `showDeprecationRulesOnRevApiFailure` task points failures at the deprecation rules.
- [REV-1.2] **Every deprecation needs three things:** a `@Deprecated` annotation, a `@deprecated` Javadoc line with the removal version and the replacement, and the existing internal code paths moved to the replacement. The canonical form is:
  ```java
  /** @deprecated since 1.9.0, will be removed in 1.10.0; use {@link #authSession(AuthScope)} instead. */
  @Deprecated
  ```
- [REV-1.3] **Add new interface methods without breaking:** give them a `default` that throws `UnsupportedOperationException` (or returns the previous behavior):
  ```java
  default ManageSnapshots createBranch(String name) {
    throw new UnsupportedOperationException(this.getClass().getName() + " doesn't implement createBranch(String)");
  }
  ```

## How to run the review

1. Get the diff (no argument → `git diff $(git merge-base HEAD main)...HEAD` plus uncommitted changes; PR number → `gh pr diff <n> --repo apache/iceberg`).
2. List changed **public or protected** members in the RevAPI modules: signatures, visibility, removed or renamed members, new abstract or interface methods, `implements`/`extends` changes, constants, and `Serializable` classes. Also look at public classes in other modules (best-effort rule).
3. Run `./gradlew revapi` (or `:iceberg-<module>:revapi`) when you can, and compare its output with the `revapi.yml` diff. Every entry must correspond to a real reported break, and every reported break must be either fixed or justified.
4. Apply the checklist below. Do not post to GitHub unless explicitly told to; a human must review AI-generated review comments before they are posted.

## Checklist

### 2. Breaks that should be fixed instead of accepted
- [REV-2.1] **Changed signature** (`java.method.numberOfParametersChanged`, `parameterTypeChanged`, `returnTypeChanged`, `returnTypeTypeParametersChanged`, a constructor `java.method.removed`). Add an overload or a new method, keep the old one delegating to it, and deprecate the old one. "Can we add a method with the new parameters instead of changing existing parameters?" (jackye1995). If fixing in place would break, introduce a new class and deprecate the old one (nastra). *(nastra, rdblue, pvary, szehon-ho, jackye1995)*
- [REV-2.2] **New abstract or interface method** (`java.method.addedToInterface`, `java.method.abstractMethodAdded`) on a public type. Give it a `default` that throws `UnsupportedOperationException` or keeps the prior behavior. "This PR should not introduce revapi failures. Instead, the new methods should have default implementations that match the previous behavior." (rdblue) *(nastra, rdblue, aokolnychyi, danielcweeks)*
- [REV-2.3] **Removal or rename without a prior deprecation** (`java.method.removed`, `java.class.removed`, `java.field.removed`, `java.field.removedWithConstant`). Deprecate now with a removal version, and remove only in that release. For constants, keep the old name as an alias for the new one. "We first need to go through a deprecation cycle and can only remove it in the next minor version." (nastra) *(nastra, rdblue, szehon-ho, Fokko)*
- [REV-2.4] **Visibility reduced or increased** (`java.method.visibilityReduced`, `java.class.visibilityReduced`) to tidy code. Leave it alone, because subclasses in other packages lose access. Reduce visibility only after a deprecation cycle. *(nastra, amogh-jahagirdar, RussellSpitzer, rdblue)*
- [REV-2.5] **A new interface added to an existing public class's `implements`** that forces subclasses to add methods. Use a new sub-base class instead (for example, `BaseViewSessionCatalog extends BaseSessionCatalog`). RevAPI may not flag this, so check it by hand. *(rdblue, nastra)*
- [REV-2.6] **An unrelated `revapi.yml` entry** in a feature PR. Drop it, or move the change to its own PR. "Can you please revert all changes to the `revapi.yml`? Those shouldn't be necessary anymore." (nastra) *(rdblue, aokolnychyi, nastra, RussellSpitzer)*
- [REV-2.7] **A new public surface**: helper records, interfaces, or classes that are public with no caller outside their package, or Immutables-generated classes in `api/`. Keep them package-private, and keep generated `Immutable*` classes out of `api`. *(nastra, amogh-jahagirdar, szehon-ho, rdblue)*
- [REV-2.8] **Casts that sneak past the static check.** "Runtime casting is just letting us sneak past the RevAPI static check." (RussellSpitzer)
- [REV-2.9] **Behavior breaks RevAPI can't see.** A deprecated overload must keep its old behavior and delegate. "We're effectively removing the 'refresh' part, which is a breaking change in behavior, even though RevAPI wasn't complaining." (nastra)

### 3. Breaks that can be accepted, if the justification says why
- [REV-3.1] **Removing deprecated code in the release its `@deprecated` note names.** Batch removals into one PR per release, and phrase the justification like "Removing deprecations for 1.13.0".
- [REV-3.2] **Java serialization changes** (`java.class.defaultSerializationChanged`, `java.field.serialVersionUIDChanged`). Use the justification "Serialization across versions is not guaranteed". Add same-version round-trip tests, and for a `serialVersionUID` change, try `serialver` on the old class first.
- [REV-3.3] **Interfaces that couldn't be implemented outside Iceberg**, for example because they were package-private in the baseline release (`addedToInterface` with `old: <none>`). The justification must say why no external implementer exists.
- [REV-3.4] **False positives from third-party upgrades** (Jackson exceptions, Avro generics, Hadoop `Configurable`) with no change in Iceberg behavior. The justification names the upstream cause.
- [REV-3.5] **Source-only breaks** (`SOURCE: BREAKING, BINARY: NON_BREAKING`), when the justification explains that users are unaffected.
- [REV-3.6] **A constant or default that could never have worked**, when the justification explains why nobody could depend on it.

### 4. The `revapi.yml` entry itself
- [REV-4.1] **Generate entries; don't hand-edit them.** Use `./gradlew :iceberg-<module>:revapiAcceptBreak --justification "..." --code "<code>" --old "<old>" --new "<new>"`, with one entry per break. Use `revapiAcceptAllBreaks` only for a bulk deprecation removal. Spotless doesn't format this file, so reordered or misplaced entries come from hand edits or stale branches; rebase and regenerate.
- [REV-4.2] **Version key = the baseline release** (`oldVersion` in `build.gradle`, the last release). "This should land under `1.2.0` and not `1.1.0` because the change is being introduced after 1.2.0 was released." (nastra) If an entry sits under an older key, revert it and regenerate. *(nastra, RussellSpitzer, stevenzwu)*
- [REV-4.3] **Artifact key = the module that owns the changed Iceberg class.** An entry that seems to reference only a third-party class needs an explanation. *(rdblue, nastra)*
- [REV-4.4] **The justification is specific and self-contained, and reuses established wording**: "Removing deprecations for X.Y.0", "Removing deprecated code", "Serialization across versions is not guaranteed". Leave no `{...}` placeholders, vague phrases like "because it never worked before", or typos. Name the member when the change is broad. *(nastra, RussellSpitzer, rdblue, stevenzwu, Fokko, aokolnychyi)*
- [REV-4.5] **Remove stale entries** that the final code no longer triggers, and re-check after addressing review comments. "I don't think any of these RevAPI changes are actually needed anymore." (nastra) *(6 members)*
- [REV-4.6] **Justified deprecation removals still need entries.** The deprecation cycle doesn't make RevAPI stay quiet. (nastra)

### 5. Deprecation mechanics
- [REV-5.1] The `@deprecated` note states `since X.Y.0`, `will be removed in A.B.0`, and `use {@link …} instead`. The removal release is the next minor release for core and the other RevAPI modules, and the next major release for `api/` ("make a note that it will be removed in 2.0.0", rdblue).
- [REV-5.2] Remove deprecated code only in the release its note names. Otherwise you'll have an early removal (a break) or a stale deprecation.
- [REV-5.3] Move internal callers to the replacement in the same PR. Don't add new changes to classes that are already deprecated.
- [REV-5.4] Restore helpers that were removed by accident instead of accepting the break.

## Output

For each finding, give `path:line` (or the `revapi.yml` entry), the rule ID (for example `REV-2.1`), the RevAPI code, and a one-sentence problem statement. Then give the fix: the non-breaking alternative as a ` ```suggestion `, or the corrected `revapiAcceptBreak` command and justification. Order the findings:
1. **Blocking**: a break with a non-breaking alternative, a removal without a completed deprecation cycle, a behavior break, or an entry under the wrong version or artifact.
2. **Should fix**: weak or placeholder justifications, stale or unrelated entries, an incomplete deprecation note, or internal callers still on the deprecated path.
3. **Nits**: wording.

If the change has no compatibility impact, say so in one line.

## Don't flag: these PMC members disagree

- Whether to suppress a break caused by a third-party upgrade, or add wrapper code to avoid it.
- Whether serialization-only breaks need new tests beyond the justification.
- Changing a public constant's default value, versus adding a new constant for new tables.
- Copying an Immutables-generated class to stay compatible, versus restructuring.
