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

## Public API (`api/`) and expression/type code
Counts are approximate sums. PR numbers below ~6000 (inferred 2019-2021) may be dated. Spec-document rules (`format/*.md`, `open-api/`) live in the `spec-review` skill.
### Rules
- **Keep the `api/` surface minimal; justify every new public member; move internals to core or package-private** (~118). Check: new members on `Table`, `Catalog`, `Snapshot`, or api interfaces; setters; speculative constants; internal classes (`IsolationLevel`, builders, evaluators) belong in core.
  Why: "We shouldn't expose internal complexity through the API unless it is really needed."
  Example: `PR 6884 EncryptedOutputFile.java` — "this isn't used in this PR... include it in a PR where it is used."


- **Naming: no `get` prefix; short, reads as English; positive booleans** (~85). Check: `valueCount()`, not `getValueCount()`; `find`/`fetch`/`load`/`parse`/`create` or no prefix; `length` not `size`; `fromId`; `canCombineWith`; names match behavior.
  Why: "We avoid using `get` in method names because it adds no value."
  Example: `PR 15953 FileContent.java` — "I'd use `fromId` instead."


- **Keep PRs to one concern; revert unrelated whitespace, import, reformat, and rename churn** (~85). Check: whitespace-only or reordered lines; table reflows; API, core, and engine changes split; API lands before its implementation.
  Why: "It isn't needed and could cause conflicts."
  Example: `PR 1975 ContentFile.java` — "Can you remove this whitespace change?"


- **Javadoc: one-line goal, then what callers must know (null, defaults, exceptions, ownership); no internals** (~63). Check: blank `@return`; defaults named; null-argument behavior; thrown exceptions; no field, cache, or algorithm names.
  Why: "Callers don't need to worry about field IDs, so we can remove these comments."
  Example: `PR 2255 RewriteManifests.java` — "I think this should mention the default value, which is the table's default spec ID."


- **Style: blank line after control flow; `this.` only on field assignment; no `final` locals; no static imports** (~64). Check: 2-space indent, 4-space continuation; private helpers at the bottom; expression lambdas.
  Why: "We add an empty newline between a control flow block and the following statement."
  Example: `PR 1872 ManifestEvaluator.java` — "Could you move this private method to the bottom of the class?"


- **Unsupported paths throw `UnsupportedOperationException` with a message; never return null** (~25). Check: new visitor methods and unhandled types. Null causes NPEs and null-meaning bugs.
  Why: "It would be better if the result were a helpful error message."
  Example: `PR 18875 ContentFile.java` — "Rather than returning null, shouldn't this throw an `UnsupportedOperationException`?"


- **API compatibility: deprecate for a release before removal; new interface methods get a throwing `default`** (~48). Check: `@Deprecated` with "will be removed in X.Y.Z"; new methods are `default` and throw `UnsupportedOperationException`, not a revapi exception; brand-new interfaces need no default.
  Why: "give people at least a release to switch over before removing public methods."
  Example: `PR 8525 DeleteFiles.java` — "we need to add a default implementation of this method that throws `UnsupportedOperationException`."


- **api/ types: no third-party types, `Optional`, nullability annotations, or boolean/null parameters** (~70). Check: no Guava, Jackson, `java.time`/`ChronoUnit`, `Stream`, or `Optional` in signatures; prefer `Iterable`, `long` millis, `ByteBuffer`; reuse `ByteBuffers`, `DateTimeUtil`, `ExceptionUtil`; `null` over `-1`.
  Why: "We don't use optional very much (if at all) in the Iceberg API."
  Example: `PR 1368 TimestampTransform.java` — "I would rather not expose Java's time library in Iceberg's API."


- **Types and variant: pass CRS through unchanged; variant extends `Type` only; no implicit casts** (~60). Check: default CRS (`OGC:CRS84`) normalized to null; `crs84()` not `get()`; invalid type strings like `long()` rejected; casts left to engines; literals typed exactly (`Literal<BoundingBox>`).
  Why: "Iceberg needs to be compatible with whatever casts or type conversions logic is correct at the engine level."
  Example: `PR 11324 Types.java` — "I don't think that variant should be either a primitive type or a nested type."


- **Nanosecond timestamps: convert in `DateTimeUtil`; keep micros where engines push down micros** (~38). Check: `nanosToMicros`-style helpers in `DateTimeUtil`; a distinct `TimestampNanoType` over a unit parameter; no `ChronoUnit` in the API.
  Why: "likely to cause timestamp granularity bugs."
  Example: `PR 9008 Types.java` — "I prefer not exposing ChronoUnit from the Iceberg API."


- **Expressions: 2-valued logic; NaN explicit via `IS NaN`** (~44). Check: evaluators ignore SQL 3-valued logic; no parsing of exception messages.
  Why: "Iceberg expressions implement normal logic and ignore 3-value logic."
  Example: `PR 16652 expressions-spec.md` — "NaN handling should always be explicit using `IS NaN`, just like `IS NULL`."


- **Projections and metrics evaluators: inclusive must match whenever the original might; strict only when it must** (~43). Check: inclusive projection returns null with no guarantee (`NOT_STARTS_WITH`); `containsNull` is the source of truth; unknown `containsNaN` assumes NaN; literal conversions cached.
  Why: "The definition of an inclusive projection is that the projected predicate must match if the original predicate would match."
  Example: `PR 2062 ProjectionUtil.java` — "That's violated here."


- **Aggregates and metrics: single-pass stats; null vs missing stats; NOOP counter returns no result** (~56). Check: `hasValue(DataFile)` before evaluation; `AggregateEvaluator` holds the mutable state; aggregate expressions stay immutable; `LongAdder` for counters.
  Why: "Aggregate expressions can't be mutable. The `AggregateEvaluator` is the mutable state."
  Example: `PR 6622 BoundAggregate.java` — "this needs to distinguish between a `null` value and a missing value."


- **View API: one builder; a replaced version carries nothing over; no purge flag** (~40). Check: `buildView(...)` with `withQuery`; default catalog and namespace on the version; dialect only in the SQL representation.
  Why: "I don't think that we want an API that carries over _anything_ from the last version."
  Example: `PR 4925 ViewCatalog.java` — "I don't think there should be a purge option."


### Signature phrasing
- "Nit:" / "Minor:" / "Style:"
- "Can you ..." / "Could you ..."
- "Why ...?" / "I'd prefer ..."
- "I don't think that ..."
- "What about ...?" / "How about ...?"
