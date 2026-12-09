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

## 3. Public API (`api/`) and expression/type code
Counts are approximate sums. PR numbers below ~6000 (inferred 2019-2021) may be dated. Spec-document rules (`format/*.md`, `open-api/`) live in the `spec-review` skill.
### Rules
- [BLUE-3.1] **Expressions: 2-valued logic; NaN explicit via `IS NaN`** (~44). Check: evaluators ignore SQL 3-valued logic; no parsing of exception messages.
  Why: "Iceberg expressions implement normal logic and ignore 3-value logic."
  Example: `PR 16652 expressions-spec.md` — "NaN handling should always be explicit using `IS NaN`, just like `IS NULL`."

- [BLUE-3.2] **Projections and metrics evaluators: inclusive must match whenever the original might; strict only when it must** (~43). Check: inclusive projection returns null with no guarantee (`NOT_STARTS_WITH`); `containsNull` is the source of truth; unknown stats, NaN, or nulls mean "might match", never a skipped file; unknown `containsNaN` assumes NaN; literal conversions cached.
  Why: "The definition of an inclusive projection is that the projected predicate must match if the original predicate would match."
  Example: `PR 2062 ProjectionUtil.java` — "That's violated here."

- [BLUE-3.3] **Aggregates and metrics: single-pass stats; null vs missing stats; NOOP counter returns no result** (~56). Check: `hasValue(DataFile)` before evaluation; `AggregateEvaluator` holds the mutable state; aggregate expressions stay immutable; `LongAdder` for counters.
  Why: "Aggregate expressions can't be mutable. The `AggregateEvaluator` is the mutable state."
  Example: `PR 6622 BoundAggregate.java` — "this needs to distinguish between a `null` value and a missing value."

- [BLUE-3.4] **Types: pass CRS through unchanged; no implicit casts** (~60). Check: default CRS (`OGC:CRS84`) normalized to null; `crs84()` not `get()`; invalid type strings like `long()` rejected; casts left to engines; literals typed exactly (`Literal<BoundingBox>`).
  Why: "Iceberg needs to be compatible with whatever casts or type conversions logic is correct at the engine level."

- [BLUE-3.5] **Nanosecond timestamps: convert in `DateTimeUtil`; keep micros where engines push down micros** (~38). Check: `nanosToMicros`-style helpers in `DateTimeUtil`; a distinct `TimestampNanoType` over a unit parameter.
  Why: "likely to cause timestamp granularity bugs."
  Example: `PR 9008 Types.java` — "I prefer not exposing ChronoUnit from the Iceberg API."

- [BLUE-3.6] **`initial-default` is set only at column creation; `write-default` changes freely** (legacy). Check: `initial-default` assigned only on the add-column path of `UpdateSchema`; no type promotion that changes bucket results.
  Why: "The initial default can only be set when the column is created."

- [BLUE-3.7] **View API: one builder; a replaced version carries nothing over; no purge flag** (~40). Check: `buildView(...)` with `withQuery`; default catalog and namespace on the version; dialect only in the SQL representation.
  Why: "I don't think that we want an API that carries over _anything_ from the last version."
  Example: `PR 4925 ViewCatalog.java` — "I don't think there should be a purge option."
