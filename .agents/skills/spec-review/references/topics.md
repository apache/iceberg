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

# Topic rules (table, view, UDF, expressions, Puffin, index specs)

rdblue's topic-specific rules. Apply the ones that match what the diff touches.

## 16. Types, serialization, promotion
- [SPEC-16.1] **Single-value JSON is strict and lossless.** Examples and patterns must be valid values:
  - `timestamptz` requires a zone offset.
  - Timestamps use microsecond precision (nanoseconds for `_ns`).
  - Time is `HH:MM:SS.ffffff` with exactly 6 fractional digits and no brackets.
  - Decimals are exact strings padded to scale (`"34.00"` for `decimal(9,2)`).
  - Binary and fixed are hex, using Appendix D wording.
  - Structs are ordered lists keyed by field ID.
  - Maps are key/value pair arrays, because string keys fail for non-string types.
  - No JSON inside JSON.
- [SPEC-16.2] **Type strings** used outside JSON must be fully defined: no spaces, `decimal(9,2)`, no unbound type parameters. Otherwise use the JSON type representation.
- [SPEC-16.3] **Type promotion must not change partition-transform output** (for example bucket results) or make bound bytes ambiguous (long milliseconds vs `timestamptz` microseconds). Specify overflow behavior: fail, not null.
- [SPEC-16.4] **`variant` is neither a primitive type nor a nested type.** Define no implicit casts or promotions beyond the type table. Engines own casting.
- [SPEC-16.5] **Nanosecond timestamps** are a distinct type, not a unit parameter.
- [SPEC-16.6] **Geo:** pass CRS through unchanged, normalize the default (`OGC:CRS84`) to null, and never require parsing it as PROJJSON. Exclude geo from `bucket` ("Any except […]") because geo has no clear equality.

## 17. Stats, bounds, metrics
- [SPEC-17.1] **Bounds must contain every value**, including geometry edge points, or they can't be used for filtering. Bounds exclude null and NaN, which are counted separately. The length of a value shows its dimensions (16/24/32 bytes); don't pad with NaN.
- [SPEC-17.2] **Specify encodings**: endianness (little-endian by default, so big-endian needs a reason) and IEEE 754.
- [SPEC-17.3] **Order stats fields by usefulness**: lower, upper, `tight_bounds`, counts, then type-specific stats.
- [SPEC-17.4] **Reserve ID ranges one way** ("IDs in metadata files between 10,000 (inclusive) and 200,000,000 (exclusive) are reserved for column stats structs"), and don't impose new limits on table field IDs. Write formulas with the constants filled in (`10,000 + 200 * field-id`).
- [SPEC-17.5] **Null means "not collected" or unknown**, so readers check `containsKey`, not `value != null`. Use null rather than `-1`. *(aokolnychyi, stevenzwu, szehon-ho agree)*
- [SPEC-17.6] **Stats are informational, but the spec states what makes them reliable**: accurate counts, and exactly one row per unique partition tuple. Keep one stats file per snapshot, merged rather than accumulated. Don't mandate file names. Use `blob-metadata`.
- [SPEC-17.7] **`distinct_counts`** are produced from the values in the file, not merged (sketches are fine).
- [SPEC-17.8] **Add no stats field without an immediate consumer.** "We can always add it later."

## 18. Defaults
- [SPEC-18.1] **`initial-default`** is set only when the field is added, is projected for files that lack the field, and is immutable. **`write-default`** can change and is written when the writer gets no value; if neither applies, the writer must fail. Keep both names.
- [SPEC-18.2] **Writers write all columns**, even ones with defaults. Readers handle missing columns.
- [SPEC-18.3] **A required field needs a default when added.** An optional field has an implicit null initial default.
- [SPEC-18.4] **Name mapping is applied before defaults.** For struct defaults, enumerate the cases: null, or a non-null struct with no field values, with each field "set" from its own default.
- [SPEC-18.5] **List elements and map values get no defaults**, only whole fields do.

## 19. Snapshots, refs, row lineage, inheritance
- [SPEC-19.1] **`main` is always the current branch.** If `refs` is present it contains `main`, which never expires, and `current-snapshot-id` equals main's snapshot ID. `type` is a string (`tag` or `branch`), not an enum. Retention fields apply to branches only and default to table properties.
- [SPEC-19.2] **Metadata files only roll forward.** Rollback updates a pointer to a tracked version. Never point at an old metadata file.
- [SPEC-19.3] **For lineage and inheritance (sequence numbers, timestamps, row IDs), document each link**: manifest list, then manifest, then data file. State "only when" conditions as invariants.
- [SPEC-19.4] **A modified row keeps its `_row_id`.** ("copied" implies unmodified.) Row lineage can't be disabled once enabled. Always write `first-row-id`. Name lineage fields in the past tense (`_last_updated_sequence_number`).
- [SPEC-19.5] **Column files:** a field is read from the file whose `field_ids` lists it, otherwise from its parent's file, otherwise from the base file. A field ID appears in at most one column file, and disagreeing about whether a struct is null is invalid.
- [SPEC-19.6] **Snapshot uniqueness:** at most one `ADDED` or `EXISTING` entry per file in a snapshot.

## 20. Deletes, DVs, Puffin
- [SPEC-20.1] **DVs stay Delta-compatible** (length, CRC, big-endian layout), with at most one DV per data file. `content` stays `1: POSITION DELETES`. Present row-level delete support as a per-version list (v4 co-located DVs, v3, v2, v1 none).
- [SPEC-20.2] **Blob metadata holds only what's known at write time** (no sequence numbers). Give the total footer size, and the compressed length for each blob type.
- [SPEC-20.3] **Add no equality-delete rules that would force rescans at commit time.**
- [SPEC-20.4] **Keep key metadata opaque.**

## 21. Locations and paths
- [SPEC-21.1] **Absolute means the location starts with a URI scheme** (RFC 3986, `s3:`). Relativize only when the table location is immediately followed by the separator, to avoid ambiguity between prefixes like `s3://bucket/db/tab` and `…/table`. `.` and `..` have no special meaning, and nothing is normalized.
- [SPEC-21.2] **Don't claim old requirements that weren't true.** Relativization is "should" for new versions because older versions don't do it. Filenames belong in implementation notes, not requirements.

## 22. Expressions
- [SPEC-22.1] **Two-valued logic.** NaN is handled like null, with explicit `IS NaN` and `IS NOT NaN`. Comparing incomparable types fails rather than returning `false` (which breaks negation). State null-safe comparison once.
- [SPEC-22.2] **Inclusive projections must match whenever the original may match**, and strict projections only when it must match. Unknown transforms are ignored.

## 23. Views
- [SPEC-23.1] **`dialect` exists only on the SQL representation.** Represent `representations` as a list of unions, with one section per representation type.
- [SPEC-23.2] **Don't make broad statements** such as "when metadata is replaced, properties carry over". `REPLACE VIEW` is SQL-level behavior. A replaced version carries nothing over.
- [SPEC-23.3] **`default-catalog` and `default-namespace`** say which catalog and namespace to use when references omit them. When `default-catalog` is null, use the catalog that stores the view.
- [SPEC-23.4] **The `version-log` timestamp is when a version became current**, not when it was created. `sql` is a SELECT, not the full CREATE. Put the SQL example in a note.
- [SPEC-23.5] **Don't impose requirements on the metastore** (owner, create time, …). "Views and tables occupy the same namespace" is a catalog choice.

## 24. UDFs
- [SPEC-24.1] **Follow the view-spec structure**: `type`, then type-specific fields, with one SQL representation per dialect.
- [SPEC-24.2] **Selecting a definition is up to engines**, which may apply their own casting rules. The spec only gives "should" guidance. Parameter names must match across versions and representations.
- [SPEC-24.3] **Compare parsed or canonicalized types**, never raw type strings. *(szehon-ho)*

## 25. Index spec
- [SPEC-25.1] **Open with what an index is**: "An index is a secondary store of data from a table that is structured to accelerate specific access patterns."
- [SPEC-25.2] **Use kebab-case enum values** (`scalar`) and "version" rather than "index snapshot".
- [SPEC-25.3] **Data-file locations stay relative when the table's are.** The index spec doesn't modify the table spec.
- [SPEC-25.4] **Separate goals from design**, and include no "future" section.
