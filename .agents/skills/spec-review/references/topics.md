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

## Types, serialization, promotion
- **Single-value JSON is strict and lossless.** Examples and patterns must be valid values:
  - `timestamptz` requires a zone offset.
  - Timestamps use microsecond precision (nanoseconds for `_ns`).
  - Time is `HH:MM:SS.ffffff` with exactly 6 fractional digits and no brackets.
  - Decimals are exact strings padded to scale (`"34.00"` for `decimal(9,2)`).
  - Binary and fixed are hex, using Appendix D wording.
  - Structs are ordered lists keyed by field ID.
  - Maps are key/value pair arrays, because string keys fail for non-string types.
  - No JSON inside JSON.
- **Type strings** used outside JSON must be fully defined: no spaces, `decimal(9,2)`, no unbound type parameters. Otherwise use the JSON type representation.
- **Type promotion must not change partition-transform output** (for example bucket results) or make bound bytes ambiguous (long milliseconds vs `timestamptz` microseconds). Specify overflow behavior: fail, not null.
- **`variant` is neither a primitive type nor a nested type.** Define no implicit casts or promotions beyond the type table. Engines own casting.
- **Nanosecond timestamps** are a distinct type, not a unit parameter.
- **Geo:** pass CRS through unchanged, normalize the default (`OGC:CRS84`) to null, and never require parsing it as PROJJSON. Exclude geo from `bucket` ("Any except […]") because geo has no clear equality.

## Stats, bounds, metrics
- **Bounds must contain every value**, including geometry edge points, or they can't be used for filtering. Bounds exclude null and NaN, which are counted separately. The length of a value shows its dimensions (16/24/32 bytes); don't pad with NaN.
- **Specify encodings**: endianness (little-endian by default, so big-endian needs a reason) and IEEE 754.
- **Order stats fields by usefulness**: lower, upper, `tight_bounds`, counts, then type-specific stats.
- **Reserve ID ranges one way** ("IDs in metadata files between 10,000 (inclusive) and 200,000,000 (exclusive) are reserved for column stats structs"), and don't impose new limits on table field IDs. Write formulas with the constants filled in (`10,000 + 200 * field-id`).
- **Null means "not collected" or unknown**, so readers check `containsKey`, not `value != null`. Use null rather than `-1`. *(aokolnychyi, stevenzwu, szehon-ho agree)*
- **Stats are informational, but the spec states what makes them reliable**: accurate counts, and exactly one row per unique partition tuple. Keep one stats file per snapshot, merged rather than accumulated. Don't mandate file names. Use `blob-metadata`.
- **`distinct_counts`** are produced from the values in the file, not merged (sketches are fine).
- **Add no stats field without an immediate consumer.** "We can always add it later."

## Defaults
- **`initial-default`** is set only when the field is added, is projected for files that lack the field, and is immutable. **`write-default`** can change and is written when the writer gets no value; if neither applies, the writer must fail. Keep both names.
- **Writers write all columns**, even ones with defaults. Readers handle missing columns.
- **A required field needs a default when added.** An optional field has an implicit null initial default.
- **Name mapping is applied before defaults.** For struct defaults, enumerate the cases: null, or a non-null struct with no field values, with each field "set" from its own default.
- **List elements and map values get no defaults**, only whole fields do.

## Snapshots, refs, row lineage, inheritance
- **`main` is always the current branch.** If `refs` is present it contains `main`, which never expires, and `current-snapshot-id` equals main's snapshot ID. `type` is a string (`tag` or `branch`), not an enum. Retention fields apply to branches only and default to table properties.
- **Metadata files only roll forward.** Rollback updates a pointer to a tracked version. Never point at an old metadata file.
- **For lineage and inheritance (sequence numbers, timestamps, row IDs), document each link**: manifest list, then manifest, then data file. State "only when" conditions as invariants.
- **A modified row keeps its `_row_id`.** ("copied" implies unmodified.) Row lineage can't be disabled once enabled. Always write `first-row-id`. Name lineage fields in the past tense (`_last_updated_sequence_number`).
- **Column files:** a field is read from the file whose `field_ids` lists it, otherwise from its parent's file, otherwise from the base file. A field ID appears in at most one column file, and disagreeing about whether a struct is null is invalid.
- **Snapshot uniqueness:** at most one `ADDED` or `EXISTING` entry per file in a snapshot.

## Deletes, DVs, Puffin
- **DVs stay Delta-compatible** (length, CRC, big-endian layout), with at most one DV per data file. `content` stays `1: POSITION DELETES`. Present row-level delete support as a per-version list (v4 co-located DVs, v3, v2, v1 none).
- **Blob metadata holds only what's known at write time** (no sequence numbers). Give the total footer size, and the compressed length for each blob type.
- **Add no equality-delete rules that would force rescans at commit time.**
- **Keep key metadata opaque.**

## Locations and paths
- **Absolute means the location starts with a URI scheme** (RFC 3986, `s3:`). Relativize only when the table location is immediately followed by the separator, to avoid ambiguity between prefixes like `s3://bucket/db/tab` and `…/table`. `.` and `..` have no special meaning, and nothing is normalized.
- **Don't claim old requirements that weren't true.** Relativization is "should" for new versions because older versions don't do it. Filenames belong in implementation notes, not requirements.

## Expressions
- **Two-valued logic.** NaN is handled like null, with explicit `IS NaN` and `IS NOT NaN`. Comparing incomparable types fails rather than returning `false` (which breaks negation). State null-safe comparison once.
- **Inclusive projections must match whenever the original may match**, and strict projections only when it must match. Unknown transforms are ignored.

## Views
- **`dialect` exists only on the SQL representation.** Represent `representations` as a list of unions, with one section per representation type.
- **Don't make broad statements** such as "when metadata is replaced, properties carry over". `REPLACE VIEW` is SQL-level behavior. A replaced version carries nothing over.
- **`default-catalog` and `default-namespace`** say which catalog and namespace to use when references omit them. When `default-catalog` is null, use the catalog that stores the view.
- **The `version-log` timestamp is when a version became current**, not when it was created. `sql` is a SELECT, not the full CREATE. Put the SQL example in a note.
- **Don't impose requirements on the metastore** (owner, create time, …). "Views and tables occupy the same namespace" is a catalog choice.

## UDFs
- **Follow the view-spec structure**: `type`, then type-specific fields, with one SQL representation per dialect.
- **Selecting a definition is up to engines**, which may apply their own casting rules. The spec only gives "should" guidance. Parameter names must match across versions and representations.
- **Compare parsed or canonicalized types**, never raw type strings. *(szehon-ho)*

## Index spec
- **Open with what an index is**: "An index is a secondary store of data from a table that is structured to accelerate specific access patterns."
- **Use kebab-case enum values** (`scalar`) and "version" rather than "index snapshot".
- **Data-file locations stay relative when the table's are.** The index spec doesn't modify the table spec.
- **Separate goals from design**, and include no "future" section.
