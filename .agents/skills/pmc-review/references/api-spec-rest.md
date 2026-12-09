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

## 4. API, table spec, and REST spec

### Consensus rules (3+ PMC members)

- [PMC-4.1] **Spec text states requirements once: no rationale, future plans, implementer how-to, Java pseudo-code, or engine behavior** — members: rdblue, amogh-jahagirdar, danielcweeks, RussellSpitzer, stevenzwu, pvary, szehon-ho — check: in `format/spec.md`, `expressions-spec.md`, `view-spec.md`, and index specs, delete "future" sections, restated formulas, and "what it is not" clauses; link to the defining section; specify states and invariants, not procedures.
  Why: "I'm generally in favor of trying to keep the spec as sparse as possible." — RussellSpitzer

- [PMC-4.2] **RFC 2119 keywords are deliberate: MUST only where behavior cannot vary, SHOULD where a peer may reject, omittable means optional** — members: rdblue, amogh-jahagirdar, danielcweeks, singhpk234, nastra, stevenzwu, szehon-ho — check: no "must" on an omittable field (bounds are optional); no MUST a released client cannot meet.
  Why: "I think we can't say must because we don't know if the engine wants to project it or not ? so its a MAY and not a MUST" — singhpk234

- [PMC-4.3] **Scope v3/v4 rules to their version; state a version once where the feature is defined; leave v1–v3 wording alone** — members: rdblue, amogh-jahagirdar, danielcweeks, stevenzwu, nastra — check: `v4+` at the definition only, "valid from" columns; no v4 fields in v1–v3 REST or API objects.
  Why: "We don't want to go back and define things that weren't defined for prior versions since it could introduce additional requirements on older versions." — danielcweeks

- [PMC-4.4] **Format and REST wire changes stay readable by released readers and clients** — members: rdblue, singhpk234, nastra, RussellSpitzer, szehon-ho, danielcweeks — check: fields old readers need stay required; unknown enum and type values are accepted; no retroactive rewrite of old snapshots or field IDs; incompatible REST semantics use a versioned endpoint (`loadTable` v2); ask "Won't this break backwards compatibility?" for renamed JSON fields.
  Why: "I don't think it is safe to make this optional... older readers may fail." — rdblue

- [PMC-4.5] **Spec, REST, and public-API changes land in their own PR; normative spec changes need a dev-list VOTE** — members: nastra, danielcweeks, szehon-ho, RussellSpitzer, singhpk234, amogh-jahagirdar, rdblue — check: `format/spec.md` and `open-api/` edits are not bundled with implementation; grammar-only fixes are exempt (szehon-ho).
  Why: "adding changes to the Spec now requires a VOTE on the Dev mailing list" — nastra

- [PMC-4.6] **REST status codes: 409 for conflicts and already-exists, 404 only for a missing path resource, 422 for semantically invalid input, 5xx on commit is unknown state** — members: rdblue, nastra, danielcweeks, amogh-jahagirdar, RussellSpitzer, singhpk234 — check: 409 maps to `CommitFailedException`; 5xx on commit maps to `CommitStateUnknownException` (no file deletion, no blind retry); 406 for unsupported operations; 204 and DELETE 202 have no body.
  Why: "409 is going to be interpreted by the client as a commit conflict, which will throw `CommitFailedException`." — rdblue

- [PMC-4.7] **One term per concept, defined once, reusing spec vocabulary** — members: rdblue, amogh-jahagirdar, stevenzwu, szehon-ho, danielcweeks, RussellSpitzer — check: "location" not "path", treated as an opaque string (no `java.net.URI` parsing); `tight-bounds` not `exact-bounds`; "optional" not "nullable"; kebab-case property and enum values.
  Why: "I think we have been moving away from 'path' and using 'location' more." — rdblue

- [PMC-4.8] **Public and `api/` types avoid third-party, engine, and functional types** — members: rdblue, aokolnychyi, RussellSpitzer, danielcweeks, szehon-ho — check: no Guava, Jackson, JTS/`Geography`, Hadoop, Scala, `java.time`/`ChronoUnit`, `Stream`, or `Optional` in signatures; no `Function`/`BiFunction` parameters or `Map<String,Object>` bags (use a named context object such as `LoadContext`).
  Why: "I would rather not expose Java's time library in Iceberg's API." — rdblue

- [PMC-4.9] **Absent, null, and empty are distinct states** — members: rdblue, aokolnychyi, stevenzwu, szehon-ho — check: spec says null means unknown and 0 means absent for counts; REST "absent key means unsupported, explicit null means end of results"; `containsKey` for untracked stats.
  Why: "In my view, null means unknown and 0 means absent." — aokolnychyi

- [PMC-4.10] **REST enums and extensible values stay open for newer peers** — members: rdblue, nastra, amogh-jahagirdar, stevenzwu — check: kebab-case enum strings; extensible sets are string lists or carry an `UNKNOWN` value; closed enums only for stable finite sets (`FileFormat`, `SortDirection`, `NullOrder`); capabilities are route groups, not authorization requirements.
  Why: "I think this should have an `UNKNOWN` for forward/backward compatibility. Imagine a client/server that use different Iceberg versions" — nastra

- [PMC-4.11] **Security-relevant REST features fail closed** — members: singhpk234, stevenzwu, danielcweeks — check: a reader that does not understand a read restriction fails the query; a missing delegation header has a defined meaning rather than an empty default.
  Why: "refuse the query and return an error to the caller — never fail-open or fail-silent" — stevenzwu

- [PMC-4.12] **Parsers are `XxxParser.toJson`/`fromJson` only: no Jackson, kebab-case keys, optional fields written only when present, unknown and omitted optionals tolerated on read** — members: rdblue, nastra, amogh-jahagirdar — check: `JsonUtil.getStringOrNull`-style helpers; new REST types registered in `RESTSerializers`; round-trip and missing-field cases in `TestXxxParser`.
  Why: "Because Iceberg is a library, we can't use annotations... users are in control of the final classpath." — rdblue

- [PMC-4.13] **REST server owns defaults and policy; clients do not police server behavior** — members: rdblue, danielcweeks, nastra — check: the spec does not fix batch sizes, refresh endpoints, cleanup policy, or key formats.
  Why: "Servers may reject a request for any number of reasons and I don't think the spec should try an force behavior here." — danielcweeks

- [PMC-4.14] **Validate REST request and response objects at construction or `build()`, not when parsed or sent** — members: nastra, amogh-jahagirdar, danielcweeks — check: required fields checked with `Preconditions.checkArgument` in constructors; conditional requirements (`planStatus` Submitted requires `planId`) checked in the builder.
  Why: "We should detect an invalid request when it's constructed and not when it was already sent over the wire" — nastra

- [PMC-4.15] **Tracking and manifest spec names the exact field, its root or leaf scope, and whether a value is null, inherited, or assigned** — members: rdblue, amogh-jahagirdar, stevenzwu, RussellSpitzer — check: `snapshot_id` vs `modified_snapshot_id`; `record_count` counts entries; `writer_format_version` is a plain int; sequence-number inheritance only for ADDED (and MODIFIED column updates).
  Why: "'must equal' makes me think that this is going to be validated." — rdblue

- [PMC-4.16] **Spec prose is impersonal and sentence case; table rows are not reflowed** — members: rdblue, RussellSpitzer, stevenzwu, szehon-ho, danielcweeks — check: no "we", "you", "I", or contractions in spec text; no headings inside tables; diffs do not re-align untouched rows.
  Why: "We are trying to refrain from using pronouns in the documentation" — RussellSpitzer

- [PMC-4.17] **OpenAPI hygiene: share parameters and schemas via `$ref`, kebab-case keys, one definition per enum, examples that match the schema** — members: rdblue, nastra, danielcweeks, stevenzwu — check: paging parameters defined once in the common area; `plan-id` not `id`; `422` not `400` for an unsupported format version; `DELETE` returns `202` with no body.
  Why: "define the `pageToken` and `pageSize` parameter in the common area and then just reference that" — danielcweeks

### Specialist rules (1–2 members, correctness-critical or emphatic)

- [PMC-4.18] **Variant is a `Type` only, not a primitive or nested type; check it with `Type.isVariantType()`** — rdblue, danielcweeks — check: `MISSING` is a concrete `VariantValue`, not null.
  Why: "I don't think that variant should be either a primitive type or a nested type." — rdblue

- [PMC-4.19] **Materialized-view spec allows any valid consumer behavior; MV lineage lives on the snapshot** — stevenzwu, szehon-ho — check: `view-spec.md` does not restrict consumers to evaluating the view query.
  Why: "this wording restricts the consumer behavior to `evaluate the view query`." — stevenzwu

- [PMC-4.20] **Vended credentials are catalog-scoped, carry an expiry, and are not standardized per storage; credential providers and HTTP clients are reused, not rebuilt per refresh** — danielcweeks, nastra, singhpk234 — check: `storage-credentials` carries only `prefix` and `config`; the credential provider belongs on the FileIO; no scan FileIO before `planFiles()` returns credentials.
  Why: "very dangerous from a security posture to expose unbounded credentials." — danielcweeks

- [PMC-4.21] **`HTTPClient` never defaults to an empty auth session** — danielcweeks — check: `AuthSession.EMPTY` is not a default; requests without an explicit session fail.
  Why: "defaulting to empty opens up a risk that requests will be made without an explicit session." — danielcweeks
