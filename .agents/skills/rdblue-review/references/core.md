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

## Core implementation
### Rules
- **Be strict on write, permissive on read.** (~64) Spec-validity checks run on write, not when reading metadata. Reuse existing field IDs for the same concept. A null partition spec ID means unpartitioned; check `spec.isUnpartitioned()`, never default to 0.
  Why: "Files written by Iceberg must always conform to the Iceberg spec."
  Example: `PR 1373 TableMetadataParser.java` — "add a check here that the table is v1. That way, we fail to read a table and force recovery if a v2 table doesn't have an order list."

- **Expiration and cleanup never skip work silently.** Expiration throws when manifests can't be read rather than skipping deletes.

- **v4 tracked-file code keeps tracking state explicit.** (~74) Tracking info is never null; sub-structs are typed classes; adapters only convert interfaces; filter before mutating rows; unknown stats are `null` behind `hasX()` accessors; project `MetadataColumns.ROW_POSITION`; reuse wrapper and array instances.
  Why: "I'd like to keep inheritance as simple as possible."
  Example: `PR 16958 V4ManifestReader.java` — "I think the default should be to return only live files."

- **Encryption managers stay stateless and streams stay authenticated.** (~52) No decrypted keys held by managers, files, or parsers; add a `FileIO` method instead of `instanceof` checks or casts; zero-length streams must be authenticated ("an attacker can replace a file with a 0-length stream to effectively delete data while bypassing authentication checks").
  Why: "The `EncryptionManager` should work with any version of the table and should not have mutable state based on the `TableMetadata` or `Snapshot`."

- **REST and catalog contracts stay thin and explicit.** (~45) Plan and fetch endpoints are required, with no per-endpoint fallback; `dropNamespace` returns true only if something was dropped; REST property names drop the redundant `rest-` prefix; property updates merge rather than overwrite, so they can be retried (`PR 3561 REST spec` — "Merging properties can be retried, but overwriting could easily drop properties that were added concurrently.").
  Why: "We don't want new REST catalog features that require gracefully falling back for every single endpoint. That's needless complexity."
  Example: `PR 15595 RESTTableScan.java` — "I think it should be required and planning should fail if task fetching is not supported."

- **Single-value JSON is lossless** (legacy). `timestamptz` carries an offset, decimals are strings, defaults are keyed by field ID; `SingleValueParser` round-trips.
  Why: "The single-value JSON serialization should be lossless."

- **Metadata operations stay out of `TableMetadata`.** Add no new operation methods to `TableMetadata`.

- **Scan planning prefers `ParallelIterable` over raw `Tasks`.**

- **REST updates that send changes use `POST`; `PUT` is only for full-state replacement** (legacy). Delta endpoints take `MetadataUpdate` lists, not complete-state bodies.
  Why: "Since we are sending changes and not the complete state, `POST` is better."

- **No static thread pools in core.**
