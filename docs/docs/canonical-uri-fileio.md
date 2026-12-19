---
title: "Canonical URI FileIO"
---
<!--
 - Licensed to the Apache Software Foundation (ASF) under one or more
 - contributor license agreements.  See the NOTICE file distributed with
 - this work for additional information regarding copyright ownership.
 - The ASF licenses this file to You under the Apache License, Version 2.0
 - (the "License"); you may not use this file except in compliance with
 - the License.  You may obtain a copy of the License at
 -
 -   http://www.apache.org/licenses/LICENSE-2.0
 -
 - Unless required by applicable law or agreed to in writing, software
 - distributed under the License is distributed on an "AS IS" BASIS,
 - WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 - See the License for the specific language governing permissions and
 - limitations under the License.
 -->

# CanonicalUriFileIO

`org.apache.iceberg.io.canonicaluri.CanonicalUriFileIO` is a custom FileIO implementation that keeps canonical locations in table metadata and translates them to physical storage URIs at runtime only when performing I/O through a configured delegate FileIO. Existing table metadata is not rewritten.
## Overview

In Iceberg spec v1 to v3, file locations stored in table metadata (including metadata JSON files, manifests, and manifest lists,
etc …) are fully qualified paths (i.e absolute protocol specific paths). These paths include the storage protocol used to access the files,
Iceberg spec v4 introduces support for relative paths in table metadata. However, absolute paths are still used in the catalog.

Consequently, when multiple compute engines access the same Iceberg table through different storage protocols, protocol-specific paths can create interoperability issues.

- **Canonical URI** — what Iceberg records and what callers see on `InputFile.location()` / `OutputFile.location()` after wrapping.
- **Physical URI** — what the **delegate** `FileIO` uses to open, write, list, or delete objects in storage.

Each **mapping rule** pairs a canonical prefix with a physical prefix. For a matching location, the suffix after the canonical prefix is appended to the physical prefix.

## When to use

Use canonical URI mapping when all of the following apply:

- Table metadata and table **location** should remain in a **logical** namespace (canonical prefixes you control).
- Runtime I/O must target **different** URIs (another scheme, mount, bucket layout, etc...).
- You can express the mapping as one or more **non-overlapping** prefix rules.

## Setup checklist

1. Set **`io-impl`** to `org.apache.iceberg.io.canonicaluri.CanonicalUriFileIO`.
2. Set `pathalias.enabled` to `true` (default) to enable mapping. canonical uri to physical uri mapping.
3. Configure at least one rule: `pathalias.rule.<n>.canonical` and `pathalias.rule.<n>.physical` (required when `pathalias.enabled` is `true`).
4. Set **`pathalias.delegate.impl`** to a `FileIO` that implements `org.apache.iceberg.io.DelegateFileIO` (default: `org.apache.iceberg.io.ResolvingFileIO`).
5. Configure the delegate as you would for direct storage access (S3 keys, Hadoop conf, and so on). **All** properties including `pathalias.*` are passed through to the delegate.
Initialize the wrapper once per catalog `FileIO` instance, mapping rules are fixed after `initialize`.
6. Set **`pathalias.unmatched`** to `fail` so that any location outside the configured rules is rejected instead of being passed to the delegate unchanged. The default is `passthrough`. With `fail`, make sure every location the table uses is covered by a rule.
7. Set **`pathalias.write-mode`** to `strict` Writes and deletes whose location falls under a rule's physical prefix are rejected. `strict` is the default and the only supported value.

## Properties
### General properties :

| Property | Default | Description                                                                                                                              |
|----------|---------|------------------------------------------------------------------------------------------------------------------------------------------|
| pathalias.rule.<n\>.canonical | (required) | Canonical prefix for rule `n`. Absolute URI.                                                                                             |
| pathalias.rule.<n\>.physical | (required) | Physical prefix for rule `n`. Absolute URI.                                                                                              |
| pathalias.rule.<n\>.id | `n` | Rule id in logs and error messages.                                                                                                      |
| pathalias.delegate.impl | org.apache.iceberg.io.ResolvingFileIO | Delegate `FileIO` class, must implement `DelegateFileIO`.                                                                                |
| pathalias.unmatched | passthrough | If no rule matches: `passthrough` leaves the location unchanged, `fail` throws.                                                          |
| pathalias.enabled | true | If `false`, all locations go to the delegate unchanged (rules not required).                                                             |
| pathalias.metrics.enabled | true | Enables in-memory operation counters, readable through CanonicalUriFileIO.metrics(). Counters are not sent to metrics reporters or logs. |
| pathalias.debug.log-physical-paths | false | If `true`, debug logs may include physical URIs after mapping.                                                                           |

At least one complete rule (`canonical` + `physical`) is required when `pathalias.enabled` is `true`.

### Table properties :

| Property | Default | Description |
|----------|---------|-------------|
| write.location-provider.impl | (engine default) | Set to `org.apache.iceberg.io.canonicaluri.CanonicalLocationProvider` to enforce canonical paths for new writes. |
| pathalias.location-provider.canonical-prefix | table location | Locations outside this canonical prefix are rejected when using `CanonicalLocationProvider`. |

`CanonicalLocationProvider` does not perform physical mapping, it only ensures generated paths stay in the canonical namespace, and the table location must sit inside the canonical prefix. Otherwise table creation fails.
Mapping at read/write time is still done by `CanonicalUriFileIO`.

### Fixed properties :

These properties are recognized at `initialize` but are **not** configurable beyond the values below.

| Property | Allowed value | Behavior                                                                    |
|----------|---------------|-----------------------------------------------------------------------------|
| pathalias.write-mode | `strict` only | The physical-alias check always applies. This property accepts only strict. |
| pathalias.read-failover | `false` only | Read failover is not implemented. `true` fails initialization.              |

**Rule layout not supported today:**

- **Nested or overlapping rules** — canonical prefixes must not overlap each other, physical prefixes must not overlap each other, no canonical prefix may overlap any rule's physical prefix. Multi-hop remap (parent rule then child rule) is rejected at configuration time.

## Mapping rules

- **Absolute URIs only** — hierarchical URIs such as `scheme://authority/path`. `file:` URIs may omit `//` (for example `file:/data/warehouse/`). Non-`file` schemes require an authority (for example an S3 bucket name). Query strings, fragments, backslashes, and `.` or `..` path segments are rejected. User info (`user@host`) is rejected, except for `abfs`, `abfss`, `wasb`, and `wasbs` locations, which may carry a container name before `@` (for example `abfss://container@account.dfs.core.windows.net/`). The container name must not contain `:` or `@`.
- **Non-overlapping prefixes** — each canonical location matches at most one rule, validation fails on duplicate or overlapping canonical or physical prefixes or cross-overlap between canonical and physical namespaces.
- **Trailing slash** — strongly recommended on rule prefixes that represent directories or bucket roots.

## Operation behavior

| Operation | Behavior                                                                                                                                               |
|-----------|--------------------------------------------------------------------------------------------------------------------------------------------------------|
| **Read** (`newInputFile`, streams) | Map canonical → physical for delegate I/O, expose canonical location on wrapped files.                                                                 |
| **Write** (`newOutputFile`) | Map canonical → physical, reject if the location matches a rule's **physical** prefix (strict physical-alias check).                                   |
| **Delete** (`deleteFile`, `deleteFiles`, `deletePrefix`) | Same mapping and strict rejection for write-side deletes.                                                                                              |
| **`listPrefix`** | Canonical prefix must end with `/` when `pathalias.enabled` is `true`, map prefix to physical, delegate lists, map each result path back to canonical. |
| **`deletePrefix`** | Same trailing `/` requirement and forward mapping as `listPrefix`.                                                                                     |

**Physical alias rejection (strict):** Operations that mutate or delete must use canonical locations. Passing a URI under a rule's physical prefix when a canonical path is expected results in `IllegalArgumentException` (physical alias not allowed).

**Prefix trailing slash:** When mapping is enabled, `listPrefix` and `deletePrefix` require the argument to end with `/`. This avoids object-store string-prefix ambiguities (for example a prefix such as bucket/data without the slash also matches bucket/data2/....).

**Kill switch:** `pathalias.enabled=false` disables all mapping, the wrapper forwards URIs unchanged to the delegate.
