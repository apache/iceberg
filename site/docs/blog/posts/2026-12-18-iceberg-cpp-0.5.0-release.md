---
date: 2026-12-18
title: Apache Iceberg C++ 0.5.0 Release
slug: apache-iceberg-cpp-0.5.0-release
authors:
  - iceberg-pmc
categories:
  - release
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

Apache Iceberg C++ 0.5.0 is now available. Iceberg C++ is a native library for reading, writing, and managing Apache Iceberg tables in C++ applications.

<!-- more -->

## Release Highlights

- **Parquet read enhancements:** Split and parallel scans, row-group pruning, and name mapping for files without field IDs.
- **New maintenance APIs:** Rewrite manifests and cherry-pick snapshots.
- **Metadata table enhancements:** Inspect manifests and snapshot references with the new `manifests` and `refs` tables, and select the columns you need.
- **REST catalog enhancements:** Use server-side scan planning with catalogs that support it, and refresh catalog-provided storage credentials.
- **Iceberg v3 write defaults:** The data writer applies column write defaults when input omits those columns.

## Downloads

Download the [0.5.0 source release](https://www.apache.org/dyn/closer.lua/iceberg/apache-iceberg-cpp-0.5.0/apache-iceberg-cpp-0.5.0.tar.gz?action=download), with its [signature](https://downloads.apache.org/iceberg/apache-iceberg-cpp-0.5.0/apache-iceberg-cpp-0.5.0.tar.gz.asc) and [SHA-512 checksum](https://downloads.apache.org/iceberg/apache-iceberg-cpp-0.5.0/apache-iceberg-cpp-0.5.0.tar.gz.sha512). See the [full release notes](https://github.com/apache/iceberg-cpp/releases/tag/v0.5.0) for the complete list of changes and contributors.

Thank you to everyone who contributed to the release and helped verify it!
