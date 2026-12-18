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

The Apache Iceberg community is pleased to announce the 0.5.0 release of Apache [Iceberg C++](https://github.com/apache/iceberg-cpp). This release includes [more than 200 changes](https://github.com/apache/iceberg-cpp/compare/v0.4.0...v0.5.0) and welcomes 15 first-time contributors.

`iceberg-cpp` is a native implementation of the Apache Iceberg table format for reading, writing, and managing Iceberg tables in C++ applications.

<!-- more -->

## Release Highlights

### Parquet Reads and Scan Performance

- Large Parquet files can be [split into scan tasks](https://github.com/apache/iceberg-cpp/pull/1113) and [read in parallel](https://github.com/apache/iceberg-cpp/pull/1167) through the Arrow reader.
- Parquet scans can skip row groups using [column statistics](https://github.com/apache/iceberg-cpp/pull/956), [dictionaries](https://github.com/apache/iceberg-cpp/pull/1112), and [Bloom filters](https://github.com/apache/iceberg-cpp/pull/1114).
- [Name mapping](https://github.com/apache/iceberg-cpp/pull/1044) lets readers resolve columns in Parquet files written without Iceberg field IDs.

### Table Maintenance APIs

- [Rewrite manifests](https://github.com/apache/iceberg-cpp/pull/774) without rewriting table data files.
- [Cherry-pick a snapshot](https://github.com/apache/iceberg-cpp/pull/926) through the snapshot management API.

### Metadata Tables

- The new [`manifests` table](https://github.com/apache/iceberg-cpp/pull/1121) exposes manifest metadata, and the new [`refs` table](https://github.com/apache/iceberg-cpp/pull/1007) exposes snapshot references such as branches and tags.
- [Column selection](https://github.com/apache/iceberg-cpp/pull/1008) lets callers request only the columns they need from a metadata table.

### REST Catalogs and FileIO

- REST clients can [request fresh storage credentials](https://github.com/apache/iceberg-cpp/pull/899), and FileIO can [refresh vended credentials by storage prefix](https://github.com/apache/iceberg-cpp/pull/892).
- A [byte-budgeted cache for immutable file content](https://github.com/apache/iceberg-cpp/pull/1174) provides a reusable building block for clients that repeatedly read the same files.

### Iceberg v3 Write Defaults

- The [data writer applies column write defaults](https://github.com/apache/iceberg-cpp/pull/942) when the input omits those columns.

### Build Changes

- Applications can [consume the public headers in C++20 compatibility mode](https://github.com/apache/iceberg-cpp/pull/936); the library build still requires C++23.
- The release [updates Arrow to 26.0.1 and zstd to 1.6.0](https://github.com/apache/iceberg-cpp/pull/1232). Builds that use system Arrow and Parquet require at least 26.0.1; S3-enabled builds also use [the Arrow S3 module](https://github.com/apache/iceberg-cpp/pull/1233).

## Downloads

Download the [0.5.0 source release](https://www.apache.org/dyn/closer.lua/iceberg/apache-iceberg-cpp-0.5.0/apache-iceberg-cpp-0.5.0.tar.gz?action=download), with its [signature](https://downloads.apache.org/iceberg/apache-iceberg-cpp-0.5.0/apache-iceberg-cpp-0.5.0.tar.gz.asc) and [SHA-512 checksum](https://downloads.apache.org/iceberg/apache-iceberg-cpp-0.5.0/apache-iceberg-cpp-0.5.0.tar.gz.sha512). See the [full release notes](https://github.com/apache/iceberg-cpp/releases/tag/v0.5.0) for the complete list of changes.

## Contributors

The following shortlog lists commit authors between the 0.4.0 and 0.5.0 tags, excluding bot accounts:

```
$ git shortlog --perl-regexp --author='^((?!\[bot\]).)*
    24  Gang Wu
    18  Junwang Zhao
    14  kamcheungting-db
    11  Sreesh Maheshwar
    10  Guotao Yu
     9  wzhuo
     7  Xinli Shang
     7  YangJie
     6  Deepak N
     6  Hyeonho Kim
     6  lishuxu
     5  YinZheng-Sun
     4  Haoxiang Meng
     4  Jiajia Li
     4  Xiening Dai
     4  advancedxy
     3  Saurabh
     2  rohanjain101
     1  Ankit Sharma
     1  Byeonggyu Park
     1  FenjuFu
     1  Matthias Vallentin
     1  Minh Vu
     1  Nihal Jain
     1  Nikita Glebskii
     1  Ping Liu
     1  Raúl Cumplido
     1  Sandeep Gottimukkala
     1  Vamsi-2581
     1  Xin Huang
     1  Zehua Zou
     1  aryan9948
     1  liuxiaoyu
```

Welcome to our first-time contributors: @aryan9948, @rohanjain101, @PingLiuPing, @advancedxy, @YinZheng-Sun, @ggyuchive, @NihalJain, @mavam, @fairytale0828, @dino-saurabh, @Vamsi-2581, @ankitflow001, @Femistoclus, @FenjuFu, and @deepaknettem.

Thank you to everyone who contributed to the release and helped verify it!

## Looking Ahead

The community is tracking [Iceberg v4 support](https://github.com/apache/iceberg-cpp/issues/1107) separately. Iceberg C++ 0.5.0 does not enable v4 tables.

## Getting Involved

File issues and contribute on [GitHub](https://github.com/apache/iceberg-cpp/issues), or join the discussion on the [Iceberg dev mailing list](https://iceberg.apache.org/community/#mailing-lists).
 -sn v0.4.0..v0.5.0
    31  Manu Zhang
    24  Gang Wu
    18  Junwang Zhao
    14  kamcheungting-db
    11  Sreesh Maheshwar
    10  Guotao Yu
     9  wzhuo
     7  Xinli Shang
     7  YangJie
     6  Deepak N
     6  Hyeonho Kim
     6  lishuxu
     5  YinZheng-Sun
     4  Haoxiang Meng
     4  Jiajia Li
     4  Xiening Dai
     4  advancedxy
     3  Saurabh
     2  rohanjain101
     1  Ankit Sharma
     1  Byeonggyu Park
     1  FenjuFu
     1  Matthias Vallentin
     1  Minh Vu
     1  Nihal Jain
     1  Nikita Glebskii
     1  Ping Liu
     1  Raúl Cumplido
     1  Sandeep Gottimukkala
     1  Vamsi-2581
     1  Xin Huang
     1  Zehua Zou
     1  aryan9948
     1  liuxiaoyu
```

Welcome to our first-time contributors: @aryan9948, @rohanjain101, @PingLiuPing, @advancedxy, @YinZheng-Sun, @ggyuchive, @NihalJain, @mavam, @fairytale0828, @dino-saurabh, @Vamsi-2581, @ankitflow001, @Femistoclus, @FenjuFu, and @deepaknettem.

Thank you to everyone who contributed to the release and helped verify it!

## Looking Ahead

The community is tracking [Iceberg v4 support](https://github.com/apache/iceberg-cpp/issues/1107) separately. Iceberg C++ 0.5.0 does not enable v4 tables.

## Getting Involved

File issues and contribute on [GitHub](https://github.com/apache/iceberg-cpp/issues), or join the discussion on the [Iceberg dev mailing list](https://iceberg.apache.org/community/#mailing-lists).
