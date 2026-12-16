---
title: "FileIO"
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

# Iceberg FileIO

## Overview

Iceberg comes with a flexible abstraction around reading and writing data and metadata files. The FileIO interface allows the Iceberg library to communicate with the underlying storage layer. FileIO is used for all metadata operations during the job planning and commit stages.

## Iceberg Files

The metadata for an Iceberg table tracks the absolute path for data files which allows greater abstraction over the physical layout. Additionally, changes to table state are performed by writing new metadata files and never involve renaming files. This allows a much smaller set of requirements for file operations. The essential functionality for a FileIO implementation is that it can read files, write files, and seek to any position within a stream.

## Usage in Processing Engines

The responsibility of reading and writing data files lies with the processing engines and happens during task execution. However, after data files are written, processing engines use FileIO to write new Iceberg metadata files that capture the new state of the table.

Different FileIO implementations are used depending on the type of storage. Iceberg comes with a set of FileIO implementations for popular storage providers.

- Amazon S3
- Google Cloud Storage
- Object Service Storage (including https)
- Dell Enterprise Cloud Storage
- Hadoop (adapts any Hadoop FileSystem implementation)

## Google Cloud Storage

`GCSFileIO` supports the following catalog property for uploads:

| Property | Default | Description |
| --- | --- | --- |
| `gcs.write.generation-match-enabled` | `false` | Use generation preconditions to make uploads retryable under the Google client's default retry strategy. |

When enabled, `create()` requires that the object does not exist. `createOrOverwrite()` reads
the current object generation before opening the upload and requires that generation to remain
unchanged until the upload completes. For an absent object, it requires that no object has been
created in the meantime. The condition stays fixed across retries; a concurrent write can cause
the upload to fail with a precondition error instead of replacing that write.

Enabling this property adds a metadata request to each `createOrOverwrite()` call and requires
`storage.objects.get` permission, including for new objects. Metadata access failures fail the write;
there is no fallback to an unconditioned upload. The metadata request honors `gcs.user-project`
for requester-pays buckets. Retry limits and delays remain controlled by the Google client.

With the property disabled, uploads retain their existing behavior, including last-writer-wins
overwrites and the Google client's default retry eligibility. This property does not change deletions.
