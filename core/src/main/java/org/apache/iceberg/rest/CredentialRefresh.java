/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.iceberg.rest;

import java.util.Map;
import org.apache.iceberg.BaseMetadataTable;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.Table;
import org.apache.iceberg.rest.responses.LoadCredentialsResponse;

/** Fetches vended storage credentials for an existing catalog scope. */
public interface CredentialRefresh extends AutoCloseable {
  String IMPL = "credential-refresh-impl";
  String STORAGE_PREFIX = "credential-refresh-storage-prefix";

  LoadCredentialsResponse fetch();

  @Override
  default void close() {}

  static CredentialRefresh forTable(Table table, String endpoint, Map<String, String> queryParams) {
    Table base = table instanceof BaseMetadataTable metadata ? metadata.table() : table;
    if (base instanceof HasTableOperations operations
        && operations.operations() instanceof RESTTableOperations rest) {
      return () -> rest.loadStorageCredentials(endpoint, queryParams);
    }

    throw new IllegalArgumentException("Driver credential refresh requires an Iceberg REST table");
  }
}
