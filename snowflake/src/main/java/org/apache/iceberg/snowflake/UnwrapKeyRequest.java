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
package org.apache.iceberg.snowflake;

import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.rest.RESTRequest;

/** Body of {@code POST /v1/{prefix}/encryption/unwrapKey}. See {@link WrapKeyRequest}. */
class UnwrapKeyRequest implements RESTRequest {

  private String wrappingKeyId;
  private String wrappedKeyBytes;

  UnwrapKeyRequest() {}

  UnwrapKeyRequest(String wrappingKeyId, String wrappedKeyBytes) {
    this.wrappingKeyId = wrappingKeyId;
    this.wrappedKeyBytes = wrappedKeyBytes;
  }

  @Override
  public void validate() {
    Preconditions.checkArgument(wrappingKeyId != null, "Invalid wrapping key id: null");
    Preconditions.checkArgument(wrappedKeyBytes != null, "Invalid wrapped key bytes: null");
  }
}
