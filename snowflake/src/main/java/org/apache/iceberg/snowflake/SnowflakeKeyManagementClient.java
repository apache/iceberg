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

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.util.Base64;
import java.util.Map;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.encryption.KeyManagementClient;
import org.apache.iceberg.io.CloseableGroup;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.relocated.com.google.common.base.Strings;
import org.apache.iceberg.rest.ErrorHandlers;
import org.apache.iceberg.rest.HTTPClient;
import org.apache.iceberg.rest.RESTClient;
import org.apache.iceberg.rest.RESTRequest;
import org.apache.iceberg.rest.RESTResponse;
import org.apache.iceberg.rest.RESTUtil;
import org.apache.iceberg.rest.auth.AuthConfig;
import org.apache.iceberg.rest.auth.AuthSession;
import org.apache.iceberg.rest.auth.OAuth2Manager;
import org.apache.iceberg.rest.auth.OAuth2Properties;
import org.apache.iceberg.util.ByteBuffers;
import org.apache.iceberg.util.PropertyUtil;
import org.apache.iceberg.util.SerializableMap;

/**
 * Uses Snowflake as the KMS for Iceberg client-side encryption, via the {@code /encryption/wrapKey}
 * and {@code /encryption/unwrapKey} endpoints on a Snowflake-backed REST catalog. Configure as a
 * catalog property:
 *
 * <pre>
 *   spark.sql.catalog.mycat.encryption.kms-type = snowflake
 *   # or, equivalently, name the class directly:
 *   spark.sql.catalog.mycat.encryption.kms-impl = org.apache.iceberg.snowflake.SnowflakeKeyManagementClient
 * </pre>
 *
 * <p>Authenticates with the catalog's own {@code token} or {@code credential}. The wrapping key ID
 * is forwarded to the service as given.
 *
 * <p>The endpoints are served under the catalog's {@code prefix} unless {@code
 * kms.client.snowflake.prefix} is set, which replaces it (an empty value means no prefix).
 */
public class SnowflakeKeyManagementClient implements KeyManagementClient {

  private static final String PREFIX_PROP = "prefix";
  static final String KMS_PREFIX_PROP = "kms.client.snowflake.prefix";

  private Map<String, String> properties;
  private String baseUri;

  private Map<String, String> configHeaders;

  private transient volatile RESTClient client;
  private transient volatile CloseableGroup closeables;

  @Override
  public void initialize(Map<String, String> catalogProperties) {
    requireCredentials(AuthConfig.fromProperties(catalogProperties));
    this.properties = SerializableMap.copyOf(catalogProperties);
    this.baseUri = RESTUtil.stripTrailingSlash(require(CatalogProperties.URI));
    this.configHeaders = RESTUtil.configHeaders(this.properties);
  }

  @Override
  public ByteBuffer wrapKey(ByteBuffer key, String wrappingKeyId) {
    checkInitialized();
    WrapKeyRequest request = new WrapKeyRequest(wrappingKeyId, base64(key));
    request.validate();
    WrapKeyResponse response = post("wrapKey", request, WrapKeyResponse.class);
    // RESTClient does not validate responses; without this a missing field decodes as null.
    response.validate();
    return decodeBase64(response.wrappedKeyBytes());
  }

  @Override
  public ByteBuffer unwrapKey(ByteBuffer wrappedKey, String wrappingKeyId) {
    checkInitialized();
    UnwrapKeyRequest request = new UnwrapKeyRequest(wrappingKeyId, base64(wrappedKey));
    request.validate();
    UnwrapKeyResponse response = post("unwrapKey", request, UnwrapKeyResponse.class);
    response.validate();
    return decodeBase64(response.plaintextKeyBytes());
  }

  private <T extends RESTResponse> T post(
      String operation, RESTRequest request, Class<T> responseType) {
    return client()
        .post(
            encryptionPath(operation),
            request,
            responseType,
            Map.of(),
            ErrorHandlers.defaultErrorHandler());
  }

  private String encryptionPath(String operation) {
    String prefix =
        PropertyUtil.propertyAsString(properties, KMS_PREFIX_PROP, properties.get(PREFIX_PROP));
    String base = Strings.isNullOrEmpty(prefix) ? "v1" : "v1/" + prefix;
    return base + "/encryption/" + operation;
  }

  @Override
  public synchronized void close() {
    this.client = null;
    CloseableGroup group = closeables;
    this.closeables = null;
    if (group != null) {
      try {
        group.close();
      } catch (IOException e) {
        throw new UncheckedIOException("Could not close the Snowflake KMS clients", e);
      }
    }
  }

  private RESTClient client() {
    RESTClient local = client;
    if (local == null) {
      synchronized (this) {
        local = client;
        if (local == null) {
          CloseableGroup group = new CloseableGroup();
          group.setSuppressCloseFailure(true);
          this.closeables = group;

          try {
            RESTClient rootClient =
                HTTPClient.builder(properties).uri(baseUri).withHeaders(configHeaders).build();
            group.addCloseable(rootClient);

            OAuth2Manager manager = new OAuth2Manager(getClass().getSimpleName());
            group.addCloseable(manager);

            AuthSession session = manager.catalogSession(rootClient, properties);
            group.addCloseable(session);
            local = rootClient.withAuthSession(session);
          } catch (RuntimeException e) {
            close();
            throw e;
          }

          this.client = local;
        }
      }
    }
    return local;
  }

  private static AuthConfig requireCredentials(AuthConfig config) {
    Preconditions.checkState(
        config.token() != null || !Strings.isNullOrEmpty(config.credential()),
        "No credentials for the encryption endpoints: set '%s' or '%s' as a catalog property",
        OAuth2Properties.TOKEN,
        OAuth2Properties.CREDENTIAL);
    return config;
  }

  private void checkInitialized() {
    Preconditions.checkState(
        configHeaders != null, "Cannot use %s before initialize()", getClass().getSimpleName());
  }

  private String require(String key) {
    String value = properties.get(key);
    Preconditions.checkState(
        !Strings.isNullOrEmpty(value), "Catalog property '%s' is required", key);
    return value;
  }

  private static String base64(ByteBuffer buffer) {
    return Base64.getEncoder().encodeToString(ByteBuffers.toByteArray(buffer));
  }

  private static ByteBuffer decodeBase64(String value) {
    return ByteBuffer.wrap(Base64.getDecoder().decode(value));
  }
}
