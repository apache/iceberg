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
import org.apache.iceberg.rest.ResourcePaths;
import org.apache.iceberg.rest.auth.AuthConfig;
import org.apache.iceberg.rest.auth.OAuth2Manager;
import org.apache.iceberg.rest.auth.OAuth2Properties;
import org.apache.iceberg.rest.auth.OAuth2Util;
import org.apache.iceberg.util.ByteBuffers;
import org.apache.iceberg.util.SerializableMap;
import org.apache.iceberg.util.ThreadPools;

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
 * <p>{@code wrappingKeyId} is the only per-table value Iceberg's KMS contract passes, so it doubles
 * as the table identity; this client forwards it verbatim without parsing, leaving its grammar a
 * server-side concern.
 *
 * <p>Uses the catalog's own credentials, with the precedence the catalog itself applies — see
 * {@link OAuth2Manager#catalogSession}, which this delegates to. The catalog's {@code
 * rest.auth.type} is not inspected, as in the other clients that reuse a catalog's credentials.
 *
 * <p>{@link KeyManagementClient} is {@code Serializable} so engines can ship it to executors. The
 * HTTP client and its auth session are {@code transient} and rebuilt per JVM, so each executor
 * exchanges its own bearer and refreshes it on its own schedule rather than inheriting one resolved
 * on the driver.
 */
public class SnowflakeKeyManagementClient implements KeyManagementClient {

  /** Duplicated literal: {@code ResourcePaths.PREFIX} is private in core. */
  private static final String PREFIX_PROP = "prefix";

  private Map<String, String> properties;
  private String baseUri;

  /**
   * The catalog's {@code header.*} properties, on every request including the token exchange —
   * {@code Snowflake-Account} must resolve the realm before any bearer exists to carry it.
   */
  private Map<String, String> configHeaders;

  /** A child of {@link #closeables}' root client, so it allocates no pool of its own. */
  private transient volatile RESTClient client;

  /** The root HTTP client and the auth manager, both rebuilt per JVM. */
  private transient volatile CloseableGroup closeables;

  @Override
  public void initialize(Map<String, String> catalogProperties) {
    this.properties = SerializableMap.copyOf(catalogProperties);
    this.baseUri = RESTUtil.stripTrailingSlash(require(CatalogProperties.URI));
    this.configHeaders = RESTUtil.configHeaders(this.properties);
    // Validated here, but not exchanged here: the exchange happens per JVM in client(), so each
    // executor owns a session that refreshes on its own schedule rather than inheriting a bearer
    // frozen on the driver. Failing on absent credentials still belongs at setup.
    requireCredentials(AuthConfig.fromProperties(this.properties));
  }

  @Override
  public ByteBuffer wrapKey(ByteBuffer key, String wrappingKeyId) {
    checkInitialized();
    WrapKeyResponse response =
        post("wrapKey", new WrapKeyRequest(wrappingKeyId, base64(key)), WrapKeyResponse.class);
    // RESTClient does not validate responses; without this a missing field decodes as null.
    response.validate();
    return decodeBase64(response.wrappedKeyBytes());
  }

  @Override
  public ByteBuffer unwrapKey(ByteBuffer wrappedKey, String wrappingKeyId) {
    checkInitialized();
    UnwrapKeyResponse response =
        post(
            "unwrapKey",
            new UnwrapKeyRequest(wrappingKeyId, base64(wrappedKey)),
            UnwrapKeyResponse.class);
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

  /**
   * Path relative to {@code baseUri}, mirroring {@link ResourcePaths}'s {@code v1}/prefix scheme.
   */
  private String encryptionPath(String operation) {
    String prefix = properties.get(PREFIX_PROP);
    String base = Strings.isNullOrEmpty(prefix) ? "v1" : "v1/" + prefix;
    return base + "/encryption/" + operation;
  }

  /** Overrides the no-op default, which would leak the connection pool. */
  @Override
  public void close() {
    // The refresh is scheduled with a lambda that captures the session directly and no Future is
    // kept, so nothing here can cancel it; closing the manager and the pool makes its next attempt
    // fail and the chain stop re-arming.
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

  /** Built lazily so the transient fields survive serialization to executors. */
  private RESTClient client() {
    RESTClient local = client;
    if (local == null) {
      synchronized (this) {
        local = client;
        if (local == null) {
          CloseableGroup group = new CloseableGroup();
          group.setSuppressCloseFailure(true);

          // The one client that owns a connection pool. Every other client here is derived from it
          // with withAuthSession, which shares the pool rather than allocating another.
          RESTClient rootClient =
              HTTPClient.builder(properties).uri(baseUri).withHeaders(configHeaders).build();
          group.addCloseable(rootClient);

          OAuth2Util.AuthSession session = session(rootClient, group);
          this.closeables = group;
          local = rootClient.withAuthSession(session);
          client = local;
        }
      }
    }
    return local;
  }

  /**
   * A session rather than a bearer string, so the token refreshes. {@link OAuth2Util.AuthSession}
   * holds its headers in a volatile field and rewrites them in {@code refresh()}, and {@code
   * HTTPClient} re-reads the session on every request, so a refreshed bearer is picked up on the
   * next call with nothing else to wire.
   *
   * <p>Delegated to {@link OAuth2Manager#catalogSession} rather than reproduced: that method
   * already encodes the token-wins-over-credential precedence, derives its refresh client from the
   * shared one, and arms the refresh on {@link ThreadPools#authRefreshPool()}. Authenticating these
   * endpoints exactly as the catalog does is the whole point, so calling the catalog's own code is
   * what keeps the two from drifting.
   *
   * <p>Called under the {@link #client()} lock.
   */
  private OAuth2Util.AuthSession session(RESTClient rootClient, CloseableGroup group) {
    OAuth2Manager manager = new OAuth2Manager(getClass().getSimpleName());
    group.addCloseable(manager);
    return manager.catalogSession(rootClient, properties);
  }

  /**
   * {@link OAuth2Manager#catalogSession} returns an unauthenticated session rather than failing
   * when neither is set, and a misconfiguration belongs at setup rather than at the first key
   * operation.
   */
  private static AuthConfig requireCredentials(AuthConfig config) {
    Preconditions.checkState(
        config.token() != null || !Strings.isNullOrEmpty(config.credential()),
        "No credentials for the encryption endpoints: set '%s' or '%s' as a catalog property",
        OAuth2Properties.TOKEN,
        OAuth2Properties.CREDENTIAL);
    return config;
  }

  /**
   * {@code initialize} sets {@link #configHeaders} last, so it alone proves the whole method ran.
   */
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
