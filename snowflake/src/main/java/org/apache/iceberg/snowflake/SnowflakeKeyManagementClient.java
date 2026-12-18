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
import java.time.Instant;
import java.util.Base64;
import java.util.Map;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.encryption.KeyManagementClient;
import org.apache.iceberg.exceptions.ForbiddenException;
import org.apache.iceberg.exceptions.NotAuthorizedException;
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
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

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
 * <p>Create tables with any non-empty {@code encryption.key-id} placeholder; the catalog provisions
 * the real key and rewrites the property.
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
 * on the driver. A rejected key operation still reports what is known about the bearer's expiry,
 * since an opaque token records its lifetime only in {@code expires_in} and the session does not
 * retain it.
 */
public class SnowflakeKeyManagementClient implements KeyManagementClient {

  private static final Logger LOG = LoggerFactory.getLogger(SnowflakeKeyManagementClient.class);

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

  /**
   * Refreshes itself, so it is rebuilt per JVM alongside {@link #client} rather than carried across
   * serialization. Reading it is how {@link #tokenExpiryDescription()} reports a live expiry.
   */
  private transient volatile OAuth2Util.AuthSession authSession;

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

  /**
   * Restates the bearer's expiry on failure. The token is resolved per JVM and refreshed on a
   * schedule, so a rejection here is either a refresh that could not keep up or a grant the token
   * endpoint does not support; without this the caller sees only a bare 401.
   */
  private <T extends RESTResponse> T post(
      String operation, RESTRequest request, Class<T> responseType) {
    try {
      return client()
          .post(
              encryptionPath(operation),
              request,
              responseType,
              Map.of(),
              ErrorHandlers.defaultErrorHandler());
    } catch (NotAuthorizedException e) {
      throw new NotAuthorizedException(
          e, "%s was rejected: %s", operation, tokenExpiryDescription());
    } catch (ForbiddenException e) {
      // rethrown as ForbiddenException, not NotAuthorizedException: "no longer authenticated" and
      // "authenticated but not permitted" are what tell an expired bearer apart from a missing
      // grant
      throw new ForbiddenException(e, "%s was rejected: %s", operation, tokenExpiryDescription());
    }
  }

  /**
   * Read off the live session, so it follows refreshes rather than describing the first token.
   *
   * <p>An expiry is only visible when the bearer is a JWT: {@code AuthConfig.expiresAtMillis} comes
   * from the token's {@code exp} claim, while {@code expires_in} is used to schedule the refresh
   * without being recorded. An opaque token, the form a programmatic access token takes, therefore
   * reports no deadline even though it is still refreshed on schedule.
   */
  private String tokenExpiryDescription() {
    OAuth2Util.AuthSession local = authSession;
    if (local == null) {
      return "no session had been established for the encryption endpoints";
    }

    String refresh =
        local.config().keepRefreshed()
            ? "automatic refresh is enabled, so the token endpoint may not support the "
                + "token-exchange grant a refresh uses"
            : "automatic refresh is disabled by '"
                + OAuth2Properties.TOKEN_REFRESH_ENABLED
                + "', so the session must be restarted";

    Long expiresAtMillis = local.expiresAtMillis();
    if (expiresAtMillis == null) {
      return "the bearer for the encryption endpoints records no expiry the client can read, so it "
          + "cannot be confirmed as the cause; "
          + refresh;
    }

    if (System.currentTimeMillis() >= expiresAtMillis) {
      return String.format(
          "the bearer for the encryption endpoints expired at %s and was not replaced; %s",
          Instant.ofEpochMilli(expiresAtMillis), refresh);
    }

    return String.format(
        "the bearer for the encryption endpoints is valid until %s, so expiry is not the cause",
        Instant.ofEpochMilli(expiresAtMillis));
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
    // fail and the chain stop re-arming. Clearing the session only keeps a later failure message
    // from quoting a stale expiry.
    this.authSession = null;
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

          this.authSession = session(rootClient, group);
          this.closeables = group;
          local = rootClient.withAuthSession(authSession);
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
    OAuth2Util.AuthSession session = manager.catalogSession(rootClient, properties);

    Long expiresAtMillis = session.expiresAtMillis();
    LOG.info(
        "Authenticated the encryption endpoints; refresh enabled={}, bearer expiry {}",
        session.config().keepRefreshed(),
        expiresAtMillis == null
            ? "not readable from the token (opaque, not a JWT)"
            : Instant.ofEpochMilli(expiresAtMillis));
    return session;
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
