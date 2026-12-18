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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Base64;
import java.util.Deque;
import java.util.List;
import java.util.Map;
import org.apache.iceberg.exceptions.ForbiddenException;
import org.apache.iceberg.exceptions.NotAuthorizedException;
import org.apache.iceberg.exceptions.RESTException;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.rest.auth.OAuth2Manager;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Uses a real HTTP server, not a mock, to pin the things a mock would let slip: the catalog-scoped
 * URL, the hyphenated field names, base64 framing, and the Authorization header.
 */
class TestSnowflakeKeyManagementClient {

  private static final ObjectMapper MAPPER = new ObjectMapper();

  /** Literal, not built from a helper, so drift from what the service issues fails this test. */
  private static final String KEY_ID = "snow:v1:41007";

  /** {@code token_type} is required by {@code fetchToken}'s response validation. */
  private static final String TOKEN_RESPONSE =
      "{\"access_token\":\"exchanged-token\",\"token_type\":\"bearer\",\"expires_in\":3600}";

  private HttpServer server;
  private String baseUri;
  private final List<String> requestedPaths = Lists.newArrayList();
  private final List<String> authHeaders = Lists.newArrayList();
  private final List<JsonNode> requestBodies = Lists.newArrayList();

  /** Every request body verbatim, so the token exchange's form encoding can be asserted. */
  private final List<String> rawBodies = Lists.newArrayList();

  /** One {@code header.*}-supplied value per request, to prove it is forwarded on both paths. */
  private final List<String> accountHeaders = Lists.newArrayList();

  private String responseJson = "{}";
  private int responseStatus = 200;

  /**
   * Served for the token endpoint only. The exchange and the key operation are now separate
   * requests made inside the same call, so one canned body can no longer satisfy both.
   */
  private String tokenResponseJson = TOKEN_RESPONSE;

  private int tokenResponseStatus = 200;

  /** Consumed in order when set, so a scheduled refresh can be served a different bearer. */
  private final Deque<String> queuedTokenResponses = Lists.newLinkedList();

  @BeforeEach
  void startServer() throws IOException {
    server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    server.createContext("/", this::handle);
    server.start();
    baseUri = "http://127.0.0.1:" + server.getAddress().getPort() + "/api/catalog";
  }

  @AfterEach
  void stopServer() {
    createdClients.forEach(SnowflakeKeyManagementClient::close);
    createdClients.clear();
    server.stop(0);
  }

  private void handle(HttpExchange exchange) throws IOException {
    // getRawPath(), not getPath(): decoding would hide a client-side encoding bug.
    requestedPaths.add(exchange.getRequestURI().getRawPath());
    authHeaders.add(exchange.getRequestHeaders().getFirst("Authorization"));
    accountHeaders.add(exchange.getRequestHeaders().getFirst("Snowflake-Account"));
    byte[] body = exchange.getRequestBody().readAllBytes();
    rawBodies.add(new String(body, StandardCharsets.UTF_8));
    if (body.length > 0 && exchange.getRequestURI().getRawPath().contains("encryption")) {
      requestBodies.add(MAPPER.readTree(body));
    }
    boolean isTokenEndpoint = exchange.getRequestURI().getRawPath().endsWith("/oauth/tokens");
    String responseBody = responseJson;
    if (isTokenEndpoint) {
      // polled only here, or a key operation would drain a response meant for a refresh
      responseBody =
          queuedTokenResponses.isEmpty() ? tokenResponseJson : queuedTokenResponses.poll();
    }
    byte[] out = responseBody.getBytes(StandardCharsets.UTF_8);
    exchange.getResponseHeaders().add("Content-Type", "application/json");
    exchange.sendResponseHeaders(
        isTokenEndpoint ? tokenResponseStatus : responseStatus, out.length);
    exchange.getResponseBody().write(out);
    exchange.close();
  }

  /**
   * Closed in {@link #stopServer()}: a session left open keeps re-arming its refresh on the shared
   * daemon pool, which would then fire against a stopped server for the rest of the JVM's life.
   */
  private final List<SnowflakeKeyManagementClient> createdClients = Lists.newArrayList();

  private SnowflakeKeyManagementClient clientWith(Map<String, String> extra) {
    Map<String, String> props = Maps.newHashMap();
    props.put("uri", baseUri);
    props.put("prefix", "mycat");
    props.putAll(extra);
    SnowflakeKeyManagementClient client = new SnowflakeKeyManagementClient();
    client.initialize(props);
    createdClients.add(client);
    return client;
  }

  @Test
  void wrapKeyPostsToTheCatalogScopedEndpoint() {
    responseJson = "{\"wrapped-key-bytes\":\"" + b64("wrapped") + "\"}";
    SnowflakeKeyManagementClient client = clientWith(Map.of("token", "tok123"));

    ByteBuffer result = client.wrapKey(bytes("plaintext"), KEY_ID);

    assertThat(requestedPaths).containsExactly("/api/catalog/v1/mycat/encryption/wrapKey");
    assertThat(authHeaders).containsExactly("Bearer tok123");
    assertThat(str(result)).isEqualTo("wrapped");

    JsonNode sent = requestBodies.get(0);
    assertThat(sent.get("wrapping-key-id").asText()).isEqualTo(KEY_ID);
    assertThat(sent.get("plaintext-key-bytes").asText()).isEqualTo(b64("plaintext"));
  }

  @Test
  void unwrapKeyUsesTheUnwrapFieldNames() {
    responseJson = "{\"plaintext-key-bytes\":\"" + b64("secret") + "\"}";
    SnowflakeKeyManagementClient client = clientWith(Map.of("token", "tok123"));

    ByteBuffer result = client.unwrapKey(bytes("wrapped"), KEY_ID);

    assertThat(requestedPaths).containsExactly("/api/catalog/v1/mycat/encryption/unwrapKey");
    assertThat(str(result)).isEqualTo("secret");
    assertThat(requestBodies.get(0).get("wrapped-key-bytes").asText()).isEqualTo(b64("wrapped"));
  }

  @Test
  void carriesTheIdentityInTheTokenAndNotThePath() {
    responseJson = "{\"wrapped-key-bytes\":\"" + b64("w") + "\"}";
    SnowflakeKeyManagementClient client = clientWith(Map.of("token", "t"));

    client.wrapKey(bytes("p"), KEY_ID);

    assertThat(requestedPaths).containsExactly("/api/catalog/v1/mycat/encryption/wrapKey");
    assertThat(requestBodies.get(0).get("wrapping-key-id").asText()).isEqualTo(KEY_ID);
  }

  @Test
  void forwardsAnyKeyIdWithoutInspectingIt() {
    responseJson = "{\"wrapped-key-bytes\":\"" + b64("w") + "\"}";
    SnowflakeKeyManagementClient client = clientWith(Map.of("token", "t"));

    client.wrapKey(bytes("p"), "snow:v99:whatever:the:server:decides");

    assertThat(requestBodies.get(0).get("wrapping-key-id").asText())
        .isEqualTo("snow:v99:whatever:the:server:decides");
  }

  @Test
  void omitsThePrefixSegmentWhenTheCatalogHasNoPrefix() {
    responseJson = "{\"wrapped-key-bytes\":\"" + b64("w") + "\"}";
    Map<String, String> props = Maps.newHashMap();
    props.put("uri", baseUri);
    props.put("token", "t");
    SnowflakeKeyManagementClient client = new SnowflakeKeyManagementClient();
    client.initialize(props);

    client.wrapKey(bytes("p"), KEY_ID);

    assertThat(requestedPaths).containsExactly("/api/catalog/v1/encryption/wrapKey");
  }

  @Test
  void exchangesACredentialWhenNoStaticTokenIsConfigured() {
    SnowflakeKeyManagementClient client = clientWith(Map.of("credential", "id:secret"));

    // the first key operation performs the exchange; the bearer must then be the exchanged token.
    responseJson = "{\"wrapped-key-bytes\":\"" + b64("w") + "\"}";
    client.wrapKey(bytes("p"), KEY_ID);

    assertThat(requestedPaths.get(0)).isEqualTo("/api/catalog/v1/oauth/tokens");
    assertThat(authHeaders.get(1)).isEqualTo("Bearer exchanged-token");
  }

  /**
   * A Snowflake programmatic access token is the whole secret with no client id to pair it with, so
   * a bare {@code credential} has to work and {@code client_id} must be left out of the form rather
   * than sent empty — the same two forms {@code OAuth2Util.parseCredential} accepts.
   */
  @Test
  void exchangesABareSecretCredentialWithoutAClientId() {
    SnowflakeKeyManagementClient client = clientWith(Map.of("credential", "a-programmatic-token"));

    responseJson = "{\"wrapped-key-bytes\":\"" + b64("w") + "\"}";
    client.wrapKey(bytes("p"), KEY_ID);

    assertThat(requestedPaths.get(0)).isEqualTo("/api/catalog/v1/oauth/tokens");
    assertThat(rawBodies.get(0))
        .contains("grant_type=client_credentials")
        .contains("client_secret=a-programmatic-token")
        .doesNotContain("client_id");
    assertThat(authHeaders.get(1)).isEqualTo("Bearer exchanged-token");
  }

  @Test
  void exchangesAnIdAndSecretCredentialWithAClientId() {
    forceExchange(clientWith(Map.of("credential", "the-id:the-secret")));

    assertThat(rawBodies.get(0)).contains("client_id=the-id").contains("client_secret=the-secret");
  }

  @Test
  void sendsTheConfiguredScopeOnTheExchange() {
    forceExchange(clientWith(Map.of("credential", "pat", "scope", "session:role:my_role")));

    assertThat(rawBodies.get(0)).contains("scope=session%3Arole%3Amy_role");
  }

  @Test
  void defaultsTheScopeWhenNoneIsConfigured() {
    forceExchange(clientWith(Map.of("credential", "pat")));

    assertThat(rawBodies.get(0)).contains("scope=catalog");
  }

  /** Delegating the exchange must not lose {@code fetchToken}'s own response validation. */
  @Test
  void refusesATokenResponseMissingItsTokenType() {
    tokenResponseJson = "{\"access_token\":\"exchanged-token\"}";
    SnowflakeKeyManagementClient client = clientWith(Map.of("credential", "pat"));

    assertThatThrownBy(() -> client.wrapKey(bytes("p"), KEY_ID)).hasMessageContaining("token_type");
  }

  @Test
  void forwardsConfiguredHeadersOnTheTokenExchangeAndOnKeyOperations() {
    SnowflakeKeyManagementClient client =
        clientWith(Map.of("credential", "pat", "header.Snowflake-Account", "MYACCOUNT"));

    responseJson = "{\"wrapped-key-bytes\":\"" + b64("w") + "\"}";
    client.wrapKey(bytes("p"), KEY_ID);

    // index 0 is the token exchange, index 1 the wrapKey.
    assertThat(accountHeaders).containsExactly("MYACCOUNT", "MYACCOUNT");
  }

  @Test
  void forwardsConfiguredHeadersWhenAStaticTokenIsUsed() {
    responseJson = "{\"plaintext-key-bytes\":\"" + b64("p") + "\"}";
    SnowflakeKeyManagementClient client =
        clientWith(Map.of("token", "t", "header.Snowflake-Account", "MYACCOUNT"));

    client.unwrapKey(bytes("w"), KEY_ID);

    assertThat(accountHeaders).containsExactly("MYACCOUNT");
  }

  @Test
  void prefersTheTokenOverTheCredentialAsTheCatalogDoes() {
    responseJson = "{\"wrapped-key-bytes\":\"" + b64("w") + "\"}";
    SnowflakeKeyManagementClient client =
        clientWith(Map.of("token", "catalog-token", "credential", "pat"));

    client.wrapKey(bytes("p"), KEY_ID);

    assertThat(authHeaders).containsExactly("Bearer catalog-token");
  }

  @Test
  void failsFastWhenNoCredentialsAreConfigured() {
    assertThatThrownBy(() -> clientWith(Map.of()))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("No credentials");
  }

  @Test
  void doesNotRestrictTheCatalogAuthType() {
    // An engine may set rest.auth.type to its own OAuth2Manager subclass (Trino's shared-session
    // manager does); the client only needs the catalog's token or credential.
    assertThat(
            clientWith(
                Map.of("token", "t", "rest.auth.type", SharedSessionOAuth2Manager.class.getName())))
        .isNotNull();
  }

  /** Stands in for an engine's own OAuth2 manager, such as Trino's shared-session manager. */
  static class SharedSessionOAuth2Manager extends OAuth2Manager {
    SharedSessionOAuth2Manager(String name) {
      super(name);
    }
  }

  @Test
  void failsFastWhenTheUriIsMissing() {
    SnowflakeKeyManagementClient client = new SnowflakeKeyManagementClient();
    assertThatThrownBy(() -> client.initialize(Map.of("token", "t")))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("'uri' is required");
  }

  /**
   * The service answers with a bare {@code {"error":"..."}} rather than Iceberg's {@code
   * ErrorResponse} envelope, so {@code defaultErrorHandler} cannot map it to a typed exception and
   * falls back to {@code RESTException}. Asserted as-is so that if the service ever adopts the
   * envelope — and the handler starts producing {@code NotFoundException} — this test says so.
   */
  @Test
  void surfacesTheStatusCodeWhenTheServiceRejectsTheCall() {
    responseStatus = 404;
    responseJson = "{\"error\":\"key unavailable\"}";
    SnowflakeKeyManagementClient client = clientWith(Map.of("token", "t"));

    assertThatThrownBy(() -> client.wrapKey(bytes("p"), KEY_ID))
        .isInstanceOf(RESTException.class)
        .hasMessageContaining("404")
        .hasMessageContaining("key unavailable");
  }

  /** {@code RESTClient} does not validate responses, so the client must — see wrapKey. */
  @Test
  void failsWhenTheResponseIsMissingTheKeyField() {
    responseJson = "{\"unexpected\":\"shape\"}";
    SnowflakeKeyManagementClient client = clientWith(Map.of("token", "t"));

    assertThatThrownBy(() -> client.wrapKey(bytes("p"), KEY_ID))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("wrapped key bytes");
  }

  /**
   * An expiry is only readable when the bearer is a JWT, so this uses one with a past {@code exp}.
   * That is the state a job outliving its TTL lands in when the refresh could not replace the
   * token.
   */
  @Test
  void restatesAnExpiredBearerWhenTheServiceRejectsAKeyOperation() {
    tokenResponseJson =
        "{\"access_token\":\"" + expiredJwt() + "\",\"token_type\":\"bearer\",\"expires_in\":3600}";
    SnowflakeKeyManagementClient client =
        clientWith(Map.of("credential", "pat", "token-refresh-enabled", "false"));

    responseStatus = 401;
    responseJson = "{\"error\":\"token expired\"}";

    assertThatThrownBy(() -> client.unwrapKey(bytes("w"), KEY_ID))
        .isInstanceOf(NotAuthorizedException.class)
        .hasMessageContaining("unwrapKey")
        .hasMessageContaining("expired at")
        .hasMessageContaining("was not replaced")
        .hasMessageContaining("token-refresh-enabled")
        .cause()
        .isInstanceOf(NotAuthorizedException.class);
  }

  /** An opaque static {@code token} carries no expiry the client can read, so say that instead. */
  @Test
  void saysTheExpiryIsNotVisibleForAStaticToken() {
    SnowflakeKeyManagementClient client = clientWith(Map.of("token", "t"));

    responseStatus = 403;
    responseJson = "{\"error\":\"forbidden\"}";

    assertThatThrownBy(() -> client.wrapKey(bytes("p"), KEY_ID))
        .isInstanceOf(ForbiddenException.class)
        .hasMessageContaining("wrapKey")
        .hasMessageContaining("records no expiry the client can read");
  }

  /**
   * The point of holding a session rather than a bearer string. OAuth2Util.AuthSession rewrites its
   * headers in refresh() and HTTPClient re-reads the session per request, so a token replaced on
   * the shared refresh pool has to show up on the next call with nothing else wired.
   */
  @Test
  void refreshesTheBearerAndUsesItOnTheNextKeyOperation() {
    queuedTokenResponses.add(
        "{\"access_token\":\"first-token\",\"token_type\":\"bearer\",\"expires_in\":1}");
    queuedTokenResponses.add(
        "{\"access_token\":\"refreshed-token\",\"token_type\":\"bearer\",\"expires_in\":3600}");

    SnowflakeKeyManagementClient client = clientWith(Map.of("credential", "pat"));
    forceExchange(client);
    assertThat(authHeaders).contains("Bearer first-token");

    // the refresh is scheduled ahead of the 1s expiry, so wait for the second token request
    Awaitility.await()
        .atMost(Duration.ofSeconds(20))
        .until(() -> requestedPaths.stream().filter(p -> p.endsWith("/oauth/tokens")).count() >= 2);

    responseJson = "{\"plaintext-key-bytes\":\"" + b64("p") + "\"}";
    client.unwrapKey(bytes("w"), KEY_ID);

    assertThat(authHeaders.get(authHeaders.size() - 1)).isEqualTo("Bearer refreshed-token");
  }

  /** Drives the lazy exchange for tests that assert only on the token request. */
  private void forceExchange(SnowflakeKeyManagementClient client) {
    responseJson = "{\"wrapped-key-bytes\":\"" + b64("w") + "\"}";
    client.wrapKey(bytes("p"), KEY_ID);
  }

  /** A JWT whose only claim is an {@code exp} an hour in the past; only the payload is parsed. */
  private static String expiredJwt() {
    long expSeconds = (System.currentTimeMillis() / 1000L) - 3600L;
    String payload =
        Base64.getUrlEncoder()
            .withoutPadding()
            .encodeToString(("{\"exp\":" + expSeconds + "}").getBytes(StandardCharsets.UTF_8));
    return "header." + payload + ".signature";
  }

  private static ByteBuffer bytes(String value) {
    return ByteBuffer.wrap(value.getBytes(StandardCharsets.UTF_8));
  }

  private static String str(ByteBuffer buffer) {
    byte[] out = new byte[buffer.remaining()];
    buffer.duplicate().get(out);
    return new String(out, StandardCharsets.UTF_8);
  }

  private static String b64(String value) {
    return Base64.getEncoder().encodeToString(value.getBytes(StandardCharsets.UTF_8));
  }
}
