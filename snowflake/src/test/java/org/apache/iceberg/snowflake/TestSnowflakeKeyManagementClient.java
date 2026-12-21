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
import java.util.Base64;
import java.util.List;
import java.util.Map;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.TestHelpers;
import org.apache.iceberg.encryption.EncryptionUtil;
import org.apache.iceberg.encryption.KeyManagementClient;
import org.apache.iceberg.exceptions.RESTException;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.rest.RESTUtil;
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

  private static final String NO_CREDENTIALS =
      "No credentials for the encryption endpoints: set 'token' or 'credential' as a catalog property";

  private static final String TOKEN_RESPONSE =
      "{\"access_token\":\"exchanged-token\",\"token_type\":\"bearer\",\"expires_in\":3600}";

  private HttpServer server;
  private String baseUri;
  private final List<String> requestedPaths = Lists.newArrayList();
  private final List<String> authHeaders = Lists.newArrayList();
  private final List<JsonNode> requestBodies = Lists.newArrayList();

  private final List<String> rawBodies = Lists.newArrayList();
  private final List<String> accountHeaders = Lists.newArrayList();

  private String responseJson = "{}";
  private int responseStatus = 200;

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
    String responseBody = isTokenEndpoint ? TOKEN_RESPONSE : responseJson;
    byte[] out = responseBody.getBytes(StandardCharsets.UTF_8);
    exchange.getResponseHeaders().add("Content-Type", "application/json");
    exchange.sendResponseHeaders(isTokenEndpoint ? 200 : responseStatus, out.length);
    exchange.getResponseBody().write(out);
    exchange.close();
  }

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

    assertThat(requestBodies)
        .containsExactly(
            MAPPER
                .createObjectNode()
                .put("wrapping-key-id", KEY_ID)
                .put("plaintext-key-bytes", b64("plaintext")));
  }

  @Test
  void unwrapKeyUsesTheUnwrapFieldNames() {
    responseJson = "{\"plaintext-key-bytes\":\"" + b64("secret") + "\"}";
    SnowflakeKeyManagementClient client = clientWith(Map.of("token", "tok123"));

    ByteBuffer result = client.unwrapKey(bytes("wrapped"), KEY_ID);

    assertThat(requestedPaths).containsExactly("/api/catalog/v1/mycat/encryption/unwrapKey");
    assertThat(str(result)).isEqualTo("secret");
    assertThat(requestBodies)
        .containsExactly(
            MAPPER
                .createObjectNode()
                .put("wrapping-key-id", KEY_ID)
                .put("wrapped-key-bytes", b64("wrapped")));
  }

  @Test
  void forwardsAnyKeyIdWithoutInspectingIt() {
    responseJson = "{\"wrapped-key-bytes\":\"" + b64("w") + "\"}";
    SnowflakeKeyManagementClient client = clientWith(Map.of("token", "t"));

    client.wrapKey(bytes("p"), "snow:v99:whatever:the:server:decides");

    assertThat(requestBodies)
        .containsExactly(
            MAPPER
                .createObjectNode()
                .put("wrapping-key-id", "snow:v99:whatever:the:server:decides")
                .put("plaintext-key-bytes", b64("p")));
  }

  @Test
  void omitsThePrefixSegmentWhenTheCatalogHasNoPrefix() {
    responseJson = "{\"wrapped-key-bytes\":\"" + b64("w") + "\"}";
    Map<String, String> props = Maps.newHashMap();
    props.put("uri", baseUri);
    props.put("token", "t");
    SnowflakeKeyManagementClient client = new SnowflakeKeyManagementClient();
    client.initialize(props);
    createdClients.add(client);

    client.wrapKey(bytes("p"), KEY_ID);

    assertThat(requestedPaths).containsExactly("/api/catalog/v1/encryption/wrapKey");
  }

  @Test
  void usesTheKmsPrefixInPlaceOfTheCatalogPrefix() {
    responseJson = "{\"wrapped-key-bytes\":\"" + b64("w") + "\"}";
    SnowflakeKeyManagementClient client =
        clientWith(Map.of("token", "t", SnowflakeKeyManagementClient.KMS_PREFIX_PROP, "kmscat"));

    client.wrapKey(bytes("p"), KEY_ID);

    assertThat(requestedPaths).containsExactly("/api/catalog/v1/kmscat/encryption/wrapKey");
  }

  @Test
  void omitsThePrefixSegmentWhenTheKmsPrefixIsEmpty() {
    responseJson = "{\"wrapped-key-bytes\":\"" + b64("w") + "\"}";
    SnowflakeKeyManagementClient client =
        clientWith(Map.of("token", "t", SnowflakeKeyManagementClient.KMS_PREFIX_PROP, ""));

    client.wrapKey(bytes("p"), KEY_ID);

    assertThat(requestedPaths).containsExactly("/api/catalog/v1/encryption/wrapKey");
  }

  @Test
  void exchangesACredentialWhenNoStaticTokenIsConfigured() {
    SnowflakeKeyManagementClient client = clientWith(Map.of("credential", "id:secret"));

    // the first key operation performs the exchange; the bearer must then be the exchanged token.
    responseJson = "{\"wrapped-key-bytes\":\"" + b64("w") + "\"}";
    client.wrapKey(bytes("p"), KEY_ID);

    assertThat(requestedPaths)
        .containsExactly(
            "/api/catalog/v1/oauth/tokens", "/api/catalog/v1/mycat/encryption/wrapKey");
    assertThat(authHeaders).last().isEqualTo("Bearer exchanged-token");
  }

  /**
   * A programmatic access token has no client id, so a bare {@code credential} must work and {@code
   * client_id} must be left out of the form rather than sent empty.
   */
  @Test
  void exchangesABareSecretCredentialWithoutAClientId() {
    SnowflakeKeyManagementClient client = clientWith(Map.of("credential", "a-programmatic-token"));

    responseJson = "{\"wrapped-key-bytes\":\"" + b64("w") + "\"}";
    client.wrapKey(bytes("p"), KEY_ID);

    assertThat(requestedPaths)
        .containsExactly(
            "/api/catalog/v1/oauth/tokens", "/api/catalog/v1/mycat/encryption/wrapKey");
    assertThat(RESTUtil.decodeFormData(rawBodies.get(0)))
        .containsEntry("grant_type", "client_credentials")
        .containsEntry("client_secret", "a-programmatic-token")
        .doesNotContainKey("client_id");
  }

  @Test
  void exchangesAnIdAndSecretCredentialWithAClientId() {
    forceExchange(clientWith(Map.of("credential", "the-id:the-secret")));

    assertThat(requestedPaths)
        .containsExactly(
            "/api/catalog/v1/oauth/tokens", "/api/catalog/v1/mycat/encryption/wrapKey");
    assertThat(RESTUtil.decodeFormData(rawBodies.get(0)))
        .containsEntry("client_id", "the-id")
        .containsEntry("client_secret", "the-secret");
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
  void failsFastWhenNoCredentialsAreConfigured() {
    assertThatThrownBy(() -> clientWith(Map.of()))
        .isInstanceOf(IllegalStateException.class)
        .hasMessage(NO_CREDENTIALS);
  }

  @Test
  void rejectsANullWrappingKeyIdBeforeCallingTheService() {
    SnowflakeKeyManagementClient client = clientWith(Map.of("token", "t"));

    assertThatThrownBy(() -> client.wrapKey(bytes("p"), null))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Invalid wrapping key id: null");
    assertThat(requestedPaths).isEmpty();
  }

  @Test
  void rejectsANullWrappingKeyIdBeforeUnwrapping() {
    SnowflakeKeyManagementClient client = clientWith(Map.of("token", "t"));

    assertThatThrownBy(() -> client.unwrapKey(bytes("w"), null))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Invalid wrapping key id: null");
    assertThat(requestedPaths).isEmpty();
  }

  @Test
  void rejectsKeyOperationsWhenInitializeFailed() {
    SnowflakeKeyManagementClient client = new SnowflakeKeyManagementClient();
    assertThatThrownBy(() -> client.initialize(Map.of("uri", baseUri)))
        .isInstanceOf(IllegalStateException.class)
        .hasMessage(NO_CREDENTIALS);

    assertThatThrownBy(() -> client.wrapKey(bytes("p"), KEY_ID))
        .isInstanceOf(IllegalStateException.class)
        .hasMessage("Cannot use SnowflakeKeyManagementClient before initialize()");
  }

  @Test
  void createsTheClientFromTheSnowflakeKmsType() {
    try (KeyManagementClient client =
        EncryptionUtil.createKmsClient(
            Map.of(
                CatalogProperties.ENCRYPTION_KMS_TYPE,
                CatalogProperties.ENCRYPTION_KMS_TYPE_SNOWFLAKE,
                CatalogProperties.URI,
                baseUri,
                "token",
                "t"))) {
      assertThat(client).isInstanceOf(SnowflakeKeyManagementClient.class);
    }
  }

  @Test
  void rebuildsItsConnectionAfterJavaSerialization() throws Exception {
    SnowflakeKeyManagementClient original = clientWith(Map.of("credential", "pat"));
    forceExchange(original);
    requestedPaths.clear();

    SnowflakeKeyManagementClient copy = TestHelpers.roundTripSerialize(original);
    createdClients.add(copy);

    assertThat(str(copy.wrapKey(bytes("p"), KEY_ID))).isEqualTo("w");
    assertThat(requestedPaths)
        .containsExactly(
            "/api/catalog/v1/oauth/tokens", "/api/catalog/v1/mycat/encryption/wrapKey");
  }

  @Test
  void failsFastWhenTheUriIsMissing() {
    SnowflakeKeyManagementClient client = new SnowflakeKeyManagementClient();
    assertThatThrownBy(() -> client.initialize(Map.of("token", "t")))
        .isInstanceOf(IllegalStateException.class)
        .hasMessage("Catalog property 'uri' is required");
  }

  /**
   * The service answers with a bare {@code {"error":"..."}} rather than Iceberg's {@code
   * ErrorResponse} envelope, so the default error handler falls back to {@code RESTException}.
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

  @Test
  void failsWhenTheResponseIsMissingTheKeyField() {
    responseJson = "{\"unexpected\":\"shape\"}";
    SnowflakeKeyManagementClient client = clientWith(Map.of("token", "t"));

    assertThatThrownBy(() -> client.wrapKey(bytes("p"), KEY_ID))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Invalid wrapped key bytes: null");
  }

  @Test
  void failsWhenTheUnwrapResponseIsMissingTheKeyField() {
    responseJson = "{\"unexpected\":\"shape\"}";
    SnowflakeKeyManagementClient client = clientWith(Map.of("token", "t"));

    assertThatThrownBy(() -> client.unwrapKey(bytes("w"), KEY_ID))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Invalid plaintext key bytes: null");
  }

  @Test
  void usesTheStandardBase64Alphabet() {
    byte[] keyBytes = {(byte) 0xfb, (byte) 0xff, (byte) 0xfe};
    responseJson = "{\"wrapped-key-bytes\":\"+//+\"}";
    SnowflakeKeyManagementClient client = clientWith(Map.of("token", "t"));

    ByteBuffer result = client.wrapKey(ByteBuffer.wrap(keyBytes), KEY_ID);

    assertThat(requestBodies)
        .containsExactly(
            MAPPER
                .createObjectNode()
                .put("wrapping-key-id", KEY_ID)
                .put("plaintext-key-bytes", "+//+"));
    assertThat(result).isEqualTo(ByteBuffer.wrap(keyBytes));
  }

  private void forceExchange(SnowflakeKeyManagementClient client) {
    responseJson = "{\"wrapped-key-bytes\":\"" + b64("w") + "\"}";
    client.wrapKey(bytes("p"), KEY_ID);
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
