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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assumptions.assumeThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockserver.integration.ClientAndServer.startClientAndServer;
import static org.mockserver.model.HttpRequest.request;
import static org.mockserver.model.HttpResponse.response;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.net.SocketTimeoutException;
import java.nio.file.Path;
import java.security.KeyStore;
import java.security.cert.CertificateException;
import java.time.Duration;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.regex.Pattern;
import javax.net.ssl.HostnameVerifier;
import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManagerFactory;
import org.apache.hc.client5.http.auth.AuthScope;
import org.apache.hc.client5.http.auth.UsernamePasswordCredentials;
import org.apache.hc.client5.http.config.ConnectionConfig;
import org.apache.hc.client5.http.impl.auth.BasicCredentialsProvider;
import org.apache.hc.client5.http.impl.io.PoolingHttpClientConnectionManager;
import org.apache.hc.client5.http.io.HttpClientConnectionManager;
import org.apache.hc.client5.http.ssl.NoopHostnameVerifier;
import org.apache.hc.core5.http.HttpHeaders;
import org.apache.hc.core5.http.HttpHost;
import org.apache.hc.core5.http.HttpStatus;
import org.apache.iceberg.IcebergBuild;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.relocated.com.google.common.collect.Sets;
import org.apache.iceberg.rest.auth.AuthSession;
import org.apache.iceberg.rest.auth.TLSConfigurer;
import org.apache.iceberg.rest.responses.ErrorResponse;
import org.apache.iceberg.rest.responses.ErrorResponseParser;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockserver.configuration.Configuration;
import org.mockserver.integration.ClientAndServer;
import org.mockserver.logging.MockServerLogger;
import org.mockserver.matchers.Times;
import org.mockserver.model.HttpRequest;
import org.mockserver.model.HttpResponse;
import org.mockserver.socket.tls.KeyStoreFactory;
import org.mockserver.verify.VerificationTimes;

/**
 * * Exercises the RESTClient interface, specifically over a mocked-server using the actual
 * HTTPClient code.
 */
public class TestHTTPClient {

  private static final int PORT = 1080;
  private static final String BEARER_AUTH_TOKEN = "auth_token";
  private static final String USER_AGENT = "User-Agent";
  private static final String TEST_USER_AGENT = "Test-User-Agent";
  private static final String ICEBERG_JAVA_USER_AGENT =
      "iceberg-java/"
          + IcebergBuild.version()
          + " (jvm "
          + System.getProperty("java.version")
          + ")";
  private static final String URI = String.format("http://127.0.0.1:%d", PORT);
  private static final ObjectMapper MAPPER = RESTObjectMapper.mapper();

  private static String icebergBuildGitCommitShort;
  private static String icebergBuildFullVersion;
  private static ClientAndServer mockServer;
  private static RESTClient restClient;

  public static class DefaultTLSConfigurer implements TLSConfigurer {

    public static int count = 0;

    public DefaultTLSConfigurer() {
      count++;
    }
  }

  public static class TLSConfigurerMissingNoArgCtor implements TLSConfigurer {

    TLSConfigurerMissingNoArgCtor(String str) {}
  }

  @BeforeAll
  public static void beforeClass() {
    mockServer = startClientAndServer(PORT);
    restClient =
        HTTPClient.builder(ImmutableMap.of(HTTPClient.REST_USER_AGENT, TEST_USER_AGENT))
            .uri(URI)
            .withAuthSession(AuthSession.EMPTY)
            .build();
    icebergBuildGitCommitShort = IcebergBuild.gitCommitShortId();
    icebergBuildFullVersion = IcebergBuild.fullVersion();
  }

  @AfterAll
  public static void stopServer() throws IOException {
    mockServer.stop();
    restClient.close();
  }

  @Test
  public void testDefaultUserAgent() throws IOException {
    String path = "default-user-agent";
    // MockServer matches header values as regular expressions
    HttpRequest mockRequest =
        request("/" + path)
            .withMethod("HEAD")
            .withHeader(USER_AGENT, Pattern.quote(ICEBERG_JAVA_USER_AGENT));
    mockServer.when(mockRequest, Times.exactly(1)).respond(response().withStatusCode(200));

    try (RESTClient client =
        HTTPClient.builder(ImmutableMap.of()).uri(URI).withAuthSession(AuthSession.EMPTY).build()) {
      client.head(path, ImmutableMap.of(), ErrorHandlers.defaultErrorHandler());
    }

    mockServer.verify(mockRequest, VerificationTimes.exactly(1));
  }

  @Test
  public void testUserAgentPrefix() throws IOException {
    String path = "user-agent-prefix";
    HttpRequest mockRequest =
        request("/" + path)
            .withMethod("HEAD")
            .withHeader(USER_AGENT, Pattern.quote("MyApp/1.0 " + ICEBERG_JAVA_USER_AGENT));
    mockServer.when(mockRequest, Times.exactly(1)).respond(response().withStatusCode(200));

    try (RESTClient client =
        HTTPClient.builder(ImmutableMap.of(HTTPClient.REST_USER_AGENT_PREFIX, "MyApp/1.0"))
            .uri(URI)
            .withAuthSession(AuthSession.EMPTY)
            .build()) {
      client.head(path, ImmutableMap.of(), ErrorHandlers.defaultErrorHandler());
    }

    mockServer.verify(mockRequest, VerificationTimes.exactly(1));
  }

  @Test
  public void testUserAgentRejectsOverrideAndPrefix() {
    assertThatThrownBy(() -> HTTPClient.userAgent("Custom/1.0", "MyApp/1.0"))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Cannot set both rest.client.user-agent and rest.client.user-agent.prefix");
  }

  @Test
  public void testUserAgentPrefixIsStripped() {
    assertThat(HTTPClient.userAgent(null, "  MyApp/1.0 "))
        .isEqualTo("MyApp/1.0 " + ICEBERG_JAVA_USER_AGENT);
    assertThat(HTTPClient.userAgent(null, "   ")).isEqualTo(ICEBERG_JAVA_USER_AGENT);
  }

  @Test
  public void testUserAgentOverrideIsSentAsIs() {
    assertThat(HTTPClient.userAgent("café/1\t", null)).isEqualTo("café/1\t");
  }

  @Test
  public void testUserAgentPrefixRejectsInvisibleCharacters() {
    assertThatThrownBy(() -> HTTPClient.userAgent(null, "MyApp/1.0 café"))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage(
            "Invalid rest.client.user-agent.prefix: only visible ASCII characters and spaces are allowed");
    assertThatThrownBy(() -> HTTPClient.userAgent(null, "\t"))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage(
            "Invalid rest.client.user-agent.prefix: only visible ASCII characters and spaces are allowed");
  }

  @Test
  public void testPostSuccess() throws Exception {
    testHttpMethodOnSuccess(HttpMethod.POST);
  }

  @Test
  public void testPostFailure() throws Exception {
    testHttpMethodOnFailure(HttpMethod.POST);
  }

  @Test
  public void testGetSuccess() throws Exception {
    testHttpMethodOnSuccess(HttpMethod.GET);
  }

  @Test
  public void testGetFailure() throws Exception {
    testHttpMethodOnFailure(HttpMethod.GET);
  }

  @Test
  public void testDeleteSuccess() throws Exception {
    testHttpMethodOnSuccess(HttpMethod.DELETE);
  }

  @Test
  public void testDeleteFailure() throws Exception {
    testHttpMethodOnFailure(HttpMethod.DELETE);
  }

  @Test
  public void testHeadSuccess() throws JsonProcessingException {
    testHttpMethodOnSuccess(HttpMethod.HEAD);
  }

  @Test
  public void testHeadFailure() throws JsonProcessingException {
    testHttpMethodOnFailure(HttpMethod.HEAD);
  }

  @Test
  public void testProxyServer() throws IOException {
    int proxyPort = 1070;
    try (ClientAndServer proxyServer = startClientAndServer(proxyPort);
        RESTClient clientWithProxy =
            HTTPClient.builder(ImmutableMap.of())
                .uri(URI)
                .withProxy("localhost", proxyPort)
                .withAuthSession(AuthSession.EMPTY)
                .build()) {
      String path = "v1/config";
      HttpRequest mockRequest =
          request("/" + path).withMethod(HttpMethod.HEAD.name().toUpperCase(Locale.ROOT));
      HttpResponse mockResponse = response().withStatusCode(200);
      proxyServer.when(mockRequest).respond(mockResponse);
      clientWithProxy.head(path, ImmutableMap.of(), (onError) -> {});
      proxyServer.verify(mockRequest, VerificationTimes.exactly(1));
    }
  }

  @Test
  public void testProxyCredentialProviderWithoutProxyServer() {
    assertThatThrownBy(
            () ->
                HTTPClient.builder(ImmutableMap.of())
                    .uri(URI)
                    .withProxyCredentialsProvider(new BasicCredentialsProvider())
                    .build())
        .isInstanceOf(NullPointerException.class)
        .hasMessage("Invalid http client proxy for proxy credentials provider: null");
  }

  @Test
  public void testProxyServerWithNullHostname() {
    assertThatThrownBy(
            () -> HTTPClient.builder(ImmutableMap.of()).uri(URI).withProxy(null, 1070).build())
        .isInstanceOf(NullPointerException.class)
        .hasMessage("Invalid hostname for http client proxy: null");
  }

  @Test
  public void testClientWithProxyProps() throws IOException {
    int proxyPort = 1070;
    try (ClientAndServer proxyServer = startClientAndServer(proxyPort);
        RESTClient clientWithProxy =
            HTTPClient.builder(
                    ImmutableMap.of(
                        HTTPClient.REST_PROXY_HOSTNAME,
                        "localhost",
                        HTTPClient.REST_PROXY_PORT,
                        String.valueOf(proxyPort)))
                .uri(URI)
                .withAuthSession(AuthSession.EMPTY)
                .build()) {
      String path = "v1/config";
      HttpRequest mockRequest =
          request("/" + path).withMethod(HttpMethod.HEAD.name().toUpperCase(Locale.ROOT));
      HttpResponse mockResponse = response().withStatusCode(200);
      proxyServer.when(mockRequest).respond(mockResponse);
      clientWithProxy.head(path, ImmutableMap.of(), (onError) -> {});
      proxyServer.verify(mockRequest, VerificationTimes.exactly(1));
    }
  }

  @Test
  public void testClientWithAuthProxyProps() throws IOException {
    int proxyPort = 1070;
    String authorizedUsername = "test-username";
    String authorizedPassword = "test-password";
    try (ClientAndServer proxyServer =
            startClientAndServer(
                new Configuration()
                    .proxyAuthenticationUsername(authorizedUsername)
                    .proxyAuthenticationPassword(authorizedPassword),
                proxyPort);
        RESTClient clientWithProxy =
            HTTPClient.builder(
                    ImmutableMap.of(
                        HTTPClient.REST_PROXY_HOSTNAME,
                        "localhost",
                        HTTPClient.REST_PROXY_PORT,
                        String.valueOf(proxyPort),
                        HTTPClient.REST_PROXY_USERNAME,
                        authorizedUsername,
                        HTTPClient.REST_PROXY_PASSWORD,
                        authorizedPassword))
                .uri(URI)
                .withAuthSession(AuthSession.EMPTY)
                .build()) {
      String path = "v1/config";
      HttpRequest mockRequest =
          request("/" + path).withMethod(HttpMethod.HEAD.name().toUpperCase(Locale.ROOT));
      HttpResponse mockResponse = response().withStatusCode(200);
      proxyServer.when(mockRequest).respond(mockResponse);
      clientWithProxy.head(path, ImmutableMap.of(), (onError) -> {});
      proxyServer.verify(mockRequest, VerificationTimes.exactly(1));
    }
  }

  @Test
  public void testProxyAuthenticationFailure() throws IOException {
    int proxyPort = 1050;
    String proxyHostName = "localhost";
    String authorizedUsername = "test-username";
    String authorizedPassword = "test-password";
    String invalidPassword = "invalid-password";

    HttpHost proxy = new HttpHost(proxyHostName, proxyPort);
    BasicCredentialsProvider credentialsProvider = new BasicCredentialsProvider();
    credentialsProvider.setCredentials(
        new AuthScope(proxy),
        new UsernamePasswordCredentials(authorizedUsername, invalidPassword.toCharArray()));

    try (RESTClient clientWithProxy =
            HTTPClient.builder(ImmutableMap.of())
                .uri(URI)
                .withProxy(proxyHostName, proxyPort)
                .withProxyCredentialsProvider(credentialsProvider)
                .withAuthSession(AuthSession.EMPTY)
                .build();
        ClientAndServer proxyServer =
            startClientAndServer(
                new Configuration()
                    .proxyAuthenticationUsername(authorizedUsername)
                    .proxyAuthenticationPassword(authorizedPassword),
                proxyPort)) {

      ErrorHandler onError =
          new ErrorHandler() {
            @Override
            public ErrorResponse parseResponse(int code, String responseBody) {
              return null;
            }

            @Override
            public void accept(ErrorResponse errorResponse) {
              throw new RuntimeException(errorResponse.message() + " - " + errorResponse.code());
            }
          };

      assertThatThrownBy(
              () -> clientWithProxy.get("v1/config", Item.class, ImmutableMap.of(), onError))
          .isInstanceOf(RuntimeException.class)
          .hasMessage(
              "%s - %s",
              "Proxy Authentication Required", HttpStatus.SC_PROXY_AUTHENTICATION_REQUIRED);
    }
  }

  @Test
  public void testSocketAndConnectionTimeoutSet() {
    long connectionTimeoutMs = 10L;
    int socketTimeoutMs = 10;
    Map<String, String> properties =
        ImmutableMap.of(
            HTTPClient.REST_CONNECTION_TIMEOUT_MS, String.valueOf(connectionTimeoutMs),
            HTTPClient.REST_SOCKET_TIMEOUT_MS, String.valueOf(socketTimeoutMs));

    ConnectionConfig connectionConfig = HTTPClient.configureConnectionConfig(properties);
    assertThat(connectionConfig).isNotNull();
    assertThat(connectionConfig.getConnectTimeout().getDuration()).isEqualTo(connectionTimeoutMs);
    assertThat(connectionConfig.getSocketTimeout().getDuration()).isEqualTo(socketTimeoutMs);
  }

  @Test
  public void testMaxConnectionSettingsFromProperties() {
    int maxConnections = 10;
    int maxConnectionPerRoute = 5;
    Map<String, String> properties =
        ImmutableMap.of(
            HTTPClient.REST_MAX_CONNECTIONS, String.valueOf(maxConnections),
            HTTPClient.REST_MAX_CONNECTIONS_PER_ROUTE, String.valueOf(maxConnectionPerRoute));

    HttpClientConnectionManager connectionManager =
        HTTPClient.configureConnectionManager(properties);
    assertThat(connectionManager).isInstanceOf(PoolingHttpClientConnectionManager.class);
    PoolingHttpClientConnectionManager poolingHttpClientConnectionManager =
        (PoolingHttpClientConnectionManager) connectionManager;
    assertThat(poolingHttpClientConnectionManager.getMaxTotal()).isEqualTo(maxConnections);
    assertThat(poolingHttpClientConnectionManager.getDefaultMaxPerRoute())
        .isEqualTo(maxConnectionPerRoute);
  }

  @Test
  public void testMaxConnectionSettingsFromDefaults() {
    Map<String, String> properties = ImmutableMap.of();
    HttpClientConnectionManager connectionManager =
        HTTPClient.configureConnectionManager(properties);
    assertThat(connectionManager).isInstanceOf(PoolingHttpClientConnectionManager.class);
    PoolingHttpClientConnectionManager poolingHttpClientConnectionManager =
        (PoolingHttpClientConnectionManager) connectionManager;
    assertThat(poolingHttpClientConnectionManager.getMaxTotal())
        .isEqualTo(HTTPClient.REST_MAX_CONNECTIONS_DEFAULT);
    assertThat(poolingHttpClientConnectionManager.getDefaultMaxPerRoute())
        .isEqualTo(HTTPClient.REST_MAX_CONNECTIONS_PER_ROUTE_DEFAULT);
  }

  @Test
  public void testLoadTLSConfigurer() {
    Map<String, String> properties =
        ImmutableMap.of(HTTPClient.REST_TLS_CONFIGURER, DefaultTLSConfigurer.class.getName());
    HttpClientConnectionManager connectionManager =
        HTTPClient.configureConnectionManager(properties);
    assertThat(connectionManager).isInstanceOf(PoolingHttpClientConnectionManager.class);
    assertThat(DefaultTLSConfigurer.count).isEqualTo(1);
  }

  @Test
  public void testLoadTLSConfigurerNoArgConstructorNotFound() {
    Map<String, String> properties =
        ImmutableMap.of(
            HTTPClient.REST_TLS_CONFIGURER, TLSConfigurerMissingNoArgCtor.class.getName());
    assertThatThrownBy(() -> HTTPClient.configureConnectionManager(properties))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageStartingWith("Cannot initialize TLSConfigurer implementation")
        .hasMessageContaining(
            "NoSuchMethodException: org.apache.iceberg.rest.TestHTTPClient$TLSConfigurerMissingNoArgCtor.<init>()");
  }

  @Test
  public void testLoadTLSConfigurerClassNotFound() {
    Map<String, String> properties =
        ImmutableMap.of(HTTPClient.REST_TLS_CONFIGURER, "TLSConfigurerDoesNotExist");
    assertThatThrownBy(() -> HTTPClient.configureConnectionManager(properties))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageStartingWith("Cannot initialize TLSConfigurer implementation")
        .hasMessageContaining("java.lang.ClassNotFoundException: TLSConfigurerDoesNotExist");
  }

  @Test
  public void testLoadTLSConfigurerNotImplementTLSConfigurer() {
    Map<String, String> properties =
        ImmutableMap.of(HTTPClient.REST_TLS_CONFIGURER, Object.class.getName());
    assertThatThrownBy(() -> HTTPClient.configureConnectionManager(properties))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageStartingWith("Cannot initialize TLSConfigurer")
        .hasMessageContaining("does not implement TLSConfigurer");
  }

  /** A TLSConfigurer that relies on the default (built-in) JSSE verifier. */
  public static class BuiltInHostnameVerifierTLSConfigurer implements TLSConfigurer {

    @Override
    public SSLContext sslContext() {
      return mockServerSSLContext();
    }
  }

  /** A TLSConfigurer that overrides hostnameVerifier() to return a custom verifier. */
  public static class CustomHostnameVerifierTLSConfigurer implements TLSConfigurer {

    @Override
    public SSLContext sslContext() {
      return mockServerSSLContext();
    }

    @Override
    public HostnameVerifier hostnameVerifier() {
      return NoopHostnameVerifier.INSTANCE;
    }
  }

  private static SSLContext mockServerSSLContext() {
    try {
      KeyStore keyStore =
          new KeyStoreFactory(Configuration.configuration(), new MockServerLogger())
              .loadOrCreateKeyStore();
      TrustManagerFactory tmf =
          TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
      tmf.init(keyStore);
      SSLContext sslContext = SSLContext.getInstance("TLSv1.2");
      sslContext.init(null, tmf.getTrustManagers(), null);
      return sslContext;
    } catch (Exception e) {
      throw new RuntimeException("Failed to create SSLContext", e);
    }
  }

  @Test
  public void testTLSConfigurerHostnameVerifier(@TempDir Path temp) throws IOException {

    // Start a dedicated MockServer with a certificate that does NOT include
    // 127.0.0.1 or localhost in its SANs.
    Configuration tlsConfig = Configuration.configuration();
    tlsConfig.proactivelyInitialiseTLS(true);
    tlsConfig.preventCertificateDynamicUpdate(true);
    tlsConfig.sslCertificateDomainName("example.com");
    tlsConfig.sslSubjectAlternativeNameIps(Sets.newHashSet("1.2.3.4"));
    tlsConfig.sslSubjectAlternativeNameDomains(Sets.newHashSet("example.com"));
    tlsConfig.directoryToSaveDynamicSSLCertificate(temp.toFile().getAbsolutePath());

    int tlsPort = PORT + 1;
    try (ClientAndServer server = startClientAndServer(tlsConfig, tlsPort)) {

      String path = "tls/hostname-verifier/path";
      HttpRequest mockRequest =
          request()
              .withPath("/" + path)
              .withMethod(HttpMethod.HEAD.name().toUpperCase(Locale.ROOT));
      HttpResponse mockResponse = response().withStatusCode(200).withBody("TLS response");
      server.when(mockRequest).respond(mockResponse);

      // With no custom hostnameVerifier (null), the BUILTIN policy is used automatically,
      // so the JSSE built-in verifier rejects the connection because the SANs don't match
      try (HTTPClient builtInVerifierClient =
          HTTPClient.builder(
                  Map.of(
                      HTTPClient.REST_TLS_CONFIGURER,
                      BuiltInHostnameVerifierTLSConfigurer.class.getName()))
              .uri(String.format("https://127.0.0.1:%d", tlsPort))
              .withAuthSession(AuthSession.EMPTY)
              .build()) {
        assertThatThrownBy(() -> builtInVerifierClient.head(path, Map.of(), (unused) -> {}))
            .rootCause()
            .isInstanceOf(CertificateException.class)
            .hasMessage("No subject alternative names matching IP address 127.0.0.1 found");
      }

      // With a custom hostnameVerifier (NoopHostnameVerifier), the CLIENT policy is used
      // automatically, so hostname verification is bypassed and the request succeeds
      try (HTTPClient customVerifierClient =
          HTTPClient.builder(
                  Map.of(
                      HTTPClient.REST_TLS_CONFIGURER,
                      CustomHostnameVerifierTLSConfigurer.class.getName()))
              .uri(String.format("https://127.0.0.1:%d", tlsPort))
              .withAuthSession(AuthSession.EMPTY)
              .build()) {
        assertThatCode(() -> customVerifierClient.head(path, Map.of(), (unused) -> {}))
            .doesNotThrowAnyException();
      }
    }
  }

  @Test
  public void testSocketTimeout() throws IOException {
    long socketTimeoutMs = 2000L;
    Map<String, String> properties =
        ImmutableMap.of(HTTPClient.REST_SOCKET_TIMEOUT_MS, String.valueOf(socketTimeoutMs));
    String path = "socket/timeout/path";

    try (HTTPClient client =
        HTTPClient.builder(properties).uri(URI).withAuthSession(AuthSession.EMPTY).build()) {
      HttpRequest mockRequest =
          request()
              .withPath("/" + path)
              .withMethod(HttpMethod.HEAD.name().toUpperCase(Locale.ROOT));
      // Setting a response delay of 5 seconds to simulate hitting the configured socket timeout of
      // 2 seconds
      HttpResponse mockResponse =
          response()
              .withStatusCode(200)
              .withBody("Delayed response")
              .withDelay(TimeUnit.MILLISECONDS, 5000);
      mockServer.when(mockRequest).respond(mockResponse);

      assertThatThrownBy(() -> client.head(path, ImmutableMap.of(), (unused) -> {}))
          .cause()
          .isInstanceOf(SocketTimeoutException.class)
          .hasMessage("Read timed out");
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {HTTPClient.REST_CONNECTION_TIMEOUT_MS, HTTPClient.REST_SOCKET_TIMEOUT_MS})
  public void testInvalidTimeout(String timeoutMsType) {
    String invalidTimeoutMs = "invalidMs";
    assertThatThrownBy(
            () ->
                HTTPClient.builder(ImmutableMap.of(timeoutMsType, invalidTimeoutMs))
                    .uri(URI)
                    .build())
        .isInstanceOf(NumberFormatException.class)
        .hasMessage("For input string: \"%s\"", invalidTimeoutMs);

    String invalidNegativeTimeoutMs = "-1";
    assertThatThrownBy(
            () ->
                HTTPClient.builder(ImmutableMap.of(timeoutMsType, invalidNegativeTimeoutMs))
                    .uri(URI)
                    .build())
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("duration must not be negative: %s", invalidNegativeTimeoutMs);
  }

  @Test
  public void testCloseChild() throws IOException {
    AuthSession authSession = mock(AuthSession.class);
    try (RESTClient child = restClient.withAuthSession(authSession)) {
      assertThat(child).isNotNull().isNotSameAs(restClient);
    }

    verify(authSession, never().description("RESTClient should not close the AuthSession")).close();
    assertThatCode(() -> testHttpMethodOnSuccess(HttpMethod.POST))
        .as("Parent RESTClient should still be operational after child is closed")
        .doesNotThrowAnyException();
  }

  @ParameterizedTest
  @EnumSource(HttpMethod.class)
  public void testRetryIdemmpotentMethods(HttpMethod method) throws JsonProcessingException {
    assumeThat(method.name().equals("GET") || method.name().equals("HEAD"))
        .as("Only GET and HEAD methods are idempotent")
        .isTrue();
    ResourcePaths paths = ResourcePaths.forCatalogProperties(Map.of());
    ErrorHandler errorHandler = (ErrorHandler) ErrorHandlers.defaultErrorHandler();
    String path = paths.table(TableIdentifier.of("ns", "table"));
    Item loadTableRequestBody = new Item(0L, "load table");

    // First request will respond with a 504 (Gateway Timeout)
    addRequestTestCaseAndGetPath(path, method, loadTableRequestBody, HttpStatus.SC_GATEWAY_TIMEOUT);

    // Second request will respond with a 200 (OK)
    addRequestTestCaseAndGetPath(path, method, loadTableRequestBody, HttpStatus.SC_OK);

    // No exception should be thrown, and the second request should succeed
    doExecuteRequest(method, path, loadTableRequestBody, errorHandler, headers -> {});
  }

  @Test
  public void responseHeadersAreReadWithoutRegardToCase() throws JsonProcessingException {
    String path = "response_header_case";
    // A server may write a field name in any case, and over HTTP/2 it has to be lowercase, so the
    // spelling it chose must not decide whether a caller can find the header.
    mockServer
        .when(
            request("/" + path)
                .withMethod("GET")
                .withHeader("Authorization", "Bearer " + BEARER_AUTH_TOKEN),
            Times.exactly(1))
        .respond(
            response()
                .withStatusCode(200)
                .withBody(MAPPER.writeValueAsString(new Item(0L, "hank")))
                .withHeader("etag", "W/\"1\""));

    AtomicReference<Map<String, String>> responseHeaders = new AtomicReference<>();
    doExecuteRequest(HttpMethod.GET, path, null, mock(ErrorHandler.class), responseHeaders::set);

    assertThat(responseHeaders.get().get(HttpHeaders.ETAG)).isEqualTo("W/\"1\"");
    assertThat(responseHeaders.get().get("etag")).isEqualTo("W/\"1\"");
  }

  @ParameterizedTest
  @ValueSource(strings = {"Content-Type", "content-type"})
  void explicitContentTypeOverridesDefault(String name) throws IOException {
    String path = "explicit_content_type_" + (name.equals("Content-Type") ? "same" : "mixed");
    mockServer.when(request("/" + path)).respond(response().withStatusCode(200));

    try (HTTPClient client =
        HTTPClient.builder(Map.of()).uri(URI).withAuthSession(AuthSession.EMPTY).build()) {
      client.head(path, Map.of(name, "application/custom"), mock(ErrorHandler.class));
    }

    HttpRequest[] requests = mockServer.retrieveRecordedRequests(request("/" + path));
    assertThat(requests).hasSize(1);
    assertThat(requests[0].getHeaderList())
        .filteredOn(header -> header.getName().getValue().equalsIgnoreCase("Content-Type"))
        .singleElement()
        .satisfies(
            header ->
                assertThat(header.getValues())
                    .extracting(value -> value.getValue())
                    .containsExactly("application/custom"));
  }

  @ParameterizedTest
  @ValueSource(strings = {"X-Tenant", "x-tenant"})
  void explicitHeaderOverridesBase(String name) throws IOException {
    String path = "explicit_tenant_" + (name.equals("X-Tenant") ? "same" : "mixed");
    mockServer.when(request("/" + path)).respond(response().withStatusCode(200));

    try (HTTPClient client =
        HTTPClient.builder(Map.of())
            .uri(URI)
            .withHeader("X-Tenant", "base")
            .withAuthSession(AuthSession.EMPTY)
            .build()) {
      client.head(path, Map.of(name, "specific"), mock(ErrorHandler.class));
    }

    HttpRequest[] requests = mockServer.retrieveRecordedRequests(request("/" + path));
    assertThat(requests).hasSize(1);
    assertThat(requests[0].getHeaderList())
        .filteredOn(header -> header.getName().getValue().equalsIgnoreCase("X-Tenant"))
        .singleElement()
        .satisfies(
            header ->
                assertThat(header.getValues())
                    .extracting(value -> value.getValue())
                    .containsExactly("specific"));
  }

  @ParameterizedTest
  @ValueSource(strings = {"Content-Type", "content-type"})
  void defaultContentTypeOverridesBase(String name) throws IOException {
    String path = "base_content_type_" + (name.equals("Content-Type") ? "same" : "mixed");
    mockServer.when(request("/" + path)).respond(response().withStatusCode(200));

    try (HTTPClient client =
        HTTPClient.builder(Map.of())
            .uri(URI)
            .withHeader(name, "application/custom")
            .withAuthSession(AuthSession.EMPTY)
            .build()) {
      client.head(path, Map.of(), mock(ErrorHandler.class));
    }

    HttpRequest[] requests = mockServer.retrieveRecordedRequests(request("/" + path));
    assertThat(requests).hasSize(1);
    assertThat(requests[0].getHeaderList())
        .filteredOn(header -> header.getName().getValue().equalsIgnoreCase("Content-Type"))
        .singleElement()
        .satisfies(
            header ->
                assertThat(header.getValues())
                    .extracting(value -> value.getValue())
                    .containsExactly("application/json"));
  }

  @ParameterizedTest
  @NullSource
  @ValueSource(strings = {"PT9999999999999H", "PT99999999999999999999H", "garbage", "30m", ""})
  public void invalidIdempotencyKeyLifetimeIsIgnored(String value) {
    assertThat(HTTPClient.parseKeyLifetime(value)).isNull();
  }

  @ParameterizedTest
  @ValueSource(strings = {"PT0S", "PT-5M", "-PT5M"})
  public void nonPositiveIdempotencyKeyLifetimeReturnsZero(String value) {
    assertThat(HTTPClient.parseKeyLifetime(value)).isEqualTo(Duration.ZERO);
  }

  @Test
  public void validIdempotencyKeyLifetimeIsParsed() {
    assertThat(HTTPClient.parseKeyLifetime("PT30M")).isEqualTo(Duration.ofMinutes(30));
  }

  public static void testHttpMethodOnSuccess(HttpMethod method) throws JsonProcessingException {
    Item body = new Item(0L, "hank");
    int statusCode = 200;

    ErrorHandler onError = mock(ErrorHandler.class);
    doThrow(new RuntimeException("Failure response")).when(onError).accept(any());

    String path = addRequestTestCaseAndGetPath(method, body, statusCode);

    Item successResponse =
        doExecuteRequest(method, path, body, onError, h -> assertThat(h).isNotEmpty());

    if (method.usesRequestBody()) {
      assertThat(body)
          .as("On a successful " + method + ", the correct response body should be returned")
          .isEqualTo(successResponse);
    }

    verify(onError, never()).accept(any());
  }

  public static void testHttpMethodOnFailure(HttpMethod method) throws JsonProcessingException {
    Item body = new Item(0L, "hank");
    int statusCode = 404;

    ErrorHandler onError = mock(ErrorHandler.class);
    doThrow(
            new RuntimeException(
                String.format(
                    "Called error handler for method %s due to status code: %d",
                    method, statusCode)))
        .when(onError)
        .accept(any());

    String path = addRequestTestCaseAndGetPath(method, body, statusCode);

    assertThatThrownBy(() -> doExecuteRequest(method, path, body, onError, h -> {}))
        .isInstanceOf(RuntimeException.class)
        .hasMessage(
            "Called error handler for method %s due to status code: %d", method, statusCode);

    verify(onError).accept(any());
  }

  /**
   * Adds a request that the mock server can match against, using the HTTP method, request body, and
   * status code to define behavior. This method generates a unique path (based on the method and
   * success/failure outcome) so the client can call it during tests.
   *
   * <p>Note: This will only add one exact request test case, i.e., the response will only be
   * returned for the next matching invocation of the path.
   */
  private static String addRequestTestCaseAndGetPath(HttpMethod method, Item body, int statusCode)
      throws JsonProcessingException {

    // Build the path route, which must be unique per test case.
    boolean isSuccess = statusCode == 200;
    // Using different paths keeps the expectations unique for the test's mock server
    String pathName = isSuccess ? "success" : "failure";
    String path = String.format("%s_%s", method, pathName);

    return addRequestTestCaseAndGetPath(path, method, body, statusCode);
  }

  /**
   * Adds a request that the mock server can match against, using the provided path, method, body,
   * and status code. This version allows custom control over the path used in the test, e.g., in
   * the retry scenario, we need to return different responses for the same path and request.
   *
   * <p>Note: This will only add one exact request test case, i.e., the response will only be
   * returned for the next matching invocation of the path.
   */
  private static String addRequestTestCaseAndGetPath(
      String path, HttpMethod method, Item body, int statusCode) throws JsonProcessingException {
    boolean isSuccess = statusCode == 200;

    // Build the expected request
    String asJson = body != null ? MAPPER.writeValueAsString(body) : null;
    HttpRequest mockRequest =
        request("/" + path)
            .withMethod(method.name().toUpperCase(Locale.ROOT))
            .withHeader("Authorization", "Bearer " + BEARER_AUTH_TOKEN)
            .withHeader(HTTPClient.CLIENT_VERSION_HEADER, icebergBuildFullVersion)
            .withHeader(HTTPClient.CLIENT_GIT_COMMIT_SHORT_HEADER, icebergBuildGitCommitShort)
            .withHeader(USER_AGENT, TEST_USER_AGENT);

    if (method.usesRequestBody()) {
      mockRequest = mockRequest.withBody(asJson);
    }

    // Build the expected response
    HttpResponse mockResponse = response().withStatusCode(statusCode);

    if (method.usesResponseBody()) {
      if (isSuccess) {
        // Simply return the passed in item in the success case.
        mockResponse = mockResponse.withBody(asJson);
      } else {
        ErrorResponse response =
            ErrorResponse.builder().responseCode(statusCode).withMessage("Not found").build();
        mockResponse = mockResponse.withBody(ErrorResponseParser.toJson(response));
      }
    }

    mockServer.when(mockRequest, Times.exactly(1)).respond(mockResponse);

    return path;
  }

  private static Item doExecuteRequest(
      HttpMethod method,
      String path,
      Item body,
      ErrorHandler onError,
      Consumer<Map<String, String>> responseHeaders) {
    Map<String, String> headers = ImmutableMap.of("Authorization", "Bearer " + BEARER_AUTH_TOKEN);
    switch (method) {
      case POST:
        return restClient.post(path, body, Item.class, headers, onError, responseHeaders);
      case GET:
        return restClient.get(
            path, ImmutableMap.of(), Item.class, headers, onError, responseHeaders);
      case HEAD:
        restClient.head(path, headers, onError);
        return null;
      case DELETE:
        return restClient.delete(path, Item.class, () -> headers, onError);
      default:
        throw new IllegalArgumentException(String.format("Invalid method: %s", method));
    }
  }

  public static class Item implements RESTRequest, RESTResponse {

    private Long id;
    private String data;

    // Required for Jackson deserialization
    @SuppressWarnings("unused")
    public Item() {}

    public Item(Long id, String data) {
      this.id = id;
      this.data = data;
    }

    @Override
    public void validate() {}

    @Override
    public int hashCode() {
      return Objects.hash(id, data);
    }

    @Override
    public boolean equals(Object o) {
      if (this == o) {
        return true;
      }
      if (o == null || getClass() != o.getClass()) {
        return false;
      }
      Item item = (Item) o;
      return Objects.equals(id, item.id) && Objects.equals(data, item.data);
    }
  }
}
