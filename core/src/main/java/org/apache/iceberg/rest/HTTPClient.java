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

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.ObjectReader;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.net.URISyntaxException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.format.DateTimeParseException;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import javax.net.ssl.HostnameVerifier;
import org.apache.hc.client5.http.auth.AuthScope;
import org.apache.hc.client5.http.auth.CredentialsProvider;
import org.apache.hc.client5.http.auth.UsernamePasswordCredentials;
import org.apache.hc.client5.http.classic.methods.HttpUriRequestBase;
import org.apache.hc.client5.http.config.ConnectionConfig;
import org.apache.hc.client5.http.impl.auth.BasicCredentialsProvider;
import org.apache.hc.client5.http.impl.classic.CloseableHttpClient;
import org.apache.hc.client5.http.impl.classic.HttpClientBuilder;
import org.apache.hc.client5.http.impl.classic.HttpClients;
import org.apache.hc.client5.http.impl.io.PoolingHttpClientConnectionManagerBuilder;
import org.apache.hc.client5.http.io.HttpClientConnectionManager;
import org.apache.hc.client5.http.protocol.HttpClientContext;
import org.apache.hc.client5.http.ssl.DefaultClientTlsStrategy;
import org.apache.hc.client5.http.ssl.HostnameVerificationPolicy;
import org.apache.hc.client5.http.ssl.TlsSocketStrategy;
import org.apache.hc.core5.http.ClassicHttpResponse;
import org.apache.hc.core5.http.ContentType;
import org.apache.hc.core5.http.Header;
import org.apache.hc.core5.http.HttpHeaders;
import org.apache.hc.core5.http.HttpHost;
import org.apache.hc.core5.http.HttpStatus;
import org.apache.hc.core5.http.ParseException;
import org.apache.hc.core5.http.impl.EnglishReasonPhraseCatalog;
import org.apache.hc.core5.http.io.entity.EntityUtils;
import org.apache.hc.core5.http.io.entity.StringEntity;
import org.apache.hc.core5.http.protocol.HttpContext;
import org.apache.hc.core5.io.CloseMode;
import org.apache.hc.core5.reactor.ssl.SSLBufferMode;
import org.apache.iceberg.IcebergBuild;
import org.apache.iceberg.common.DynConstructors;
import org.apache.iceberg.exceptions.RESTException;
import org.apache.iceberg.relocated.com.google.common.annotations.VisibleForTesting;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.relocated.com.google.common.base.Splitter;
import org.apache.iceberg.relocated.com.google.common.base.Strings;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.rest.HTTPRequest.HTTPMethod;
import org.apache.iceberg.rest.auth.AuthSession;
import org.apache.iceberg.rest.auth.TLSConfigurer;
import org.apache.iceberg.rest.responses.ErrorResponse;
import org.apache.iceberg.util.PropertyUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** An HttpClient for usage with the REST catalog. */
public class HTTPClient extends BaseHTTPClient {

  private static final Logger LOG = LoggerFactory.getLogger(HTTPClient.class);
  @VisibleForTesting static final String CLIENT_VERSION_HEADER = "X-Client-Version";

  @VisibleForTesting
  static final String CLIENT_GIT_COMMIT_SHORT_HEADER = "X-Client-Git-Commit-Short";

  private static final String REST_MAX_RETRIES = "rest.client.max-retries";
  static final String REST_IDEMPOTENCY_KEY_LIFETIME = "rest.client.idempotency-key-lifetime";
  static final String REST_MAX_CONNECTIONS = "rest.client.max-connections";
  static final int REST_MAX_CONNECTIONS_DEFAULT = 100;
  static final String REST_MAX_CONNECTIONS_PER_ROUTE = "rest.client.connections-per-route";
  static final int REST_MAX_CONNECTIONS_PER_ROUTE_DEFAULT = 100;
  static final String REST_PROXY_HOSTNAME = "rest.client.proxy.hostname";
  static final String REST_PROXY_PORT = "rest.client.proxy.port";
  static final String REST_PROXY_USERNAME = "rest.client.proxy.username";
  static final String REST_PROXY_PASSWORD = "rest.client.proxy.password";
  static final String REST_USER_AGENT = "rest.client.user-agent";

  @VisibleForTesting
  static final String REST_CONNECTION_TIMEOUT_MS = "rest.client.connection-timeout-ms";

  @VisibleForTesting static final String REST_SOCKET_TIMEOUT_MS = "rest.client.socket-timeout-ms";

  static final String REST_TLS_CONFIGURER = "rest.client.tls.configurer-impl";
  static final String REST_TLS_PROFILES_PREFIX = "rest.client.tls.profiles.";
  static final String TLS_PROFILE_HOSTS = "hosts";
  static final String TLS_PROFILE_CONFIGURER = "configurer-impl";
  private static final int DEFAULT_HTTPS_PORT = 443;

  private final URI baseUri;
  private final CloseableHttpClient httpClient;
  private final Map<String, String> baseHeaders;
  private final ObjectMapper mapper;
  private final AuthSession authSession;
  private final boolean isRootClient;
  private final ConcurrentMap<Class<?>, ObjectReader> objectReaderCache = Maps.newConcurrentMap();

  private HTTPClient(
      URI baseUri,
      HttpHost proxy,
      CredentialsProvider proxyCredsProvider,
      Map<String, String> baseHeaders,
      ObjectMapper objectMapper,
      Map<String, String> properties,
      HttpClientConnectionManager connectionManager,
      AuthSession session) {
    this.baseUri = baseUri;
    this.baseHeaders = baseHeaders;
    this.mapper = objectMapper;
    this.authSession = session;

    HttpClientBuilder clientBuilder = HttpClients.custom();

    clientBuilder.setConnectionManager(connectionManager);

    int maxRetries = PropertyUtil.propertyAsInt(properties, REST_MAX_RETRIES, 5);
    Duration keyLifetime = parseKeyLifetime(properties.get(REST_IDEMPOTENCY_KEY_LIFETIME));
    clientBuilder.setRetryStrategy(
        new ExponentialHttpRequestRetryStrategy(maxRetries, keyLifetime));

    String userAgent = PropertyUtil.propertyAsString(properties, REST_USER_AGENT, null);
    if (userAgent != null) {
      clientBuilder.setUserAgent(userAgent);
    }

    if (proxy != null) {
      if (proxyCredsProvider != null) {
        clientBuilder.setDefaultCredentialsProvider(proxyCredsProvider);
      }

      clientBuilder.setProxy(proxy);
    }

    this.httpClient = clientBuilder.build();
    this.isRootClient = true;
  }

  /**
   * Constructor for creating a child HTTPClient associated with an AuthSession. The returned child
   * shares the same base uri, mapper, and HTTP client as the parent, thus not requiring any
   * additional resource allocation.
   */
  private HTTPClient(HTTPClient parent, AuthSession authSession) {
    this.baseUri = parent.baseUri;
    this.httpClient = parent.httpClient;
    this.mapper = parent.mapper;
    this.baseHeaders = parent.baseHeaders;
    this.authSession = authSession;
    this.isRootClient = false;
  }

  @Override
  public HTTPClient withAuthSession(AuthSession session) {
    Preconditions.checkNotNull(session, "Invalid auth session: null");
    return new HTTPClient(this, session);
  }

  @VisibleForTesting
  static Duration parseKeyLifetime(String lifetime) {
    if (lifetime == null) {
      return null;
    }
    try {
      Duration parsed = Duration.parse(lifetime);
      if (parsed.isZero() || parsed.isNegative()) {
        // Non-positive window: never retry keyed requests (null would instead disable the bound).
        return Duration.ZERO;
      }
      if (parsed.compareTo(Duration.ofMillis(Long.MAX_VALUE)) > 0) {
        LOG.warn("Ignoring out-of-range idempotency-key lifetime: {}", lifetime);
        return null;
      }
      return parsed;
    } catch (DateTimeParseException | ArithmeticException e) {
      LOG.warn("Ignoring malformed idempotency-key lifetime: {}", lifetime, e);
      return null;
    }
  }

  private static String extractResponseBodyAsString(ClassicHttpResponse response) {
    try {
      if (response.getEntity() == null) {
        return null;
      }

      // EntityUtils.toString returns null when HttpEntity.getContent returns null.
      return EntityUtils.toString(response.getEntity(), StandardCharsets.UTF_8);
    } catch (IOException | ParseException e) {
      throw new RESTException(e, "Failed to convert HTTP response body to string");
    }
  }

  private static boolean isSuccessful(ClassicHttpResponse response) {
    int code = response.getCode();
    return code == HttpStatus.SC_OK
        || code == HttpStatus.SC_ACCEPTED
        || code == HttpStatus.SC_NO_CONTENT
        || code == HttpStatus.SC_NOT_MODIFIED;
  }

  private static ErrorResponse buildDefaultErrorResponse(ClassicHttpResponse response) {
    String responseReason = response.getReasonPhrase();
    String message =
        responseReason != null && !responseReason.isEmpty()
            ? responseReason
            : EnglishReasonPhraseCatalog.INSTANCE.getReason(response.getCode(), null /* ignored */);
    String type = "RESTException";
    return ErrorResponse.builder()
        .responseCode(response.getCode())
        .withMessage(message)
        .withType(type)
        .build();
  }

  // Process a failed response through the provided errorHandler, and throw a RESTException if the
  // provided error handler doesn't already throw.
  private static void throwFailure(
      ClassicHttpResponse response, String responseBody, Consumer<ErrorResponse> errorHandler) {
    ErrorResponse errorResponse = null;

    if (responseBody != null) {
      try {
        if (errorHandler instanceof ErrorHandler) {
          errorResponse =
              ((ErrorHandler) errorHandler).parseResponse(response.getCode(), responseBody);
        } else {
          LOG.warn(
              "Unknown error handler {}, response body won't be parsed",
              errorHandler.getClass().getName());
          errorResponse =
              ErrorResponse.builder()
                  .responseCode(response.getCode())
                  .withMessage(responseBody)
                  .build();
        }

      } catch (UncheckedIOException | IllegalArgumentException e) {
        // It's possible to receive a non-successful response that isn't a properly defined
        // ErrorResponse
        // without any bugs in the server implementation. So we ignore this exception and build an
        // error
        // response for the user.
        //
        // For example, the connection could time out before every reaching the server, in which
        // case we'll
        // likely get a 5xx with the load balancers default 5xx response.
        LOG.error("Failed to parse an error response. Will create one instead.", e);
      }
    }

    if (errorResponse == null) {
      errorResponse = buildDefaultErrorResponse(response);
    }

    errorHandler.accept(errorResponse);

    // Throw an exception in case the provided error handler does not throw.
    throw new RESTException("Unhandled error: %s", errorResponse);
  }

  @Override
  protected HTTPRequest buildRequest(
      HTTPMethod method,
      String path,
      Map<String, String> queryParams,
      Map<String, String> headers,
      Object body) {

    ImmutableHTTPRequest.Builder builder =
        ImmutableHTTPRequest.builder()
            .baseUri(baseUri)
            .mapper(mapper)
            .method(method)
            .path(path)
            .body(body)
            .queryParameters(queryParams == null ? Map.of() : queryParams);

    Map<String, String> allHeaders = Maps.newTreeMap(String.CASE_INSENSITIVE_ORDER);
    if (headers != null) {
      allHeaders.putAll(headers);
    }

    allHeaders.putIfAbsent(HttpHeaders.ACCEPT, ContentType.APPLICATION_JSON.getMimeType());

    // Many systems require that content type is set regardless and will fail,
    // even on an empty bodied request.
    // Encode maps as form data (application/x-www-form-urlencoded),
    // and other requests are assumed to contain JSON bodies (application/json).
    ContentType mimeType =
        body instanceof Map
            ? ContentType.APPLICATION_FORM_URLENCODED
            : ContentType.APPLICATION_JSON;
    allHeaders.putIfAbsent(HttpHeaders.CONTENT_TYPE, mimeType.getMimeType());

    // Apply base headers now to mimic the behavior of
    // org.apache.hc.client5.http.protocol.RequestDefaultHeaders
    // We want these headers applied *before* the AuthSession authenticates the request.
    if (baseHeaders != null) {
      baseHeaders.forEach(allHeaders::putIfAbsent);
    }

    Preconditions.checkState(authSession != null, "Invalid auth session: null");
    return authSession.authenticate(builder.headers(HTTPHeaders.of(allHeaders)).build());
  }

  @Override
  protected <T extends RESTResponse> T execute(
      HTTPRequest req,
      Class<T> responseType,
      Consumer<ErrorResponse> errorHandler,
      Consumer<Map<String, String>> responseHeaders) {
    return execute(
        req, responseType, errorHandler, responseHeaders, ParserContext.builder().build());
  }

  @Override
  protected <T extends RESTResponse> T execute(
      HTTPRequest req,
      Class<T> responseType,
      Consumer<ErrorResponse> errorHandler,
      Consumer<Map<String, String>> responseHeaders,
      ParserContext parserContext) {
    HttpUriRequestBase request = new HttpUriRequestBase(req.method().name(), req.requestUri());

    req.headers().entries().forEach(e -> request.addHeader(e.name(), e.value()));

    String encodedBody = req.encodedBody();
    if (encodedBody != null) {
      request.setEntity(new StringEntity(encodedBody));
    }

    HttpContext context = HttpClientContext.create();
    // Record first-send time so the retry strategy bounds keyed retries to the key lifetime.
    context.setAttribute(
        ExponentialHttpRequestRetryStrategy.FIRST_ATTEMPT_EPOCH, System.currentTimeMillis());
    try {
      return httpClient.execute(
          request,
          context,
          response ->
              handleResponse(
                  req, response, responseType, errorHandler, responseHeaders, parserContext));
    } catch (IOException e) {
      throw new RESTException(e, "Error occurred while processing %s request", req.method());
    }
  }

  private <T extends RESTResponse> T handleResponse(
      HTTPRequest request,
      ClassicHttpResponse response,
      Class<T> responseType,
      Consumer<ErrorResponse> errorHandler,
      Consumer<Map<String, String>> responseHeaders,
      ParserContext parserContext)
      throws IOException {
    // Field names are case-insensitive (RFC 9110), so callers cannot rely on the spelling a
    // server chose to look a header up.
    Map<String, String> respHeaders = Maps.newTreeMap(String.CASE_INSENSITIVE_ORDER);
    for (Header header : response.getHeaders()) {
      respHeaders.put(header.getName(), header.getValue());
    }

    responseHeaders.accept(respHeaders);

    // Skip parsing the response stream for any successful request not expecting a response body
    if (emptyBody(response, responseType)) {
      if (response.getCode() == HttpStatus.SC_NOT_MODIFIED
          && !request.headers().contains(HttpHeaders.IF_NONE_MATCH)) {
        // 304-NOT_MODIFIED is used for freshness-aware loading and requires an ETag sent to the
        // server via IF_NONE_MATCH header in the request. If no ETag was sent, we shouldn't
        // receive a 304.
        throw new RESTException(
            "Invalid (NOT_MODIFIED) response for request: method=%s, path=%s",
            request.method(), request.path());
      }

      return null;
    }

    if (!isSuccessful(response)) {
      // The provided error handler is expected to throw, but a RESTException is thrown if not.
      String responseBody = extractResponseBodyAsString(response);
      throwFailure(response, responseBody, errorHandler);
    }

    if (response.getEntity() == null) {
      throw new RESTException(
          "Invalid (null) response body for request (expected %s): method=%s, path=%s, status=%d",
          responseType.getSimpleName(), request.method(), request.path(), response.getCode());
    }

    ObjectReader reader = objectReaderCache.computeIfAbsent(responseType, mapper::readerFor);
    if (parserContext != null && !parserContext.isEmpty()) {
      reader = reader.with(parserContext.toInjectableValues());
    }
    return reader.readValue(response.getEntity().getContent());
  }

  private <T extends RESTResponse> boolean emptyBody(
      ClassicHttpResponse response, Class<T> responseType) {
    return response.getCode() == HttpStatus.SC_NO_CONTENT
        || response.getCode() == HttpStatus.SC_NOT_MODIFIED
        || (responseType == null && isSuccessful(response));
  }

  @Override
  public void close() throws IOException {
    // Do not close the AuthSession as it's managed by the owner of this HTTPClient.
    // Only close the underlying Apache HTTP client if this is a root HTTPClient.
    if (isRootClient) {
      httpClient.close(CloseMode.GRACEFUL);
    }
  }

  @VisibleForTesting
  static HttpClientConnectionManager configureConnectionManager(Map<String, String> properties) {
    return configureConnectionManager(
        properties, loadTlsConfigurer(properties), loadTlsProfiles(properties));
  }

  private static HttpClientConnectionManager configureConnectionManager(
      Map<String, String> properties,
      TLSConfigurer defaultTlsConfigurer,
      Map<HttpHost, TLSConfigurer> tlsConfigurersByTarget) {
    PoolingHttpClientConnectionManagerBuilder connectionManagerBuilder =
        PoolingHttpClientConnectionManagerBuilder.create();
    ConnectionConfig connectionConfig = configureConnectionConfig(properties);
    if (connectionConfig != null) {
      connectionManagerBuilder.setDefaultConnectionConfig(connectionConfig);
    }

    connectionManagerBuilder
        .useSystemProperties()
        .setMaxConnTotal(
            Integer.getInteger(
                REST_MAX_CONNECTIONS,
                PropertyUtil.propertyAsInt(
                    properties, REST_MAX_CONNECTIONS, REST_MAX_CONNECTIONS_DEFAULT)))
        .setMaxConnPerRoute(
            PropertyUtil.propertyAsInt(
                properties,
                REST_MAX_CONNECTIONS_PER_ROUTE,
                REST_MAX_CONNECTIONS_PER_ROUTE_DEFAULT));

    if (!tlsConfigurersByTarget.isEmpty()) {
      TlsSocketStrategy fallback =
          defaultTlsConfigurer != null
              ? tlsSocketStrategy(defaultTlsConfigurer)
              : DefaultClientTlsStrategy.createSystemDefault();
      Map<HttpHost, TlsSocketStrategy> strategiesByTarget = Maps.newHashMap();
      tlsConfigurersByTarget.forEach(
          (target, configurer) -> strategiesByTarget.put(target, tlsSocketStrategy(configurer)));
      connectionManagerBuilder.setTlsSocketStrategy(
          new HostDispatchingTlsStrategy(fallback, strategiesByTarget));
    } else if (defaultTlsConfigurer != null) {
      connectionManagerBuilder.setTlsSocketStrategy(tlsSocketStrategy(defaultTlsConfigurer));
    }

    return connectionManagerBuilder.build();
  }

  private static TlsSocketStrategy tlsSocketStrategy(TLSConfigurer tlsConfigurer) {
    HostnameVerifier customVerifier = tlsConfigurer.hostnameVerifier();
    HostnameVerificationPolicy verificationPolicy =
        customVerifier != null
            ? HostnameVerificationPolicy.CLIENT
            : HostnameVerificationPolicy.BUILTIN;
    return new DefaultClientTlsStrategy(
        tlsConfigurer.sslContext(),
        tlsConfigurer.supportedProtocols(),
        tlsConfigurer.supportedCipherSuites(),
        SSLBufferMode.STATIC,
        verificationPolicy,
        customVerifier);
  }

  private static TLSConfigurer loadTlsConfigurer(Map<String, String> properties) {
    String impl = properties.get(REST_TLS_CONFIGURER);
    return impl != null ? loadTlsConfigurer(impl, properties) : null;
  }

  private static TLSConfigurer loadTlsConfigurer(String impl, Map<String, String> properties) {
    DynConstructors.Ctor<TLSConfigurer> ctor;
    try {
      ctor =
          DynConstructors.builder(TLSConfigurer.class)
              .loader(HTTPClient.class.getClassLoader())
              .impl(impl)
              .buildChecked();
    } catch (NoSuchMethodException e) {
      throw new IllegalArgumentException(
          String.format(
              "Cannot initialize TLSConfigurer implementation %s: %s", impl, e.getMessage()),
          e);
    }

    TLSConfigurer configurer;
    try {
      configurer = ctor.newInstance();
    } catch (ClassCastException e) {
      throw new IllegalArgumentException(
          String.format(
              "Cannot initialize TLSConfigurer, %s does not implement TLSConfigurer.", impl),
          e);
    }

    configurer.initialize(properties);

    return configurer;
  }

  /**
   * Loads the TLS configurers of the profiles under {@link #REST_TLS_PROFILES_PREFIX}, keyed by
   * {@link HostDispatchingTlsStrategy#target(String, int)}.
   */
  @VisibleForTesting
  static Map<HttpHost, TLSConfigurer> loadTlsProfiles(Map<String, String> properties) {
    Map<String, Map<String, String>> profiles = Maps.newTreeMap();
    PropertyUtil.propertiesWithPrefix(properties, REST_TLS_PROFILES_PREFIX)
        .forEach(
            (key, value) -> {
              int dot = key.indexOf('.');
              Preconditions.checkArgument(
                  dot > 0 && dot < key.length() - 1,
                  "Invalid TLS profile property: %s%s",
                  REST_TLS_PROFILES_PREFIX,
                  key);
              profiles
                  .computeIfAbsent(key.substring(0, dot), name -> Maps.newHashMap())
                  .put(key.substring(dot + 1), value);
            });

    Map<HttpHost, String> profilesByTarget = Maps.newHashMap();
    ImmutableMap.Builder<HttpHost, TLSConfigurer> configurersByTarget = ImmutableMap.builder();
    profiles.forEach(
        (name, profileProperties) -> {
          String hosts = profileProperties.get(TLS_PROFILE_HOSTS);
          Preconditions.checkArgument(
              !Strings.isNullOrEmpty(hosts),
              "Invalid TLS profile %s: missing %s%s.%s",
              name,
              REST_TLS_PROFILES_PREFIX,
              name,
              TLS_PROFILE_HOSTS);
          String impl = profileProperties.get(TLS_PROFILE_CONFIGURER);
          Preconditions.checkArgument(
              !Strings.isNullOrEmpty(impl),
              "Invalid TLS profile %s: missing %s%s.%s",
              name,
              REST_TLS_PROFILES_PREFIX,
              name,
              TLS_PROFILE_CONFIGURER);

          List<HttpHost> targets = Lists.newArrayList();
          for (String host : Splitter.on(',').trimResults().omitEmptyStrings().split(hosts)) {
            HttpHost target = parseTlsTarget(name, host);
            String previous = profilesByTarget.put(target, name);
            Preconditions.checkArgument(
                previous == null,
                "Invalid TLS profiles: %s and %s both configure %s",
                previous,
                name,
                host);
            targets.add(target);
          }

          Preconditions.checkArgument(
              !targets.isEmpty(), "Invalid TLS profile %s: no hosts in %s", name, hosts);
          TLSConfigurer configurer = loadTlsConfigurer(impl, profileProperties);
          targets.forEach(target -> configurersByTarget.put(target, configurer));
        });

    return configurersByTarget.build();
  }

  private static HttpHost parseTlsTarget(String profile, String hostAndPort) {
    URI uri;
    try {
      uri = new URI("https://" + hostAndPort);
    } catch (URISyntaxException e) {
      throw new IllegalArgumentException(
          String.format("Invalid host in TLS profile %s: %s", profile, hostAndPort), e);
    }

    Preconditions.checkArgument(
        uri.getHost() != null
            && uri.getRawUserInfo() == null
            && uri.getRawPath().isEmpty()
            && uri.getRawQuery() == null
            && uri.getRawFragment() == null,
        "Invalid host in TLS profile %s: %s",
        profile,
        hostAndPort);
    int port = uri.getPort() != -1 ? uri.getPort() : DEFAULT_HTTPS_PORT;
    return HostDispatchingTlsStrategy.target(uri.getHost(), port);
  }

  @VisibleForTesting
  static ConnectionConfig configureConnectionConfig(Map<String, String> properties) {
    Long connectionTimeoutMillis =
        PropertyUtil.propertyAsNullableLong(properties, REST_CONNECTION_TIMEOUT_MS);
    Integer socketTimeoutMillis =
        PropertyUtil.propertyAsNullableInt(properties, REST_SOCKET_TIMEOUT_MS);

    if (connectionTimeoutMillis == null && socketTimeoutMillis == null) {
      return null;
    }

    ConnectionConfig.Builder connConfigBuilder = ConnectionConfig.custom();

    if (connectionTimeoutMillis != null) {
      connConfigBuilder.setConnectTimeout(connectionTimeoutMillis, TimeUnit.MILLISECONDS);
    }

    if (socketTimeoutMillis != null) {
      connConfigBuilder.setSocketTimeout(socketTimeoutMillis, TimeUnit.MILLISECONDS);
    }

    return connConfigBuilder.build();
  }

  public static Builder builder(Map<String, String> properties) {
    return new Builder(properties);
  }

  public static class Builder {
    private final Map<String, String> properties;
    private final Map<String, String> baseHeaders = Maps.newHashMap();
    private URI uri;
    private ObjectMapper mapper = RESTObjectMapper.mapper();
    private HttpHost proxy;
    private CredentialsProvider proxyCredentialsProvider;
    private AuthSession authSession;
    private TLSConfigurer tlsConfigurer;
    private final Map<HttpHost, TLSConfigurer> tlsConfigurersByTarget = Maps.newHashMap();

    private Builder(Map<String, String> properties) {
      this.properties = properties;
    }

    public Builder uri(String baseUri) {
      Preconditions.checkNotNull(baseUri, "Invalid uri for http client: null");
      try {
        this.uri = URI.create(RESTUtil.stripTrailingSlash(baseUri));
      } catch (IllegalArgumentException e) {
        throw new RESTException(e, "Failed to create request URI from base %s", baseUri);
      }
      return this;
    }

    public Builder uri(URI baseUri) {
      Preconditions.checkNotNull(baseUri, "Invalid uri for http client: null");
      this.uri = baseUri;
      return this;
    }

    public Builder withProxy(String hostname, int port) {
      Preconditions.checkNotNull(hostname, "Invalid hostname for http client proxy: null");
      this.proxy = new HttpHost(hostname, port);
      return this;
    }

    public Builder withProxyCredentialsProvider(CredentialsProvider credentialsProvider) {
      Preconditions.checkNotNull(
          credentialsProvider, "Invalid credentials provider for http client proxy: null");
      this.proxyCredentialsProvider = credentialsProvider;
      return this;
    }

    /**
     * Sets the TLS configurer for all hosts that have no host-specific TLS configurer.
     *
     * <p>Takes precedence over {@code rest.client.tls.configurer-impl}. The configurer is used as
     * is; it is not initialized with the client properties.
     *
     * @param configurer the TLS configurer
     * @return this for method chaining
     */
    public Builder withTLSConfigurer(TLSConfigurer configurer) {
      Preconditions.checkArgument(configurer != null, "Invalid TLS configurer: null");
      this.tlsConfigurer = configurer;
      return this;
    }

    /**
     * Sets the TLS configurer for connections to the given host and port.
     *
     * <p>Takes precedence over a TLS profile configured for the same host and port. Hostnames are
     * matched case-insensitively. The configurer is used as is; it is not initialized with the
     * client properties.
     *
     * @param hostname the target hostname or IP address; IPv6 literals must be enclosed in brackets
     * @param port the target port
     * @param configurer the TLS configurer
     * @return this for method chaining
     */
    public Builder withTLSConfigurer(String hostname, int port, TLSConfigurer configurer) {
      Preconditions.checkArgument(
          !Strings.isNullOrEmpty(hostname), "Invalid hostname for TLS configurer: %s", hostname);
      Preconditions.checkArgument(
          hostname.indexOf(':') < 0 || hostname.startsWith("["),
          "Invalid hostname for TLS configurer, IPv6 literals must be enclosed in brackets: %s",
          hostname);
      Preconditions.checkArgument(
          port > 0 && port <= 65535, "Invalid port for TLS configurer: %s", port);
      Preconditions.checkArgument(
          configurer != null, "Invalid TLS configurer for %s:%s: null", hostname, port);
      tlsConfigurersByTarget.put(HostDispatchingTlsStrategy.target(hostname, port), configurer);
      return this;
    }

    public Builder withHeader(String key, String value) {
      baseHeaders.put(key, value);
      return this;
    }

    public Builder withHeaders(Map<String, String> headers) {
      baseHeaders.putAll(headers);
      return this;
    }

    public Builder withObjectMapper(ObjectMapper objectMapper) {
      this.mapper = objectMapper;
      return this;
    }

    public Builder withAuthSession(AuthSession session) {
      this.authSession = session;
      return this;
    }

    public HTTPClient build() {
      withHeader(CLIENT_VERSION_HEADER, IcebergBuild.fullVersion());
      withHeader(CLIENT_GIT_COMMIT_SHORT_HEADER, IcebergBuild.gitCommitShortId());

      String proxyHostname =
          PropertyUtil.propertyAsString(properties, HTTPClient.REST_PROXY_HOSTNAME, null);

      Integer proxyPort =
          PropertyUtil.propertyAsNullableInt(properties, HTTPClient.REST_PROXY_PORT);

      if (!Strings.isNullOrEmpty(proxyHostname) && proxyPort != null) {
        withProxy(proxyHostname, proxyPort);

        String proxyUsername =
            PropertyUtil.propertyAsString(properties, HTTPClient.REST_PROXY_USERNAME, null);

        String proxyPassword =
            PropertyUtil.propertyAsString(properties, HTTPClient.REST_PROXY_PASSWORD, null);

        if (!Strings.isNullOrEmpty(proxyUsername) && !Strings.isNullOrEmpty(proxyPassword)) {
          // currently only basic auth is supported
          BasicCredentialsProvider credentialProvider = new BasicCredentialsProvider();
          credentialProvider.setCredentials(
              new AuthScope(proxyHostname, proxyPort),
              new UsernamePasswordCredentials(proxyUsername, proxyPassword.toCharArray()));

          withProxyCredentialsProvider(credentialProvider);
        }
      }

      if (this.proxyCredentialsProvider != null) {
        Preconditions.checkNotNull(
            proxy, "Invalid http client proxy for proxy credentials provider: null");
      }

      return new HTTPClient(
          uri,
          proxy,
          proxyCredentialsProvider,
          baseHeaders,
          mapper,
          properties,
          configureConnectionManager(
              properties, resolveTlsConfigurer(), resolveTlsConfigurersByTarget()),
          authSession);
    }

    private TLSConfigurer resolveTlsConfigurer() {
      return tlsConfigurer != null ? tlsConfigurer : loadTlsConfigurer(properties);
    }

    private Map<HttpHost, TLSConfigurer> resolveTlsConfigurersByTarget() {
      Map<HttpHost, TLSConfigurer> resolved = Maps.newHashMap(loadTlsProfiles(properties));
      resolved.putAll(tlsConfigurersByTarget);
      return resolved;
    }
  }
}
