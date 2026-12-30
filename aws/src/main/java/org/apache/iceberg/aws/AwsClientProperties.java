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
package org.apache.iceberg.aws;

import java.io.Serializable;
import java.util.Map;
import java.util.function.Predicate;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.aws.s3.VendedCredentialsProvider;
import org.apache.iceberg.common.DynClasses;
import org.apache.iceberg.common.DynMethods;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.relocated.com.google.common.base.Strings;
import org.apache.iceberg.rest.RESTUtil;
import org.apache.iceberg.util.PropertyUtil;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.AwsCredentialsProvider;
import software.amazon.awssdk.auth.credentials.AwsSessionCredentials;
import software.amazon.awssdk.auth.credentials.DefaultCredentialsProvider;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.awscore.client.builder.AwsClientBuilder;
import software.amazon.awssdk.core.client.config.ClientOverrideConfiguration;
import software.amazon.awssdk.core.retry.RetryMode;
import software.amazon.awssdk.metrics.MetricPublisher;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.LegacyMd5Plugin;
import software.amazon.awssdk.services.s3.S3CrtAsyncClientBuilder;

public class AwsClientProperties implements Serializable {
  /**
   * Configure the AWS credentials provider used to create AWS clients. A fully qualified concrete
   * class with package that implements the {@link AwsCredentialsProvider} interface is required.
   *
   * <p>The implementation must expose a static {@code create(Map<String, String>)} or {@code
   * create()} method that returns a metrics publisher. If both are present, the map overload is
   * used.
   *
   * <p>Example:
   * client.credentials-provider=software.amazon.awssdk.auth.credentials.SystemPropertyCredentialsProvider
   *
   * <p>When set, the default client factory {@link
   * org.apache.iceberg.aws.AwsClientFactories#defaultFactory()} and other AWS client factory
   * classes will use this provider to get AWS credentials provided instead of reading the default
   * credential chain to get AWS access credentials.
   */
  public static final String CLIENT_CREDENTIALS_PROVIDER = "client.credentials-provider";

  /**
   * Used by the client.credentials-provider configured value that will be used by {@link
   * org.apache.iceberg.aws.AwsClientFactories#defaultFactory()} and other AWS client factory
   * classes to pass provider-specific properties. Each property consists of a key name and an
   * associated value.
   */
  protected static final String CLIENT_CREDENTIAL_PROVIDER_PREFIX = "client.credentials-provider.";

  /**
   * Used by {@link org.apache.iceberg.aws.AwsClientFactories.DefaultAwsClientFactory} and also
   * other client factory classes. If set, all AWS clients except STS client will use the given
   * region instead of the default region chain.
   */
  public static final String CLIENT_REGION = "client.region";

  /**
   * When set, the {@link VendedCredentialsProvider} will be used to fetch and refresh vended
   * credentials from this endpoint.
   */
  public static final String REFRESH_CREDENTIALS_ENDPOINT = "client.refresh-credentials-endpoint";

  /** Controls whether vended credentials should be refreshed or not. Defaults to true. */
  public static final String REFRESH_CREDENTIALS_ENABLED = "client.refresh-credentials-enabled";

  /**
   * Controls whether legacy MD5 plugin should be added or not. Defaults to false. AWS SDK version
   * 2.30.0 introduced integrity protections that are not backward compatible. Enable this property
   * only when you need to access older S3-compatible object storages that depend on the legacy MD5
   * checksum.
   */
  public static final String LEGACY_MD5_PLUGIN_ENABLED = "client.legacy-md5-plugin-enabled";

  /**
   * Configure the AWS metrics publisher for AWS clients. The value is the fully qualified name of a
   * concrete class that implements {@link MetricPublisher}.
   *
   * <p>The implementation must expose a static {@code create(Map<String, String>)} or {@code
   * create()} method that returns a metrics publisher. If both are present, the map overload is
   * used.
   */
  public static final String CLIENT_METRICS_PUBLISHER = "client.metrics-publisher";

  /**
   * Prefix for publisher-specific properties passed to the metrics publisher factory method. The
   * prefix is stripped, and these properties take precedence over other properties with the same
   * key.
   */
  public static final String CLIENT_METRICS_PUBLISHER_PREFIX = "client.metrics-publisher.";

  private String clientRegion;
  private final String clientCredentialsProvider;
  private final Map<String, String> clientCredentialsProviderProperties;
  private final String refreshCredentialsEndpoint;
  private final boolean refreshCredentialsEnabled;
  private final boolean legacyMd5pluginEnabled;
  private final String clientMetricsPublisher;
  private final Map<String, String> clientMetricsPublisherProperties;
  private transient MetricPublisher metricsPublisher;
  private transient boolean metricsPublisherClosed;

  public AwsClientProperties() {
    this.clientRegion = null;
    this.clientCredentialsProvider = null;
    this.clientCredentialsProviderProperties = null;
    this.refreshCredentialsEndpoint = null;
    this.refreshCredentialsEnabled = true;
    this.legacyMd5pluginEnabled = false;
    this.clientMetricsPublisher = null;
    this.clientMetricsPublisherProperties = Map.of();
  }

  public AwsClientProperties(Map<String, String> properties) {
    this.clientRegion = properties.get(CLIENT_REGION);
    this.clientCredentialsProvider = properties.get(CLIENT_CREDENTIALS_PROVIDER);
    // Retain all non-prefixed properties and override with prefixed properties
    this.clientCredentialsProviderProperties =
        PropertyUtil.mergeProperties(
            PropertyUtil.filterProperties(
                properties,
                Predicate.not(property -> property.startsWith(CLIENT_CREDENTIAL_PROVIDER_PREFIX))),
            PropertyUtil.propertiesWithPrefix(properties, CLIENT_CREDENTIAL_PROVIDER_PREFIX));
    this.refreshCredentialsEndpoint =
        RESTUtil.resolveEndpoint(
            properties.get(CatalogProperties.URI), properties.get(REFRESH_CREDENTIALS_ENDPOINT));
    this.refreshCredentialsEnabled =
        PropertyUtil.propertyAsBoolean(properties, REFRESH_CREDENTIALS_ENABLED, true);
    this.legacyMd5pluginEnabled =
        PropertyUtil.propertyAsBoolean(properties, LEGACY_MD5_PLUGIN_ENABLED, false);
    this.clientMetricsPublisher = properties.get(CLIENT_METRICS_PUBLISHER);
    this.clientMetricsPublisherProperties =
        hasMetricsPublisher()
            ? PropertyUtil.mergeProperties(
                PropertyUtil.filterProperties(
                    properties,
                    Predicate.not(
                        property -> property.startsWith(CLIENT_METRICS_PUBLISHER_PREFIX))),
                PropertyUtil.propertiesWithPrefix(properties, CLIENT_METRICS_PUBLISHER_PREFIX))
            : Map.of();
  }

  public String clientRegion() {
    return clientRegion;
  }

  public void setClientRegion(String clientRegion) {
    this.clientRegion = clientRegion;
  }

  /**
   * Configure a client AWS region.
   *
   * <p>Sample usage:
   *
   * <pre>
   *     S3Client.builder().applyMutation(awsClientProperties::applyClientRegionConfiguration)
   * </pre>
   */
  public <BuilderT extends AwsClientBuilder<BuilderT, ClientT>, ClientT>
      void applyClientRegionConfiguration(BuilderT builder) {
    if (clientRegion != null) {
      builder.region(Region.of(clientRegion));
    }
  }

  /**
   * Configure an S3 CRT client region.
   *
   * <p>Sample usage:
   *
   * <pre>
   *     S3AsyncClient.crtBuilder().applyMutation(awsClientProperties::applyClientRegionConfiguration)
   * </pre>
   */
  public <T extends S3CrtAsyncClientBuilder> void applyClientRegionConfiguration(T builder) {
    if (clientRegion != null) {
      builder.region(Region.of(clientRegion));
    }
  }

  /**
   * Configure the credential provider for AWS clients.
   *
   * <p>Sample usage:
   *
   * <pre>
   *     DynamoDbClient.builder().applyMutation(awsClientProperties::applyClientCredentialConfigurations)
   * </pre>
   */
  public <BuilderT extends AwsClientBuilder<BuilderT, ClientT>, ClientT>
      void applyClientCredentialConfigurations(BuilderT builder) {
    if (!Strings.isNullOrEmpty(this.clientCredentialsProvider)) {
      builder.credentialsProvider(credentialsProvider(this.clientCredentialsProvider));
    }
  }

  /**
   * Configure the credential provider for S3 CRT clients.
   *
   * <p>Sample usage:
   *
   * <pre>
   *     S3AsyncClient.crtBuilder().applyMutation(awsClientProperties::applyClientCredentialConfigurations)
   * </pre>
   */
  public <T extends S3CrtAsyncClientBuilder> void applyClientCredentialConfigurations(T builder) {
    if (!Strings.isNullOrEmpty(this.clientCredentialsProvider)) {
      builder.credentialsProvider(credentialsProvider(this.clientCredentialsProvider));
    }
  }

  /**
   * Returns a credentials provider instance. If {@link #refreshCredentialsEndpoint} is set, an
   * instance of {@link VendedCredentialsProvider} is returned. If params were set, we return a new
   * credentials instance. If none of the params are set, we try to dynamically load the provided
   * credentials provider class. Upon loading the class, we try to invoke {@code create(Map<String,
   * String>)} static method. If that fails, we fall back to {@code create()}. If credential
   * provider class wasn't set, we fall back to default credentials provider.
   *
   * @param accessKeyId the AWS access key ID
   * @param secretAccessKey the AWS secret access key
   * @param sessionToken the AWS session token
   * @return a credentials provider instance
   */
  @SuppressWarnings("checkstyle:HiddenField")
  public AwsCredentialsProvider credentialsProvider(
      String accessKeyId, String secretAccessKey, String sessionToken) {
    if (!Strings.isNullOrEmpty(this.clientCredentialsProvider)) {
      if (!Strings.isNullOrEmpty(refreshCredentialsEndpoint)) {
        clientCredentialsProviderProperties.put(
            VendedCredentialsProvider.URI, refreshCredentialsEndpoint);
      }

      return credentialsProvider(this.clientCredentialsProvider);
    }

    if (refreshCredentialsEnabled && !Strings.isNullOrEmpty(refreshCredentialsEndpoint)) {
      clientCredentialsProviderProperties.put(
          VendedCredentialsProvider.URI, refreshCredentialsEndpoint);
      return credentialsProvider(VendedCredentialsProvider.class.getName());
    }

    if (!Strings.isNullOrEmpty(accessKeyId) && !Strings.isNullOrEmpty(secretAccessKey)) {
      if (Strings.isNullOrEmpty(sessionToken)) {
        return StaticCredentialsProvider.create(
            AwsBasicCredentials.create(accessKeyId, secretAccessKey));
      } else {
        return StaticCredentialsProvider.create(
            AwsSessionCredentials.create(accessKeyId, secretAccessKey, sessionToken));
      }
    }

    // Create a new credential provider for each client
    return DefaultCredentialsProvider.builder().build();
  }

  /**
   * Configure <a
   * href="https://sdk.amazonaws.com/java/api/latest/software/amazon/awssdk/core/retry/RetryMode.html">RetryMode</a>
   * to ADAPTIVE_V2 for AWS clients
   *
   * <p>Sample usage:
   *
   * <pre>
   *   KmsClient.builder().applyMutation(awsClientProperties::applyRetryConfigurations)
   * </pre>
   */
  public <BuilderT extends AwsClientBuilder<BuilderT, ClientT>, ClientT>
      void applyRetryConfigurations(BuilderT builder) {
    ClientOverrideConfiguration.Builder configBuilder =
        null != builder.overrideConfiguration()
            ? builder.overrideConfiguration().toBuilder()
            : ClientOverrideConfiguration.builder();

    builder.overrideConfiguration(configBuilder.retryStrategy(RetryMode.ADAPTIVE_V2).build());
  }

  /**
   * Add a legacy md5 plugin if it is enabled.
   *
   * <p>Sample usage:
   *
   * <pre>
   *     S3Client.builder().applyMutation(awsClientProperties::applyLegacyMd5Plugin)
   * </pre>
   */
  public <BuilderT extends AwsClientBuilder<BuilderT, ClientT>, ClientT> void applyLegacyMd5Plugin(
      BuilderT builder) {
    if (legacyMd5pluginEnabled) {
      builder.addPlugin(LegacyMd5Plugin.create());
    }
  }

  /** Adds the configured metrics publisher without replacing existing client overrides. */
  public <BuilderT extends AwsClientBuilder<BuilderT, ClientT>, ClientT>
      void applyMetricsPublisherConfiguration(BuilderT builder) {
    if (hasMetricsPublisher()) {
      ClientOverrideConfiguration config = builder.overrideConfiguration();
      ClientOverrideConfiguration.Builder configBuilder =
          config != null ? config.toBuilder() : ClientOverrideConfiguration.builder();
      builder.overrideConfiguration(configBuilder.addMetricPublisher(metricsPublisher()).build());
    }
  }

  /** Adds the configured metrics publisher to an S3 CRT async client builder. */
  public void applyMetricsPublisherConfiguration(S3CrtAsyncClientBuilder builder) {
    if (hasMetricsPublisher()) {
      builder.addMetricPublisher(metricsPublisher());
    }
  }

  private boolean hasMetricsPublisher() {
    return clientMetricsPublisher != null && !clientMetricsPublisher.isBlank();
  }

  private synchronized MetricPublisher metricsPublisher() {
    Preconditions.checkState(!metricsPublisherClosed, "Metrics publisher is closed");
    if (metricsPublisher == null) {
      MetricPublisher publisher =
          loadClientExtension(
              clientMetricsPublisher, MetricPublisher.class, clientMetricsPublisherProperties);
      Preconditions.checkArgument(
          publisher != null, "Metrics publisher %s.create returned null", clientMetricsPublisher);
      this.metricsPublisher = publisher;
    }

    return metricsPublisher;
  }

  /**
   * Closes the configured metrics publisher after the clients using these properties are closed.
   */
  public void closeMetricsPublisher() {
    if (!hasMetricsPublisher()) {
      return;
    }

    final MetricPublisher publisher;
    synchronized (this) {
      this.metricsPublisherClosed = true;
      publisher = metricsPublisher;
      this.metricsPublisher = null;
    }

    if (publisher != null) {
      publisher.close();
    }
  }

  private AwsCredentialsProvider credentialsProvider(String credentialsProviderClass) {
    return loadClientExtension(
        credentialsProviderClass,
        AwsCredentialsProvider.class,
        clientCredentialsProviderProperties);
  }

  private static <T> T loadClientExtension(
      String className, Class<T> expectedInterface, Map<String, String> properties) {
    Class<?> impl;
    try {
      impl = DynClasses.builder().impl(className).buildChecked();
    } catch (ClassNotFoundException e) {
      throw new IllegalArgumentException(
          String.format("Cannot load class %s, it does not exist in the classpath", className), e);
    }

    Preconditions.checkArgument(
        expectedInterface.isAssignableFrom(impl),
        "Cannot initialize %s, it does not implement %s.",
        className,
        expectedInterface.getName());

    DynMethods.StaticMethod create;
    try {
      create = DynMethods.builder("create").hiddenImpl(impl, Map.class).buildStaticChecked();
    } catch (NoSuchMethodException e) {
      try {
        create = DynMethods.builder("create").hiddenImpl(impl).buildStaticChecked();
      } catch (NoSuchMethodException ex) {
        throw new IllegalArgumentException(
            String.format(
                "Cannot create an instance of %s, it does not contain a static 'create' or 'create(Map<String, String>)' method",
                className),
            ex);
      }
      return expectedInterface.cast(create.invoke());
    }

    return expectedInterface.cast(create.invoke(properties));
  }
}
