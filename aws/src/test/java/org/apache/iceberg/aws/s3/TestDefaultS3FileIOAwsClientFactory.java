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
package org.apache.iceberg.aws.s3;

import static org.apache.iceberg.aws.AwsClientProperties.CLIENT_CREDENTIALS_PROVIDER;
import static org.apache.iceberg.aws.AwsClientProperties.CLIENT_METRICS_PUBLISHER;
import static org.apache.iceberg.aws.AwsClientProperties.CLIENT_METRICS_PUBLISHER_PREFIX;
import static org.apache.iceberg.aws.AwsClientProperties.CLIENT_REGION;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;
import static org.mockserver.integration.ClientAndServer.startClientAndServer;
import static org.mockserver.model.HttpRequest.request;
import static org.mockserver.model.HttpResponse.response;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.aws.AssumeRoleAwsClientFactory;
import org.apache.iceberg.aws.AwsClientFactories;
import org.apache.iceberg.aws.AwsProperties;
import org.apache.iceberg.aws.MetricsPublisherOwner;
import org.apache.iceberg.aws.s3.signer.S3V4RestSignerClient;
import org.apache.iceberg.rest.RESTCatalogProperties;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.mockito.MockedStatic;
import org.mockserver.integration.ClientAndServer;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.AwsCredentials;
import software.amazon.awssdk.auth.credentials.AwsCredentialsProvider;
import software.amazon.awssdk.core.client.config.ClientOverrideConfiguration;
import software.amazon.awssdk.core.client.config.SdkAdvancedClientOption;
import software.amazon.awssdk.core.retry.RetryPolicy;
import software.amazon.awssdk.metrics.MetricCollection;
import software.amazon.awssdk.metrics.MetricPublisher;

class TestDefaultS3FileIOAwsClientFactory {
  private enum Factory {
    DEFAULT,
    S3_FILE_IO,
    ASSUME_ROLE
  }

  @SuppressWarnings("deprecation")
  @ParameterizedTest
  @EnumSource(Factory.class)
  void metricsPublisherPreservesSyncOverrides(Factory factory) {
    final var properties = publisherProperties(factory, MapArgPublisher.class.getName());
    properties.put(S3FileIOProperties.S3_RETRY_NUM_RETRIES, "7");
    properties.put(S3FileIOProperties.REMOTE_SIGNING_ENABLED, "true");
    properties.put(CatalogProperties.URI, "http://127.0.0.1:1");
    properties.put(RESTCatalogProperties.REMOTE_SIGNING_ENDPOINT, "v1/aws/s3/sign");
    properties.put("test", "unprefixed");
    properties.put(CLIENT_METRICS_PUBLISHER_PREFIX + "test", "prefixed");

    try (S3FileIO io = fileIO(properties)) {
      final var config = io.client().serviceClientConfiguration().overrideConfiguration();
      assertThat(config.metricPublishers())
          .singleElement()
          .isInstanceOfSatisfying(
              MapArgPublisher.class,
              publisher ->
                  assertThat(publisher.args)
                      .containsEntry("test", "prefixed")
                      .containsEntry(CLIENT_REGION, "us-east-1")
                      .doesNotContainKey(CLIENT_METRICS_PUBLISHER_PREFIX + "test"));
      assertThat(config.retryPolicy().map(RetryPolicy::numRetries)).hasValue(7);
      assertThat(config.advancedOption(SdkAdvancedClientOption.SIGNER))
          .get()
          .isInstanceOf(S3V4RestSignerClient.class);
      if (factory != Factory.ASSUME_ROLE) {
        assertThat(config.advancedOption(SdkAdvancedClientOption.USER_AGENT_PREFIX))
            .get()
            .asString()
            .startsWith("s3fileio/");
      }
    }
  }

  @ParameterizedTest
  @EnumSource(Factory.class)
  void metricsPublisherOnJavaAsyncClient(Factory factory) {
    final var properties = publisherProperties(factory, NoArgPublisher.class.getName());
    properties.put(S3FileIOProperties.S3_CRT_ENABLED, "false");

    try (S3FileIO io = fileIO(properties)) {
      assertThat(
              io.asyncClient()
                  .serviceClientConfiguration()
                  .overrideConfiguration()
                  .metricPublishers())
          .singleElement()
          .isInstanceOf(NoArgPublisher.class);
    }
  }

  @ParameterizedTest
  @EnumSource(Factory.class)
  void s3FileIOClosesSharedPublisherOnce(Factory factory) {
    final var properties = publisherProperties(factory, NoArgPublisher.class.getName());
    properties.put(S3FileIOProperties.S3_CRT_ENABLED, "false");
    final var publisher = mock(NoArgPublisher.class);

    try (MockedStatic<NoArgPublisher> publisherFactory = mockStatic(NoArgPublisher.class)) {
      publisherFactory.when(NoArgPublisher::create).thenReturn(publisher);
      final var io = fileIO(properties);
      try (io) {
        publisherFactory.verifyNoInteractions();
        assertThat(
                io.client().serviceClientConfiguration().overrideConfiguration().metricPublishers())
            .singleElement()
            .isSameAs(publisher);
        assertThat(
                io.asyncClient()
                    .serviceClientConfiguration()
                    .overrideConfiguration()
                    .metricPublishers())
            .singleElement()
            .isSameAs(publisher);
        publisherFactory.verify(NoArgPublisher::create);
        verify(publisher, never()).close();
      }

      verify(publisher).close();
      io.close();
      verify(publisher).close();
    }
  }

  @ParameterizedTest
  @EnumSource(Factory.class)
  void metricsPublishedByCrtAsyncClient(Factory factory) throws Exception {
    final var properties = publisherProperties(factory, NoArgPublisher.class.getName());
    final var publisher = mock(NoArgPublisher.class);
    ClientAndServer server = startClientAndServer(0);
    try (MockedStatic<NoArgPublisher> publisherFactory = mockStatic(NoArgPublisher.class)) {
      // CRT metrics are attached to the native HTTP client, not exposed by overrideConfiguration().
      publisherFactory.when(NoArgPublisher::create).thenReturn(publisher);
      server
          .when(request().withMethod("HEAD").withPath("/bucket"))
          .respond(response().withStatusCode(200));
      properties.put(S3FileIOProperties.ENDPOINT, "http://127.0.0.1:" + server.getLocalPort());
      properties.put(S3FileIOProperties.S3_CRT_ENABLED, "true");
      try (S3FileIO io = fileIO(properties)) {
        io.asyncClient().headBucket(req -> req.bucket("bucket")).get(10, TimeUnit.SECONDS);
        verify(publisher, timeout(5000).atLeastOnce()).publish(any(MetricCollection.class));
      }
      verify(publisher).close();
    } finally {
      server.stop();
    }
  }

  @ParameterizedTest
  @EnumSource(
      value = Factory.class,
      names = {"DEFAULT", "ASSUME_ROLE"})
  void metricsPublisherOnGlueKmsAndDynamoDb(Factory factory) throws Exception {
    final var clientFactory =
        AwsClientFactories.from(publisherProperties(factory, NoArgPublisher.class.getName()));
    try (AutoCloseable publisher = () -> MetricsPublisherOwner.close(clientFactory);
        var glue = clientFactory.glue();
        var kms = clientFactory.kms();
        var dynamo = clientFactory.dynamo()) {
      for (ClientOverrideConfiguration config :
          List.of(
              glue.serviceClientConfiguration().overrideConfiguration(),
              kms.serviceClientConfiguration().overrideConfiguration(),
              dynamo.serviceClientConfiguration().overrideConfiguration())) {
        assertThat(config.metricPublishers()).singleElement().isInstanceOf(NoArgPublisher.class);
        assertThat(config.retryStrategy()).isPresent();
      }
    }

    assertThatThrownBy(clientFactory::glue)
        .isInstanceOf(IllegalStateException.class)
        .hasMessage("Metrics publisher is closed");
  }

  @Test
  void metricsPublisherNotFound() {
    final var name = MapArgPublisher.class.getName() + "Missing";
    try (S3FileIO io = fileIO(publisherProperties(Factory.S3_FILE_IO, name))) {
      assertThatThrownBy(io::client)
          .isInstanceOf(IllegalArgumentException.class)
          .hasCauseInstanceOf(ClassNotFoundException.class)
          .hasMessageContaining("Cannot load class " + name);
    }
  }

  @Test
  void metricsPublisherNotAssignable() {
    try (S3FileIO io = fileIO(publisherProperties(Factory.S3_FILE_IO, String.class.getName()))) {
      assertThatThrownBy(io::client)
          .isInstanceOf(IllegalArgumentException.class)
          .hasMessageContaining(
              "Cannot initialize java.lang.String, it does not implement software.amazon.awssdk.metrics.MetricPublisher.");
    }
  }

  @Test
  void metricsPublisherMissingCreate() {
    try (S3FileIO io =
        fileIO(publisherProperties(Factory.S3_FILE_IO, NoCreatePublisher.class.getName()))) {
      assertThatThrownBy(io::client)
          .isInstanceOf(IllegalArgumentException.class)
          .hasCauseInstanceOf(NoSuchMethodException.class);
    }
  }

  @Test
  void metricsPublisherFailsToInstantiate() {
    try (S3FileIO io =
        fileIO(
            publisherProperties(Factory.S3_FILE_IO, PublisherThatFailsToCreate.class.getName()))) {
      assertThatThrownBy(io::client)
          .isInstanceOf(PublisherThatFailsToCreate.CreationException.class);
    }
  }

  @Test
  void metricsPublisherRejectsNullCreateResult() {
    try (S3FileIO io =
        fileIO(publisherProperties(Factory.S3_FILE_IO, NullPublisher.class.getName()))) {
      assertThatThrownBy(io::client)
          .isInstanceOf(IllegalArgumentException.class)
          .hasMessageContaining(NullPublisher.class.getName() + ".create returned null");
    }
  }

  private static Map<String, String> publisherProperties(Factory factory, String className) {
    final var properties =
        new HashMap<>(
            Map.of(
                CLIENT_REGION,
                "us-east-1",
                CLIENT_CREDENTIALS_PROVIDER,
                TestCredentialProvider.class.getName(),
                CLIENT_METRICS_PUBLISHER,
                className));
    if (factory == Factory.S3_FILE_IO) {
      properties.put(
          S3FileIOProperties.CLIENT_FACTORY, DefaultS3FileIOAwsClientFactory.class.getName());
    } else if (factory == Factory.ASSUME_ROLE) {
      properties.put(AwsProperties.CLIENT_FACTORY, AssumeRoleAwsClientFactory.class.getName());
      properties.put(AwsProperties.CLIENT_ASSUME_ROLE_REGION, "us-east-1");
      properties.put(AwsProperties.CLIENT_ASSUME_ROLE_ARN, "arn:aws:iam::123456789012:role/test");
    }

    return properties;
  }

  private static S3FileIO fileIO(Map<String, String> properties) {
    final var io = new S3FileIO();
    io.initialize(properties);
    return io;
  }

  public static class TestCredentialProvider implements AwsCredentialsProvider {
    public static AwsCredentialsProvider create() {
      return new TestCredentialProvider();
    }

    @Override
    public AwsCredentials resolveCredentials() {
      return AwsBasicCredentials.create("a", "b");
    }
  }

  public static class NoCreatePublisher implements MetricPublisher {
    @Override
    public void publish(MetricCollection metricCollection) {}

    @Override
    public void close() {}
  }

  public static class NoArgPublisher extends NoCreatePublisher {
    public static NoArgPublisher create() {
      return new NoArgPublisher();
    }
  }

  public static class MapArgPublisher extends NoCreatePublisher {
    private final Map<String, String> args;

    private MapArgPublisher(Map<String, String> args) {
      this.args = args;
    }

    public static MapArgPublisher create() {
      throw new AssertionError("Expected the create(Map) overload to be used");
    }

    public static MapArgPublisher create(Map<String, String> args) {
      return new MapArgPublisher(args);
    }
  }

  public static class NullPublisher extends NoCreatePublisher {
    public static NullPublisher create() {
      return null;
    }
  }

  public static class PublisherThatFailsToCreate extends NoCreatePublisher {
    public static PublisherThatFailsToCreate create() {
      throw new CreationException();
    }

    private static class CreationException extends RuntimeException {}
  }
}
