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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.apache.iceberg.aws.MetricsPublisherOwner;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.InOrder;
import software.amazon.awssdk.services.s3.S3AsyncClient;
import software.amazon.awssdk.services.s3.S3Client;

public class TestPrefixedS3Client {
  @BeforeEach
  void resetFactory() {
    TrackingFactory.instances.clear();
  }

  @Test
  void closesBothClientsBeforeTheirPublishersEvenWhenAClientCloseFails() {
    PrefixedS3Client client = new PrefixedS3Client("s3://", factoryProperties(), null, null);
    S3Client sync = client.s3();
    S3AsyncClient async = client.s3Async();
    assertThat(TrackingFactory.instances).hasSize(2);
    Runnable syncPublisher = TrackingFactory.instances.get(0).closePublisher;
    Runnable asyncPublisher = TrackingFactory.instances.get(1).closePublisher;
    doThrow(new IllegalStateException("sync close failed")).when(sync).close();

    assertThatThrownBy(client::close).isInstanceOf(IllegalStateException.class);
    client.close();

    InOrder closeOrder = inOrder(sync, async, syncPublisher, asyncPublisher);
    closeOrder.verify(sync).close();
    closeOrder.verify(async).close();
    closeOrder.verify(asyncPublisher).run();
    closeOrder.verify(syncPublisher).run();
    closeOrder.verifyNoMoreInteractions();
  }

  @Test
  void closesPublisherWhenPreloadFails() {
    assertThatThrownBy(
            () ->
                new PrefixedS3Client(
                    "s3://",
                    Map.of(
                        S3FileIOProperties.CLIENT_FACTORY,
                        TrackingFactory.class.getName(),
                        S3FileIOProperties.PRELOAD_CLIENT_ENABLED,
                        "true"),
                    null,
                    null))
        .isInstanceOf(IllegalStateException.class)
        .hasMessage("sync build failed");

    assertThat(TrackingFactory.instances).hasSize(1);
    TrackingFactory factory = TrackingFactory.instances.get(0);
    inOrder(factory.closePublisher).verify(factory.closePublisher).run();
    verifyNoInteractions(factory.sync, factory.async);
  }

  @Test
  void closesSuppliedClientsWithoutLoadingFactory() {
    S3Client sync = mock(S3Client.class);
    S3AsyncClient async = mock(S3AsyncClient.class);
    try (PrefixedS3Client client =
        new PrefixedS3Client("s3://", factoryProperties(), () -> sync, () -> async)) {
      assertThat(client.s3()).isSameAs(sync);
      assertThat(client.s3Async()).isSameAs(async);
    }

    assertThat(TrackingFactory.instances).isEmpty();
    InOrder closeOrder = inOrder(sync, async);
    closeOrder.verify(sync).close();
    closeOrder.verify(async).close();
  }

  private static Map<String, String> factoryProperties() {
    return Map.of(S3FileIOProperties.CLIENT_FACTORY, TrackingFactory.class.getName());
  }

  public static class TrackingFactory implements S3FileIOAwsClientFactory, MetricsPublisherOwner {
    private static final List<TrackingFactory> instances = new ArrayList<>();

    private final S3Client sync = mock(S3Client.class);
    private final S3AsyncClient async = mock(S3AsyncClient.class);
    private final Runnable closePublisher = mock(Runnable.class);
    private boolean failSync;

    @Override
    public void initialize(Map<String, String> properties) {
      instances.add(this);
      this.failSync =
          Boolean.parseBoolean(properties.get(S3FileIOProperties.PRELOAD_CLIENT_ENABLED));
    }

    @Override
    public S3Client s3() {
      if (failSync) {
        throw new IllegalStateException("sync build failed");
      }
      return sync;
    }

    @Override
    public S3AsyncClient s3Async() {
      return async;
    }

    @Override
    public void closeMetricsPublisher() {
      closePublisher.run();
    }
  }
}
