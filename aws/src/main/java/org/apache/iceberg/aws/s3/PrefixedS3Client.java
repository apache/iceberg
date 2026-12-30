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

import java.io.IOException;
import java.util.Map;
import org.apache.iceberg.aws.AssumeRoleAwsClientFactory;
import org.apache.iceberg.aws.AwsClientFactories;
import org.apache.iceberg.aws.AwsClientFactory;
import org.apache.iceberg.aws.MetricsPublisherOwner;
import org.apache.iceberg.aws.S3FileIOAwsClientFactories;
import org.apache.iceberg.aws.lakeformation.LakeFormationAwsClientFactory;
import org.apache.iceberg.exceptions.RuntimeIOException;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.relocated.com.google.common.base.Strings;
import org.apache.iceberg.relocated.com.google.common.io.Closer;
import org.apache.iceberg.util.SerializableSupplier;
import software.amazon.awssdk.services.s3.S3AsyncClient;
import software.amazon.awssdk.services.s3.S3Client;

class PrefixedS3Client implements AutoCloseable {

  private final String storagePrefix;
  private final S3FileIOProperties s3FileIOProperties;
  private Object syncFactory;
  private Object asyncFactory;
  private boolean closed;
  private SerializableSupplier<S3Client> s3;
  private SerializableSupplier<S3AsyncClient> s3Async;
  private transient volatile S3Client s3Client;
  private transient volatile S3AsyncClient s3AsyncClient;

  PrefixedS3Client(
      String storagePrefix,
      Map<String, String> properties,
      SerializableSupplier<S3Client> s3,
      SerializableSupplier<S3AsyncClient> s3Async) {
    Preconditions.checkArgument(
        !Strings.isNullOrEmpty(storagePrefix), "Invalid storage prefix: null or empty");
    Preconditions.checkArgument(null != properties, "Invalid properties: null");
    this.storagePrefix = storagePrefix;
    this.s3 = s3;
    this.s3Async = s3Async;
    this.s3FileIOProperties = new S3FileIOProperties(properties);
    try {
      if (s3 == null) {
        this.syncFactory = S3FileIOAwsClientFactories.initialize(properties);
        this.s3 =
            syncFactory instanceof AwsClientFactory
                ? ((AwsClientFactory) syncFactory)::s3
                : ((S3FileIOAwsClientFactory) syncFactory)::s3;
        if (s3FileIOProperties.isPreloadClientEnabled()) {
          s3();
        }
      }

      if (s3Async == null) {
        // Custom factories historically had separate instances for sync and async clients.
        this.asyncFactory =
            isBuiltInFactory(syncFactory)
                ? syncFactory
                : S3FileIOAwsClientFactories.initialize(properties);
        this.s3Async =
            asyncFactory instanceof AwsClientFactory
                ? ((AwsClientFactory) asyncFactory)::s3Async
                : ((S3FileIOAwsClientFactory) asyncFactory)::s3Async;
      }
    } catch (RuntimeException | Error failure) {
      MetricsPublisherOwner.closeOnFailure(failure, this::close);
      throw failure;
    }
  }

  private static boolean isBuiltInFactory(Object factory) {
    if (factory == null) {
      return false;
    }

    Class<?> factoryClass = factory.getClass();
    return factoryClass == AwsClientFactories.defaultFactory().getClass()
        || factoryClass == DefaultS3FileIOAwsClientFactory.class
        || factoryClass == AssumeRoleAwsClientFactory.class
        || factoryClass == LakeFormationAwsClientFactory.class;
  }

  public String storagePrefix() {
    return storagePrefix;
  }

  public S3Client s3() {
    if (s3Client == null) {
      synchronized (this) {
        if (s3Client == null) {
          Preconditions.checkState(!closed, "S3 client is closed");
          s3Client = s3.get();
        }
      }
    }

    return s3Client;
  }

  public S3AsyncClient s3Async() {
    if (s3AsyncClient == null) {
      synchronized (this) {
        if (s3AsyncClient == null) {
          Preconditions.checkState(!closed, "S3 async client is closed");
          s3AsyncClient = s3Async.get();
        }
      }
    }

    return s3AsyncClient;
  }

  public S3FileIOProperties s3FileIOProperties() {
    return s3FileIOProperties;
  }

  @Override
  public synchronized void close() {
    if (closed) {
      return;
    }
    this.closed = true;

    // Closer runs in reverse order and attempts each close even if an earlier one fails.
    try (Closer closer = Closer.create()) {
      closer.register(() -> MetricsPublisherOwner.close(syncFactory));
      if (asyncFactory != syncFactory) {
        closer.register(() -> MetricsPublisherOwner.close(asyncFactory));
      }
      if (s3AsyncClient != null) {
        closer.register(s3AsyncClient::close);
        if (s3FileIOProperties.isS3AnalyticsAcceleratorEnabled()) {
          closer.register(
              () -> AnalyticsAcceleratorUtil.cleanupCache(s3AsyncClient, s3FileIOProperties));
        }
      }
      if (s3Client != null) {
        closer.register(s3Client::close);
      }
    } catch (IOException e) {
      throw new RuntimeIOException(e, "Failed to close S3 clients");
    }
  }
}
