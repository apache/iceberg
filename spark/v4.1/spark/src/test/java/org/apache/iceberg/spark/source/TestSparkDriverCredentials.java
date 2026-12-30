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
package org.apache.iceberg.spark.source;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import java.util.ArrayDeque;
import java.util.Map;
import java.util.Queue;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.iceberg.io.ResolvingFileIO;
import org.apache.iceberg.io.StorageCredential;
import org.apache.iceberg.rest.credentials.ImmutableCredential;
import org.apache.iceberg.rest.responses.ImmutableLoadCredentialsResponse;
import org.apache.iceberg.rest.responses.LoadCredentialsResponse;
import org.apache.spark.SparkConf;
import org.junit.jupiter.api.Test;

class TestSparkDriverCredentials {
  @Test
  void executorRefreshIsTheDefault() {
    try (ResolvingFileIO fileIO = new ResolvingFileIO()) {
      fileIO.initialize(Map.of());
      assertThat(SparkDriverCredentials.executorFileIO(new SparkConf(false), null, fileIO))
          .isSameAs(fileIO);
    }
  }

  @Test
  void concurrentRequestsShareOneRefreshAndOneResult() {
    Queue<Runnable> refreshes = new ArrayDeque<>();
    AtomicInteger requests = new AtomicInteger();
    SparkDriverCredentials.Scope scope =
        new SparkDriverCredentials.Scope(
            () -> {
              requests.incrementAndGet();
              return credentials("s3://warehouse/table", Duration.ofHours(1));
            },
            "s3://warehouse/table");

    assertThat(scope.credentials(refreshes::add)).isEqualTo(SparkDriverCredentials.Pending.REFRESH);
    assertThat(scope.credentials(refreshes::add)).isEqualTo(SparkDriverCredentials.Pending.REFRESH);
    assertThat(refreshes).hasSize(1);
    refreshes.remove().run();

    Object first = scope.credentials(refreshes::add);
    assertThat(first).isInstanceOf(SparkDriverCredentials.Credentials.class);
    assertThat(scope.credentials(refreshes::add)).isSameAs(first);
    assertThat(refreshes).isEmpty();
    assertThat(requests).hasValue(1);
  }

  @Test
  void servesInitiallyVendedCredentialsWithoutRefreshing() {
    String prefix = "s3://warehouse/table";
    SparkDriverCredentials.Scope scope =
        new SparkDriverCredentials.Scope(
            () -> {
              throw new AssertionError("fresh credentials should be reused");
            },
            prefix);
    scope.seed(
        StorageCredential.create(
            prefix, credentials(prefix, Duration.ofHours(1)).credentials().get(0).config()));

    assertThat(scope.credentials(Runnable::run))
        .isInstanceOf(SparkDriverCredentials.Credentials.class);
  }

  @Test
  void rejectsCredentialsForDifferentPrefix() {
    SparkDriverCredentials.Scope scope =
        new SparkDriverCredentials.Scope(
            () -> credentials("s3://warehouse/different-table", Duration.ofHours(1)),
            "s3://warehouse/table");
    assertThat(scope.credentials(Runnable::run)).isEqualTo(SparkDriverCredentials.Pending.REFRESH);
    assertThatThrownBy(() -> scope.credentials(Runnable::run))
        .isInstanceOf(IllegalStateException.class)
        .hasMessage("Expected one S3 credential for the scope");
  }

  @Test
  void rejectsExpiredCredentials() {
    SparkDriverCredentials.Scope scope =
        new SparkDriverCredentials.Scope(
            () -> credentials("s3://warehouse/table", Duration.ofMinutes(-1)),
            "s3://warehouse/table");
    assertThat(scope.credentials(Runnable::run)).isEqualTo(SparkDriverCredentials.Pending.REFRESH);
    assertThatThrownBy(() -> scope.credentials(Runnable::run))
        .isInstanceOf(IllegalStateException.class)
        .hasMessage("Catalog returned expired S3 credentials");
  }

  @Test
  void rejectsUnregisteredIds() {
    SparkDriverCredentials.Driver driver = new SparkDriverCredentials.Driver();
    try {
      assertThatThrownBy(() -> driver.receive(new SparkDriverCredentials.Request("missing")))
          .isInstanceOf(IllegalArgumentException.class)
          .hasMessage("Unknown credential refresh scope");
    } finally {
      driver.shutdown();
    }
  }

  private static LoadCredentialsResponse credentials(String prefix, Duration ttl) {
    return ImmutableLoadCredentialsResponse.builder()
        .addCredentials(
            ImmutableCredential.builder()
                .prefix(prefix)
                .config(
                    Map.of(
                        "s3.session-token",
                        "storage-token",
                        "s3.session-token-expires-at-ms",
                        Long.toString(System.currentTimeMillis() + ttl.toMillis())))
                .build())
        .build();
  }
}
