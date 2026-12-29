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
package org.apache.iceberg.aws.lakeformation;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import software.amazon.awssdk.auth.credentials.AwsCredentials;
import software.amazon.awssdk.auth.credentials.AwsSessionCredentials;
import software.amazon.awssdk.services.lakeformation.model.GetTemporaryGlueTableCredentialsResponse;

class TestLakeFormationCredentialsCache {
  private static final String TABLE_A = "arn:aws:glue:us-east-1:123456789012:table/db/a";
  private static final String TABLE_B = "arn:aws:glue:us-east-1:123456789012:table/db/b";
  private static final Map<String, String> ROLE_A =
      ImmutableMap.of(
          "client.assume-role.arn", "arn:aws:iam::123456789012:role/a",
          "client.assume-role.tags.LakeFormationAuthorizedCaller", "engine");
  private static final Map<String, String> ROLE_B =
      ImmutableMap.of(
          "client.assume-role.arn", "arn:aws:iam::123456789012:role/b",
          "client.assume-role.tags.LakeFormationAuthorizedCaller", "engine");
  private static final Duration LIFETIME = Duration.ofMinutes(10);

  private MutableClock clock;
  private LakeFormationCredentialsCache cache;
  private AtomicInteger fetches;
  private Duration lifetime;
  private volatile boolean failing;
  private volatile Duration fetchDelay;

  @BeforeEach
  void before() {
    clock = new MutableClock(Instant.parse("2026-01-01T00:00:00Z"));
    cache =
        new LakeFormationCredentialsCache(
            clock, () -> TimeUnit.MILLISECONDS.toNanos(clock.millis()));
    fetches = new AtomicInteger();
    lifetime = LIFETIME;
  }

  @Test
  void repeatedResolutionsFetchOnce() {
    AwsCredentials first = resolve(TABLE_A, ROLE_A);
    AwsCredentials second = resolve(TABLE_A, ROLE_A);

    assertThat(second).isSameAs(first);
    assertThat(fetches).hasValue(1);
  }

  @Test
  void returnsSessionCredentialsWithExpiration() {
    AwsCredentials credentials = resolve(TABLE_A, ROLE_A);

    assertThat(credentials).isInstanceOf(AwsSessionCredentials.class);
    AwsSessionCredentials session = (AwsSessionCredentials) credentials;
    assertThat(session.accessKeyId()).isEqualTo("key-1");
    assertThat(session.secretAccessKey()).isEqualTo("secret");
    assertThat(session.sessionToken()).isEqualTo("token");
    assertThat(session.expirationTime()).contains(clock.instant().plus(LIFETIME));
  }

  @Test
  void differentTablesDoNotShareCredentials() {
    resolve(TABLE_A, ROLE_A);
    resolve(TABLE_B, ROLE_A);

    assertThat(fetches).hasValue(2);
  }

  @Test
  void differentRolesDoNotShareCredentials() {
    resolve(TABLE_A, ROLE_A);
    resolve(TABLE_A, ROLE_B);

    assertThat(fetches).hasValue(2);
  }

  @Test
  void differentSessionTagsDoNotShareCredentials() {
    resolve(TABLE_A, ROLE_A);
    resolve(
        TABLE_A,
        ImmutableMap.<String, String>builder()
            .putAll(ROLE_A)
            .put("client.assume-role.tags.team", "other")
            .buildOrThrow());

    assertThat(fetches).hasValue(2);
  }

  @Test
  void propertyOrderDoesNotChangeKey() {
    resolve(TABLE_A, ImmutableMap.of("a", "1", "b", "2"));
    resolve(TABLE_A, ImmutableMap.of("b", "2", "a", "1"));

    assertThat(fetches).hasValue(1);
  }

  @Test
  void doesNotRefreshBeforePrefetchTime() {
    resolve(TABLE_A, ROLE_A);
    clock.advance(Duration.ofMinutes(4));
    resolve(TABLE_A, ROLE_A);
    clock.advance(Duration.ofSeconds(50));
    AwsCredentials credentials = resolve(TABLE_A, ROLE_A);

    assertThat(fetches).hasValue(1);
    assertThat(credentials.accessKeyId()).isEqualTo("key-1");
  }

  @Test
  void refreshesAfterPrefetchTime() {
    resolve(TABLE_A, ROLE_A);
    clock.advance(Duration.ofMinutes(4));
    resolve(TABLE_A, ROLE_A);
    clock.advance(Duration.ofMinutes(4));
    AwsCredentials credentials = resolve(TABLE_A, ROLE_A);

    assertThat(fetches).hasValue(2);
    assertThat(credentials.accessKeyId()).isEqualTo("key-2");
  }

  @Test
  void refreshesStaleCredentials() {
    resolve(TABLE_A, ROLE_A);
    clock.advance(Duration.ofSeconds(270));
    resolve(TABLE_A, ROLE_A);
    clock.advance(Duration.ofSeconds(282));
    AwsCredentials credentials = resolve(TABLE_A, ROLE_A);

    assertThat(fetches).hasValue(2);
    assertThat(credentials.accessKeyId()).isEqualTo("key-2");
  }

  @Test
  void doesNotReuseCredentialsWithoutExpiration() {
    lifetime = null;

    resolve(TABLE_A, ROLE_A);
    AwsCredentials credentials = resolve(TABLE_A, ROLE_A);

    assertThat(fetches).hasValue(2);
    assertThat(credentials.accessKeyId()).isEqualTo("key-2");
  }

  @Test
  void evictsEntriesNotAccessedWithinExpireAfterAccess() {
    lifetime = Duration.ofHours(2);

    resolve(TABLE_A, ROLE_A);
    clock.advance(LakeFormationCredentialsCache.EXPIRE_AFTER_ACCESS.plusMinutes(1));
    resolve(TABLE_A, ROLE_A);

    assertThat(fetches).hasValue(2);
  }

  @Test
  void keepsEntriesAccessedWithinExpireAfterAccess() {
    lifetime = Duration.ofHours(2);

    resolve(TABLE_A, ROLE_A);
    clock.advance(Duration.ofMinutes(4));
    resolve(TABLE_A, ROLE_A);
    clock.advance(Duration.ofMinutes(4));
    resolve(TABLE_A, ROLE_A);

    assertThat(fetches).hasValue(1);
  }

  @Test
  void reusesCredentialsForInfrequentReads() {
    lifetime = Duration.ofHours(1);

    resolve(TABLE_A, ROLE_A);
    for (int read = 0; read < 5; read++) {
      clock.advance(Duration.ofMinutes(10));
      resolve(TABLE_A, ROLE_A);
    }

    assertThat(fetches).hasValue(1);
  }

  @Test
  void boundsNumberOfEntries() {
    long entries = LakeFormationCredentialsCache.MAX_ENTRIES + 10;
    for (long i = 0; i < entries; i++) {
      resolve("arn:aws:glue:us-east-1:123456789012:table/db/t" + i, ROLE_A);
    }

    assertThat(cache.size()).isLessThanOrEqualTo(LakeFormationCredentialsCache.MAX_ENTRIES);
  }

  @Test
  void failedFetchIsRetriedAfterBackoff() {
    failing = true;
    assertThatThrownBy(() -> resolve(TABLE_A, ROLE_A))
        .isInstanceOf(IllegalStateException.class)
        .hasMessage("Rate exceeded");

    failing = false;
    clock.advance(LakeFormationCredentialsCache.MIN_FAILURE_BACKOFF);
    AwsCredentials credentials = resolve(TABLE_A, ROLE_A);

    assertThat(credentials.accessKeyId()).isEqualTo("key-2");
    assertThat(fetches).hasValue(2);
  }

  @Test
  void failedPrefetchKeepsServingValidCredentials() {
    resolve(TABLE_A, ROLE_A);
    clock.advance(Duration.ofMinutes(4));
    resolve(TABLE_A, ROLE_A);
    clock.advance(Duration.ofMinutes(4));

    failing = true;
    AwsCredentials credentials = resolve(TABLE_A, ROLE_A);

    assertThat(credentials.accessKeyId()).isEqualTo("key-1");
    assertThat(fetches).hasValue(2);
  }

  @Test
  void failedRefreshOfStaleCredentialsFails() {
    resolve(TABLE_A, ROLE_A);
    clock.advance(Duration.ofMinutes(4));
    resolve(TABLE_A, ROLE_A);
    clock.advance(Duration.ofMinutes(4));

    failing = true;
    assertThat(resolve(TABLE_A, ROLE_A).accessKeyId()).isEqualTo("key-1");
    clock.advance(Duration.ofMinutes(1));
    assertThatThrownBy(() -> resolve(TABLE_A, ROLE_A))
        .isInstanceOf(IllegalStateException.class)
        .hasMessage("Rate exceeded");
    assertThat(fetches).hasValue(3);

    failing = false;
    clock.advance(LakeFormationCredentialsCache.MIN_FAILURE_BACKOFF);
    assertThat(resolve(TABLE_A, ROLE_A).accessKeyId()).isEqualTo("key-4");
    assertThat(fetches).hasValue(4);
  }

  @Test
  void failedPrefetchIsNotRetriedOnEveryResolution() {
    resolve(TABLE_A, ROLE_A);
    clock.advance(Duration.ofMinutes(4));
    resolve(TABLE_A, ROLE_A);
    clock.advance(Duration.ofMinutes(4));

    failing = true;
    for (int i = 0; i < 20; i++) {
      assertThat(resolve(TABLE_A, ROLE_A).accessKeyId()).isEqualTo("key-1");
    }
    assertThat(fetches).hasValue(2);

    clock.advance(LakeFormationCredentialsCache.PREFETCH_RETRY_INTERVAL);
    failing = false;
    assertThat(resolve(TABLE_A, ROLE_A).accessKeyId()).isEqualTo("key-3");
    assertThat(fetches).hasValue(3);
  }

  @Test
  void failedFetchWithoutUsableCredentialsBacksOff() {
    failing = true;
    for (int i = 0; i < 20; i++) {
      assertThatThrownBy(() -> resolve(TABLE_A, ROLE_A)).hasMessage("Rate exceeded");
    }
    assertThat(fetches).hasValue(1);

    clock.advance(LakeFormationCredentialsCache.MIN_FAILURE_BACKOFF);
    assertThatThrownBy(() -> resolve(TABLE_A, ROLE_A)).hasMessage("Rate exceeded");
    assertThat(fetches).hasValue(2);

    clock.advance(LakeFormationCredentialsCache.MIN_FAILURE_BACKOFF);
    assertThatThrownBy(() -> resolve(TABLE_A, ROLE_A)).hasMessage("Rate exceeded");
    assertThat(fetches).hasValue(2);

    clock.advance(LakeFormationCredentialsCache.MIN_FAILURE_BACKOFF);
    failing = false;
    assertThat(resolve(TABLE_A, ROLE_A).accessKeyId()).isEqualTo("key-3");
    assertThat(fetches).hasValue(3);
  }

  @Test
  void concurrentResolutionsOnColdEntryFetchOnce() throws Exception {
    int threads = 50;
    ExecutorService executor = Executors.newFixedThreadPool(threads);
    CountDownLatch start = new CountDownLatch(1);
    try {
      List<Future<AwsCredentials>> futures = Lists.newArrayList();
      for (int i = 0; i < threads; i++) {
        futures.add(
            executor.submit(
                () -> {
                  start.await();
                  return resolve(TABLE_A, ROLE_A);
                }));
      }

      start.countDown();
      for (Future<AwsCredentials> future : futures) {
        assertThat(future.get(30, TimeUnit.SECONDS).accessKeyId()).isEqualTo("key-1");
      }
    } finally {
      executor.shutdownNow();
    }

    assertThat(fetches).hasValue(1);
  }

  @Test
  void refreshIsSkippedWhenAnotherCallerAlreadyRefreshed() {
    LakeFormationCredentialsCache.Refresher refresher =
        cache
        .new Refresher(
            () -> {
              fetches.incrementAndGet();
              return GetTemporaryGlueTableCredentialsResponse.builder()
                  .accessKeyId("key-" + fetches.get())
                  .secretAccessKey("secret")
                  .sessionToken("token")
                  .expiration(clock.instant().plus(LIFETIME))
                  .build();
            });

    refresher.refresh();
    clock.advance(Duration.ofMinutes(6));
    refresher.refresh();
    assertThat(fetches).hasValue(2);

    // A second caller that waited on the refresh must reuse its result, not fetch again.
    assertThat(refresher.refresh().value().accessKeyId()).isEqualTo("key-2");
    assertThat(fetches).hasValue(2);
  }

  @Test
  void failedPrefetchDoesNotServeCredentialsThatExpiredDuringTheFetch() {
    resolve(TABLE_A, ROLE_A);
    clock.advance(Duration.ofMinutes(8));

    failing = true;
    fetchDelay = Duration.ofMinutes(2);
    assertThatThrownBy(() -> resolve(TABLE_A, ROLE_A))
        .isInstanceOf(IllegalStateException.class)
        .hasMessage("Rate exceeded");
    assertThat(fetches).hasValue(2);
  }

  private AwsCredentials resolve(String tableArn, Map<String, String> catalogProperties) {
    return cache.resolve(
        new LakeFormationCredentialsCache.Key(tableArn, catalogProperties), this::fetch);
  }

  private GetTemporaryGlueTableCredentialsResponse fetch() {
    int fetch = fetches.incrementAndGet();
    if (fetchDelay != null) {
      clock.advance(fetchDelay);
    }

    if (failing) {
      throw new IllegalStateException("Rate exceeded");
    }

    return GetTemporaryGlueTableCredentialsResponse.builder()
        .accessKeyId("key-" + fetch)
        .secretAccessKey("secret")
        .sessionToken("token")
        .expiration(lifetime == null ? null : clock.instant().plus(lifetime))
        .build();
  }

  private static final class MutableClock extends Clock {
    private volatile Instant now;

    private MutableClock(Instant now) {
      this.now = now;
    }

    @Override
    public ZoneId getZone() {
      return ZoneOffset.UTC;
    }

    @Override
    public Clock withZone(ZoneId zone) {
      return this;
    }

    @Override
    public Instant instant() {
      return now;
    }

    private void advance(Duration duration) {
      this.now = now.plus(duration);
    }
  }
}
