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

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.github.benmanes.caffeine.cache.Ticker;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.Objects;
import java.util.function.Supplier;
import org.apache.iceberg.relocated.com.google.common.annotations.VisibleForTesting;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import software.amazon.awssdk.auth.credentials.AwsCredentials;
import software.amazon.awssdk.auth.credentials.AwsSessionCredentials;
import software.amazon.awssdk.services.lakeformation.model.GetTemporaryGlueTableCredentialsResponse;
import software.amazon.awssdk.utils.cache.CachedSupplier;
import software.amazon.awssdk.utils.cache.RefreshResult;

class LakeFormationCredentialsCache {
  static final Duration STALE_BEFORE_EXPIRATION = Duration.ofMinutes(1);
  static final Duration PREFETCH_BEFORE_EXPIRATION = Duration.ofMinutes(5);
  // Close to a typical credential lifetime, so tables read every few minutes still reuse
  // credentials. The credential expiration, not this, bounds how long credentials are used.
  static final Duration EXPIRE_AFTER_ACCESS = Duration.ofHours(1);
  static final long MAX_ENTRIES = 1000;
  static final Duration PREFETCH_RETRY_INTERVAL = Duration.ofSeconds(30);
  static final Duration MIN_FAILURE_BACKOFF = Duration.ofSeconds(1);
  static final Duration MAX_FAILURE_BACKOFF = Duration.ofSeconds(30);

  private static final LakeFormationCredentialsCache INSTANCE =
      new LakeFormationCredentialsCache(Clock.systemUTC(), Ticker.systemTicker());

  private final Clock clock;
  private final Cache<Key, CachedSupplier<AwsCredentials>> credentials;

  @VisibleForTesting
  LakeFormationCredentialsCache(Clock clock, Ticker ticker) {
    this.clock = clock;
    this.credentials =
        Caffeine.newBuilder()
            .expireAfterAccess(EXPIRE_AFTER_ACCESS)
            .maximumSize(MAX_ENTRIES)
            .ticker(ticker)
            .build();
  }

  static LakeFormationCredentialsCache instance() {
    return INSTANCE;
  }

  AwsCredentials resolve(Key key, Supplier<GetTemporaryGlueTableCredentialsResponse> fetch) {
    return credentials.get(key, ignored -> newCachedSupplier(fetch)).get();
  }

  @VisibleForTesting
  long size() {
    credentials.cleanUp();
    return credentials.estimatedSize();
  }

  private CachedSupplier<AwsCredentials> newCachedSupplier(
      Supplier<GetTemporaryGlueTableCredentialsResponse> fetch) {
    Refresher refresher = new Refresher(fetch);
    return CachedSupplier.builder(refresher::refresh)
        .cachedValueName(LakeFormationCredentialsCache.class.getName())
        .clock(clock)
        .build();
  }

  /**
   * Fetches credentials for one cache entry and backs off after failures, so a throttled Lake
   * Formation is not called on every resolution.
   */
  @VisibleForTesting
  class Refresher {
    private final Supplier<GetTemporaryGlueTableCredentialsResponse> fetch;
    private RefreshResult<AwsCredentials> lastResult = null;
    private RuntimeException lastFailure = null;
    private Instant retryAt = null;
    private int failures = 0;

    Refresher(Supplier<GetTemporaryGlueTableCredentialsResponse> fetch) {
      this.fetch = fetch;
    }

    @VisibleForTesting
    synchronized RefreshResult<AwsCredentials> refresh() {
      Instant now = clock.instant();
      if (lastResult != null && now.isBefore(lastResult.prefetchTime())) {
        // Another caller already refreshed while this one waited, so the credentials are current.
        return lastResult;
      }

      if (retryAt != null && now.isBefore(retryAt)) {
        throw lastFailure;
      }

      try {
        RefreshResult<AwsCredentials> result = toRefreshResult(fetch.get());
        lastResult = result;
        lastFailure = null;
        retryAt = null;
        failures = 0;
        return result;
      } catch (RuntimeException e) {
        // The fetch can take long, so the time is read again.
        Instant failedAt = clock.instant();
        if (lastResult != null && failedAt.isBefore(lastResult.staleTime())) {
          // A failed prefetch keeps the valid credentials and retries later, not on every call.
          Instant nextPrefetch = failedAt.plus(PREFETCH_RETRY_INTERVAL);
          lastResult =
              RefreshResult.builder(lastResult.value())
                  .staleTime(lastResult.staleTime())
                  .prefetchTime(
                      nextPrefetch.isBefore(lastResult.staleTime())
                          ? nextPrefetch
                          : lastResult.staleTime())
                  .build();
          return lastResult;
        }

        failures += 1;
        Duration backoff = MIN_FAILURE_BACKOFF.multipliedBy(1L << Math.min(failures - 1, 5));
        retryAt =
            failedAt.plus(
                backoff.compareTo(MAX_FAILURE_BACKOFF) < 0 ? backoff : MAX_FAILURE_BACKOFF);
        lastFailure = e;
        throw e;
      }
    }
  }

  private RefreshResult<AwsCredentials> toRefreshResult(
      GetTemporaryGlueTableCredentialsResponse response) {
    Instant expiration = response.expiration();
    AwsSessionCredentials sessionCredentials =
        AwsSessionCredentials.builder()
            .accessKeyId(response.accessKeyId())
            .secretAccessKey(response.secretAccessKey())
            .sessionToken(response.sessionToken())
            .expirationTime(expiration)
            .build();

    // Without an expiration the credentials cannot be safely reused, so they are refreshed on the
    // next resolution.
    Instant staleTime =
        expiration != null ? expiration.minus(STALE_BEFORE_EXPIRATION) : clock.instant();
    Instant prefetchTime =
        expiration != null ? expiration.minus(PREFETCH_BEFORE_EXPIRATION) : clock.instant();
    return RefreshResult.builder((AwsCredentials) sessionCredentials)
        .staleTime(staleTime)
        .prefetchTime(prefetchTime)
        .build();
  }

  static final class Key {
    private final String tableArn;
    private final Map<String, String> catalogProperties;

    Key(String tableArn, Map<String, String> catalogProperties) {
      this.tableArn = tableArn;
      this.catalogProperties = Maps.newHashMap(catalogProperties);
    }

    @Override
    public boolean equals(Object other) {
      if (this == other) {
        return true;
      }

      if (!(other instanceof Key that)) {
        return false;
      }

      return tableArn.equals(that.tableArn) && catalogProperties.equals(that.catalogProperties);
    }

    @Override
    public int hashCode() {
      return Objects.hash(tableArn, catalogProperties);
    }
  }
}
