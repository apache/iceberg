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
package org.apache.iceberg.rest.auth;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.LongSupplier;
import org.apache.iceberg.relocated.com.google.common.base.MoreObjects;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * A {@link BearerTokenSource} that reads the token from a local file, and re-reads it once the
 * token is older than the configured reload interval.
 *
 * <p>No background thread is used: reloads happen lazily, on the calling thread, when the token is
 * requested. Only one thread reloads at a time; concurrent callers get the current token without
 * waiting.
 *
 * <p>If a reload fails, the last valid token is kept, and the next reload is attempted after {@link
 * #RETRY_INTERVAL}. As a consequence, deleting the token file does not revoke the token.
 *
 * <p>Producers should replace the file atomically, e.g. by writing a temporary file and renaming
 * it: otherwise, a partially written token may be read.
 */
final class FileTokenSource implements BearerTokenSource {

  private static final Logger LOG = LoggerFactory.getLogger(FileTokenSource.class);

  /**
   * How long to wait before retrying a failed reload: short, so that transient errors are recovered
   * from quickly, but long enough that a persistently broken file is not read on every request.
   */
  static final Duration RETRY_INTERVAL = Duration.ofSeconds(1);

  private final Path path;
  private final Duration reloadInterval;
  private final long reloadIntervalNanos;
  private final LongSupplier nanoTime;
  private final AtomicReference<State> state;

  /** The source's state; instances are never modified, but replaced atomically. */
  private static final class State {
    /** The last valid token. */
    private final String token;

    /** When the next reload is due, on the {@link #nanoTime} clock. */
    private final long reloadAtNanos;

    /** Whether a thread has claimed the current reload. */
    private final boolean reloading;

    /** Whether the last reload attempt failed, used to log on transitions only. */
    private final boolean lastReloadFailed;

    private State(String token, long reloadAtNanos, boolean reloading, boolean lastReloadFailed) {
      this.token = token;
      this.reloadAtNanos = reloadAtNanos;
      this.reloading = reloading;
      this.lastReloadFailed = lastReloadFailed;
    }
  }

  FileTokenSource(Path path, Duration reloadInterval) {
    this(path, reloadInterval, System::nanoTime);
  }

  FileTokenSource(Path path, Duration reloadInterval, LongSupplier nanoTime) {
    Preconditions.checkArgument(path != null, "Invalid token file: null");
    Preconditions.checkArgument(reloadInterval != null, "Invalid reload interval: null");
    this.path = path;
    this.reloadInterval = reloadInterval;
    this.reloadIntervalNanos = reloadInterval.toNanos();
    this.nanoTime = nanoTime;
    // the initial read must succeed, otherwise the session fails to initialize
    String token = readToken();
    this.state =
        new AtomicReference<>(
            new State(token, nanoTime.getAsLong() + reloadIntervalNanos, false, false));
  }

  @Override
  public String token() {
    State current = state.get();
    if (current.reloading || !isReloadDue(current)) {
      return current.token;
    }

    State claimed = new State(current.token, current.reloadAtNanos, true, current.lastReloadFailed);
    if (!state.compareAndSet(current, claimed)) {
      // another thread claimed the reload
      return current.token;
    }

    // only the thread holding the claim gets here, so a plain set() is enough to both publish the
    // new state and release the claim; on unexpected errors, the unclaimed state is restored so
    // that the next call retries again.
    State next = current;
    try {
      next = reload(current);
    } finally {
      state.set(next);
    }

    return next.token;
  }

  private State reload(State current) {
    String token;
    try {
      token = readToken();
    } catch (RuntimeException e) {
      if (!current.lastReloadFailed) {
        LOG.warn(
            "Failed to reload bearer token from {}, will keep using the last valid token", path, e);
      }

      // keep the last valid token, and retry soon
      return new State(current.token, nanoTime.getAsLong() + RETRY_INTERVAL.toNanos(), false, true);
    }

    if (current.lastReloadFailed) {
      LOG.info("Successfully reloaded bearer token from {}", path);
    }

    return new State(token, nanoTime.getAsLong() + reloadIntervalNanos, false, false);
  }

  private boolean isReloadDue(State current) {
    // compare by subtraction, as nanoTime values may overflow
    return nanoTime.getAsLong() - current.reloadAtNanos >= 0;
  }

  private String readToken() {
    // also rejects FIFOs and devices, whose reads could block indefinitely
    Preconditions.checkArgument(
        Files.isRegularFile(path), "Invalid token file: %s does not exist or is not a file", path);
    Preconditions.checkArgument(
        Files.isReadable(path), "Invalid token file: %s is not readable", path);
    try {
      // Files.readAllBytes() follows symlinks by default
      byte[] bytes = Files.readAllBytes(path);
      return BearerTokenSource.validate(new String(bytes, StandardCharsets.UTF_8));
    } catch (IOException e) {
      throw new UncheckedIOException(
          String.format("Failed to read token file %s: %s", path, e.getMessage()), e);
    }
  }

  @Override
  public String toString() {
    return MoreObjects.toStringHelper(this)
        .add("path", path)
        .add("reloadInterval", reloadInterval)
        .toString();
  }
}
