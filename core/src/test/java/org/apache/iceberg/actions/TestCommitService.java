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
package org.apache.iceberg.actions;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.spy;

import java.util.Arrays;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.IntStream;
import org.apache.iceberg.Table;
import org.apache.iceberg.TestBase;
import org.apache.iceberg.relocated.com.google.common.collect.Sets;
import org.apache.iceberg.util.Tasks;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

public class TestCommitService extends TestBase {

  protected static List<Object> parameters() {
    return Arrays.asList(1);
  }

  @Test
  public void testCommittedResultsCorrectly() {
    CustomCommitService commitService = new CustomCommitService(table, 5, 10000);
    commitService.start();

    ExecutorService executorService = Executors.newFixedThreadPool(10);
    int numberOfFileGroups = 100;
    Tasks.range(numberOfFileGroups).executeWith(executorService).run(commitService::offer);
    commitService.close();

    Set<Integer> expected = Sets.newHashSet(IntStream.range(0, 100).iterator());
    Set<Integer> actual = Sets.newHashSet(commitService.results());
    assertThat(actual).isEqualTo(expected);
  }

  @Test
  public void testAbortFileGroupsAfterTimeout() {
    CustomCommitService commitService = new CustomCommitService(table, 5, 200);
    commitService.start();

    // Add file groups [0-3] for commit.
    // There are less than the rewritesPerCommit, and thus will not trigger a commit action. Those
    // file groups will be added to the completedRewrites queue.
    // Now the queue has 4 file groups that need to commit.
    for (int i = 0; i < 4; i++) {
      commitService.offer(i);
    }

    // Add file groups [4-7] for commit
    // These are gated to not be able to commit, so all those 4 file groups will be added to the
    // queue as well.
    // Now the queue has 8 file groups that need to commit.
    CustomCommitService spyCommitService = spy(commitService);
    doReturn(false).when(spyCommitService).canCreateCommitGroup();
    for (int i = 4; i < 8; i++) {
      spyCommitService.offer(i);
    }

    // close commitService.
    // This allows committerService thread to start to commit the remaining file groups [0-7] in the
    // completedRewrites queue. And also the main thread waits for the committerService thread to
    // finish within a timeout.

    // The committerService thread commits file groups [0-4]. These will wait a fixed duration to
    // simulate timeout on the main thread, which then tries to abort file groups [5-7].
    // This tests the race conditions, as the committerService is also trying to commit groups
    // [5-7].
    assertThatThrownBy(commitService::close)
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("Timeout occurred when waiting for commits")
        .hasMessageNotContaining("{}")
        .hasMessageMatching(
            ".*\\d+ file groups committed\\. \\d+ file groups remain uncommitted\\..*");

    // Wait for the commitService to finish. Committed all file groups or aborted remaining file
    // groups.
    Awaitility.await()
        .atMost(5, TimeUnit.SECONDS)
        .pollInSameThread()
        .untilAsserted(() -> assertThat(commitService.completedRewritesAllCommitted()).isTrue());
    if (commitService.aborted.isEmpty()) {
      // All file groups are committed
      assertThat(commitService.results()).containsExactly(0, 1, 2, 3, 4, 5, 6, 7);
    } else {
      // File groups [5-7] are aborted
      assertThat(commitService.results()).doesNotContainAnyElementsOf(commitService.aborted);
      assertThat(commitService.results()).containsExactly(0, 1, 2, 3, 4);
      assertThat(commitService.aborted).containsExactly(5, 6, 7);
    }
  }

  @Test
  @Timeout(10)
  public void testCommitsAreSerialized() throws Exception {
    CountDownLatch firstCommitStarted = new CountDownLatch(1);
    CountDownLatch releaseFirstCommit = new CountDownLatch(1);
    BlockingCommitService commitService =
        new BlockingCommitService(table, 1, 10000, firstCommitStarted, releaseFirstCommit);
    commitService.start();

    AtomicReference<Throwable> failure = new AtomicReference<>();
    Thread firstOffer = new Thread(() -> runOffer(commitService, 0, failure));
    Thread secondOffer = new Thread(() -> runOffer(commitService, 1, failure));
    firstOffer.start();

    try {
      assertThat(firstCommitStarted.await(5, TimeUnit.SECONDS))
          .as("First commit should start")
          .isTrue();

      secondOffer.start();

      Awaitility.await()
          .atMost(5, TimeUnit.SECONDS)
          .pollInSameThread()
          .until(
              () ->
                  secondOffer.getState() == Thread.State.BLOCKED
                      || secondOffer.getState() == Thread.State.TERMINATED
                      || commitService.maxConcurrentCommits() > 1);

      assertThat(commitService.activeCommits()).isEqualTo(1);
      assertThat(commitService.maxConcurrentCommits()).isEqualTo(1);
      assertThat(secondOffer.isAlive())
          .as("Second offer should wait for active commit to finish")
          .isTrue();
    } finally {
      releaseFirstCommit.countDown();
      firstOffer.join();
      secondOffer.join();
      commitService.close();
    }

    assertThat(failure.get()).isNull();
    assertThat(commitService.maxConcurrentCommits()).isEqualTo(1);
    assertThat(commitService.succeededCommits()).isEqualTo(2);
    assertThat(commitService.results()).containsExactlyInAnyOrder(0, 1);
  }

  @Test
  @Timeout(10)
  public void testTimeoutAbortsUncommittedGroupsWhileCommitInProgress() {
    CountDownLatch firstCommitStarted = new CountDownLatch(1);
    CountDownLatch releaseFirstCommit = new CountDownLatch(1);
    BlockingCommitService commitService =
        new BlockingCommitService(table, 1, 500, firstCommitStarted, releaseFirstCommit);
    commitService.start();

    BlockingCommitService spyCommitService = spy(commitService);
    doReturn(false).when(spyCommitService).canCreateCommitGroup();
    spyCommitService.offer(0);
    spyCommitService.offer(1);

    try {
      assertThatThrownBy(commitService::close)
          .isInstanceOf(IllegalArgumentException.class)
          .hasMessage(
              "Timeout occurred when waiting for commits to complete. "
                  + "0 file groups committed. 0 file groups remain uncommitted. "
                  + "Retry this operation to attempt rewriting the failed groups.");

      assertThat(firstCommitStarted.getCount())
          .as("First commit should have started before close timed out")
          .isZero();
      assertThat(commitService.aborted()).containsExactly(1);
    } finally {
      releaseFirstCommit.countDown();
    }

    Awaitility.await()
        .atMost(5, TimeUnit.SECONDS)
        .pollInSameThread()
        .untilAsserted(() -> assertThat(commitService.completedRewritesAllCommitted()).isTrue());
    assertThat(commitService.results()).containsExactly(0);
    assertThat(commitService.succeededCommits()).isEqualTo(1);
  }

  private static class CustomCommitService extends BaseCommitService<Integer> {
    private final Set<Integer> aborted = Sets.newConcurrentHashSet();

    CustomCommitService(Table table, int rewritesPerCommit, int timeoutInSeconds) {
      super(table, rewritesPerCommit, timeoutInSeconds);
    }

    @Override
    protected void commitOrClean(Set<Integer> batch) {
      try {
        // Slightly longer than timeout
        Thread.sleep(210);
      } catch (InterruptedException e) {
        throw new RuntimeException(e);
      }
    }

    @Override
    protected void abortFileGroup(Integer group) {
      aborted.add(group);
    }
  }

  private static void runOffer(
      BaseCommitService<Integer> commitService, int group, AtomicReference<Throwable> failure) {
    try {
      commitService.offer(group);
    } catch (Throwable t) {
      failure.compareAndSet(null, t);
    }
  }

  private static class BlockingCommitService extends BaseCommitService<Integer> {
    private final CountDownLatch firstCommitStarted;
    private final CountDownLatch releaseFirstCommit;
    private final AtomicInteger commitAttempts = new AtomicInteger(0);
    private final AtomicInteger activeCommits = new AtomicInteger(0);
    private final AtomicInteger maxConcurrentCommits = new AtomicInteger(0);
    private final Set<Integer> aborted = Sets.newConcurrentHashSet();

    BlockingCommitService(
        Table table,
        int rewritesPerCommit,
        long timeoutInMs,
        CountDownLatch firstCommitStarted,
        CountDownLatch releaseFirstCommit) {
      super(table, rewritesPerCommit, timeoutInMs);
      this.firstCommitStarted = firstCommitStarted;
      this.releaseFirstCommit = releaseFirstCommit;
    }

    @Override
    protected void commitOrClean(Set<Integer> batch) {
      int active = activeCommits.incrementAndGet();
      maxConcurrentCommits.accumulateAndGet(active, Math::max);
      try {
        if (commitAttempts.getAndIncrement() == 0) {
          firstCommitStarted.countDown();
          if (!releaseFirstCommit.await(5, TimeUnit.SECONDS)) {
            throw new IllegalStateException("Timed out waiting to release first commit");
          }
        }
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new RuntimeException(e);
      } finally {
        activeCommits.decrementAndGet();
      }
    }

    @Override
    protected void abortFileGroup(Integer group) {
      aborted.add(group);
    }

    int activeCommits() {
      return activeCommits.get();
    }

    int maxConcurrentCommits() {
      return maxConcurrentCommits.get();
    }

    Set<Integer> aborted() {
      return aborted;
    }
  }
}
