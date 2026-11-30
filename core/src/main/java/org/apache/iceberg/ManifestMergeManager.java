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
package org.apache.iceberg;

import java.io.IOException;
import java.lang.reflect.Array;
import java.util.Comparator;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import org.apache.iceberg.ManifestEntry.Status;
import org.apache.iceberg.exceptions.RuntimeIOException;
import org.apache.iceberg.relocated.com.google.common.collect.Iterables;
import org.apache.iceberg.relocated.com.google.common.collect.ListMultimap;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.relocated.com.google.common.collect.Multimaps;
import org.apache.iceberg.util.BinPacking.ListPacker;
import org.apache.iceberg.util.Exceptions;
import org.apache.iceberg.util.Pair;
import org.apache.iceberg.util.Tasks;

abstract class ManifestMergeManager<F extends ContentFile<F>> {
  private final long targetSizeBytes;
  private final int minCountToMerge;
  private final boolean mergeEnabled;

  // track manifests replaced during bin-packing
  private final AtomicInteger replacedManifestsCount = new AtomicInteger(0);
  // cache merge results to reuse when retrying
  // merged manifests by the manifests they were merged from, with the count of those it replaced
  private final Map<List<ManifestCacheKey>, Pair<ManifestFile, Integer>> mergedManifests =
      Maps.newConcurrentMap();

  private final Supplier<ExecutorService> workerPoolSupplier;

  ManifestMergeManager(
      long targetSizeBytes,
      int minCountToMerge,
      boolean mergeEnabled,
      Supplier<ExecutorService> executorSupplier) {
    this.targetSizeBytes = targetSizeBytes;
    this.minCountToMerge = minCountToMerge;
    this.mergeEnabled = mergeEnabled;
    this.workerPoolSupplier = executorSupplier;
  }

  protected abstract long snapshotId();

  protected abstract PartitionSpec spec(int specId);

  protected abstract void deleteFile(String location);

  protected abstract ManifestWriter<F> newManifestWriter(PartitionSpec spec);

  protected abstract ManifestReader<F> newManifestReader(ManifestFile manifest);

  protected ManifestReader<F> newManifestReader(ManifestFile manifest, boolean isCommitted) {
    return newManifestReader(manifest);
  }

  Iterable<ManifestFile> mergeManifests(Iterable<ManifestFile> manifests) {
    Iterator<ManifestFile> manifestIter = manifests.iterator();
    if (!mergeEnabled || !manifestIter.hasNext()) {
      return manifests;
    }

    dropChangedManifests(manifests);

    ManifestFile first = manifestIter.next();

    List<ManifestFile> merged = Lists.newArrayList();
    ListMultimap<Integer, ManifestFile> groups = groupBySpec(first, manifestIter);
    for (Integer specId : groups.keySet()) {
      Iterables.addAll(merged, mergeGroup(first, specId, groups.get(specId)));
    }

    return merged;
  }

  /**
   * Returns the count of manifests that were replaced (merged) during bin-packing.
   *
   * <p>When multiple manifests are merged into a single manifest, each of the original manifests is
   * considered replaced.
   *
   * @return the count of replaced manifests
   */
  int replacedManifestsCount() {
    return replacedManifestsCount.get();
  }

  void cleanUncommitted(Set<String> committed) {
    // iterate over a copy of entries to avoid concurrent modification
    List<Map.Entry<List<ManifestCacheKey>, Pair<ManifestFile, Integer>>> entries =
        Lists.newArrayList(mergedManifests.entrySet());

    for (Map.Entry<List<ManifestCacheKey>, Pair<ManifestFile, Integer>> entry : entries) {
      // delete any new merged manifests that aren't in the committed list
      if (!committed.contains(entry.getValue().first().path())) {
        removeFromCache(entry.getKey(), entry.getValue());
      }
    }
  }

  // A manifest that a transaction staged keeps its location when the transaction retries but
  // inherits a new sequence number and first row ID, so a manifest that an earlier attempt merged
  // from it is not valid anymore. Drop it, so that its manifests are not counted as replaced twice.
  private void dropChangedManifests(Iterable<ManifestFile> manifests) {
    if (mergedManifests.isEmpty()) {
      return;
    }

    Map<String, ManifestCacheKey> keysByLocation = Maps.newHashMap();
    for (ManifestFile manifest : manifests) {
      keysByLocation.put(manifest.path(), ManifestCacheKey.of(manifest));
    }

    for (Map.Entry<List<ManifestCacheKey>, Pair<ManifestFile, Integer>> entry :
        Lists.newArrayList(mergedManifests.entrySet())) {
      boolean changed =
          entry.getKey().stream()
              .anyMatch(
                  key -> {
                    ManifestCacheKey current = keysByLocation.get(key.location());
                    return current != null && !current.equals(key);
                  });
      if (changed) {
        removeFromCache(entry.getKey(), entry.getValue());
      }
    }
  }

  private void removeFromCache(List<ManifestCacheKey> bin, Pair<ManifestFile, Integer> merged) {
    deleteFile(merged.first().path());
    mergedManifests.remove(bin);
    replacedManifestsCount.addAndGet(-merged.second());
  }

  private ListMultimap<Integer, ManifestFile> groupBySpec(
      ManifestFile first, Iterator<ManifestFile> remaining) {
    ListMultimap<Integer, ManifestFile> groups =
        Multimaps.newListMultimap(
            Maps.newTreeMap(Comparator.<Integer>reverseOrder()), Lists::newArrayList);
    groups.put(first.partitionSpecId(), first);
    remaining.forEachRemaining(manifest -> groups.put(manifest.partitionSpecId(), manifest));
    return groups;
  }

  @SuppressWarnings("unchecked")
  private Iterable<ManifestFile> mergeGroup(
      ManifestFile first, int specId, List<ManifestFile> group) {
    // use a lookback of 1 to avoid reordering the manifests. using 1 also means this should pack
    // from the end so that the manifest that gets under-filled is the first one, which will be
    // merged the next time.
    ListPacker<ManifestFile> packer = new ListPacker<>(targetSizeBytes, 1, false);
    List<List<ManifestFile>> bins = packer.packEnd(group, ManifestFile::length);

    // process bins in parallel, but put results in the order of the bins into an array to preserve
    // the order of manifests and contents. preserving the order helps avoid random deletes when
    // data files are eventually aged off.
    List<ManifestFile>[] binResults =
        (List<ManifestFile>[]) Array.newInstance(List.class, bins.size());

    Tasks.range(bins.size())
        .stopOnFailure()
        .throwFailureWhenFinished()
        .executeWith(workerPoolSupplier.get())
        .run(
            index -> {
              List<ManifestFile> bin = bins.get(index);
              List<ManifestFile> outputManifests = Lists.newArrayList();
              binResults[index] = outputManifests;

              if (bin.size() == 1) {
                // no need to rewrite
                outputManifests.add(bin.get(0));
                return;
              }

              // if the bin has the first manifest (the new data files or an appended manifest file)
              // then only merge it
              // if the number of manifests is above the minimum count. this is applied only to bins
              // with an in-memory
              // manifest so that large manifests don't prevent merging older groups.
              if (bin.contains(first) && bin.size() < minCountToMerge) {
                // not enough to merge, add all manifest files to the output list
                outputManifests.addAll(bin);
              } else {
                // merge the bin into a single manifest
                outputManifests.add(createManifest(specId, bin));
              }
            });

    return Iterables.concat(binResults);
  }

  private ManifestFile createManifest(int specId, List<ManifestFile> bin) {
    // if this merge was already rewritten, use the existing file.
    // if the new files are in this merge, then the ManifestFile for the new files has changed and
    // will be a cache miss.
    List<ManifestCacheKey> binKey =
        bin.stream().map(ManifestCacheKey::of).collect(Collectors.toList());
    Pair<ManifestFile, Integer> cached = mergedManifests.get(binKey);
    if (cached != null) {
      return cached.first();
    }

    ManifestWriter<F> writer = newManifestWriter(spec(specId));
    boolean threw = true;
    try {
      for (ManifestFile manifest : bin) {
        boolean isCommitted =
            manifest.snapshotId() != null && snapshotId() != manifest.snapshotId();
        try (ManifestReader<F> reader = newManifestReader(manifest, isCommitted)) {
          for (ManifestEntry<F> entry : reader.entries()) {
            if (entry.status() == Status.DELETED) {
              // suppress deletes from previous snapshots. only files deleted by this snapshot
              // should be added to the new manifest
              if (entry.snapshotId() == snapshotId()) {
                writer.delete(entry);
              }
            } else if (entry.status() == Status.ADDED && entry.snapshotId() == snapshotId()) {
              // adds from this snapshot are still adds, otherwise they should be existing
              writer.add(entry);
            } else {
              // add all files from the old manifest as existing files
              writer.existing(entry);
            }
          }
        } catch (IOException e) {
          throw new RuntimeIOException(e, "Failed to close manifest reader");
        }
      }
      threw = false;

    } finally {
      Exceptions.close(writer, threw);
    }

    ManifestFile manifest = writer.toManifestFile();

    // cache the merged manifest to reuse when retrying and track replaced manifests
    int replaced = 0;
    for (ManifestFile m : bin) {
      // only count manifests from previous snapshots; in-memory manifests are not replaced
      if (snapshotId() != m.snapshotId()) {
        replaced += 1;
      }
    }
    mergedManifests.put(binKey, Pair.of(manifest, replaced));
    replacedManifestsCount.addAndGet(replaced);

    return manifest;
  }
}
