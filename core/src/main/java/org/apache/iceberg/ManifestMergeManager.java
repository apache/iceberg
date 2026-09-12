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
import java.io.UncheckedIOException;
import java.lang.reflect.Array;
import java.util.Comparator;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import org.apache.iceberg.ManifestEntry.Status;
import org.apache.iceberg.exceptions.RuntimeIOException;
import org.apache.iceberg.inmemory.InMemoryInputFile;
import org.apache.iceberg.io.IOUtil;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.SeekableInputStream;
import org.apache.iceberg.relocated.com.google.common.collect.Iterables;
import org.apache.iceberg.relocated.com.google.common.collect.ListMultimap;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.relocated.com.google.common.collect.Multimaps;
import org.apache.iceberg.util.BinPacking.ListPacker;
import org.apache.iceberg.util.Exceptions;
import org.apache.iceberg.util.Tasks;

abstract class ManifestMergeManager<F extends ContentFile<F>> {
  private static final long MAX_PREFETCH_BYTES = 8 * 1024 * 1024;

  private final long targetSizeBytes;
  private final int minCountToMerge;
  private final boolean mergeEnabled;

  // track manifests replaced during bin-packing
  private final AtomicInteger replacedManifestsCount = new AtomicInteger(0);
  // cache merge results to reuse when retrying
  private final Map<List<ManifestFile>, ManifestFile> mergedManifests = Maps.newConcurrentMap();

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

  protected abstract InputFile newInputFile(ManifestFile manifest);

  protected abstract ManifestReader<F> newManifestReader(
      ManifestFile manifest, InputFile file, boolean isCommitted);

  Iterable<ManifestFile> mergeManifests(Iterable<ManifestFile> manifests) {
    Iterator<ManifestFile> manifestIter = manifests.iterator();
    if (!mergeEnabled || !manifestIter.hasNext()) {
      return manifests;
    }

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
    List<Map.Entry<List<ManifestFile>, ManifestFile>> entries =
        Lists.newArrayList(mergedManifests.entrySet());

    for (Map.Entry<List<ManifestFile>, ManifestFile> entry : entries) {
      // delete any new merged manifests that aren't in the committed list
      ManifestFile merged = entry.getValue();
      if (!committed.contains(merged.path())) {
        deleteFile(merged.path());
        List<ManifestFile> bin = entry.getKey();
        mergedManifests.remove(bin);
        for (ManifestFile m : bin) {
          if (snapshotId() != m.snapshotId()) {
            replacedManifestsCount.decrementAndGet();
          }
        }
      }
    }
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
    Map<String, InputFile> prefetched = prefetch(first, bins);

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

              if (shouldMerge(first, bin)) {
                // merge the bin into a single manifest
                outputManifests.add(createManifest(specId, bin, prefetched));
              } else {
                // not enough to merge, add all manifest files to the output list
                outputManifests.addAll(bin);
              }
            });

    return Iterables.concat(binResults);
  }

  private boolean shouldMerge(ManifestFile first, List<ManifestFile> bin) {
    if (bin.size() == 1) {
      // no need to rewrite
      return false;
    }

    // if the bin has the first manifest (the new data files or an appended manifest file) then only
    // merge it if the number of manifests is above the minimum count. this is applied only to bins
    // with an in-memory manifest so that large manifests don't prevent merging older groups.
    return !bin.contains(first) || bin.size() >= minCountToMerge;
  }

  // reads the smallest manifests of the bins to merge into memory, up to MAX_PREFETCH_BYTES
  private Map<String, InputFile> prefetch(ManifestFile first, List<List<ManifestFile>> bins) {
    List<ManifestFile> candidates = Lists.newArrayList();
    for (List<ManifestFile> bin : bins) {
      if (shouldMerge(first, bin) && !mergedManifests.containsKey(bin)) {
        candidates.addAll(bin);
      }
    }

    candidates.sort(Comparator.comparingLong(ManifestFile::length));
    List<ManifestFile> manifests = Lists.newArrayList();
    long remainingBytes = Math.min(targetSizeBytes, MAX_PREFETCH_BYTES);
    for (ManifestFile manifest : candidates) {
      if (manifest.length() > remainingBytes) {
        break;
      }

      remainingBytes -= manifest.length();
      manifests.add(manifest);
    }

    Map<String, InputFile> prefetched = Maps.newConcurrentMap();
    Tasks.foreach(manifests)
        .stopOnFailure()
        .throwFailureWhenFinished()
        .executeWith(workerPoolSupplier.get())
        .run(manifest -> prefetched.put(manifest.path(), readFully(manifest)));

    return prefetched;
  }

  private InputFile readFully(ManifestFile manifest) {
    InputFile file = newInputFile(manifest);
    byte[] content = new byte[Math.toIntExact(file.getLength())];
    try (SeekableInputStream stream = file.newStream()) {
      IOUtil.readFully(stream, content, 0, content.length);
    } catch (IOException e) {
      throw new UncheckedIOException("Failed to read manifest: " + manifest.path(), e);
    }

    return new InMemoryInputFile(manifest.path(), content);
  }

  private InputFile inputFile(ManifestFile manifest, Map<String, InputFile> prefetched) {
    InputFile file = prefetched.remove(manifest.path());
    if (file != null) {
      return file;
    }

    return newInputFile(manifest);
  }

  private ManifestFile createManifest(
      int specId, List<ManifestFile> bin, Map<String, InputFile> prefetched) {
    // if this merge was already rewritten, use the existing file.
    // if the new files are in this merge, then the ManifestFile for the new files has changed and
    // will be a cache miss.
    if (mergedManifests.containsKey(bin)) {
      return mergedManifests.get(bin);
    }

    ManifestWriter<F> writer = newManifestWriter(spec(specId));
    boolean threw = true;
    try {
      for (ManifestFile manifest : bin) {
        boolean isCommitted =
            manifest.snapshotId() != null && snapshotId() != manifest.snapshotId();
        InputFile file = inputFile(manifest, prefetched);
        try (ManifestReader<F> reader = newManifestReader(manifest, file, isCommitted)) {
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
    mergedManifests.put(bin, manifest);
    for (ManifestFile m : bin) {
      // only count manifests from previous snapshots; in-memory manifests are not replaced
      if (snapshotId() != m.snapshotId()) {
        replacedManifestsCount.incrementAndGet();
      }
    }

    return manifest;
  }
}
