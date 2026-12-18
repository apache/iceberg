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
package org.apache.iceberg.io;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.withSettings;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.TestHelpers;
import org.apache.iceberg.hadoop.HadoopFileIO;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableList;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.NullAndEmptySource;
import org.junit.jupiter.params.provider.ValueSource;

public class TestResolvingIO {

  @TempDir private java.nio.file.Path temp;

  @ParameterizedTest
  @MethodSource("org.apache.iceberg.TestHelpers#serializers")
  public void testResolvingFileIOSerialization(
      TestHelpers.RoundTripSerializer<FileIO> roundTripSerializer)
      throws IOException, ClassNotFoundException {
    FileIO testResolvingFileIO = new ResolvingFileIO();

    // resolving fileIO should be serializable when properties are passed as immutable map
    testResolvingFileIO.initialize(ImmutableMap.of("k1", "v1", "k2", "v2"));
    FileIO roundTripSerializedFileIO = roundTripSerializer.apply(testResolvingFileIO);
    assertThat(roundTripSerializedFileIO.properties()).isEqualTo(testResolvingFileIO.properties());
  }

  @ParameterizedTest
  @MethodSource("org.apache.iceberg.TestHelpers#serializers")
  public void testDeserializedFileIOIsNotTrackedForLeaks(
      TestHelpers.RoundTripSerializer<ResolvingFileIO> roundTripSerializer) throws Exception {
    ResolvingFileIO resolvingFileIO = new ResolvingFileIO();
    resolvingFileIO.initialize(ImmutableMap.of("k1", "v1"));
    // an explicitly initialized instance reports where it was created if it is never closed
    assertThat(resolvingFileIO.getCreateStack()).isNotEmpty();

    // an instance restored by a serialization framework is owned by the framework: Kryo calls the
    // no-arg constructor, but nobody can close the instance, so it must not warn when finalized
    assertThat(roundTripSerializer.apply(resolvingFileIO).getCreateStack()).isNull();
  }

  @ParameterizedTest
  @MethodSource("org.apache.iceberg.TestHelpers#serializers")
  public void testResolvingFileIOWithHadoopFileIOSerialization(
      TestHelpers.RoundTripSerializer<ResolvingFileIO> roundTripSerializer)
      throws IOException, ClassNotFoundException {
    ResolvingFileIO resolvingFileIO = new ResolvingFileIO();
    Configuration conf = new Configuration();
    resolvingFileIO.setConf(conf);
    resolvingFileIO.initialize(ImmutableMap.of("k1", "v1", "k2", "v2"));

    assertThat(resolvingFileIO.ioClass(temp.toString())).isEqualTo(HadoopFileIO.class);
    assertThat(resolvingFileIO.newInputFile(temp.toString())).isNotNull();

    ResolvingFileIO roundTripSerializedFileIO = roundTripSerializer.apply(resolvingFileIO);
    roundTripSerializedFileIO.setConf(conf);
    assertThat(roundTripSerializedFileIO.properties()).isEqualTo(resolvingFileIO.properties());

    assertThat(roundTripSerializedFileIO.ioClass(temp.toString())).isEqualTo(HadoopFileIO.class);
    assertThat(roundTripSerializedFileIO.newInputFile(temp.toString())).isNotNull();
  }

  @Test
  public void resolveFileIOBulkDeletion() throws IOException {
    ResolvingFileIO resolvingFileIO = spy(new ResolvingFileIO());
    Configuration hadoopConf = new Configuration();
    FileSystem fs = FileSystem.getLocal(hadoopConf);
    Path parent = new Path(temp.toUri());
    // configure delegation IO
    HadoopFileIO delegation = new HadoopFileIO(hadoopConf);
    doReturn(delegation).when(resolvingFileIO).io(anyString());
    // write
    List<Path> randomFilePaths =
        IntStream.range(1, 10)
            .mapToObj(i -> new Path(parent, "random-" + i + "-" + UUID.randomUUID()))
            .collect(Collectors.toList());
    for (Path randomFilePath : randomFilePaths) {
      fs.createNewFile(randomFilePath);
      assertThat(delegation.newInputFile(randomFilePath.toUri().toString()).exists()).isTrue();
    }
    // bulk deletion
    List<String> randomFilePathString =
        randomFilePaths.stream().map(p -> p.toUri().toString()).collect(Collectors.toList());
    resolvingFileIO.deleteFiles(randomFilePathString);

    for (String path : randomFilePathString) {
      assertThat(delegation.newInputFile(path).exists()).isFalse();
    }
  }

  @Test
  public void delegateFileIOWithPrefixBasedSupport() throws IOException {
    ResolvingFileIO resolvingFileIO = spy(new ResolvingFileIO());
    Configuration hadoopConf = new Configuration();
    FileSystem fs = FileSystem.getLocal(hadoopConf);
    Path parent = new Path(temp.toUri());
    HadoopFileIO delegate = new HadoopFileIO(hadoopConf);
    doReturn(delegate).when(resolvingFileIO).io(anyString());

    List<Path> paths =
        IntStream.range(1, 10)
            .mapToObj(i -> new Path(parent, "random-" + i + "-" + UUID.randomUUID()))
            .collect(Collectors.toList());
    for (Path path : paths) {
      fs.createNewFile(path);
      assertThat(delegate.newInputFile(path.toString()).exists()).isTrue();
    }

    String prefix = parent + "/";
    assertThat(resolvingFileIO.supportsDirectoryListing(prefix)).isTrue();
    assertThat(resolvingFileIO.supportsDirectoryListing(paths.get(0).toString())).isFalse();
    assertThat(resolvingFileIO.listDirectory(prefix).iterator().next().files())
        .extracting(file -> new Path(file.location()))
        .containsExactlyInAnyOrderElementsOf(paths);

    paths.stream()
        .map(Path::toString)
        .forEach(
            path -> {
              // HadoopFileIO can only list prefixes that match the full path
              assertThat(resolvingFileIO.listPrefix(path)).hasSize(1);
              resolvingFileIO.deletePrefix(path);
              assertThat(delegate.newInputFile(path).exists()).isFalse();
            });
  }

  @ParameterizedTest
  @NullAndEmptySource
  @ValueSource(strings = "file:/table")
  void rejectInvalidDirectoryPrefixBeforeResolving(String prefix) {
    try (ResolvingFileIO io = new ResolvingFileIO()) {
      assertThat(io.supportsDirectoryListing(prefix)).isFalse();
      assertThatThrownBy(() -> io.listDirectory(prefix))
          .isInstanceOf(IllegalArgumentException.class)
          .hasMessage("Directory prefix must end with '/': %s", prefix);
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void directoryListingSupportMatchesDelegate(boolean supported) {
    String prefix = "file:/table/";
    DelegateFileIO delegate = mock(DelegateFileIO.class);
    doReturn(supported).when(delegate).supportsDirectoryListing(prefix);

    try (ResolvingFileIO io = spy(new ResolvingFileIO())) {
      doReturn(delegate).when(io).io(prefix);
      assertThat(io.supportsDirectoryListing(prefix)).isEqualTo(supported);
    }
  }

  @Test
  public void delegateFileIOWithAndWithoutMixins() {
    ResolvingFileIO resolvingFileIO = spy(new ResolvingFileIO());
    resolvingFileIO.setConf(new Configuration());
    resolvingFileIO.initialize(ImmutableMap.of());

    String fileIONoMixins = mock(FileIO.class).getClass().getName();
    doReturn(fileIONoMixins).when(resolvingFileIO).implFromLocation(any());
    assertThatThrownBy(() -> resolvingFileIO.newInputFile("/file"))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageStartingWith(
            "FileIO does not implement DelegateFileIO: org.apache.iceberg.io.FileIO");

    String fileIOWithMixins =
        mock(FileIO.class, withSettings().extraInterfaces(DelegateFileIO.class))
            .getClass()
            .getName();
    doReturn(fileIOWithMixins).when(resolvingFileIO).implFromLocation(any());
    // being null is ok here as long as the code doesn't throw an exception
    assertThat(resolvingFileIO.newInputFile("/file")).isNull();
  }

  @ParameterizedTest
  @MethodSource("org.apache.iceberg.TestHelpers#serializers")
  public void resolvingFileIOWithStorageCredentialsSerialization(
      TestHelpers.RoundTripSerializer<ResolvingFileIO> roundTripSerializer)
      throws IOException, ClassNotFoundException {
    StorageCredential credential = StorageCredential.create("prefix", Map.of("key1", "val1"));
    List<StorageCredential> storageCredentials = ImmutableList.of(credential);
    ResolvingFileIO resolvingFileIO =
        (ResolvingFileIO)
            CatalogUtil.loadFileIO(
                ResolvingFileIO.class.getName(),
                ImmutableMap.of(),
                new Configuration(),
                storageCredentials);

    assertThat(roundTripSerializer.apply(resolvingFileIO).credentials())
        .isEqualTo(storageCredentials)
        .isEqualTo(resolvingFileIO.credentials());
  }

  @Test
  void delegateKeepsItsRefreshedCredentials() {
    List<StorageCredential> initial =
        ImmutableList.of(StorageCredential.create("prefix", Map.of("key", "initial")));
    List<StorageCredential> refreshed =
        ImmutableList.of(StorageCredential.create("prefix", Map.of("key", "refreshed")));
    ResolvingFileIO resolvingFileIO = resolvingFileIOWithCredentialsDelegate();
    resolvingFileIO.setCredentials(initial);

    FileIOWithCredentials delegate = (FileIOWithCredentials) resolvingFileIO.io("delegate://file");
    assertThat(delegate.credentials()).isEqualTo(initial);

    // the delegate refreshes its credentials without going through ResolvingFileIO
    delegate.refreshCredentials(refreshed);
    resolvingFileIO.newInputFile("delegate://file");

    assertThat(resolvingFileIO.io("delegate://file")).isSameAs(delegate);
    assertThat(delegate.credentials()).isEqualTo(refreshed);
  }

  @Test
  void setCredentialsUpdatesExistingDelegates() {
    List<StorageCredential> initial =
        ImmutableList.of(StorageCredential.create("prefix", Map.of("key", "initial")));
    List<StorageCredential> updated =
        ImmutableList.of(StorageCredential.create("prefix", Map.of("key", "updated")));
    ResolvingFileIO resolvingFileIO = resolvingFileIOWithCredentialsDelegate();
    resolvingFileIO.setCredentials(initial);
    FileIOWithCredentials delegate = (FileIOWithCredentials) resolvingFileIO.io("delegate://file");

    resolvingFileIO.setCredentials(updated);

    assertThat(delegate.credentials()).isEqualTo(updated);
    assertThat(resolvingFileIO.credentials()).isEqualTo(updated);
  }

  @ParameterizedTest
  @MethodSource("org.apache.iceberg.TestHelpers#serializers")
  void refreshedDelegateCredentialsSurviveSerialization(
      TestHelpers.RoundTripSerializer<ResolvingFileIO> roundTripSerializer)
      throws IOException, ClassNotFoundException {
    List<StorageCredential> initial =
        ImmutableList.of(StorageCredential.create("prefix", Map.of("key", "initial")));
    List<StorageCredential> refreshed =
        ImmutableList.of(StorageCredential.create("prefix", Map.of("key", "refreshed")));
    ResolvingFileIO resolvingFileIO = resolvingFileIOWithCredentialsDelegate();
    resolvingFileIO.setCredentials(initial);
    FileIOWithCredentials delegate = (FileIOWithCredentials) resolvingFileIO.io("delegate://file");
    delegate.refreshCredentials(refreshed);

    ResolvingFileIO copy = spy(roundTripSerializer.apply(resolvingFileIO));
    doReturn(FileIOWithCredentials.class.getName()).when(copy).implFromLocation(any());

    assertThat(copy.credentials()).isEqualTo(initial);
    assertThat(((FileIOWithCredentials) copy.io("delegate://file")).credentials())
        .isEqualTo(refreshed);
  }

  @Test
  void setCredentialsKeepsDelegatesWithoutStorageCredentials() {
    List<StorageCredential> updated =
        ImmutableList.of(StorageCredential.create("prefix", Map.of("key", "updated")));
    ResolvingFileIO resolvingFileIO = new ResolvingFileIO();
    resolvingFileIO.setConf(new Configuration());
    resolvingFileIO.initialize(ImmutableMap.of());
    DelegateFileIO delegate = resolvingFileIO.io(temp.toString());
    assertThat(delegate).isInstanceOf(HadoopFileIO.class);

    resolvingFileIO.setCredentials(updated);

    assertThat(resolvingFileIO.credentials()).isEqualTo(updated);
    assertThat(resolvingFileIO.io(temp.toString())).isSameAs(delegate);
  }

  private static ResolvingFileIO resolvingFileIOWithCredentialsDelegate() {
    ResolvingFileIO resolvingFileIO = spy(new ResolvingFileIO());
    resolvingFileIO.setConf(new Configuration());
    resolvingFileIO.initialize(ImmutableMap.of());
    doReturn(FileIOWithCredentials.class.getName()).when(resolvingFileIO).implFromLocation(any());
    return resolvingFileIO;
  }

  public static class FileIOWithCredentials implements DelegateFileIO, SupportsStorageCredentials {
    private List<StorageCredential> storageCredentials = Lists.newArrayList();

    void refreshCredentials(List<StorageCredential> credentials) {
      this.storageCredentials = Lists.newArrayList(credentials);
    }

    @Override
    public void setCredentials(List<StorageCredential> credentials) {
      this.storageCredentials = Lists.newArrayList(credentials);
    }

    @Override
    public List<StorageCredential> credentials() {
      return storageCredentials;
    }

    @Override
    public InputFile newInputFile(String path) {
      return null;
    }

    @Override
    public OutputFile newOutputFile(String path) {
      return null;
    }

    @Override
    public void deleteFile(String path) {}

    @Override
    public Iterable<FileInfo> listPrefix(String prefix) {
      return ImmutableList.of();
    }

    @Override
    public void deletePrefix(String prefix) {}

    @Override
    public void deleteFiles(Iterable<String> pathsToDelete) {}
  }
}
