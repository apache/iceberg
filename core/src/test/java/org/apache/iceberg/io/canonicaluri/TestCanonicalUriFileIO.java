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
package org.apache.iceberg.io.canonicaluri;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.IntFunction;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.encryption.NativeEncryptionInputFile;
import org.apache.iceberg.encryption.NativeEncryptionKeyMetadata;
import org.apache.iceberg.encryption.NativeEncryptionOutputFile;
import org.apache.iceberg.io.DelegateFileIO;
import org.apache.iceberg.io.DelegatingInputStream;
import org.apache.iceberg.io.DelegatingOutputStream;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.FileInfo;
import org.apache.iceberg.io.FileRange;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.io.PositionOutputStream;
import org.apache.iceberg.io.RangeReadable;
import org.apache.iceberg.io.SeekableInputStream;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class TestCanonicalUriFileIO {
  private static final String CANONICAL_PREFIX = "s3://warehouse/";
  private static final String PHYSICAL_PREFIX = "test://backend/warehouse/";

  @BeforeEach
  void resetDelegate() {
    RecordingFileIO.reset();
  }

  @Test
  void loadsThroughIoImplAndPreservesWrapperIdentity() throws IOException {
    FileIO loaded = CatalogUtil.loadFileIO(CanonicalUriFileIO.class.getName(), properties(), null);
    assertThat(loaded).isInstanceOf(CanonicalUriFileIO.class);

    CanonicalUriFileIO io = (CanonicalUriFileIO) loaded;
    String canonical = CANONICAL_PREFIX + "table/data/a.parquet";
    String physical = PHYSICAL_PREFIX + "table/data/a.parquet";

    OutputFile output = io.newOutputFile(canonical);
    assertThat(output.location()).isEqualTo(canonical);
    try (PositionOutputStream stream = output.create()) {
      assertThat(stream).isNotInstanceOf(DelegatingOutputStream.class);
      stream.write("canonical-bytes".getBytes(UTF_8));
    }

    assertThat(RecordingFileIO.lastOutputLocation).isEqualTo(physical);
    assertThat(output.toInputFile().location()).isEqualTo(canonical);

    InputFile input = io.newInputFile(canonical, 15L);
    assertThat(input.location()).isEqualTo(canonical);
    assertThat(input.getLength()).isEqualTo(15L);
    assertThat(RecordingFileIO.lastInputLocation).isEqualTo(physical);
    assertThat(RecordingFileIO.LAST_KNOWN_LENGTH.get()).isEqualTo(15L);
    try (SeekableInputStream stream = input.newStream()) {
      assertThat(stream).isInstanceOf(RangeReadable.class);
      assertThat(stream).isNotInstanceOf(DelegatingInputStream.class);
      assertThat(readAll(stream)).isEqualTo("canonical-bytes");
    }

    assertThat(io.metrics().readCount()).isEqualTo(1L);
    assertThat(io.metrics().writeCount()).isEqualTo(1L);
    assertThat(io.metrics().translationCount()).isGreaterThanOrEqualTo(2L);
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void forwardsVectoredReadsToDelegate(boolean direct) throws Exception {
    CanonicalUriFileIO io = newFileIO();
    write(io, CANONICAL_PREFIX + "table/a", "0123456789");
    IntFunction<ByteBuffer> allocate = direct ? ByteBuffer::allocateDirect : ByteBuffer::allocate;
    FileRange first = new FileRange(new CompletableFuture<>(), 1L, 3);
    FileRange second = new FileRange(new CompletableFuture<>(), 6L, 2);

    try (SeekableInputStream stream = io.newInputFile(CANONICAL_PREFIX + "table/a").newStream()) {
      ((RangeReadable) stream).readVectored(Arrays.asList(first, second), allocate);
    }

    assertThat(RecordingFileIO.VECTORED_READ_CALLS.get()).isEqualTo(1);
    assertThat(UTF_8.decode(first.byteBuffer().get()).toString()).isEqualTo("123");
    assertThat(UTF_8.decode(second.byteBuffer().get()).toString()).isEqualTo("67");
  }

  @Test
  void closeWhileWaitingToLoadDelegateDoesNotLeakDelegate() throws InterruptedException {
    CanonicalUriFileIO io = newFileIO();
    AtomicReference<RuntimeException> failure = new AtomicReference<>();
    Thread reader =
        new Thread(
            () -> {
              try {
                io.newInputFile(CANONICAL_PREFIX + "table/a");
              } catch (RuntimeException e) {
                failure.set(e);
              }
            });

    synchronized (io) {
      reader.start();
      Awaitility.await("reader waits to load the delegate")
          .atMost(5, TimeUnit.SECONDS)
          .until(() -> reader.getState() == Thread.State.BLOCKED);
      io.close();
    }

    reader.join();
    assertThat(failure.get())
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("closed");
    assertThat(RecordingFileIO.INSTANCES.get()).isZero();
  }

  @Test
  void reverseMapsPrefixListingAndKeepsBulkOperations() throws IOException {
    CanonicalUriFileIO io = newFileIO();
    write(io, CANONICAL_PREFIX + "table/a", "a");
    write(io, CANONICAL_PREFIX + "table/b", "b");

    List<FileInfo> listed = Lists.newArrayList();
    io.listPrefix(CANONICAL_PREFIX + "table/").forEach(listed::add);
    assertThat(listed)
        .extracting(FileInfo::location)
        .containsExactlyInAnyOrder(CANONICAL_PREFIX + "table/a", CANONICAL_PREFIX + "table/b");

    io.deleteFiles(Arrays.asList(CANONICAL_PREFIX + "table/a", CANONICAL_PREFIX + "table/b"));
    assertThat(RecordingFileIO.BULK_DELETE_CALLS.get()).isEqualTo(1);
    assertThat(RecordingFileIO.DATA).isEmpty();

    write(io, CANONICAL_PREFIX + "table/c", "c");
    write(io, CANONICAL_PREFIX + "table/d", "d");
    io.deletePrefix(CANONICAL_PREFIX + "table/");
    assertThat(RecordingFileIO.DELETE_PREFIX_CALLS.get()).isEqualTo(1);
    assertThat(RecordingFileIO.DATA).isEmpty();
  }

  @Test
  void rejectsPhysicalWriteAndDeleteAliases() {
    CanonicalUriFileIO io = newFileIO();

    assertThatThrownBy(() -> io.newOutputFile(PHYSICAL_PREFIX + "table/a"))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("physical alias");
    assertThatThrownBy(() -> io.deleteFile(PHYSICAL_PREFIX + "table/a"))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("physical alias");
  }

  @Test
  void survivesJavaSerializationWithoutSerializingDelegate() throws Exception {
    CanonicalUriFileIO io = newFileIO();
    write(io, CANONICAL_PREFIX + "table/a", "serialized");
    int delegatesBefore = RecordingFileIO.INSTANCES.get();

    CanonicalUriFileIO restored = roundTrip(io);
    assertThat(read(restored, CANONICAL_PREFIX + "table/a")).isEqualTo("serialized");
    assertThat(RecordingFileIO.INSTANCES.get()).isEqualTo(delegatesBefore + 1);
    assertThat(restored.properties()).containsEntry(PathAliasProperties.ENABLED, "true");
  }

  @Test
  void killSwitchPassesLocationsThroughUnchanged() {
    Map<String, String> properties = properties();
    properties.put(PathAliasProperties.ENABLED, "false");
    CanonicalUriFileIO io = new CanonicalUriFileIO();
    io.initialize(properties);

    io.newInputFile("test://unchanged/a");
    assertThat(RecordingFileIO.lastInputLocation).isEqualTo("test://unchanged/a");
  }

  @Test
  void failsClosedWhenDelegateDoesNotSupportRequiredOperations() {
    Map<String, String> properties = properties();
    properties.put(PathAliasProperties.DELEGATE_IMPL, BasicFileIO.class.getName());
    CanonicalUriFileIO io = new CanonicalUriFileIO();
    io.initialize(properties);

    assertThatThrownBy(() -> io.newInputFile(CANONICAL_PREFIX + "a"))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("does not implement DelegateFileIO");
  }

  @Test
  void rejectsReinitializationToKeepMappingsImmutable() {
    CanonicalUriFileIO io = newFileIO();

    assertThatThrownBy(() -> io.initialize(properties()))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("already initialized");
  }

  @Test
  void preservesNativeEncryptionCapabilitiesAndCanonicalIdentity() {
    String canonical = CANONICAL_PREFIX + "table/encrypted.parquet";
    String physical = PHYSICAL_PREFIX + "table/encrypted.parquet";
    PathAliasMetrics metrics = new PathAliasMetrics(true);
    NativeEncryptionKeyMetadata keyMetadata = new TestNativeKeyMetadata();

    InputFile input =
        CanonicalInputFile.wrap(
            canonical, new NativeMemoryInputFile(physical, keyMetadata), metrics);
    assertThat(input).isInstanceOf(NativeEncryptionInputFile.class);
    NativeEncryptionInputFile nativeInput = (NativeEncryptionInputFile) input;
    assertThat(nativeInput.location()).isEqualTo(canonical);
    assertThat(nativeInput.encryptedInputFile().location()).isEqualTo(canonical);
    assertThat(nativeInput.keyMetadata()).isSameAs(keyMetadata);

    OutputFile output =
        CanonicalOutputFile.wrap(
            canonical, new NativeMemoryOutputFile(physical, keyMetadata), metrics);
    assertThat(output).isInstanceOf(NativeEncryptionOutputFile.class);
    NativeEncryptionOutputFile nativeOutput = (NativeEncryptionOutputFile) output;
    assertThat(nativeOutput.location()).isEqualTo(canonical);
    assertThat(nativeOutput.encryptingOutputFile().location()).isEqualTo(canonical);
    assertThat(nativeOutput.plainOutputFile().location()).isEqualTo(canonical);
    assertThat(nativeOutput.keyMetadata()).isSameAs(keyMetadata);
  }

  @Test
  void rejectsPrefixWithoutTrailingSlash() {
    CanonicalUriFileIO io = newFileIO();

    assertThatThrownBy(() -> io.listPrefix(CANONICAL_PREFIX + "table"))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("must end with '/'");
    assertThatThrownBy(() -> io.deletePrefix(CANONICAL_PREFIX + "table"))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("must end with '/'");
  }

  @Test
  void rejectsNonStrictWriteMode() {
    Map<String, String> properties = properties();
    properties.put(PathAliasProperties.WRITE_MODE, "lenient");

    assertThatThrownBy(() -> new CanonicalUriFileIO().initialize(properties))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("only strict mode is supported");
  }

  @Test
  void rejectsEnabledReadFailover() {
    Map<String, String> properties = properties();
    properties.put(PathAliasProperties.READ_FAILOVER, "true");

    assertThatThrownBy(() -> new CanonicalUriFileIO().initialize(properties))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("read failover is not implemented");
  }

  @Test
  void acceptsStrictWriteModeAndDisabledReadFailover() {
    Map<String, String> properties = properties();
    properties.put(PathAliasProperties.WRITE_MODE, "strict");
    properties.put(PathAliasProperties.READ_FAILOVER, "false");

    CanonicalUriFileIO io = new CanonicalUriFileIO();
    io.initialize(properties);

    assertThat(io.properties())
        .containsEntry(PathAliasProperties.WRITE_MODE, "strict")
        .containsEntry(PathAliasProperties.READ_FAILOVER, "false");
  }

  private static CanonicalUriFileIO newFileIO() {
    CanonicalUriFileIO io = new CanonicalUriFileIO();
    io.initialize(properties());
    return io;
  }

  private static Map<String, String> properties() {
    Map<String, String> properties = Maps.newConcurrentMap();
    properties.put(PathAliasProperties.ENABLED, "true");
    properties.put(PathAliasProperties.DELEGATE_IMPL, RecordingFileIO.class.getName());
    properties.put(PathAliasProperties.UNMATCHED, "passthrough");
    properties.put("pathalias.rule.0.id", "warehouse");
    properties.put("pathalias.rule.0.canonical", CANONICAL_PREFIX);
    properties.put("pathalias.rule.0.physical", PHYSICAL_PREFIX);
    return properties;
  }

  private static void write(CanonicalUriFileIO io, String location, String value)
      throws IOException {
    try (PositionOutputStream stream = io.newOutputFile(location).createOrOverwrite()) {
      stream.write(value.getBytes(UTF_8));
    }
  }

  private static String read(CanonicalUriFileIO io, String location) throws IOException {
    try (SeekableInputStream stream = io.newInputFile(location).newStream()) {
      return readAll(stream);
    }
  }

  private static String readAll(SeekableInputStream stream) throws IOException {
    ByteArrayOutputStream bytes = new ByteArrayOutputStream();
    byte[] buffer = new byte[32];
    int read;
    while ((read = stream.read(buffer)) >= 0) {
      bytes.write(buffer, 0, read);
    }

    return new String(bytes.toByteArray(), UTF_8);
  }

  private static CanonicalUriFileIO roundTrip(CanonicalUriFileIO io) throws Exception {
    ByteArrayOutputStream bytes = new ByteArrayOutputStream();
    try (ObjectOutputStream output = new ObjectOutputStream(bytes)) {
      output.writeObject(io);
    }

    try (ObjectInputStream input =
        new ObjectInputStream(new ByteArrayInputStream(bytes.toByteArray()))) {
      return (CanonicalUriFileIO) input.readObject();
    }
  }

  public static class RecordingFileIO implements DelegateFileIO {
    private static final Map<String, byte[]> DATA = Maps.newConcurrentMap();
    private static final AtomicInteger INSTANCES = new AtomicInteger();
    private static final AtomicInteger BULK_DELETE_CALLS = new AtomicInteger();
    private static final AtomicInteger DELETE_PREFIX_CALLS = new AtomicInteger();
    private static final AtomicInteger VECTORED_READ_CALLS = new AtomicInteger();
    private static final AtomicLong LAST_KNOWN_LENGTH = new AtomicLong(-1L);
    private static volatile String lastInputLocation;
    private static volatile String lastOutputLocation;

    // CHECKSTYLE.OFF: RedundantModifier - CatalogUtil requires a public no-arg constructor
    public RecordingFileIO() {
      INSTANCES.incrementAndGet();
    }

    // CHECKSTYLE.ON: RedundantModifier

    static void reset() {
      DATA.clear();
      INSTANCES.set(0);
      BULK_DELETE_CALLS.set(0);
      DELETE_PREFIX_CALLS.set(0);
      VECTORED_READ_CALLS.set(0);
      LAST_KNOWN_LENGTH.set(-1L);
      lastInputLocation = null;
      lastOutputLocation = null;
    }

    @Override
    public InputFile newInputFile(String path) {
      lastInputLocation = path;
      return new MemoryInputFile(path);
    }

    @Override
    public InputFile newInputFile(String path, long length) {
      LAST_KNOWN_LENGTH.set(length);
      return newInputFile(path);
    }

    @Override
    public OutputFile newOutputFile(String path) {
      lastOutputLocation = path;
      return new MemoryOutputFile(path);
    }

    @Override
    public void deleteFile(String path) {
      DATA.remove(path);
    }

    @Override
    public void deleteFiles(Iterable<String> pathsToDelete) {
      BULK_DELETE_CALLS.incrementAndGet();
      pathsToDelete.forEach(DATA::remove);
    }

    @Override
    public Iterable<FileInfo> listPrefix(String prefix) {
      List<FileInfo> files = Lists.newArrayList();
      DATA.forEach(
          (location, contents) -> {
            if (location.startsWith(prefix)) {
              files.add(new FileInfo(location, contents.length, 0L));
            }
          });
      return files;
    }

    @Override
    public void deletePrefix(String prefix) {
      DELETE_PREFIX_CALLS.incrementAndGet();
      DATA.keySet().removeIf(location -> location.startsWith(prefix));
    }
  }

  public static class BasicFileIO implements FileIO {
    @Override
    public InputFile newInputFile(String path) {
      return new MemoryInputFile(path);
    }

    @Override
    public OutputFile newOutputFile(String path) {
      return new MemoryOutputFile(path);
    }

    @Override
    public void deleteFile(String path) {}
  }

  private static class MemoryInputFile implements InputFile {
    private final String location;

    private MemoryInputFile(String location) {
      this.location = location;
    }

    @Override
    public long getLength() {
      return bytes().length;
    }

    @Override
    public SeekableInputStream newStream() {
      return new MemoryInputStream(bytes());
    }

    @Override
    public String location() {
      return location;
    }

    @Override
    public boolean exists() {
      return RecordingFileIO.DATA.containsKey(location);
    }

    private byte[] bytes() {
      return RecordingFileIO.DATA.getOrDefault(location, new byte[0]);
    }
  }

  private static class MemoryOutputFile implements OutputFile {
    private final String location;

    private MemoryOutputFile(String location) {
      this.location = location;
    }

    @Override
    public PositionOutputStream create() {
      if (RecordingFileIO.DATA.containsKey(location)) {
        throw new IllegalStateException("File already exists: " + location);
      }

      return createOrOverwrite();
    }

    @Override
    public PositionOutputStream createOrOverwrite() {
      return new MemoryOutputStream(location);
    }

    @Override
    public String location() {
      return location;
    }

    @Override
    public InputFile toInputFile() {
      return new MemoryInputFile(location);
    }
  }

  private static class NativeMemoryInputFile extends MemoryInputFile
      implements NativeEncryptionInputFile {
    private final NativeEncryptionKeyMetadata keyMetadata;

    private NativeMemoryInputFile(String location, NativeEncryptionKeyMetadata keyMetadata) {
      super(location);
      this.keyMetadata = keyMetadata;
    }

    @Override
    public InputFile encryptedInputFile() {
      return new MemoryInputFile(location());
    }

    @Override
    public NativeEncryptionKeyMetadata keyMetadata() {
      return keyMetadata;
    }
  }

  private static class NativeMemoryOutputFile extends MemoryOutputFile
      implements NativeEncryptionOutputFile {
    private final NativeEncryptionKeyMetadata keyMetadata;

    private NativeMemoryOutputFile(String location, NativeEncryptionKeyMetadata keyMetadata) {
      super(location);
      this.keyMetadata = keyMetadata;
    }

    @Override
    public OutputFile encryptingOutputFile() {
      return new MemoryOutputFile(location());
    }

    @Override
    public OutputFile plainOutputFile() {
      return new MemoryOutputFile(location());
    }

    @Override
    public NativeEncryptionKeyMetadata keyMetadata() {
      return keyMetadata;
    }
  }

  private static class TestNativeKeyMetadata implements NativeEncryptionKeyMetadata {
    @Override
    public ByteBuffer encryptionKey() {
      return ByteBuffer.wrap(new byte[] {1});
    }

    @Override
    public ByteBuffer aadPrefix() {
      return ByteBuffer.wrap(new byte[] {2});
    }

    @Override
    public ByteBuffer buffer() {
      return ByteBuffer.wrap(new byte[] {3});
    }

    @Override
    public NativeEncryptionKeyMetadata copy() {
      return this;
    }
  }

  private static class MemoryInputStream extends SeekableInputStream
      implements DelegatingInputStream, RangeReadable {
    private final byte[] data;
    private int position;

    private MemoryInputStream(byte[] data) {
      this.data = data;
    }

    @Override
    public long getPos() {
      return position;
    }

    @Override
    public void seek(long newPos) {
      this.position = Math.toIntExact(newPos);
    }

    @Override
    public int read() {
      return position < data.length ? data[position++] & 0xff : -1;
    }

    @Override
    public int read(byte[] buffer, int off, int len) {
      if (position >= data.length) {
        return -1;
      }

      int bytesToRead = Math.min(len, data.length - position);
      System.arraycopy(data, position, buffer, off, bytesToRead);
      position += bytesToRead;
      return bytesToRead;
    }

    @Override
    public void readFully(long readPosition, byte[] buffer, int offset, int length) {
      System.arraycopy(data, Math.toIntExact(readPosition), buffer, offset, length);
    }

    @Override
    public int readTail(byte[] buffer, int offset, int length) {
      int bytesToRead = Math.min(length, data.length);
      System.arraycopy(data, data.length - bytesToRead, buffer, offset, bytesToRead);
      return bytesToRead;
    }

    @Override
    public void readVectored(List<FileRange> ranges, IntFunction<ByteBuffer> allocate) {
      RecordingFileIO.VECTORED_READ_CALLS.incrementAndGet();
      for (FileRange range : ranges) {
        ByteBuffer buffer = allocate.apply(range.length());
        buffer.put(data, Math.toIntExact(range.offset()), range.length());
        buffer.flip();
        range.byteBuffer().complete(buffer);
      }
    }

    @Override
    public ByteArrayInputStream getDelegate() {
      return new ByteArrayInputStream(data);
    }
  }

  private static class MemoryOutputStream extends PositionOutputStream
      implements DelegatingOutputStream {
    private final String location;
    private final ByteArrayOutputStream bytes = new ByteArrayOutputStream();

    private MemoryOutputStream(String location) {
      this.location = location;
    }

    @Override
    public long getPos() {
      return bytes.size();
    }

    @Override
    public void write(int value) {
      bytes.write(value);
    }

    @Override
    public void write(byte[] buffer, int off, int len) {
      bytes.write(buffer, off, len);
    }

    @Override
    public void close() {
      RecordingFileIO.DATA.put(location, bytes.toByteArray());
    }

    @Override
    public ByteArrayOutputStream getDelegate() {
      return bytes;
    }
  }
}
