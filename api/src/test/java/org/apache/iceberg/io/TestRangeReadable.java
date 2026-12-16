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

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.function.IntFunction;
import org.junit.jupiter.api.Test;

public class TestRangeReadable {
  private static final byte[] DATA = {0, 1, 2, 3, 4, 5, 6, 7};

  @Test
  public void readVectoredWithHeapBuffer() throws IOException {
    assertThat(readRange(ByteBuffer::allocate)).containsExactly(2, 3, 4);
  }

  @Test
  public void readVectoredWithDirectBuffer() throws IOException {
    assertThat(readRange(ByteBuffer::allocateDirect)).containsExactly(2, 3, 4);
  }

  @Test
  public void readVectoredWithSlicedHeapBuffer() throws IOException {
    // the slice starts at a non-zero offset of an array that is larger than the slice
    IntFunction<ByteBuffer> allocate =
        length -> ByteBuffer.allocate(length + 4).position(2).slice();
    assertThat(readRange(allocate)).containsExactly(2, 3, 4);
  }

  @Test
  public void readVectoredWithNonZeroPositionHeapBuffer() throws IOException {
    IntFunction<ByteBuffer> allocate = length -> ByteBuffer.wrap(new byte[length + 4], 2, length);
    assertThat(readRange(allocate, 2)).containsExactly(2, 3, 4);
  }

  @Test
  public void readVectoredWithNonZeroPositionDirectBuffer() throws IOException {
    IntFunction<ByteBuffer> allocate =
        length -> {
          ByteBuffer buffer = ByteBuffer.allocateDirect(length + 4);
          buffer.position(2);
          return buffer;
        };
    assertThat(readRange(allocate, 2)).containsExactly(2, 3, 4);
  }

  private static int[] readRange(IntFunction<ByteBuffer> allocate) throws IOException {
    return readRange(allocate, 0);
  }

  // the range must be written from the buffer's position, and the position must be left unchanged
  private static int[] readRange(IntFunction<ByteBuffer> allocate, int position)
      throws IOException {
    CompletableFuture<ByteBuffer> future = new CompletableFuture<>();
    new InMemoryRangeReadable().readVectored(List.of(new FileRange(future, 2, 3)), allocate);

    ByteBuffer result = future.join();
    assertThat(result.position()).isEqualTo(position);
    int[] values = new int[3];
    for (int i = 0; i < values.length; i += 1) {
      values[i] = result.get(position + i);
    }

    return values;
  }

  private static class InMemoryRangeReadable implements RangeReadable {
    @Override
    public void readFully(long position, byte[] buffer, int offset, int length) {
      System.arraycopy(DATA, (int) position, buffer, offset, length);
    }

    @Override
    public int readTail(byte[] buffer, int offset, int length) {
      throw new UnsupportedOperationException();
    }

    @Override
    public void close() {}
  }
}
