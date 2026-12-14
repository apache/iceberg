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
package org.apache.iceberg.aliyun.oss;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.reset;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

import com.aliyun.oss.OSS;
import java.io.File;
import java.io.FileOutputStream;
import java.io.FilterOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Random;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;
import org.apache.iceberg.aliyun.AliyunProperties;
import org.apache.iceberg.metrics.MetricsContext;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.relocated.com.google.common.io.ByteStreams;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class TestOSSOutputStream extends AliyunOSSTestBase {
  private static final Logger LOG = LoggerFactory.getLogger(TestOSSOutputStream.class);

  private final OSS ossClient = ossClient().get();
  private final OSS ossMock = mock(OSS.class, delegatesTo(ossClient));

  private final Path tmpDir = Files.createTempDirectory("oss-file-io-test-");
  private static final Random RANDOM = ThreadLocalRandom.current();

  private final AliyunProperties props =
      new AliyunProperties(
          ImmutableMap.of(AliyunProperties.OSS_STAGING_DIRECTORY, tmpDir.toString()));

  public TestOSSOutputStream() throws IOException {}

  @Test
  public void testWrite() throws IOException {
    OSSURI uri = randomURI();

    for (int i = 0; i < 2; i++) {
      boolean arrayWrite = i % 2 == 0;
      // Write small file.
      writeAndVerify(ossMock, uri, data256(), arrayWrite);
      verify(ossMock, times(1)).putObject(any());
      reset(ossMock);

      // Write large file.
      writeAndVerify(ossMock, uri, randomData(32 * 1024), arrayWrite);
      verify(ossMock, times(1)).putObject(any());
      reset(ossMock);
    }
  }

  private void writeAndVerify(OSS mock, OSSURI uri, byte[] data, boolean arrayWrite)
      throws IOException {
    LOG.info(
        "Write and verify for arguments uri: {}, data length: {}, arrayWrite: {}",
        uri,
        data.length,
        arrayWrite);

    try (OSSOutputStream out =
        new OSSOutputStream(mock, uri, props, MetricsContext.nullMetrics())) {
      if (arrayWrite) {
        out.write(data);
        assertThat(out.getPos()).as("OSSOutputStream position").isEqualTo(data.length);
      } else {
        for (int i = 0; i < data.length; i++) {
          out.write(data[i]);
          assertThat(out.getPos()).as("OSSOutputStream position").isEqualTo(i + 1);
        }
      }
    }

    assertThat(ossClient.doesObjectExist(uri.bucket(), uri.key()))
        .as("OSS object should exist")
        .isTrue();
    assertThat(ossClient.getObject(uri.bucket(), uri.key()).getObjectMetadata().getContentLength())
        .as("Object length")
        .isEqualTo(data.length);

    byte[] actual = ossDataContent(uri, data.length);
    assertThat(actual).as("Object content").isEqualTo(data);

    // Verify all staging files are cleaned up.
    assertThat(Files.list(Paths.get(props.ossStagingDirectory())).count())
        .as("Staging files should clean up")
        .isEqualTo(0);
  }

  /** Aborting healthy staged data must prevent a later close from uploading it. */
  @Test
  void abortDiscardsStagedData() throws IOException {
    OSSOutputStream stream =
        new OSSOutputStream(ossMock, randomURI(), props, MetricsContext.nullMetrics());
    stream.write(data256());
    stream.abort();
    stream.abort();
    stream.close();
    verify(ossMock, never()).putObject(any());
    assertThat(tmpDir.toFile()).isEmptyDirectory();
  }

  /** A failed flush must prevent upload even if a later close flushes successfully. */
  @Test
  void flushFailureDiscardsStagedData() throws IOException {
    File file = File.createTempFile("oss-file-io-", ".tmp", tmpDir.toFile());
    OutputStream staging =
        new FilterOutputStream(Files.newOutputStream(file.toPath())) {
          private boolean failed;

          @Override
          public void flush() throws IOException {
            super.flush();
            if (!failed) {
              failed = true;
              throw new IOException("Failed to flush staging file");
            }
          }
        };
    OSSOutputStream stream =
        new OSSOutputStream(ossMock, randomURI(), file, staging, MetricsContext.nullMetrics());
    stream.write(1);
    assertThatThrownBy(stream::flush)
        .isInstanceOf(IOException.class)
        .hasMessage("Failed to flush staging file");
    stream.close();
    stream.close();

    verify(ossMock, never()).putObject(any());
    assertThat(tmpDir.toFile()).isEmptyDirectory();
  }

  /**
   * Purpose: Verify that OSSOutputStream skips uploading partial/corrupt staged data and deletes
   * the local staging file when closed after a write failure (e.g., ENOSPC). Expected: putObject is
   * never called, the OSS object does not exist, and the staging file is deleted.
   */
  @Test
  public void testCloseSkipsUploadAndDeletesStagingFileAfterWriteFailure() throws IOException {
    OSSURI uri = randomURI();
    File stagingFile = File.createTempFile("oss-file-io-", ".tmp", tmpDir.toFile());
    OutputStream failingStream =
        new FilterOutputStream(new FileOutputStream(stagingFile)) {
          private boolean shouldFail = false;

          @Override
          public void write(byte[] b, int off, int len) throws IOException {
            if (shouldFail) {
              throw new IOException("No space left on device");
            }
            out.write(b, off, len);
            out.flush();
            shouldFail = true;
          }
        };

    OSSOutputStream out =
        new OSSOutputStream(ossMock, uri, stagingFile, failingStream, MetricsContext.nullMetrics());
    out.write(data256());
    assertThat(stagingFile.length()).isGreaterThan(0);

    assertThatThrownBy(() -> out.write(data256()))
        .isInstanceOf(IOException.class)
        .hasMessage("No space left on device");

    out.close();

    verify(ossMock, never()).putObject(any());
    assertThat(ossClient.doesObjectExist(uri.bucket(), uri.key())).isFalse();
    assertThat(stagingFile).doesNotExist();
    assertThat(Files.list(tmpDir).count()).isEqualTo(0);
  }

  private OSSURI randomURI() {
    return new OSSURI(location(String.format("%s.dat", UUID.randomUUID())));
  }

  private byte[] data256() {
    byte[] data = new byte[256];
    for (int i = 0; i < 256; i++) {
      data[i] = (byte) i;
    }
    return data;
  }

  private byte[] randomData(int size) {
    byte[] data = new byte[size];
    RANDOM.nextBytes(data);
    return data;
  }

  private byte[] ossDataContent(OSSURI uri, int dataSize) throws IOException {
    try (InputStream is = ossClient.getObject(uri.bucket(), uri.key()).getObjectContent()) {
      byte[] actual = new byte[dataSize];
      ByteStreams.readFully(is, actual);
      return actual;
    }
  }
}
