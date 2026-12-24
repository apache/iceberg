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
package org.apache.iceberg.gcp.gcs;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.google.api.client.http.GenericUrl;
import com.google.api.client.http.LowLevelHttpRequest;
import com.google.api.client.http.LowLevelHttpResponse;
import com.google.api.client.testing.http.MockHttpTransport;
import com.google.api.client.testing.http.MockLowLevelHttpRequest;
import com.google.api.client.testing.http.MockLowLevelHttpResponse;
import com.google.cloud.NoCredentials;
import com.google.cloud.http.HttpTransportOptions;
import com.google.cloud.storage.BlobId;
import com.google.cloud.storage.Storage;
import com.google.cloud.storage.StorageException;
import com.google.cloud.storage.StorageOptions;
import java.io.IOException;
import java.net.SocketTimeoutException;
import java.net.URI;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import org.apache.iceberg.exceptions.AlreadyExistsException;
import org.apache.iceberg.gcp.GCPProperties;
import org.apache.iceberg.io.CloseableGroup;
import org.apache.iceberg.io.PositionOutputStream;
import org.apache.iceberg.metrics.MetricsContext;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class TestGCSUploadRetries {
  private final CloseableGroup clients = new CloseableGroup();

  @AfterEach
  void closeClients() throws IOException {
    clients.close();
  }

  @Test
  void newFileRetriesUploadInitiation() throws IOException {
    UploadTransport transport = new UploadTransport(null, 1);
    write(file(transport), true);
    assertThat(transport.uploadUrls)
        .hasSize(2)
        .allMatch(url -> url.contains("ifGenerationMatch=0"));
    assertThat(transport.metadataGets).isEqualTo(1);
  }

  @Test
  void existingFileRetriesWithItsOriginalGeneration() throws IOException {
    UploadTransport transport = new UploadTransport(7L, 1);
    write(file(transport), true);
    assertThat(transport.uploadUrls)
        .hasSize(2)
        .allMatch(url -> url.contains("ifGenerationMatch=7"));
    assertThat(transport.metadataGets).isEqualTo(1);
  }

  @Test
  void createRemainsCreateOnlyAndRetryable() throws IOException {
    UploadTransport transport = new UploadTransport(null, 1);
    write(file(transport), false);
    assertThat(transport.uploadUrls)
        .hasSize(2)
        .allMatch(url -> url.contains("ifGenerationMatch=0"));
    assertThat(transport.metadataGets).isZero();
  }

  @Test
  void timeoutWhileOpeningUploadIsRetried() throws IOException {
    UploadTransport transport = new UploadTransport(null, 1);
    transport.timeout = true;
    write(file(transport), true);
    assertThat(transport.uploadUrls).hasSize(2);
  }

  @Test
  void concurrentReplacementIsNotOverwritten() {
    UploadTransport transport = new UploadTransport(7L, 1);
    transport.conflict = true;
    assertThatThrownBy(() -> file(transport).createOrOverwrite())
        .isInstanceOf(StorageException.class)
        .hasMessageContaining("injected")
        .extracting(error -> ((StorageException) error).getCode())
        .isEqualTo(412);
    assertThat(transport.uploadUrls)
        .hasSize(2)
        .allMatch(url -> url.contains("ifGenerationMatch=7"));
    assertThat(transport.metadataGets).isEqualTo(1);
    assertThat(transport.uploadPuts).isZero();
  }

  @Test
  void concurrentCreationIsNotTreatedAsSuccessfulUpload() {
    UploadTransport transport = new UploadTransport(null, 1);
    transport.conflict = true;
    assertThatThrownBy(() -> file(transport).createOrOverwrite())
        .isInstanceOf(StorageException.class)
        .hasMessageContaining("injected")
        .extracting(error -> ((StorageException) error).getCode())
        .isEqualTo(412);
    assertThat(transport.uploadUrls)
        .hasSize(2)
        .allMatch(url -> url.contains("ifGenerationMatch=0"));
    assertThat(transport.uploadPuts).isZero();
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void overwriteRetriesRequireOptIn(boolean enabled) throws IOException {
    UploadTransport transport = new UploadTransport(null, 1);
    GCPProperties properties =
        new GCPProperties(
            Map.of(GCPProperties.GCS_WRITE_GENERATION_MATCH_ENABLED, Boolean.toString(enabled)));
    if (enabled) {
      write(file(transport, properties), true);
      assertThat(transport.uploadUrls).hasSize(2);
    } else {
      assertThatThrownBy(() -> write(file(transport, properties), true))
          .isInstanceOf(StorageException.class)
          .hasMessageContaining("injected");
      assertThat(transport.uploadUrls).hasSize(1);
      assertThat(transport.metadataGets).isZero();
    }
  }

  @Test
  void defaultOverwriteDoesNotRequireMetadataAccess() throws IOException {
    UploadTransport transport = new UploadTransport(7L, 0);
    transport.metadataStatus = 403;
    write(file(transport, new GCPProperties()), true);
    assertThat(transport.metadataGets).isZero();
    assertThat(transport.uploadUrls).hasSize(1).noneMatch(url -> url.contains("ifGenerationMatch"));
  }

  @Test
  void defaultCreateStillRejectsAnExistingFile() {
    UploadTransport transport = new UploadTransport(7L, 0);
    assertThatThrownBy(() -> file(transport, new GCPProperties()).create())
        .isInstanceOf(AlreadyExistsException.class)
        .hasMessageContaining("Location already exists: gs://test-bucket/data/test.parquet");
    assertThat(transport.uploadUrls).isEmpty();
  }

  @Test
  void defaultCreateDoesNotEnableUploadRetries() {
    UploadTransport transport = new UploadTransport(null, 1);
    assertThatThrownBy(() -> file(transport, new GCPProperties()).create())
        .isInstanceOf(StorageException.class)
        .hasMessageContaining("injected");
    assertThat(transport.uploadUrls).hasSize(1).noneMatch(url -> url.contains("ifGenerationMatch"));
    assertThat(transport.metadataGets).isEqualTo(1);
  }

  @ParameterizedTest
  @ValueSource(ints = {401, 403, 500})
  void enabledOverwriteFailsWhenGenerationCannotBeRead(int status) {
    UploadTransport transport = new UploadTransport(null, 0);
    transport.metadataStatus = status;
    assertThatThrownBy(() -> file(transport).createOrOverwrite())
        .isInstanceOf(StorageException.class)
        .hasMessageContaining("injected")
        .extracting(error -> ((StorageException) error).getCode())
        .isEqualTo(status);
    assertThat(transport.uploadUrls).isEmpty();
  }

  @Test
  void transientMetadataFailureIsRetried() throws IOException {
    UploadTransport transport = new UploadTransport(7L, 0);
    transport.metadataFailures = 1;
    write(file(transport), true);
    assertThat(transport.metadataGets).isEqualTo(2);
    assertThat(transport.uploadUrls).singleElement().asString().contains("ifGenerationMatch=7");
  }

  @Test
  void createConflictAtInitiationIsAlreadyExists() {
    UploadTransport transport = new UploadTransport(7L, 0);
    transport.conflict = true;
    assertThatThrownBy(() -> file(transport).create())
        .isInstanceOf(AlreadyExistsException.class)
        .hasMessageContaining("Location already exists: gs://test-bucket/data/test.parquet");
    assertThat(transport.metadataGets).isZero();
  }

  @Test
  void concurrentCreateIsRejectedAtCompletion() throws IOException {
    UploadTransport transport = new UploadTransport(null, 0);
    try (PositionOutputStream first = file(transport).create();
        PositionOutputStream second = file(transport).create()) {
      first.write(42);
      second.write(43);
      first.close();
      assertThatThrownBy(second::close)
          .isInstanceOf(AlreadyExistsException.class)
          .hasMessageContaining("Location already exists: gs://test-bucket/data/test.parquet");
    }
    assertThat(transport.generation).isEqualTo(1L);
    assertThat(transport.metadataGets).isZero();
  }

  @ParameterizedTest
  @ValueSource(longs = {0L, 7L})
  void concurrentOverwriteIsRejectedAtCompletion(long generation) throws IOException {
    UploadTransport transport = new UploadTransport(generation == 0L ? null : generation, 0);
    try (PositionOutputStream first = file(transport).createOrOverwrite();
        PositionOutputStream second = file(transport).createOrOverwrite()) {
      first.write(42);
      second.write(43);
      first.close();
      assertThatThrownBy(second::close)
          .isInstanceOf(StorageException.class)
          .hasMessageContaining("412")
          .extracting(error -> ((StorageException) error).getCode())
          .isEqualTo(412);
    }
    assertThat(transport.generation).isEqualTo(generation + 1);
    assertThat(transport.metadataGets).isEqualTo(2);
  }

  @Test
  void defaultConcurrentOverwritesRemainLastWriterWins() throws IOException {
    UploadTransport transport = new UploadTransport(7L, 0);
    try (PositionOutputStream first = file(transport, new GCPProperties()).createOrOverwrite();
        PositionOutputStream second = file(transport, new GCPProperties()).createOrOverwrite()) {
      first.write(42);
      second.write(43);
      first.close();
      second.close();
    }
    assertThat(transport.generation).isEqualTo(9L);
    assertThat(transport.metadataGets).isZero();
  }

  @Test
  void requesterPaysProjectIsUsedForMetadataAndUpload() throws IOException {
    UploadTransport transport = new UploadTransport(null, 1);
    GCPProperties properties =
        new GCPProperties(
            Map.of(
                GCPProperties.GCS_WRITE_GENERATION_MATCH_ENABLED, "true",
                GCPProperties.GCS_USER_PROJECT, "billing-project"));
    write(file(transport, properties), true);
    assertThat(transport.metadataUrls)
        .hasSize(1)
        .allMatch(url -> url.contains("userProject=billing-project"));
    assertThat(transport.uploadUrls)
        .hasSize(2)
        .allMatch(url -> url.contains("userProject=billing-project"));
  }

  @Test
  void permanentServiceFailureStopsAtTheAttemptLimit() {
    UploadTransport transport = new UploadTransport(null, 10);
    assertThatThrownBy(() -> file(transport).createOrOverwrite())
        .isInstanceOf(StorageException.class)
        .hasMessageContaining("injected");
    assertThat(transport.uploadUrls).hasSize(3);
  }

  private static void write(GCSOutputFile file, boolean overwrite) throws IOException {
    try (PositionOutputStream stream = overwrite ? file.createOrOverwrite() : file.create()) {
      stream.write(42);
    }
  }

  private GCSOutputFile file(UploadTransport transport) {
    return file(
        transport,
        new GCPProperties(Map.of(GCPProperties.GCS_WRITE_GENERATION_MATCH_ENABLED, "true")));
  }

  private GCSOutputFile file(UploadTransport transport, GCPProperties properties) {
    Storage storage =
        StorageOptions.newBuilder()
            .setProjectId("retry-test")
            .setHost("http://localhost")
            .setCredentials(NoCredentials.getInstance())
            .setTransportOptions(
                HttpTransportOptions.newBuilder().setHttpTransportFactory(() -> transport).build())
            .setRetrySettings(
                StorageOptions.getDefaultRetrySettings().toBuilder()
                    .setMaxAttempts(3)
                    .setInitialRetryDelayDuration(Duration.ofMillis(1))
                    .setMaxRetryDelayDuration(Duration.ofMillis(1))
                    .setTotalTimeoutDuration(Duration.ofSeconds(5))
                    .build())
            .build()
            .getService();
    clients.addCloseable(storage);
    return new GCSOutputFile(
        storage,
        () -> {},
        BlobId.of("test-bucket", "data/test.parquet"),
        properties,
        MetricsContext.nullMetrics());
  }

  private static class UploadTransport extends MockHttpTransport {
    private Long generation;
    private final int failures;
    private final List<String> uploadUrls = Lists.newArrayList();
    private final List<String> metadataUrls = Lists.newArrayList();
    private int metadataGets;
    private int uploadPuts;
    private boolean timeout;
    private boolean conflict;
    private int metadataStatus;
    private int metadataFailures;
    private final Map<String, String> sessionConditions = Maps.newHashMap();

    private UploadTransport(Long generation, int failures) {
      this.generation = generation;
      this.failures = failures;
    }

    @Override
    public LowLevelHttpRequest buildRequest(String method, String url) {
      return new MockLowLevelHttpRequest(url) {
        @Override
        public LowLevelHttpResponse execute() throws IOException {
          if (method.equals("GET")) {
            return metadataResponse(url);
          }
          if (method.equals("POST")) {
            uploadUrls.add(url);
            if (uploadUrls.size() <= failures) {
              if (timeout) {
                throw new SocketTimeoutException("Read timed out");
              }
              return response(503);
            }
            if (conflict) {
              return response(412);
            }
            String session = "/upload/session/" + (sessionConditions.size() + 1);
            sessionConditions.put(
                session, (String) new GenericUrl(url).getFirst("ifGenerationMatch"));
            return response(200).addHeader("Location", "http://localhost" + session);
          }
          if (method.equals("PUT")) {
            uploadPuts++;
            String condition = sessionConditions.get(URI.create(url).getPath());
            if (condition != null
                && Long.parseLong(condition) != (generation == null ? 0L : generation)) {
              return response(412);
            }
            generation = generation == null ? 1L : generation + 1;
            return response(200).setContent(metadata());
          }
          throw new IOException("Unexpected request: " + method + " " + url);
        }
      };
    }

    private MockLowLevelHttpResponse metadataResponse(String url) {
      metadataGets++;
      metadataUrls.add(url);
      if (metadataGets <= metadataFailures) {
        return response(503);
      }

      if (metadataStatus != 0) {
        return response(metadataStatus);
      }

      return generation == null ? response(404) : response(200).setContent(metadata());
    }

    private String metadata() {
      return "{\"bucket\":\"test-bucket\",\"name\":\"data/test.parquet\","
          + "\"generation\":\""
          + (generation == null ? 1L : generation)
          + "\",\"size\":\"1\"}";
    }

    private static MockLowLevelHttpResponse response(int status) {
      return new MockLowLevelHttpResponse()
          .setStatusCode(status)
          .setContentType("application/json")
          .addHeader("Content-Type", "application/json")
          .setContent("{\"error\":{\"code\":" + status + ",\"message\":\"injected\"}}");
    }
  }
}
