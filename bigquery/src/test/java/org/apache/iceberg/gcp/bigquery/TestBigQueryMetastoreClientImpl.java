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
package org.apache.iceberg.gcp.bigquery;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.google.api.gax.retrying.RetrySettings;
import com.google.api.services.bigquery.model.Dataset;
import com.google.api.services.bigquery.model.DatasetReference;
import com.google.api.services.bigquery.model.ExternalCatalogTableOptions;
import com.google.api.services.bigquery.model.Table;
import com.google.api.services.bigquery.model.TableReference;
import com.google.auth.oauth2.GoogleCredentials;
import com.google.cloud.bigquery.BigQueryOptions;
import java.io.IOException;
import java.net.ConnectException;
import java.net.SocketTimeoutException;
import java.net.URI;
import java.net.UnknownHostException;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.iceberg.BaseMetastoreTableOperations;
import org.apache.iceberg.exceptions.RuntimeIOException;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.FieldSource;

class TestBigQueryMetastoreClientImpl {
  private static final int MAX_ATTEMPTS = 3;
  private static final List<IOException> FAILURES =
      List.of(
          new ConnectException("refused"),
          new UnknownHostException("unknown"),
          new SocketTimeoutException("timeout"));

  @ParameterizedTest
  @FieldSource("FAILURES")
  void createDatasetRetriesConnectionFailures(IOException failure) {
    FailingCredentials credentials = new FailingCredentials(failure);
    Dataset dataset =
        new Dataset()
            .setDatasetReference(new DatasetReference().setProjectId("p").setDatasetId("d"));

    assertThatThrownBy(() -> client(credentials).create(dataset))
        .isInstanceOf(RuntimeIOException.class)
        .hasMessage(failure.toString())
        .hasCause(failure);
    assertThat(credentials.attempts).hasValue(expectedAttempts(failure));
  }

  @ParameterizedTest
  @FieldSource("FAILURES")
  void createTableRetriesConnectionFailures(IOException failure) {
    FailingCredentials credentials = new FailingCredentials(failure);

    assertThatThrownBy(() -> client(credentials).create(icebergTable()))
        .isInstanceOf(RuntimeIOException.class)
        .hasMessage(failure.toString())
        .hasCause(failure);
    assertThat(credentials.attempts).hasValue(expectedAttempts(failure));
  }

  @ParameterizedTest
  @FieldSource("FAILURES")
  void updateTableRetriesConnectionFailures(IOException failure) {
    FailingCredentials credentials = new FailingCredentials(failure);
    Table table = icebergTable();

    assertThatThrownBy(() -> client(credentials).update(table.getTableReference(), table))
        .isInstanceOf(RuntimeIOException.class)
        .hasMessage(failure.toString())
        .hasCause(failure);
    assertThat(credentials.attempts).hasValue(expectedAttempts(failure));
  }

  private static int expectedAttempts(IOException failure) {
    // a timed out request may have reached the server
    return failure instanceof SocketTimeoutException ? 1 : MAX_ATTEMPTS;
  }

  private static BigQueryMetastoreClientImpl client(GoogleCredentials credentials) {
    return new BigQueryMetastoreClientImpl(
        BigQueryOptions.newBuilder()
            .setProjectId("p")
            .setCredentials(credentials)
            .setRetrySettings(RetrySettings.newBuilder().setMaxAttempts(MAX_ATTEMPTS).build())
            .build());
  }

  private static Table icebergTable() {
    return new Table()
        .setTableReference(new TableReference().setProjectId("p").setDatasetId("d").setTableId("t"))
        .setExternalCatalogTableOptions(
            new ExternalCatalogTableOptions()
                .setParameters(
                    ImmutableMap.of(
                        BaseMetastoreTableOperations.METADATA_LOCATION_PROP,
                        "gs://bucket/metadata.json",
                        BaseMetastoreTableOperations.TABLE_TYPE_PROP,
                        BaseMetastoreTableOperations.ICEBERG_TABLE_TYPE_VALUE)));
  }

  /** Fails every request before it is sent. */
  private static class FailingCredentials extends GoogleCredentials {
    private final IOException failure;
    private final AtomicInteger attempts = new AtomicInteger();

    private FailingCredentials(IOException failure) {
      this.failure = failure;
    }

    @Override
    public Map<String, List<String>> getRequestMetadata(URI uri) throws IOException {
      attempts.incrementAndGet();
      throw failure;
    }
  }
}
