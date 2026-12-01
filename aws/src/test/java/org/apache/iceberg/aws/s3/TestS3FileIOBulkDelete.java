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
package org.apache.iceberg.aws.s3;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import org.apache.iceberg.aws.AwsClientFactory;
import org.apache.iceberg.aws.AwsProperties;
import org.apache.iceberg.io.StorageCredential;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.glue.GlueClient;
import software.amazon.awssdk.services.kms.KmsClient;
import software.amazon.awssdk.services.s3.S3AsyncClient;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.Delete;
import software.amazon.awssdk.services.s3.model.DeleteObjectsRequest;
import software.amazon.awssdk.services.s3.model.DeleteObjectsResponse;
import software.amazon.awssdk.services.s3.model.ObjectIdentifier;

class TestS3FileIOBulkDelete {

  private static final String BUCKET = "bucket";

  private S3FileIO fileIO;

  @AfterEach
  void after() {
    if (fileIO != null) {
      fileIO.close();
      fileIO = null;
    }

    PerCredentialClientFactory.clients.clear();
  }

  @Test
  void fullBatchAndRemainderUseTheClientOfTheirPrefix() {
    S3Client rootClient = mockClient();
    S3Client clientA = mockClient();
    S3Client clientB = mockClient();
    fileIO = fileIO(rootClient, clientA, clientB);

    fileIO.deleteFiles(
        List.of(
            "s3://bucket/table-a/data-1.parquet",
            "s3://bucket/table-a/data-2.parquet",
            "s3://bucket/table-b/data.parquet"));

    assertThat(deletedKeys(clientA))
        .containsExactlyInAnyOrder("table-a/data-1.parquet", "table-a/data-2.parquet");
    assertThat(deletedKeys(clientB)).containsExactly("table-b/data.parquet");
    verify(rootClient, never()).deleteObjects(any(DeleteObjectsRequest.class));
  }

  @Test
  void fullBatchDoesNotMixCredentialPrefixes() {
    S3Client rootClient = mockClient();
    S3Client clientA = mockClient();
    S3Client clientB = mockClient();
    fileIO = fileIO(rootClient, clientA, clientB);

    fileIO.deleteFiles(
        List.of("s3://bucket/table-a/data.parquet", "s3://bucket/table-b/data.parquet"));

    assertThat(clientA).isNotSameAs(clientB);
    assertThat(deletedKeys(clientA)).containsExactly("table-a/data.parquet");
    assertThat(deletedKeys(clientB)).containsExactly("table-b/data.parquet");
    verify(rootClient, never()).deleteObjects(any(DeleteObjectsRequest.class));
  }

  private S3FileIO fileIO(S3Client rootClient, S3Client clientA, S3Client clientB) {
    PerCredentialClientFactory.clients.put("root", rootClient);
    PerCredentialClientFactory.clients.put("access-key-a", clientA);
    PerCredentialClientFactory.clients.put("access-key-b", clientB);

    S3FileIO s3FileIO = new S3FileIO();
    s3FileIO.initialize(
        ImmutableMap.of(
            AwsProperties.CLIENT_FACTORY,
            PerCredentialClientFactory.class.getName(),
            S3FileIOProperties.DELETE_BATCH_SIZE,
            "2"));
    s3FileIO.setCredentials(
        List.of(
            StorageCredential.create(
                "s3://bucket/table-a",
                ImmutableMap.of(
                    S3FileIOProperties.ACCESS_KEY_ID,
                    "access-key-a",
                    S3FileIOProperties.SECRET_ACCESS_KEY,
                    "secret-key-a")),
            StorageCredential.create(
                "s3://bucket/table-b",
                ImmutableMap.of(
                    S3FileIOProperties.ACCESS_KEY_ID,
                    "access-key-b",
                    S3FileIOProperties.SECRET_ACCESS_KEY,
                    "secret-key-b"))));

    return s3FileIO;
  }

  private static S3Client mockClient() {
    S3Client client = mock(S3Client.class);
    when(client.deleteObjects(any(DeleteObjectsRequest.class)))
        .thenReturn(DeleteObjectsResponse.builder().build());
    return client;
  }

  private static Set<String> deletedKeys(S3Client client) {
    ArgumentCaptor<DeleteObjectsRequest> requestCaptor =
        ArgumentCaptor.forClass(DeleteObjectsRequest.class);
    verify(client).deleteObjects(requestCaptor.capture());
    Delete delete = requestCaptor.getValue().delete();
    return delete.objects().stream().map(ObjectIdentifier::key).collect(Collectors.toSet());
  }

  public static class PerCredentialClientFactory implements AwsClientFactory {
    private static final Map<String, S3Client> clients = Maps.newHashMap();

    private Map<String, String> properties;

    @Override
    public S3Client s3() {
      String accessKeyId = properties.get(S3FileIOProperties.ACCESS_KEY_ID);
      return clients.get(accessKeyId == null ? "root" : accessKeyId);
    }

    @Override
    public S3AsyncClient s3Async() {
      return null;
    }

    @Override
    public GlueClient glue() {
      return null;
    }

    @Override
    public KmsClient kms() {
      return null;
    }

    @Override
    public DynamoDbClient dynamo() {
      return null;
    }

    @Override
    public void initialize(Map<String, String> properties) {
      this.properties = properties;
    }
  }
}
