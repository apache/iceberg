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
package org.apache.iceberg.aws.dynamodb;

import static org.apache.iceberg.aws.dynamodb.DynamoDbCatalog.toPropertyCol;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;

import java.nio.charset.StandardCharsets;
import java.util.UUID;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableMetadataParser;
import org.apache.iceberg.aws.AwsProperties;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.AlreadyExistsException;
import org.apache.iceberg.exceptions.CommitFailedException;
import org.apache.iceberg.exceptions.NoSuchNamespaceException;
import org.apache.iceberg.inmemory.InMemoryFileIO;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;
import software.amazon.awssdk.services.dynamodb.model.ConditionalCheckFailedException;
import software.amazon.awssdk.services.dynamodb.model.GetItemRequest;
import software.amazon.awssdk.services.dynamodb.model.GetItemResponse;
import software.amazon.awssdk.services.dynamodb.model.PutItemRequest;

public class TestDynamoDbCatalog {

  private static final String WAREHOUSE_PATH = "s3://bucket";
  private static final String CATALOG_NAME = "dynamodb";
  private static final TableIdentifier TABLE_IDENTIFIER = TableIdentifier.of("db", "table");

  private DynamoDbClient dynamo;
  private DynamoDbCatalog dynamoCatalog;

  @BeforeEach
  public void before() {
    dynamo = Mockito.mock(DynamoDbClient.class);
    dynamoCatalog = new DynamoDbCatalog();
    dynamoCatalog.initialize(
        CATALOG_NAME,
        WAREHOUSE_PATH,
        new AwsProperties(),
        dynamo,
        null,
        false /* uniqTableLocation */);
  }

  @Test
  public void testConstructorWarehousePathWithEndSlash() {
    DynamoDbCatalog catalogWithSlash = new DynamoDbCatalog();
    catalogWithSlash.initialize(
        CATALOG_NAME,
        WAREHOUSE_PATH + "/",
        new AwsProperties(),
        dynamo,
        null,
        false /* uniqTableLocation */);
    Mockito.doReturn(GetItemResponse.builder().item(Maps.newHashMap()).build())
        .when(dynamo)
        .getItem(any(GetItemRequest.class));
    String location = catalogWithSlash.defaultWarehouseLocation(TABLE_IDENTIFIER);
    assertThat(location).isEqualTo(WAREHOUSE_PATH + "/db.db/table");
  }

  @Test
  public void testDefaultWarehouseLocationNoDbUri() {
    Mockito.doReturn(GetItemResponse.builder().item(Maps.newHashMap()).build())
        .when(dynamo)
        .getItem(any(GetItemRequest.class));

    String warehousePath = WAREHOUSE_PATH + "/db.db/table";
    String defaultWarehouseLocation = dynamoCatalog.defaultWarehouseLocation(TABLE_IDENTIFIER);
    assertThat(defaultWarehouseLocation).isEqualTo(warehousePath);
  }

  @Test
  public void testDefaultWarehouseLocationDbUri() {
    String dbUri = "s3://bucket2/db";
    Mockito.doReturn(
            GetItemResponse.builder()
                .item(
                    ImmutableMap.of(
                        toPropertyCol(DynamoDbCatalog.defaultLocationProperty()),
                        AttributeValue.builder().s(dbUri).build()))
                .build())
        .when(dynamo)
        .getItem(any(GetItemRequest.class));

    String defaultWarehouseLocation = dynamoCatalog.defaultWarehouseLocation(TABLE_IDENTIFIER);
    assertThat(defaultWarehouseLocation).isEqualTo("s3://bucket2/db/table");
  }

  @Test
  public void testDefaultWarehouseLocationNoNamespace() {
    Mockito.doReturn(GetItemResponse.builder().build())
        .when(dynamo)
        .getItem(any(GetItemRequest.class));

    assertThatThrownBy(() -> dynamoCatalog.defaultWarehouseLocation(TABLE_IDENTIFIER))
        .as("default warehouse can't be called on non existent namespace")
        .isInstanceOf(NoSuchNamespaceException.class)
        .hasMessageContaining("Cannot find default warehouse location:");
  }

  @Test
  public void testDefaultWarehouseLocationUniqueWithoutDbUri() throws Exception {
    try (DynamoDbCatalog catalog = new DynamoDbCatalog()) {
      catalog.initialize(
          CATALOG_NAME,
          WAREHOUSE_PATH,
          new AwsProperties(),
          dynamo,
          null,
          true /* uniqTableLocation */);
      Mockito.doReturn(GetItemResponse.builder().item(Maps.newHashMap()).build())
          .when(dynamo)
          .getItem(any(GetItemRequest.class));

      String defaultWarehouseLocation = catalog.defaultWarehouseLocation(TABLE_IDENTIFIER);
      assertThat(defaultWarehouseLocation).matches(WAREHOUSE_PATH + "/db.db/table-[a-z0-9]{32}");
    }
  }

  @Test
  public void testDefaultWarehouseLocationUniqueWithDbUri() throws Exception {
    try (DynamoDbCatalog catalog = new DynamoDbCatalog()) {
      catalog.initialize(
          CATALOG_NAME,
          WAREHOUSE_PATH,
          new AwsProperties(),
          dynamo,
          null,
          true /* uniqTableLocation */);
      String dbUri = "s3://bucket2/db";
      Mockito.doReturn(
              GetItemResponse.builder()
                  .item(
                      ImmutableMap.of(
                          toPropertyCol(DynamoDbCatalog.defaultLocationProperty()),
                          AttributeValue.builder().s(dbUri).build()))
                  .build())
          .when(dynamo)
          .getItem(any(GetItemRequest.class));

      String defaultWarehouseLocation = catalog.defaultWarehouseLocation(TABLE_IDENTIFIER);
      assertThat(defaultWarehouseLocation).matches("s3://bucket2/db/table-[a-z0-9]{32}");
    }
  }

  @Test
  public void testRegisterTableFailurePreservesMetadataFile() throws Exception {
    String location =
        String.format("s3://bucket/db/src/metadata/00001-%s.metadata.json", UUID.randomUUID());
    TableMetadata metadata =
        TableMetadata.newTableMetadata(
            new Schema(Types.NestedField.required(1, "id", Types.LongType.get())),
            PartitionSpec.unpartitioned(),
            "s3://bucket/db/src",
            ImmutableMap.of());

    Mockito.doReturn(GetItemResponse.builder().build())
        .when(dynamo)
        .getItem(any(GetItemRequest.class));
    Mockito.doThrow(ConditionalCheckFailedException.builder().message("exists").build())
        .when(dynamo)
        .putItem(any(PutItemRequest.class));

    try (InMemoryFileIO files = new InMemoryFileIO();
        DynamoDbCatalog catalog = new DynamoDbCatalog()) {
      files.addFile(
          location, TableMetadataParser.toJson(metadata).getBytes(StandardCharsets.UTF_8));
      try {
        catalog.initialize(
            CATALOG_NAME,
            WAREHOUSE_PATH,
            new AwsProperties(),
            dynamo,
            files,
            false /* uniqTableLocation */);

        assertThat(files.fileExists(location))
            .as("Metadata file should exist before registerTable")
            .isTrue();

        assertThatThrownBy(() -> catalog.registerTable(TABLE_IDENTIFIER, location))
            .isInstanceOf(CommitFailedException.class)
            .hasMessage(
                "Cannot commit %s.%s: concurrent update detected", CATALOG_NAME, TABLE_IDENTIFIER);

        assertThat(files.fileExists(location))
            .as("Registered metadata file should still exist after failed commit")
            .isTrue();
      } finally {
        if (files.fileExists(location)) {
          files.deleteFile(location);
        }
      }
    }
  }

  @Test
  public void testCreateTableFailureDeletesMetadataFile() throws Exception {
    String tableLocation = "s3://bucket/db/src-" + UUID.randomUUID();
    Schema schema = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()));

    Mockito.doReturn(GetItemResponse.builder().build())
        .when(dynamo)
        .getItem(any(GetItemRequest.class));
    Mockito.doThrow(ConditionalCheckFailedException.builder().message("exists").build())
        .when(dynamo)
        .putItem(any(PutItemRequest.class));

    InMemoryFileIO files = Mockito.spy(new InMemoryFileIO());
    try (DynamoDbCatalog catalog = new DynamoDbCatalog()) {
      catalog.initialize(
          CATALOG_NAME,
          WAREHOUSE_PATH,
          new AwsProperties(),
          dynamo,
          files,
          false /* uniqTableLocation */);

      assertThatThrownBy(
              () ->
                  catalog.createTable(
                      TABLE_IDENTIFIER,
                      schema,
                      PartitionSpec.unpartitioned(),
                      tableLocation,
                      ImmutableMap.of()))
          .isInstanceOf(AlreadyExistsException.class)
          .hasMessage("Table was created concurrently: %s", TABLE_IDENTIFIER);

      ArgumentCaptor<String> deletedLocation = ArgumentCaptor.forClass(String.class);
      Mockito.verify(files).deleteFile(deletedLocation.capture());
      assertThat(deletedLocation.getValue())
          .startsWith(tableLocation + "/metadata/")
          .endsWith(".metadata.json");
      assertThat(files.listPrefix(tableLocation)).isEmpty();
    }
  }
}
