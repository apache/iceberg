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
package org.apache.iceberg.aws.lakeformation;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.github.benmanes.caffeine.cache.Ticker;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.iceberg.aws.AwsClientProperties;
import org.apache.iceberg.aws.AwsProperties;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import software.amazon.awssdk.auth.credentials.AwsCredentials;
import software.amazon.awssdk.auth.credentials.AwsCredentialsProvider;
import software.amazon.awssdk.identity.spi.AwsCredentialsIdentity;
import software.amazon.awssdk.identity.spi.IdentityProvider;
import software.amazon.awssdk.services.glue.GlueClient;
import software.amazon.awssdk.services.glue.model.GetTableRequest;
import software.amazon.awssdk.services.glue.model.GetTableResponse;
import software.amazon.awssdk.services.glue.model.Table;
import software.amazon.awssdk.services.lakeformation.LakeFormationClient;
import software.amazon.awssdk.services.lakeformation.model.GetTemporaryGlueTableCredentialsRequest;
import software.amazon.awssdk.services.lakeformation.model.GetTemporaryGlueTableCredentialsResponse;
import software.amazon.awssdk.services.lakeformation.model.PermissionType;

class TestLakeFormationAwsClientFactoryCredentials {
  private static final String ROLE_A = "arn:aws:iam::123456789012:role/a";
  private static final String ROLE_B = "arn:aws:iam::123456789012:role/b";

  private LakeFormationClient lakeFormation;
  private GlueClient glue;
  private LakeFormationCredentialsCache cache;
  private AtomicInteger lakeFormationClientsCreated;

  @BeforeEach
  void before() {
    lakeFormation = mock(LakeFormationClient.class);
    when(lakeFormation.getTemporaryGlueTableCredentials(
            any(GetTemporaryGlueTableCredentialsRequest.class)))
        .thenAnswer(
            invocation ->
                GetTemporaryGlueTableCredentialsResponse.builder()
                    .accessKeyId("key")
                    .secretAccessKey("secret")
                    .sessionToken("token")
                    .expiration(Instant.now().plus(Duration.ofHours(1)))
                    .build());
    glue = mock(GlueClient.class);
    when(glue.getTable(any(GetTableRequest.class)))
        .thenReturn(
            GetTableResponse.builder()
                .table(Table.builder().name("t").isRegisteredWithLakeFormation(true).build())
                .build());
    cache = new LakeFormationCredentialsCache(Clock.systemUTC(), Ticker.systemTicker());
    lakeFormationClientsCreated = new AtomicInteger();
  }

  @Test
  void s3ClientsAcrossFactoriesShareCredentials() {
    for (int factory = 0; factory < 2; factory++) {
      IdentityProvider<? extends AwsCredentialsIdentity> credentials =
          s3Credentials(newFactory(ROLE_A, "table"));
      for (int request = 0; request < 3; request++) {
        credentials.resolveIdentity().join();
      }
    }

    verifyFetches(1);
  }

  @Test
  void cacheHitDoesNotCreateLakeFormationClient() {
    s3Credentials(newFactory(ROLE_A, "table")).resolveIdentity().join();
    s3Credentials(newFactory(ROLE_A, "table")).resolveIdentity().join();

    assertThat(lakeFormationClientsCreated).hasValue(1);
  }

  @Test
  void buildingClientsDoesNotFetchCredentials() {
    LakeFormationAwsClientFactory factory = newFactory(ROLE_A, "table");
    factory.s3();
    factory.kms();

    verify(lakeFormation, never())
        .getTemporaryGlueTableCredentials(any(GetTemporaryGlueTableCredentialsRequest.class));
    assertThat(lakeFormationClientsCreated).hasValue(0);
  }

  @Test
  void differentRolesDoNotShareCredentials() {
    s3Credentials(newFactory(ROLE_A, "table")).resolveIdentity().join();
    s3Credentials(newFactory(ROLE_B, "table")).resolveIdentity().join();

    verifyFetches(2);
  }

  @Test
  void differentTablesDoNotShareCredentials() {
    s3Credentials(newFactory(ROLE_A, "table")).resolveIdentity().join();
    s3Credentials(newFactory(ROLE_A, "other")).resolveIdentity().join();

    verifyFetches(2);
  }

  @Test
  void differentRegionsDoNotShareCredentials() {
    s3Credentials(newFactory(ROLE_A, "table")).resolveIdentity().join();
    s3Credentials(
            newFactory(
                ROLE_A,
                "table",
                ImmutableMap.of(AwsProperties.CLIENT_ASSUME_ROLE_REGION, "us-west-2")))
        .resolveIdentity()
        .join();

    verifyFetches(2);
  }

  @Test
  void differentCredentialsProvidersDoNotShareCredentials() {
    s3Credentials(newFactory(ROLE_A, "table")).resolveIdentity().join();
    s3Credentials(
            newFactory(
                ROLE_A,
                "table",
                ImmutableMap.of(
                    AwsClientProperties.CLIENT_CREDENTIALS_PROVIDER,
                    "software.amazon.awssdk.auth.credentials.AnonymousCredentialsProvider")))
        .resolveIdentity()
        .join();

    verifyFetches(2);
  }

  @Test
  void kmsClientsShareCredentialsWithS3Clients() {
    LakeFormationAwsClientFactory factory = newFactory(ROLE_A, "table");
    s3Credentials(factory).resolveIdentity().join();
    AwsCredentials kms = kmsCredentials(factory).resolveCredentials();

    assertThat(kms.accessKeyId()).isEqualTo("key");
    verifyFetches(1);
  }

  @Test
  void requestsColumnPermissionForTableArn() {
    s3Credentials(newFactory(ROLE_A, "table")).resolveIdentity().join();

    ArgumentCaptor<GetTemporaryGlueTableCredentialsRequest> request =
        ArgumentCaptor.forClass(GetTemporaryGlueTableCredentialsRequest.class);
    verify(lakeFormation).getTemporaryGlueTableCredentials(request.capture());
    assertThat(request.getValue().tableArn())
        .isEqualTo("arn:aws:glue:us-east-1:123456789012:table/db/table");
    assertThat(request.getValue().supportedPermissionTypes())
        .containsExactly(PermissionType.COLUMN_PERMISSION);
  }

  @Test
  void factoriesUseSharedCache() {
    assertThat(new LakeFormationAwsClientFactory().credentialsCache())
        .isSameAs(LakeFormationCredentialsCache.instance());
  }

  private void verifyFetches(int count) {
    verify(lakeFormation, times(count))
        .getTemporaryGlueTableCredentials(any(GetTemporaryGlueTableCredentialsRequest.class));
  }

  private static IdentityProvider<? extends AwsCredentialsIdentity> s3Credentials(
      LakeFormationAwsClientFactory factory) {
    return factory.s3().serviceClientConfiguration().credentialsProvider();
  }

  private static AwsCredentialsProvider kmsCredentials(LakeFormationAwsClientFactory factory) {
    return (AwsCredentialsProvider)
        factory.kms().serviceClientConfiguration().credentialsProvider();
  }

  private LakeFormationAwsClientFactory newFactory(String roleArn, String table) {
    return newFactory(roleArn, table, ImmutableMap.of());
  }

  private LakeFormationAwsClientFactory newFactory(
      String roleArn, String table, Map<String, String> overrides) {
    Map<String, String> properties =
        ImmutableMap.<String, String>builder()
            .put(AwsProperties.CLIENT_ASSUME_ROLE_ARN, roleArn)
            .put(
                AwsProperties.CLIENT_ASSUME_ROLE_TAGS_PREFIX
                    + LakeFormationAwsClientFactory.LF_AUTHORIZED_CALLER,
                "engine")
            .put(AwsProperties.GLUE_CATALOG_ID, "123456789012")
            .put(AwsProperties.GLUE_ACCOUNT_ID, "123456789012")
            .put(AwsProperties.LAKE_FORMATION_DB_NAME, "db")
            .put(AwsProperties.LAKE_FORMATION_TABLE_NAME, table)
            .putAll(overrides)
            .buildKeepingLast();
    Map<String, String> withRegion =
        properties.containsKey(AwsProperties.CLIENT_ASSUME_ROLE_REGION)
            ? properties
            : ImmutableMap.<String, String>builder()
                .putAll(properties)
                .put(AwsProperties.CLIENT_ASSUME_ROLE_REGION, "us-east-1")
                .buildOrThrow();

    LakeFormationAwsClientFactory factory =
        new LakeFormationAwsClientFactory() {
          @Override
          LakeFormationClient lakeFormation() {
            lakeFormationClientsCreated.incrementAndGet();
            return lakeFormation;
          }

          @Override
          public GlueClient glue() {
            return glue;
          }

          @Override
          LakeFormationCredentialsCache credentialsCache() {
            return cache;
          }
        };
    factory.initialize(withRegion);
    return factory;
  }
}
