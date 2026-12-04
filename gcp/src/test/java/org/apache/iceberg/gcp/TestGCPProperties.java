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
package org.apache.iceberg.gcp;

import static org.apache.iceberg.gcp.GCPProperties.GCS_ENCRYPTION_KEY;
import static org.apache.iceberg.gcp.GCPProperties.GCS_KMS_ENDPOINT;
import static org.apache.iceberg.gcp.GCPProperties.GCS_KMS_KEY_NAME;
import static org.apache.iceberg.gcp.GCPProperties.GCS_NO_AUTH;
import static org.apache.iceberg.gcp.GCPProperties.GCS_OAUTH2_REFRESH_CREDENTIALS_ENABLED;
import static org.apache.iceberg.gcp.GCPProperties.GCS_OAUTH2_REFRESH_CREDENTIALS_ENDPOINT;
import static org.apache.iceberg.gcp.GCPProperties.GCS_OAUTH2_TOKEN;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalStateException;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.entry;

import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.junit.jupiter.api.Test;

public class TestGCPProperties {

  @Test
  public void testOAuthWithNoAuth() {
    assertThatIllegalStateException()
        .isThrownBy(
            () ->
                new GCPProperties(ImmutableMap.of(GCS_OAUTH2_TOKEN, "oauth", GCS_NO_AUTH, "true")))
        .withMessage(
            String.format(
                "Invalid auth settings: must not configure %s and %s",
                GCS_NO_AUTH, GCS_OAUTH2_TOKEN));

    GCPProperties gcpProperties =
        new GCPProperties(ImmutableMap.of(GCS_OAUTH2_TOKEN, "oauth", GCS_NO_AUTH, "false"));
    assertThat(gcpProperties.noAuth()).isFalse();
    assertThat(gcpProperties.oauth2Token()).get().isEqualTo("oauth");
    gcpProperties = new GCPProperties(ImmutableMap.of(GCS_NO_AUTH, "true"));
    assertThat(gcpProperties.noAuth()).isTrue();
    assertThat(gcpProperties.oauth2Token()).isNotPresent();
  }

  @Test
  public void testKmsKeyName() {
    GCPProperties gcpProperties =
        new GCPProperties(
            ImmutableMap.of(GCS_KMS_KEY_NAME, "projects/p/locations/l/keyRings/r/cryptoKeys/k"));
    assertThat(gcpProperties.kmsKeyName())
        .get()
        .isEqualTo("projects/p/locations/l/keyRings/r/cryptoKeys/k");
    assertThat(gcpProperties.encryptionKey()).isNotPresent();

    assertThat(new GCPProperties().kmsKeyName()).isNotPresent();
  }

  @Test
  public void testKmsKeyNameWithEncryptionKey() {
    assertThatIllegalStateException()
        .isThrownBy(
            () ->
                new GCPProperties(
                    ImmutableMap.of(
                        GCS_ENCRYPTION_KEY, "csek", GCS_KMS_KEY_NAME, "projects/p/cryptoKeys/k")))
        .withMessage(
            String.format(
                "Invalid encryption settings: must not configure both %s (CSEK) and %s (CMEK)",
                GCS_ENCRYPTION_KEY, GCS_KMS_KEY_NAME));
  }

  @Test
  public void refreshCredentialsEndpointSet() {
    GCPProperties gcpProperties =
        new GCPProperties(
            ImmutableMap.of(GCS_OAUTH2_REFRESH_CREDENTIALS_ENDPOINT, "/v1/credentials"));
    assertThat(gcpProperties.oauth2RefreshCredentialsEnabled()).isTrue();
    assertThat(gcpProperties.oauth2RefreshCredentialsEndpoint())
        .isPresent()
        .get()
        .isEqualTo("/v1/credentials");
  }

  @Test
  public void refreshCredentialsEndpointSetButRefreshDisabled() {
    GCPProperties gcpProperties =
        new GCPProperties(
            ImmutableMap.of(
                GCS_OAUTH2_REFRESH_CREDENTIALS_ENDPOINT,
                "/v1/credentials",
                GCS_OAUTH2_REFRESH_CREDENTIALS_ENABLED,
                "false"));
    assertThat(gcpProperties.oauth2RefreshCredentialsEnabled()).isFalse();
    assertThat(gcpProperties.oauth2RefreshCredentialsEndpoint())
        .isPresent()
        .get()
        .isEqualTo("/v1/credentials");
  }

  @Test
  void kmsEndpoint() {
    GCPProperties gcpProperties =
        new GCPProperties(ImmutableMap.of(GCS_NO_AUTH, "true", GCS_KMS_ENDPOINT, "example.com"));
    assertThat(gcpProperties.kmsEndpoint()).hasValue("example.com");
  }

  @Test
  public void testWriteObjectContextsEmpty() {
    GCPProperties props = new GCPProperties(ImmutableMap.of(GCPProperties.GCS_PROJECT_ID, "p"));
    assertThat(props.writeObjectContexts()).isEmpty();
  }

  @Test
  public void testWriteObjectContextsParsing() {
    GCPProperties props =
        new GCPProperties(
            ImmutableMap.of(
                "gcs.write.object-context.env", "prod",
                "gcs.write.object-context.team", "data",
                "gcs.project-id", "p"));

    assertThat(props.writeObjectContexts())
        .containsOnly(entry("env", "prod"), entry("team", "data"));
  }

  @Test
  public void testWriteObjectContextWithEmptyKeyIsRejected() {
    assertThatThrownBy(
            () -> new GCPProperties(ImmutableMap.of("gcs.write.object-context.", "value")))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("context key must not be empty");
  }
}
