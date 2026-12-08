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
package org.apache.iceberg.rest.auth;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.Key;
import java.security.KeyStore;
import java.security.PrivateKey;
import java.security.cert.Certificate;
import java.util.Base64;
import java.util.Enumeration;
import java.util.Map;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockserver.configuration.Configuration;
import org.mockserver.logging.MockServerLogger;
import org.mockserver.socket.tls.KeyStoreFactory;

class TestOAuth2MutualTlsConfigurer {

  private static final char[] KEYSTORE_PASSWORD = "secret".toCharArray();

  @Test
  void isConfigured() {
    assertThat(OAuth2MutualTlsConfigurer.isConfigured(Map.of())).isFalse();
    assertThat(
            OAuth2MutualTlsConfigurer.isConfigured(
                Map.of(OAuth2MutualTlsConfigurer.KEYSTORE_PATH, "/id.p12")))
        .isTrue();
    assertThat(
            OAuth2MutualTlsConfigurer.isConfigured(
                Map.of(OAuth2MutualTlsConfigurer.CERT_FILE, "/chain.pem")))
        .isTrue();
    assertThat(
            OAuth2MutualTlsConfigurer.isConfigured(
                Map.of(OAuth2MutualTlsConfigurer.KEYSTORE_PATH, "")))
        .isFalse();
  }

  @Test
  void requiresAnIdentity() {
    assertThatThrownBy(() -> new OAuth2MutualTlsConfigurer().initialize(Map.of()))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("Missing mTLS client identity");
  }

  @Test
  void rejectsBothKeystoreAndPem() {
    assertThatThrownBy(
            () ->
                new OAuth2MutualTlsConfigurer()
                    .initialize(
                        ImmutableMap.of(
                            OAuth2MutualTlsConfigurer.KEYSTORE_PATH, "/id.p12",
                            OAuth2MutualTlsConfigurer.CERT_FILE, "/chain.pem")))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("Set only one of");
  }

  @Test
  void pemIdentityRequiresKeyFile() {
    assertThatThrownBy(
            () ->
                new OAuth2MutualTlsConfigurer()
                    .initialize(Map.of(OAuth2MutualTlsConfigurer.CERT_FILE, "/chain.pem")))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining(OAuth2MutualTlsConfigurer.KEY_FILE);
  }

  @Test
  void sslContextRequiresInitialization() {
    assertThatThrownBy(() -> new OAuth2MutualTlsConfigurer().sslContext())
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("not initialized");
  }

  @Test
  void keystoreIdentity(@TempDir Path dir) throws Exception {
    Identity identity = generateIdentity();
    Path keystore = dir.resolve("identity.p12");
    writeKeystore(identity, keystore);

    OAuth2MutualTlsConfigurer configurer = new OAuth2MutualTlsConfigurer();
    configurer.initialize(
        ImmutableMap.of(
            OAuth2MutualTlsConfigurer.KEYSTORE_PATH,
            keystore.toString(),
            OAuth2MutualTlsConfigurer.KEYSTORE_PASSWORD,
            new String(KEYSTORE_PASSWORD)));

    assertThat(configurer.sslContext()).isNotNull();
    assertThat(configurer.sslContext().getProtocol()).isEqualTo("TLS");
  }

  @Test
  void pemIdentity(@TempDir Path dir) throws Exception {
    Identity identity = generateIdentity();
    Path certFile = dir.resolve("chain.pem");
    Path keyFile = dir.resolve("key.pem");
    Files.writeString(certFile, certToPem(identity.chain));
    Files.writeString(keyFile, keyToPem(identity.key));

    OAuth2MutualTlsConfigurer configurer = new OAuth2MutualTlsConfigurer();
    configurer.initialize(
        ImmutableMap.of(
            OAuth2MutualTlsConfigurer.CERT_FILE, certFile.toString(),
            OAuth2MutualTlsConfigurer.KEY_FILE, keyFile.toString()));

    assertThat(configurer.sslContext()).isNotNull();
  }

  @Test
  void missingKeystoreFile(@TempDir Path dir) {
    assertThatThrownBy(
            () ->
                new OAuth2MutualTlsConfigurer()
                    .initialize(
                        Map.of(
                            OAuth2MutualTlsConfigurer.KEYSTORE_PATH,
                            dir.resolve("absent.p12").toString())))
        .isInstanceOf(UncheckedIOException.class)
        .hasMessageContaining("Failed to read the mTLS keystore");
  }

  private static final class Identity {
    private final PrivateKey key;
    private final Certificate[] chain;

    private Identity(PrivateKey key, Certificate[] chain) {
      this.key = key;
      this.chain = chain;
    }
  }

  /** Borrows a real key pair and certificate chain from the mockserver test keystore. */
  private static Identity generateIdentity() throws Exception {
    KeyStore generated =
        new KeyStoreFactory(Configuration.configuration(), new MockServerLogger())
            .loadOrCreateKeyStore();

    String alias = null;
    Enumeration<String> aliases = generated.aliases();
    while (aliases.hasMoreElements()) {
      String candidate = aliases.nextElement();
      if (generated.isKeyEntry(candidate)) {
        alias = candidate;
        break;
      }
    }

    assertThat(alias).as("mockserver keystore should contain a key entry").isNotNull();
    Key key = generated.getKey(alias, KeyStoreFactory.KEY_STORE_PASSWORD.toCharArray());
    return new Identity((PrivateKey) key, generated.getCertificateChain(alias));
  }

  private static void writeKeystore(Identity identity, Path path) throws Exception {
    KeyStore keyStore = KeyStore.getInstance("PKCS12");
    keyStore.load(null, null);
    keyStore.setKeyEntry("oauth2-mtls", identity.key, KEYSTORE_PASSWORD, identity.chain);
    try (OutputStream out = Files.newOutputStream(path)) {
      keyStore.store(out, KEYSTORE_PASSWORD);
    }
  }

  private static String certToPem(Certificate[] chain) throws Exception {
    Base64.Encoder encoder = Base64.getMimeEncoder(64, "\n".getBytes(StandardCharsets.UTF_8));
    StringBuilder pem = new StringBuilder();
    for (Certificate cert : chain) {
      pem.append("-----BEGIN CERTIFICATE-----\n")
          .append(encoder.encodeToString(cert.getEncoded()))
          .append("\n-----END CERTIFICATE-----\n");
    }
    return pem.toString();
  }

  private static String keyToPem(PrivateKey key) {
    Base64.Encoder encoder = Base64.getMimeEncoder(64, "\n".getBytes(StandardCharsets.UTF_8));
    return "-----BEGIN PRIVATE KEY-----\n"
        + encoder.encodeToString(key.getEncoded())
        + "\n-----END PRIVATE KEY-----\n";
  }
}
