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

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.KeyFactory;
import java.security.KeyStore;
import java.security.PrivateKey;
import java.security.cert.Certificate;
import java.security.cert.CertificateFactory;
import java.security.spec.InvalidKeySpecException;
import java.security.spec.PKCS8EncodedKeySpec;
import java.util.Base64;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import javax.net.ssl.KeyManager;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManager;
import javax.net.ssl.TrustManagerFactory;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.relocated.com.google.common.base.Strings;

/**
 * A {@link TLSConfigurer} that presents a client certificate (mutual TLS) when talking to an OAuth2
 * token endpoint. The client identity is loaded from either a Java keystore (PKCS12 or JKS) or a
 * PEM certificate chain plus an unencrypted PKCS#8 private key. Server trust uses the JVM default
 * unless an explicit truststore is configured.
 *
 * <p>This configurer is consumed by {@link OAuth2Manager}, which builds a dedicated HTTP client for
 * token requests so that the client certificate is presented only to the token issuer and never to
 * the catalog. It can also be used as a whole-client configurer by setting {@code
 * rest.client.tls.configurer-impl} to this class.
 *
 * <p>Configure it with these properties (keystore identity):
 *
 * <pre>{@code
 * oauth2-server-mtls.keystore-path=/path/to/identity.p12
 * oauth2-server-mtls.keystore-password=<keystore password>
 * oauth2-server-mtls.keystore-type=PKCS12         # optional, defaults to PKCS12
 * oauth2-server-mtls.key-password=<key password>  # optional, defaults to the keystore password
 * }</pre>
 *
 * <p>or a PEM identity (as a Kubernetes CSI driver typically mounts it):
 *
 * <pre>{@code
 * oauth2-server-mtls.cert-file=/path/to/chain.pem
 * oauth2-server-mtls.key-file=/path/to/key.pem
 * }</pre>
 *
 * <p>with an optional explicit truststore for server trust:
 *
 * <pre>{@code
 * oauth2-server-mtls.truststore-path=/path/to/truststore.p12
 * oauth2-server-mtls.truststore-password=<truststore password>
 * oauth2-server-mtls.truststore-type=PKCS12       # optional, defaults to the JVM default type
 * }</pre>
 */
public class OAuth2MutualTlsConfigurer implements TLSConfigurer {

  public static final String KEYSTORE_PATH = "oauth2-server-mtls.keystore-path";
  public static final String KEYSTORE_PASSWORD = "oauth2-server-mtls.keystore-password";
  public static final String KEYSTORE_TYPE = "oauth2-server-mtls.keystore-type";
  public static final String KEY_PASSWORD = "oauth2-server-mtls.key-password";
  public static final String CERT_FILE = "oauth2-server-mtls.cert-file";
  public static final String KEY_FILE = "oauth2-server-mtls.key-file";
  public static final String TRUSTSTORE_PATH = "oauth2-server-mtls.truststore-path";
  public static final String TRUSTSTORE_PASSWORD = "oauth2-server-mtls.truststore-password";
  public static final String TRUSTSTORE_TYPE = "oauth2-server-mtls.truststore-type";

  private static final String DEFAULT_KEYSTORE_TYPE = "PKCS12";
  private static final String PKCS8_BEGIN = "-----BEGIN PRIVATE KEY-----";
  private static final String PKCS8_END = "-----END PRIVATE KEY-----";
  // PKCS#8 keys may wrap an EC (p-256) or RSA key; try the common algorithms.
  private static final List<String> KEY_ALGORITHMS = List.of("EC", "RSA");
  private static final char[] EMPTY_PASSWORD = new char[0];

  private volatile SSLContext sslContext;

  /** Returns true if the given properties configure an mTLS client identity. */
  public static boolean isConfigured(Map<String, String> properties) {
    return !Strings.isNullOrEmpty(properties.get(KEYSTORE_PATH))
        || !Strings.isNullOrEmpty(properties.get(CERT_FILE));
  }

  @Override
  public void initialize(Map<String, String> properties) {
    this.sslContext = buildSslContext(properties);
  }

  @Override
  public SSLContext sslContext() {
    Preconditions.checkState(
        sslContext != null, "OAuth2MutualTlsConfigurer was not initialized with mTLS properties");
    return sslContext;
  }

  private static SSLContext buildSslContext(Map<String, String> properties) {
    boolean hasKeystore = !Strings.isNullOrEmpty(properties.get(KEYSTORE_PATH));
    boolean hasPem = !Strings.isNullOrEmpty(properties.get(CERT_FILE));
    Preconditions.checkArgument(
        hasKeystore || hasPem,
        "Missing mTLS client identity: set either %s or %s",
        KEYSTORE_PATH,
        CERT_FILE);
    Preconditions.checkArgument(
        !(hasKeystore && hasPem), "Set only one of %s or %s", KEYSTORE_PATH, CERT_FILE);

    try {
      KeyManager[] keyManagers =
          hasKeystore ? keyManagersFromKeystore(properties) : keyManagersFromPem(properties);
      TrustManager[] trustManagers = trustManagers(properties);
      SSLContext context = SSLContext.getInstance("TLS");
      context.init(keyManagers, trustManagers, null);
      return context;
    } catch (GeneralSecurityException e) {
      throw new IllegalStateException("Failed to build the mTLS SSLContext", e);
    }
  }

  private static KeyManager[] keyManagersFromKeystore(Map<String, String> properties)
      throws GeneralSecurityException {
    String path = properties.get(KEYSTORE_PATH);
    String type = properties.getOrDefault(KEYSTORE_TYPE, DEFAULT_KEYSTORE_TYPE);
    char[] storePassword = password(properties.get(KEYSTORE_PASSWORD));
    char[] keyPassword =
        properties.get(KEY_PASSWORD) != null
            ? properties.get(KEY_PASSWORD).toCharArray()
            : storePassword;

    KeyStore keyStore = KeyStore.getInstance(type);
    try (InputStream in = Files.newInputStream(Path.of(path))) {
      keyStore.load(in, storePassword);
    } catch (IOException e) {
      throw new UncheckedIOException("Failed to read the mTLS keystore: " + path, e);
    }

    KeyManagerFactory keyManagers =
        KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
    keyManagers.init(keyStore, keyPassword);
    return keyManagers.getKeyManagers();
  }

  private static KeyManager[] keyManagersFromPem(Map<String, String> properties)
      throws GeneralSecurityException {
    String certFile = properties.get(CERT_FILE);
    String keyFile = properties.get(KEY_FILE);
    Preconditions.checkArgument(
        !Strings.isNullOrEmpty(keyFile),
        "Missing %s for PEM mTLS identity %s",
        KEY_FILE,
        CERT_FILE);

    try {
      KeyStore keyStore = KeyStore.getInstance(DEFAULT_KEYSTORE_TYPE);
      keyStore.load(null, null);
      keyStore.setKeyEntry(
          "oauth2-mtls", privateKey(keyFile), EMPTY_PASSWORD, certificateChain(certFile));

      KeyManagerFactory keyManagers =
          KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
      keyManagers.init(keyStore, EMPTY_PASSWORD);
      return keyManagers.getKeyManagers();
    } catch (IOException e) {
      throw new UncheckedIOException(
          String.format("Failed to read the PEM mTLS identity %s, %s", certFile, keyFile), e);
    }
  }

  private static TrustManager[] trustManagers(Map<String, String> properties)
      throws GeneralSecurityException {
    String path = properties.get(TRUSTSTORE_PATH);
    if (Strings.isNullOrEmpty(path)) {
      // null trust managers fall back to the JVM default trust store
      return null;
    }

    String type = properties.getOrDefault(TRUSTSTORE_TYPE, KeyStore.getDefaultType());
    KeyStore trustStore = KeyStore.getInstance(type);
    try (InputStream in = Files.newInputStream(Path.of(path))) {
      trustStore.load(in, password(properties.get(TRUSTSTORE_PASSWORD)));
    } catch (IOException e) {
      throw new UncheckedIOException("Failed to read the mTLS truststore: " + path, e);
    }

    TrustManagerFactory trustManagers =
        TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
    trustManagers.init(trustStore);
    return trustManagers.getTrustManagers();
  }

  private static Certificate[] certificateChain(String certFile)
      throws IOException, GeneralSecurityException {
    try (InputStream in = Files.newInputStream(Path.of(certFile))) {
      Collection<? extends Certificate> chain =
          CertificateFactory.getInstance("X.509").generateCertificates(in);
      Preconditions.checkArgument(!chain.isEmpty(), "No certificate found in %s", certFile);
      return chain.toArray(new Certificate[0]);
    }
  }

  private static PrivateKey privateKey(String keyFile)
      throws IOException, GeneralSecurityException {
    String pem = Files.readString(Path.of(keyFile), StandardCharsets.UTF_8);
    int begin = pem.indexOf(PKCS8_BEGIN);
    int end = pem.indexOf(PKCS8_END);
    Preconditions.checkArgument(
        begin >= 0 && end > begin, "Not an unencrypted PKCS#8 private key: %s", keyFile);

    byte[] der = Base64.getMimeDecoder().decode(pem.substring(begin + PKCS8_BEGIN.length(), end));
    PKCS8EncodedKeySpec spec = new PKCS8EncodedKeySpec(der);
    InvalidKeySpecException failure = null;
    for (String algorithm : KEY_ALGORITHMS) {
      try {
        return KeyFactory.getInstance(algorithm).generatePrivate(spec);
      } catch (InvalidKeySpecException e) {
        failure = e;
      }
    }

    throw new InvalidKeySpecException("Unsupported private key type in " + keyFile, failure);
  }

  private static char[] password(String value) {
    return value == null ? null : value.toCharArray();
  }
}
