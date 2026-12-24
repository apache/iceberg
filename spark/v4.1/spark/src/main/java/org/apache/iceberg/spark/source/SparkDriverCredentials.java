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
package org.apache.iceberg.spark.source;

import java.io.Serializable;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.Table;
import org.apache.iceberg.hadoop.HadoopConfigurable;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.ResolvingFileIO;
import org.apache.iceberg.io.StorageCredential;
import org.apache.iceberg.io.SupportsStorageCredentials;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.rest.CredentialRefresh;
import org.apache.iceberg.rest.RESTUtil;
import org.apache.iceberg.rest.credentials.ImmutableCredential;
import org.apache.iceberg.rest.responses.ImmutableLoadCredentialsResponse;
import org.apache.iceberg.rest.responses.LoadCredentialsResponse;
import org.apache.iceberg.rest.responses.LoadCredentialsResponseParser;
import org.apache.iceberg.util.PropertyUtil;
import org.apache.iceberg.util.ThreadPools;
import org.apache.spark.SparkConf;
import org.apache.spark.SparkContext;
import org.apache.spark.api.plugin.DriverPlugin;
import org.apache.spark.api.plugin.ExecutorPlugin;
import org.apache.spark.api.plugin.PluginContext;
import org.apache.spark.api.plugin.SparkPlugin;

/** Relays S3 credential refreshes to the Spark driver for opted-in batch reads. */
public class SparkDriverCredentials implements SparkPlugin {
  private static final long POLL_INTERVAL_MS = 100;
  private static final int REFRESH_THREADS = 4;
  private static final String MODE = "credential-refresh-mode";
  private static final String SCOPE = "spark-credential-refresh-scope";
  private static final String S3_IO = "org.apache.iceberg.aws.s3.S3FileIO";
  private static final String REFRESH_ENDPOINT = "client.refresh-credentials-endpoint";
  private static final String EXPIRES_AT = "s3.session-token-expires-at-ms";
  private static final Set<String> S3_CREDENTIALS =
      Set.of("s3.access-key-id", "s3.secret-access-key", "s3.session-token", EXPIRES_AT);
  private static volatile Driver activeDriver;
  private static volatile PluginContext executorContext;

  static FileIO executorFileIO(SparkConf conf, Table table, FileIO io) {
    if (!(io instanceof SupportsStorageCredentials supports)
        || !(io instanceof ResolvingFileIO || S3_IO.equals(io.getClass().getName()))) {
      return io;
    }

    Map<String, String> properties = io.properties();
    String mode = properties.getOrDefault(MODE, "executor");
    if ("executor".equals(mode)) {
      return io;
    }

    Preconditions.checkArgument("driver".equals(mode), "Invalid credential-refresh-mode: %s", mode);
    String uri = properties.get(CatalogProperties.URI);
    String endpoint = RESTUtil.resolveEndpoint(uri, properties.get(REFRESH_ENDPOINT));
    Preconditions.checkArgument(
        uri != null && table.location().startsWith("s3"),
        "Driver credential refresh requires an Iceberg REST catalog and S3 storage");
    Driver driver = configuredDriver(conf, properties);

    List<StorageCredential> credentials =
        supports.credentials().stream()
            .filter(credential -> credential.prefix().startsWith("s3"))
            .toList();
    Preconditions.checkArgument(
        credentials.size() == 1,
        "Driver credential refresh requires one vended S3 credential per scope");
    String prefix = credentials.get(0).prefix();

    Map<String, String> queryParams = RESTUtil.credentialsQueryParams(properties);
    String scope =
        driver.register(new ScopeKey(table, endpoint, queryParams, prefix), credentials.get(0));
    Map<String, String> executorProperties =
        PropertyUtil.filterProperties(
            properties,
            key ->
                (key.startsWith("s3.") && !S3_CREDENTIALS.contains(key))
                    || key.equals("client.region")
                    || key.startsWith("http-client."));
    executorProperties.put(CredentialRefresh.IMPL, RefreshFromDriver.class.getName());
    executorProperties.put(SCOPE, scope);
    executorProperties.put(CredentialRefresh.STORAGE_PREFIX, prefix);

    return CatalogUtil.loadFileIO(
        S3_IO,
        executorProperties,
        io instanceof HadoopConfigurable configurable ? configurable.getConf() : null);
  }

  private static Driver configuredDriver(SparkConf conf, Map<String, String> properties) {
    Preconditions.checkArgument(
        !properties.containsKey("s3.client-factory-impl")
            && !properties.containsKey("client.factory")
            && !properties.containsKey("client.credentials-provider")
            && !Boolean.parseBoolean(properties.get("s3.remote-signing-enabled"))
            && !Boolean.parseBoolean(properties.get("s3.access-grants.enabled"))
            && !"false".equalsIgnoreCase(properties.get("client.refresh-credentials-enabled")),
        "Driver credential refresh requires the default S3 client and vended credentials");
    Preconditions.checkArgument(
        conf.getBoolean("spark.authenticate", false)
            && (conf.getBoolean("spark.network.crypto.enabled", false)
                || conf.getBoolean("spark.ssl.rpc.enabled", false)),
        "Driver credential refresh requires authenticated and encrypted Spark RPC");

    Driver driver = activeDriver;
    Preconditions.checkState(
        driver != null,
        "Add %s to spark.plugins to use driver credential refresh",
        SparkDriverCredentials.class.getName());

    return driver;
  }

  @Override
  public DriverPlugin driverPlugin() {
    return new Driver();
  }

  @Override
  public ExecutorPlugin executorPlugin() {
    return new ExecutorPlugin() {
      @Override
      public void init(PluginContext context, Map<String, String> extraConf) {
        executorContext = context;
      }

      @Override
      public void shutdown() {
        executorContext = null;
      }
    };
  }

  public static class RefreshFromDriver implements CredentialRefresh {
    private final String scope;

    public RefreshFromDriver(Map<String, String> properties) {
      this.scope = properties.get(SCOPE);
    }

    @Override
    public LoadCredentialsResponse fetch() {
      PluginContext context = executorContext;
      Preconditions.checkState(context != null, "Spark driver credential plugin is unavailable");
      long deadline =
          System.nanoTime()
              + Duration.ofMillis(context.conf().getTimeAsMs("spark.rpc.askTimeout", "120s"))
                  .toNanos();
      try {
        do {
          Object reply = context.ask(new Request(scope));
          if (reply instanceof Credentials credentials) {
            return LoadCredentialsResponseParser.fromJson(credentials.json);
          }

          Thread.sleep(POLL_INTERVAL_MS);
        } while (System.nanoTime() < deadline);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new IllegalStateException("Interrupted waiting for vended credentials", e);
      } catch (Exception e) {
        throw new IllegalStateException("Spark driver could not return vended credentials", e);
      }

      throw new IllegalStateException(
          "Timed out waiting for vended credentials from the Spark driver");
    }
  }

  record Request(String scope) implements Serializable {
    @Override
    public String toString() {
      return "Vended S3 credential request";
    }
  }

  // A plain class avoids including credential values in the generated record toString.
  static class Credentials implements Serializable {
    private final String json;
    private final long refreshAt;

    Credentials(LoadCredentialsResponse response, long expiresAt) {
      long now = System.currentTimeMillis();
      Preconditions.checkState(expiresAt > now, "Catalog returned expired S3 credentials");
      this.refreshAt =
          expiresAt - Math.min(Duration.ofMinutes(5).toMillis(), (expiresAt - now) / 2);
      this.json = LoadCredentialsResponseParser.toJson(response);
    }
  }

  record ScopeKey(Table table, String endpoint, Map<String, String> queryParams, String prefix) {
    @Override
    public String toString() {
      return "Credential scope for " + table;
    }
  }

  enum Pending {
    REFRESH
  }

  static class Driver implements DriverPlugin {
    private final ExecutorService refreshThreads =
        ThreadPools.newFixedThreadPool("spark-s3-credential-refresh", REFRESH_THREADS);
    // shortcut: keep scopes for the application, release them with scans before supporting
    // streaming.
    private final Map<ScopeKey, String> ids = Maps.newHashMap();
    private final Map<String, Scope> scopes = Maps.newHashMap();

    @Override
    public Map<String, String> init(SparkContext context, PluginContext pluginContext) {
      activeDriver = this;
      return Map.of();
    }

    synchronized String register(ScopeKey key, StorageCredential initial) {
      return ids.computeIfAbsent(
          key,
          ignored -> {
            String id = UUID.randomUUID().toString();
            Scope scope =
                new Scope(
                    CredentialRefresh.forTable(key.table(), key.endpoint(), key.queryParams()),
                    key.prefix());
            scope.seed(initial);
            scopes.put(id, scope);
            return id;
          });
    }

    @Override
    public Object receive(Object message) {
      Preconditions.checkArgument(message instanceof Request, "Invalid credential refresh request");
      Scope scope;
      synchronized (this) {
        scope = scopes.get(((Request) message).scope());
      }

      Preconditions.checkArgument(scope != null, "Unknown credential refresh scope");
      return scope.credentials(refreshThreads);
    }

    @Override
    public synchronized void shutdown() {
      activeDriver = null;
      refreshThreads.shutdownNow();
      scopes.clear();
      ids.clear();
    }
  }

  static class Scope {
    private final CredentialRefresh refresh;
    private final String prefix;
    private CompletableFuture<Credentials> candidate;

    Scope(CredentialRefresh refresh, String prefix) {
      this.refresh = refresh;
      this.prefix = prefix;
    }

    void seed(StorageCredential initial) {
      if (!initial.config().containsKey(EXPIRES_AT)) {
        return;
      }

      long expiresAt = Long.parseLong(initial.config().get(EXPIRES_AT));
      if (expiresAt > System.currentTimeMillis() + Duration.ofMinutes(5).toMillis()) {
        LoadCredentialsResponse response =
            ImmutableLoadCredentialsResponse.builder()
                .addCredentials(
                    ImmutableCredential.builder().prefix(prefix).config(initial.config()).build())
                .build();
        candidate = CompletableFuture.completedFuture(new Credentials(response, expiresAt));
      }
    }

    synchronized Object credentials(Executor executor) {
      if (candidate != null) {
        if (!candidate.isDone()) {
          return Pending.REFRESH;
        }

        try {
          Credentials credentials = candidate.join();
          if (System.currentTimeMillis() < credentials.refreshAt) {
            return credentials;
          }
        } catch (CompletionException e) {
          candidate = null;
          if (e.getCause() instanceof IllegalStateException invalid) {
            throw invalid;
          }

          throw new IllegalStateException("Catalog S3 credential refresh failed");
        }
      }

      candidate = CompletableFuture.supplyAsync(this::refresh, executor);
      return Pending.REFRESH;
    }

    private Credentials refresh() {
      LoadCredentialsResponse response;
      try {
        response = refresh.fetch();
      } catch (RuntimeException e) {
        throw new IllegalStateException("Catalog S3 credential refresh failed");
      }

      Preconditions.checkState(
          response.credentials().size() == 1
              && prefix.equals(response.credentials().get(0).prefix()),
          "Expected one S3 credential for the scope");
      long expiresAt = Long.parseLong(response.credentials().get(0).config().get(EXPIRES_AT));
      return new Credentials(response, expiresAt);
    }
  }
}
