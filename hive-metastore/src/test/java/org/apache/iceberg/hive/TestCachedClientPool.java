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
package org.apache.iceberg.hive;

import static org.apache.iceberg.CatalogUtil.ICEBERG_CATALOG_TYPE;
import static org.apache.iceberg.CatalogUtil.ICEBERG_CATALOG_TYPE_HIVE;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.IOException;
import java.io.OutputStream;
import java.net.URL;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.PrivilegedAction;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hive.conf.HiveConf;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.hive.CachedClientPool.Key;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.io.TempDir;

public class TestCachedClientPool {
  private static final long EVICTION_INTERVAL = TimeUnit.SECONDS.toMillis(10);
  private static final Map<String, String> POOL_PROPERTIES =
      Map.of(
          CatalogProperties.CLIENT_POOL_CACHE_EVICTION_INTERVAL_MS,
          String.valueOf(EVICTION_INTERVAL));
  private static final String DB_NAME = "hivedb";

  @RegisterExtension
  private static final HiveMetastoreExtension HIVE_METASTORE_EXTENSION =
      HiveMetastoreExtension.builder().withDatabase(DB_NAME).build();

  @Test
  public void testClientPoolCleaner() throws InterruptedException {
    CachedClientPool clientPool =
        new CachedClientPool(HIVE_METASTORE_EXTENSION.hiveConf(), POOL_PROPERTIES);
    HiveClientPool clientPool1 = clientPool.clientPool();
    assertThat(clientPool1)
        .isSameAs(
            CachedClientPool.clientPoolCache()
                .getIfPresent(
                    CachedClientPool.extractKey(null, HIVE_METASTORE_EXTENSION.hiveConf())));
    TimeUnit.MILLISECONDS.sleep(EVICTION_INTERVAL - TimeUnit.SECONDS.toMillis(2));
    HiveClientPool clientPool2 = clientPool.clientPool();
    assertThat(clientPool2).isSameAs(clientPool1);
    TimeUnit.MILLISECONDS.sleep(EVICTION_INTERVAL + TimeUnit.SECONDS.toMillis(5));
    assertThat(
            CachedClientPool.clientPoolCache()
                .getIfPresent(
                    CachedClientPool.extractKey(null, HIVE_METASTORE_EXTENSION.hiveConf())))
        .isNull();

    // The client has been really closed.
    assertThat(clientPool1.isClosed()).isTrue();
    assertThat(clientPool2.isClosed()).isTrue();
  }

  @Test
  public void testCacheKey() throws Exception {
    UserGroupInformation current = UserGroupInformation.getCurrentUser();
    UserGroupInformation foo1 = UserGroupInformation.createProxyUser("foo", current);
    UserGroupInformation foo2 = UserGroupInformation.createProxyUser("foo", current);
    UserGroupInformation bar = UserGroupInformation.createProxyUser("bar", current);

    HiveConf hiveConf = HIVE_METASTORE_EXTENSION.hiveConf();

    Key key1 =
        foo1.doAs(
            (PrivilegedAction<Key>)
                () -> CachedClientPool.extractKey("user_name,conf:key1", hiveConf));
    Key key2 =
        foo2.doAs(
            (PrivilegedAction<Key>)
                () -> CachedClientPool.extractKey("conf:key1,user_name", hiveConf));
    assertThat(key2).as("Key elements order shouldn't matter").isEqualTo(key1);

    key1 = foo1.doAs((PrivilegedAction<Key>) () -> CachedClientPool.extractKey("ugi", hiveConf));
    key2 = bar.doAs((PrivilegedAction<Key>) () -> CachedClientPool.extractKey("ugi", hiveConf));
    assertThat(key2).as("Different users are not supposed to be equivalent").isNotEqualTo(key1);

    key2 = foo2.doAs((PrivilegedAction<Key>) () -> CachedClientPool.extractKey("ugi", hiveConf));
    assertThat(key2)
        .as("Different UGI instances are not supposed to be equivalent")
        .isNotEqualTo(key1);

    key1 = CachedClientPool.extractKey("ugi", hiveConf);
    key2 = CachedClientPool.extractKey("ugi,conf:key1", hiveConf);
    assertThat(key2)
        .as("Keys with different number of elements are not supposed to be equivalent")
        .isNotEqualTo(key1);

    Configuration conf1 = new Configuration(hiveConf);
    Configuration conf2 = new Configuration(hiveConf);

    conf1.set("key1", "val");
    key1 = CachedClientPool.extractKey("conf:key1", conf1);
    key2 = CachedClientPool.extractKey("conf:key1", conf2);
    assertThat(key2)
        .as("Config with different values are not supposed to be equivalent")
        .isNotEqualTo(key1);

    conf2.set("key1", "val");
    conf2.set("key2", "val");
    key2 = CachedClientPool.extractKey("conf:key2", conf2);
    assertThat(key2)
        .as("Config with different keys are not supposed to be equivalent")
        .isNotEqualTo(key1);

    key1 = CachedClientPool.extractKey("conf:key1,ugi", conf1);
    key2 = CachedClientPool.extractKey("ugi,conf:key1", conf2);
    assertThat(key2).as("Config with same key/value should be equivalent").isEqualTo(key1);

    conf1.set("key2", "val");
    key1 = CachedClientPool.extractKey("conf:key2 ,conf:key1", conf1);
    key2 = CachedClientPool.extractKey("conf:key2,conf:key1", conf2);
    assertThat(key2).as("Config with same key/value should be equivalent").isEqualTo(key1);

    assertThatThrownBy(
            () -> CachedClientPool.extractKey("ugi,ugi", hiveConf),
            "Duplicate key elements should result in an error")
        .isInstanceOf(ValidationException.class)
        .hasMessageContaining("UGI key element already specified");

    assertThatThrownBy(
            () -> CachedClientPool.extractKey("conf:k1,conf:k2,CONF:k1", hiveConf),
            "Duplicate conf key elements should result in an error")
        .isInstanceOf(ValidationException.class)
        .hasMessageContaining("Conf key element k1 already specified");
  }

  @Test
  void cacheKeyUsesMetastoreUri() {
    Configuration legacy = new Configuration(false);
    legacy.set("hive.metastore.uris", "thrift://first:9083");
    Configuration canonical = new Configuration(legacy);
    canonical.set("metastore.thrift.uris", "thrift://second:9083");
    Configuration sameEndpoint = new Configuration(false);
    sameEndpoint.set("metastore.thrift.uris", "thrift://first:9083");

    Key legacyKey = CachedClientPool.extractKey(null, legacy);
    assertThat(CachedClientPool.extractKey(null, canonical)).isNotEqualTo(legacyKey);
    assertThat(CachedClientPool.extractKey(null, sameEndpoint)).isEqualTo(legacyKey);
  }

  @Test
  void emptyCanonicalUriUsesEmbeddedMetastore() {
    Configuration conf = new Configuration(false);
    conf.set("hive.metastore.uris", "thrift://remote:9083");
    conf.set("metastore.thrift.uris", "");

    assertThat(CachedClientPool.extractKey(null, conf))
        .isEqualTo(CachedClientPool.extractKey(null, new Configuration(false)));
  }

  @Test
  void differentEndpointsFromHiveSiteAndCatalogUseDifferentPools(@TempDir Path temp)
      throws IOException {
    String siteUri = "thrift://from-site.example:9083";
    String catalogUri = "thrift://from-catalog.example:9083";
    String effectiveSiteUri = System.getProperty("hive.metastore.uris", catalogUri) + "," + siteUri;
    Configuration site = new Configuration(false);
    site.set("metastore.thrift.uris", "${hive.metastore.uris}," + siteUri);
    URL previousHiveSite = HiveConf.getHiveSiteLocation();
    HiveConf.setHiveSiteLocation(writeHiveSite(site, temp));
    try {
      Configuration legacy = new Configuration(false);
      legacy.set("hive.metastore.uris", catalogUri);
      Configuration canonical = new Configuration(false);
      canonical.set("metastore.thrift.uris", catalogUri);
      Map<String, String> properties = Map.of(ICEBERG_CATALOG_TYPE, ICEBERG_CATALOG_TYPE_HIVE);
      try (HiveCatalog first =
              (HiveCatalog) CatalogUtil.buildIcebergCatalog("first", properties, legacy);
          HiveCatalog second =
              (HiveCatalog) CatalogUtil.buildIcebergCatalog("second", properties, canonical)) {
        HiveClientPool firstPool = ((CachedClientPool) first.clientPool()).clientPool();
        HiveClientPool secondPool = ((CachedClientPool) second.clientPool()).clientPool();

        assertThat(secondPool).isNotSameAs(firstPool);
        assertThat(firstPool.hiveConf().get("metastore.thrift.uris")).isEqualTo(effectiveSiteUri);
        assertThat(firstPool.hiveConf().get("hive.metastore.uris")).isEqualTo(effectiveSiteUri);
        assertThat(secondPool.hiveConf().get("hive.metastore.uris")).isEqualTo(catalogUri);
      }
    } finally {
      HiveConf.setHiveSiteLocation(previousHiveSite);
    }
  }

  @Test
  void differentCatalogsOnSameMetastoreUseDifferentPools(@TempDir Path temp) throws IOException {
    String uri = "thrift://shared.example:9083";
    Configuration site = new Configuration(false);
    site.set("metastore.thrift.uris", uri);
    site.set(HiveCatalog.HIVE_CONF_CATALOG, "analytics");
    URL previousHiveSite = HiveConf.getHiveSiteLocation();
    HiveConf.setHiveSiteLocation(writeHiveSite(site, temp));
    try {
      Configuration inherited = new Configuration(false);
      inherited.set("hive.metastore.uris", "thrift://legacy.example:9083");
      Configuration explicit = new Configuration(false);
      explicit.set("metastore.thrift.uris", uri);
      explicit.set(HiveCatalog.HIVE_CONF_CATALOG, "hive");

      HiveClientPool inheritedPool = new CachedClientPool(inherited, Map.of()).clientPool();
      HiveClientPool explicitPool = new CachedClientPool(explicit, Map.of()).clientPool();

      assertThat(explicitPool).isNotSameAs(inheritedPool);
      assertThat(inheritedPool.hiveConf().get("metastore.thrift.uris")).isEqualTo(uri);
      assertThat(explicitPool.hiveConf().get("metastore.thrift.uris")).isEqualTo(uri);
      assertThat(inheritedPool.hiveConf().get(HiveCatalog.HIVE_CONF_CATALOG))
          .isEqualTo("analytics");
      assertThat(explicitPool.hiveConf().get(HiveCatalog.HIVE_CONF_CATALOG)).isEqualTo("hive");
    } finally {
      HiveConf.setHiveSiteLocation(previousHiveSite);
    }
  }

  @Test
  void canonicalUriCanReferenceLegacyUriFromHiveSite(@TempDir Path temp) throws IOException {
    String legacyKey = "hive.metastore.uris";
    String siteUri = "thrift://from-site.example:9083";
    String fallbackUri = "thrift://fallback.example:9083";
    Configuration site = new Configuration(false);
    site.set(legacyKey, siteUri);
    Configuration configuration = new Configuration(false);
    configuration.set("metastore.thrift.uris", "${hive.metastore.uris}," + fallbackUri);

    URL previousHiveSite = HiveConf.getHiveSiteLocation();
    HiveConf.setHiveSiteLocation(writeHiveSite(site, temp));
    String previousUri = System.clearProperty(legacyKey);
    try (HiveCatalog catalog = new HiveCatalog()) {
      catalog.setConf(configuration);
      catalog.initialize("hive", POOL_PROPERTIES);
      HiveClientPool pool = ((CachedClientPool) catalog.clientPool()).clientPool();
      assertThat(pool.hiveConf().get("metastore.thrift.uris"))
          .isEqualTo(siteUri + "," + fallbackUri);
    } finally {
      HiveConf.setHiveSiteLocation(previousHiveSite);
      if (previousUri != null) {
        System.setProperty(legacyKey, previousUri);
      }
    }
  }

  @Test
  void canonicalUriReferenceSelectsRemoteMetastore(@TempDir Path temp) throws IOException {
    String uri = "thrift://remote.example:9083";
    Configuration site = new Configuration(false);
    site.set("test.remote.uri", uri);
    Configuration conf = new Configuration(false);
    conf.set("metastore.thrift.uris", "${test.remote.uri}");

    URL previousHiveSite = HiveConf.getHiveSiteLocation();
    boolean previousLoadMetastoreConfig = HiveConf.isLoadMetastoreConfig();
    HiveConf.setHiveSiteLocation(writeHiveSite(site, temp));
    HiveConf.setLoadMetastoreConfig(false);
    try {
      HiveConf resolved = HiveCatalog.resolvedHiveConf(conf);

      assertThat(resolved.get("hive.metastore.uris")).isEqualTo(uri);
      assertThat(HiveConf.isLoadMetastoreConfig()).isFalse();
    } finally {
      HiveConf.setHiveSiteLocation(previousHiveSite);
      HiveConf.setLoadMetastoreConfig(previousLoadMetastoreConfig);
    }
  }

  @Test
  void customPoolKeysUseValuesFromHiveSite(@TempDir Path temp) throws IOException {
    String uri = "thrift://timeouts.example:9083";
    String timeout = "metastore.client.socket.timeout";
    Configuration site = new Configuration(false);
    site.set("metastore.thrift.uris", uri);
    site.set(timeout, "${test.client.timeout}");
    Configuration first = new Configuration(false);
    first.set("hive.metastore.uris", "thrift://legacy.example:9083");
    first.set("test.client.timeout", "30s");
    Configuration second = new Configuration(false);
    second.set("metastore.thrift.uris", uri);
    second.set("test.client.timeout", "90s");
    Map<String, String> properties =
        ImmutableMap.<String, String>builder()
            .putAll(POOL_PROPERTIES)
            .put(CatalogProperties.CLIENT_POOL_CACHE_KEYS, "conf:" + timeout)
            .buildOrThrow();

    URL previousHiveSite = HiveConf.getHiveSiteLocation();
    HiveConf.setHiveSiteLocation(writeHiveSite(site, temp));
    try {
      HiveClientPool firstPool = new CachedClientPool(first, properties).clientPool();
      HiveClientPool secondPool = new CachedClientPool(second, properties).clientPool();

      assertThat(secondPool).isNotSameAs(firstPool);
      assertThat(firstPool.hiveConf().get(timeout)).isEqualTo("30s");
      assertThat(secondPool.hiveConf().get(timeout)).isEqualTo("90s");
    } finally {
      HiveConf.setHiveSiteLocation(previousHiveSite);
    }
  }

  private static URL writeHiveSite(Configuration site, Path temp) throws IOException {
    Path hiveSite = temp.resolve("hive-site.xml");
    try (OutputStream out = Files.newOutputStream(hiveSite)) {
      site.writeXml(out);
    }

    return hiveSite.toUri().toURL();
  }

  @Test
  public void testHmsCatalog() {
    Map<String, String> properties =
        ImmutableMap.of(
            String.valueOf(EVICTION_INTERVAL),
            String.valueOf(Integer.MAX_VALUE),
            ICEBERG_CATALOG_TYPE,
            ICEBERG_CATALOG_TYPE_HIVE);

    Configuration conf1 = new Configuration();
    conf1.set(HiveCatalog.HIVE_CONF_CATALOG, "foo");

    Configuration conf2 = new Configuration();
    conf2.set(HiveCatalog.HIVE_CONF_CATALOG, "foo");

    Configuration conf3 = new Configuration();
    conf3.set(HiveCatalog.HIVE_CONF_CATALOG, "bar");

    HiveCatalog catalog1 = (HiveCatalog) CatalogUtil.buildIcebergCatalog("1", properties, conf1);
    HiveCatalog catalog2 = (HiveCatalog) CatalogUtil.buildIcebergCatalog("2", properties, conf2);
    HiveCatalog catalog3 = (HiveCatalog) CatalogUtil.buildIcebergCatalog("3", properties, conf3);
    HiveCatalog catalog4 =
        (HiveCatalog) CatalogUtil.buildIcebergCatalog("4", properties, new Configuration());

    HiveClientPool pool1 = ((CachedClientPool) catalog1.clientPool()).clientPool();
    HiveClientPool pool2 = ((CachedClientPool) catalog2.clientPool()).clientPool();
    HiveClientPool pool3 = ((CachedClientPool) catalog3.clientPool()).clientPool();
    HiveClientPool pool4 = ((CachedClientPool) catalog4.clientPool()).clientPool();

    assertThat(pool2).isSameAs(pool1);
    assertThat(pool1).isNotSameAs(pool3);
    assertThat(pool2).isNotSameAs(pool3);
    assertThat(pool4).isNotSameAs(pool3);
    assertThat(pool1).isNotSameAs(pool4);
    assertThat(pool2).isNotSameAs(pool4);

    assertThat(pool1.hiveConf().get(HiveCatalog.HIVE_CONF_CATALOG)).isEqualTo("foo");
    assertThat(pool3.hiveConf().get(HiveCatalog.HIVE_CONF_CATALOG)).isEqualTo("bar");
    assertThat(pool4.hiveConf().get(HiveCatalog.HIVE_CONF_CATALOG)).isNull();

    pool1.close();
    pool3.close();
    pool4.close();
  }
}
