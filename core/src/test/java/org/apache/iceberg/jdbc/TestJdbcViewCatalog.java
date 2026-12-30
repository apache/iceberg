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
package org.apache.iceberg.jdbc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.times;

import java.io.File;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.sql.SQLException;
import java.sql.SQLRecoverableException;
import java.util.Map;
import java.util.UUID;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.AlreadyExistsException;
import org.apache.iceberg.exceptions.CommitStateUnknownException;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.view.BaseView;
import org.apache.iceberg.view.ViewCatalogTests;
import org.apache.iceberg.view.ViewMetadata;
import org.apache.iceberg.view.ViewMetadataParser;
import org.apache.iceberg.view.ViewOperations;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

public class TestJdbcViewCatalog extends ViewCatalogTests<JdbcCatalog> {

  private JdbcCatalog catalog;

  @TempDir private java.nio.file.Path tableDir;

  @BeforeEach
  public void before() {
    catalog = initCatalog(ImmutableMap.of());
  }

  private JdbcCatalog initCatalog(Map<String, String> additionalProperties) {
    Map<String, String> properties = Maps.newHashMap();
    properties.put(
        CatalogProperties.URI,
        "jdbc:sqlite:file::memory:?ic" + UUID.randomUUID().toString().replace("-", ""));
    properties.put(JdbcCatalog.PROPERTY_PREFIX + "username", "user");
    properties.put(JdbcCatalog.PROPERTY_PREFIX + "password", "password");
    properties.put(CatalogProperties.WAREHOUSE_LOCATION, tableDir.toAbsolutePath().toString());
    properties.put(JdbcUtil.SCHEMA_VERSION_PROPERTY, JdbcUtil.SchemaVersion.V1.name());
    properties.put(CatalogProperties.VIEW_DEFAULT_PREFIX + "key1", "catalog-default-key1");
    properties.put(CatalogProperties.VIEW_DEFAULT_PREFIX + "key2", "catalog-default-key2");
    properties.put(CatalogProperties.VIEW_DEFAULT_PREFIX + "key3", "catalog-default-key3");
    properties.put(CatalogProperties.VIEW_OVERRIDE_PREFIX + "key3", "catalog-override-key3");
    properties.put(CatalogProperties.VIEW_OVERRIDE_PREFIX + "key4", "catalog-override-key4");
    properties.putAll(additionalProperties);

    JdbcCatalog jdbcCatalog = new JdbcCatalog();
    jdbcCatalog.setConf(new Configuration());
    jdbcCatalog.initialize("testCatalog", properties);
    return jdbcCatalog;
  }

  @Override
  protected JdbcCatalog catalog() {
    return catalog;
  }

  @Override
  protected Catalog tableCatalog() {
    return catalog;
  }

  @Override
  protected boolean requiresNamespaceCreate() {
    return true;
  }

  @Override
  protected boolean supportsEmptyNamespace() {
    return true;
  }

  @Test
  public void testMetadataRefreshMaxRetries() {
    try (JdbcCatalog jdbcCatalog =
        initCatalog(ImmutableMap.of(JdbcUtil.METADATA_REFRESH_MAX_RETRIES_PROPERTY, "0"))) {
      TableIdentifier identifier = TableIdentifier.of("namespace1", "view");
      jdbcCatalog.createNamespace(identifier.namespace());
      jdbcCatalog
          .buildView(identifier)
          .withQuery("spark", "select * from tbl")
          .withSchema(SCHEMA)
          .withDefaultNamespace(identifier.namespace())
          .create();

      try (MockedStatic<ViewMetadataParser> mockedStatic =
          Mockito.mockStatic(ViewMetadataParser.class)) {
        mockedStatic
            .when(() -> ViewMetadataParser.read(any(FileIO.class), anyString()))
            .thenThrow(new UncheckedIOException(new IOException("Read timed out")));

        assertThatThrownBy(() -> jdbcCatalog.loadView(identifier))
            .isInstanceOf(UncheckedIOException.class)
            .hasMessageContaining("Read timed out");
        mockedStatic.verify(
            () -> ViewMetadataParser.read(any(FileIO.class), anyString()), times(1));
      }
    }
  }

  @Test
  public void testCommitExceptionWithoutMessage() {
    TableIdentifier identifier = TableIdentifier.of("namespace1", "view");
    BaseView view =
        (BaseView)
            catalog
                .buildView(identifier)
                .withQuery("spark", "select * from tbl")
                .withSchema(SCHEMA)
                .withDefaultNamespace(Namespace.of("namespace1"))
                .create();
    ViewOperations ops = view.operations();
    ViewMetadata metadataV1 = ops.current();

    view.updateProperties().set("k1", "v1").commit();
    ops.refresh();

    try (MockedStatic<JdbcUtil> mockedStatic = Mockito.mockStatic(JdbcUtil.class)) {
      mockedStatic
          .when(() -> JdbcUtil.loadView(any(), any(), any(), any()))
          .thenThrow(new SQLException());
      mockedStatic.when(() -> JdbcUtil.isConstraintViolation(any())).thenCallRealMethod();
      assertThatThrownBy(() -> ops.commit(ops.current(), metadataV1))
          .isInstanceOf(UncheckedSQLException.class)
          .hasMessageStartingWith("Unknown failure");
    }
  }

  @Test
  public void testCommitExceptionWithMessage() {
    TableIdentifier identifier = TableIdentifier.of("namespace1", "view");
    BaseView view =
        (BaseView)
            catalog
                .buildView(identifier)
                .withQuery("spark", "select * from tbl")
                .withSchema(SCHEMA)
                .withDefaultNamespace(Namespace.of("namespace1"))
                .create();
    ViewOperations ops = view.operations();
    ViewMetadata metadataV1 = ops.current();

    view.updateProperties().set("k1", "v1").commit();
    ops.refresh();

    try (MockedStatic<JdbcUtil> mockedStatic = Mockito.mockStatic(JdbcUtil.class)) {
      mockedStatic
          .when(() -> JdbcUtil.loadView(any(), any(), any(), any()))
          .thenThrow(new SQLException("constraint failed"));
      mockedStatic.when(() -> JdbcUtil.isConstraintViolation(any())).thenCallRealMethod();
      assertThatThrownBy(() -> ops.commit(ops.current(), metadataV1))
          .isInstanceOf(UncheckedSQLException.class)
          .hasMessageStartingWith("View already exists: " + identifier);
    }
  }

  @Test
  public void testCommitExceptionWithPostgresUniqueViolation() {
    TableIdentifier identifier = TableIdentifier.of("namespace1", "view");
    BaseView view =
        (BaseView)
            catalog
                .buildView(identifier)
                .withQuery("spark", "select * from tbl")
                .withSchema(SCHEMA)
                .withDefaultNamespace(Namespace.of("namespace1"))
                .create();
    ViewOperations ops = view.operations();
    ViewMetadata metadataV1 = ops.current();

    view.updateProperties().set("k1", "v1").commit();
    ops.refresh();

    try (MockedStatic<JdbcUtil> mockedStatic = Mockito.mockStatic(JdbcUtil.class)) {
      mockedStatic
          .when(() -> JdbcUtil.loadView(any(), any(), any(), any()))
          .thenThrow(new SQLException("unique violation", "23505"));
      mockedStatic.when(() -> JdbcUtil.isConstraintViolation(any())).thenCallRealMethod();
      assertThatThrownBy(() -> ops.commit(ops.current(), metadataV1))
          .isInstanceOf(UncheckedSQLException.class)
          .hasMessageStartingWith("View already exists: " + identifier);
    }
  }

  @Test
  public void testCreateViewConstraintExceptionWithMessage() {
    TableIdentifier existingIdent = TableIdentifier.of("namespace1", "existing_view");
    BaseView existing =
        (BaseView)
            catalog
                .buildView(existingIdent)
                .withQuery("spark", "select * from tbl")
                .withSchema(SCHEMA)
                .withDefaultNamespace(Namespace.of("namespace1"))
                .create();
    ViewMetadata metadata = existing.operations().current();

    TableIdentifier newIdent = TableIdentifier.of("namespace1", "new_view");
    ViewOperations ops = catalog.newViewOps(newIdent);

    try (MockedStatic<JdbcUtil> mockedStatic = Mockito.mockStatic(JdbcUtil.class)) {
      mockedStatic
          .when(() -> JdbcUtil.loadView(any(), any(), any(), any()))
          .thenReturn(Maps.newHashMap())
          .thenThrow(new SQLException("constraint failed"));
      mockedStatic.when(() -> JdbcUtil.isConstraintViolation(any())).thenCallRealMethod();
      assertThatThrownBy(() -> ops.commit(null, metadata))
          .isInstanceOf(AlreadyExistsException.class)
          .hasMessageStartingWith("View already exists: " + newIdent);
    }
  }

  @Test
  public void testCreateViewConstraintExceptionWithPostgresUniqueViolation() {
    TableIdentifier existingIdent = TableIdentifier.of("namespace1", "existing_view2");
    BaseView existing =
        (BaseView)
            catalog
                .buildView(existingIdent)
                .withQuery("spark", "select * from tbl")
                .withSchema(SCHEMA)
                .withDefaultNamespace(Namespace.of("namespace1"))
                .create();
    ViewMetadata metadata = existing.operations().current();

    TableIdentifier newIdent = TableIdentifier.of("namespace1", "new_view2");
    ViewOperations ops = catalog.newViewOps(newIdent);

    try (MockedStatic<JdbcUtil> mockedStatic = Mockito.mockStatic(JdbcUtil.class)) {
      mockedStatic
          .when(() -> JdbcUtil.loadView(any(), any(), any(), any()))
          .thenReturn(Maps.newHashMap())
          .thenThrow(new SQLException("unique violation", "23505"));
      mockedStatic.when(() -> JdbcUtil.isConstraintViolation(any())).thenCallRealMethod();
      assertThatThrownBy(() -> ops.commit(null, metadata))
          .isInstanceOf(AlreadyExistsException.class)
          .hasMessageStartingWith("View already exists: " + newIdent);
    }
  }

  @Test
  public void testCommitReadFailureWithRecoverableException() {
    TableIdentifier identifier = TableIdentifier.of("namespace1", "view_read_failure");
    BaseView view =
        (BaseView)
            catalog
                .buildView(identifier)
                .withQuery("spark", "select * from tbl")
                .withSchema(SCHEMA)
                .withDefaultNamespace(Namespace.of("namespace1"))
                .create();
    ViewOperations ops = view.operations();
    ViewMetadata metadataV1 = ops.current();

    view.updateProperties().set("k1", "v1").commit();
    ops.refresh();

    try (MockedStatic<JdbcUtil> mockedStatic = Mockito.mockStatic(JdbcUtil.class)) {
      mockedStatic
          .when(() -> JdbcUtil.loadView(any(), any(), any(), any()))
          .thenThrow(new SQLRecoverableException("read failed", "08S01"));
      mockedStatic.when(() -> JdbcUtil.isConstraintViolation(any())).thenCallRealMethod();

      assertThatThrownBy(() -> ops.commit(ops.current(), metadataV1))
          .isInstanceOf(UncheckedSQLException.class)
          .hasMessageStartingWith("Unknown failure")
          .hasCauseInstanceOf(SQLRecoverableException.class)
          .hasRootCauseMessage("read failed");
      mockedStatic.verify(
          () -> JdbcUtil.updateView(any(), anyString(), any(), anyString(), anyString()),
          Mockito.never());
    }
  }

  @Test
  public void testCommitWriteFailureWithRecoverableException() {
    TableIdentifier identifier = TableIdentifier.of("namespace1", "view_write_failure");
    BaseView view =
        (BaseView)
            catalog
                .buildView(identifier)
                .withQuery("spark", "select * from tbl")
                .withSchema(SCHEMA)
                .withDefaultNamespace(Namespace.of("namespace1"))
                .create();
    ViewOperations ops = view.operations();
    ViewMetadata metadataV1 = ops.current();

    view.updateProperties().set("k1", "v1").commit();
    ops.refresh();

    Map<String, String> viewEntry = Maps.newHashMap();
    viewEntry.put(JdbcTableOperations.METADATA_LOCATION_PROP, ops.current().metadataFileLocation());

    try (MockedStatic<JdbcUtil> mockedStatic = Mockito.mockStatic(JdbcUtil.class)) {
      mockedStatic.when(() -> JdbcUtil.loadView(any(), any(), any(), any())).thenReturn(viewEntry);
      mockedStatic
          .when(() -> JdbcUtil.updateView(any(), anyString(), any(), anyString(), anyString()))
          .thenThrow(new SQLRecoverableException("connection lost", "08S01"));
      mockedStatic.when(() -> JdbcUtil.isConstraintViolation(any())).thenCallRealMethod();

      assertThatThrownBy(() -> ops.commit(ops.current(), metadataV1))
          .isInstanceOf(CommitStateUnknownException.class)
          .hasMessageContaining("recoverable database connection error")
          .hasRootCauseMessage("connection lost");
    }
  }

  @Test
  public void dropViewShouldNotDropMetadataFileIfGcNotEnabled() {
    TableIdentifier identifier = TableIdentifier.of("namespace1", "view");
    BaseView view =
        (BaseView)
            catalog
                .buildView(identifier)
                .withQuery("spark", "select * from tbl")
                .withSchema(SCHEMA)
                .withDefaultNamespace(Namespace.of("namespace1"))
                .withProperty(TableProperties.GC_ENABLED, "false")
                .create();

    assertThat(catalog.viewExists(identifier)).isTrue();
    String metadataFileLocation = view.operations().current().metadataFileLocation();
    assertThat(metadataFileLocation).isNotNull();
    File currentMetadataLocation = new File(metadataFileLocation);

    catalog.dropView(identifier);
    assertThat(currentMetadataLocation).exists();
    assertThat(catalog.viewExists(identifier)).isFalse();
  }

  @Test
  public void dropViewShouldDropMetadataFileIfGcEnabled() {
    TableIdentifier identifier = TableIdentifier.of("namespace1", "view");
    BaseView view =
        (BaseView)
            catalog
                .buildView(identifier)
                .withQuery("spark", "select * from tbl")
                .withSchema(SCHEMA)
                .withDefaultNamespace(Namespace.of("namespace1"))
                .withProperty(TableProperties.GC_ENABLED, "true")
                .create();

    assertThat(catalog.viewExists(identifier)).isTrue();
    String metadataFileLocation = view.operations().current().metadataFileLocation();
    assertThat(metadataFileLocation).isNotNull();
    File currentMetadataLocation = new File(metadataFileLocation);

    catalog.dropView(identifier);
    assertThat(currentMetadataLocation).doesNotExist();
    assertThat(catalog.viewExists(identifier)).isFalse();
  }
}
