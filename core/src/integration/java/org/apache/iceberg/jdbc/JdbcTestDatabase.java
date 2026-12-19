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

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.Map;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.LogMessageWaitStrategy;
import org.testcontainers.utility.DockerImageName;

/**
 * A database in a Docker container that the JDBC catalog integration tests run against.
 *
 * <p>Each database is started once, on first use, and shared by every test class that uses it.
 * Tests isolate themselves by dropping the catalog tables before they run. Testcontainers removes
 * the container when the JVM exits.
 */
abstract class JdbcTestDatabase {

  static final JdbcTestDatabase SQL_SERVER = new SqlServer();
  static final JdbcTestDatabase POSTGRESQL = new PostgreSql();

  private static final String DATABASE = "iceberg";

  private GenericContainer<?> container = null;

  protected abstract GenericContainer<?> newContainer();

  protected abstract int port();

  protected abstract String jdbcUrl(String host, int mappedPort);

  protected abstract String user();

  protected abstract String password();

  /** Runs once after the container has started, before any test connects. */
  protected void prepare() throws SQLException {}

  synchronized GenericContainer<?> container() {
    if (container == null) {
      GenericContainer<?> started = newContainer();
      started.start();
      this.container = started;
      try {
        prepare();
      } catch (SQLException e) {
        throw new UncheckedSQLException(e, "Failed to prepare database %s", getClass());
      }
    }

    return container;
  }

  String uri() {
    GenericContainer<?> running = container();
    return jdbcUrl(running.getHost(), running.getMappedPort(port()));
  }

  Map<String, String> connectionProperties() {
    return ImmutableMap.of(
        CatalogProperties.URI,
        uri(),
        JdbcCatalog.PROPERTY_PREFIX + "user",
        user(),
        JdbcCatalog.PROPERTY_PREFIX + "password",
        password());
  }

  Connection connect() throws SQLException {
    return DriverManager.getConnection(uri(), user(), password());
  }

  /** Drops the tables that the JDBC catalog creates, so that each test starts from nothing. */
  void dropCatalogTables() {
    try (Connection conn = connect();
        Statement statement = conn.createStatement()) {
      statement.executeUpdate("DROP TABLE IF EXISTS " + JdbcUtil.CATALOG_TABLE_VIEW_NAME);
      statement.executeUpdate("DROP TABLE IF EXISTS " + JdbcUtil.NAMESPACE_PROPERTIES_TABLE_NAME);
    } catch (SQLException e) {
      throw new UncheckedSQLException(e, "Failed to drop the catalog tables");
    }
  }

  boolean hasColumn(String table, String column) {
    try (Connection conn = connect();
        ResultSet columns = conn.getMetaData().getColumns(null, null, null, null)) {
      while (columns.next()) {
        if (table.equalsIgnoreCase(columns.getString("TABLE_NAME"))
            && column.equalsIgnoreCase(columns.getString("COLUMN_NAME"))) {
          return true;
        }
      }

      return false;
    } catch (SQLException e) {
      throw new UncheckedSQLException(e, "Failed to read the columns of %s", table);
    }
  }

  private static class SqlServer extends JdbcTestDatabase {
    private static final DockerImageName IMAGE =
        DockerImageName.parse("mcr.microsoft.com/mssql/server:2022-CU28-GDR1-ubuntu-22.04");
    private static final int PORT = 1433;
    private static final String PASSWORD = "Iceberg!Test1";

    @Override
    protected GenericContainer<?> newContainer() {
      // The image runs SQL Server Developer Edition, which asks for its license to be accepted
      return new GenericContainer<>(IMAGE)
          .withExposedPorts(PORT)
          .withEnv("ACCEPT_EULA", "Y")
          .withEnv("MSSQL_SA_PASSWORD", PASSWORD)
          .waitingFor(
              new LogMessageWaitStrategy()
                  .withRegEx(".*SQL Server is now ready for client connections.*\\s")
                  .withStartupTimeout(Duration.ofMinutes(3)));
    }

    @Override
    protected int port() {
      return PORT;
    }

    @Override
    protected String jdbcUrl(String host, int mappedPort) {
      return jdbcUrl(host, mappedPort, DATABASE);
    }

    private static String jdbcUrl(String host, int mappedPort, String database) {
      return String.format(
          "jdbc:sqlserver://%s:%d;databaseName=%s;encrypt=false", host, mappedPort, database);
    }

    @Override
    protected String user() {
      return "sa";
    }

    @Override
    protected String password() {
      return PASSWORD;
    }

    @Override
    protected void prepare() throws SQLException {
      GenericContainer<?> running = container();
      String masterUrl = jdbcUrl(running.getHost(), running.getMappedPort(PORT), "master");
      long deadline = System.currentTimeMillis() + Duration.ofMinutes(1).toMillis();
      while (true) {
        // the server may still be recovering its system databases after it logs that it is ready
        try (Connection conn = DriverManager.getConnection(masterUrl, user(), password());
            Statement statement = conn.createStatement()) {
          statement.executeUpdate("CREATE DATABASE " + DATABASE);
          return;
        } catch (SQLException e) {
          if (System.currentTimeMillis() > deadline) {
            throw e;
          }
        }

        try {
          Thread.sleep(1000);
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
          throw new SQLException("Interrupted while waiting for SQL Server", e);
        }
      }
    }
  }

  private static class PostgreSql extends JdbcTestDatabase {
    private static final DockerImageName IMAGE = DockerImageName.parse("postgres:16.16");
    private static final int PORT = 5432;
    private static final String PASSWORD = "password";

    @Override
    protected GenericContainer<?> newContainer() {
      return new GenericContainer<>(IMAGE)
          .withExposedPorts(PORT)
          .withEnv("POSTGRES_PASSWORD", PASSWORD)
          .withEnv("POSTGRES_DB", DATABASE)
          .waitingFor(
              new LogMessageWaitStrategy()
                  .withRegEx(".*database system is ready to accept connections.*\\s")
                  .withTimes(2)
                  .withStartupTimeout(Duration.ofMinutes(2)));
    }

    @Override
    protected int port() {
      return PORT;
    }

    @Override
    protected String jdbcUrl(String host, int mappedPort) {
      return String.format("jdbc:postgresql://%s:%d/%s", host, mappedPort, DATABASE);
    }

    @Override
    protected String user() {
      return "postgres";
    }

    @Override
    protected String password() {
      return PASSWORD;
    }
  }
}
