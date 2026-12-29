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
package org.apache.iceberg.rest;

import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Consumer;
import java.util.function.Supplier;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.LocationProviders;
import org.apache.iceberg.MetadataUpdate;
import org.apache.iceberg.SnapshotRef;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableOperations;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.UpdateRequirement;
import org.apache.iceberg.UpdateRequirements;
import org.apache.iceberg.encryption.EncryptedKey;
import org.apache.iceberg.encryption.EncryptingFileIO;
import org.apache.iceberg.encryption.EncryptionManager;
import org.apache.iceberg.encryption.EncryptionUtil;
import org.apache.iceberg.encryption.KeyManagementClient;
import org.apache.iceberg.encryption.PlaintextEncryptionManager;
import org.apache.iceberg.exceptions.CommitStateUnknownException;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.LocationProvider;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableList;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.rest.RESTCatalogProperties.SnapshotMode;
import org.apache.iceberg.rest.requests.UpdateTableRequest;
import org.apache.iceberg.rest.responses.ErrorResponse;
import org.apache.iceberg.rest.responses.LoadTableResponse;
import org.apache.iceberg.util.LocationUtil;
import org.apache.iceberg.util.PropertyUtil;

class RESTTableOperations implements TableOperations {
  private static final String METADATA_FOLDER_NAME = "metadata";

  enum UpdateType {
    CREATE,
    REPLACE,
    SIMPLE
  }

  private final RESTClient client;
  private final String path;
  private final Supplier<Map<String, String>> readHeaders;
  private final Supplier<Map<String, String>> mutationHeaders;
  private final FileIO io;
  private final KeyManagementClient keyManagementClient;
  private final List<MetadataUpdate> createChanges;
  private final TableMetadata replaceBase;
  private final Set<Endpoint> endpoints;
  private final Map<String, String> readQueryParams;
  private UpdateType updateType;
  private TableMetadata current;

  private EncryptionManager encryptionManager;
  private EncryptingFileIO encryptingFileIO;
  private String tableKeyId;
  private int encryptionDekLength;

  private List<EncryptedKey> encryptedKeys = List.of();

  RESTTableOperations(
      RESTClient client,
      String path,
      Supplier<Map<String, String>> headers,
      FileIO io,
      KeyManagementClient keyManagementClient,
      TableMetadata current,
      Set<Endpoint> endpoints) {
    this(
        client,
        path,
        headers,
        headers,
        io,
        keyManagementClient,
        UpdateType.SIMPLE,
        Lists.newArrayList(),
        current,
        endpoints,
        Map.of());
  }

  RESTTableOperations(
      RESTClient client,
      String path,
      Supplier<Map<String, String>> headers,
      FileIO io,
      KeyManagementClient keyManagementClient,
      UpdateType updateType,
      List<MetadataUpdate> createChanges,
      TableMetadata current,
      Set<Endpoint> endpoints) {
    this(
        client,
        path,
        headers,
        headers,
        io,
        keyManagementClient,
        updateType,
        createChanges,
        current,
        endpoints,
        Map.of());
  }

  RESTTableOperations(
      RESTClient client,
      String path,
      Supplier<Map<String, String>> readHeaders,
      Supplier<Map<String, String>> mutationHeaders,
      FileIO io,
      KeyManagementClient keyManagementClient,
      TableMetadata current,
      Set<Endpoint> endpoints,
      Map<String, String> readQueryParams) {
    this(
        client,
        path,
        readHeaders,
        mutationHeaders,
        io,
        keyManagementClient,
        UpdateType.SIMPLE,
        Lists.newArrayList(),
        current,
        endpoints,
        readQueryParams);
  }

  RESTTableOperations(
      RESTClient client,
      String path,
      Supplier<Map<String, String>> readHeaders,
      Supplier<Map<String, String>> mutationHeaders,
      FileIO io,
      KeyManagementClient keyManagementClient,
      UpdateType updateType,
      List<MetadataUpdate> createChanges,
      TableMetadata current,
      Set<Endpoint> endpoints,
      Map<String, String> readQueryParams) {
    this.client = client;
    this.path = path;
    this.readHeaders = readHeaders;
    this.mutationHeaders = mutationHeaders;
    this.io = io;
    this.keyManagementClient = keyManagementClient;
    this.updateType = updateType;
    this.createChanges = createChanges;
    this.replaceBase = current;
    if (updateType == UpdateType.CREATE) {
      this.current = null;
    } else {
      this.current = current;
    }
    this.endpoints = endpoints;
    this.readQueryParams = readQueryParams;

    // CREATE operations need encryption configured before current metadata is available.
    encryptionPropsFromMetadata(current);

    // Set up encryption here rather than on first use, so a missing KMS client or invalid
    // encryption settings fail before the table is used.
    if (tableKeyId != null) {
      this.encryptionManager = newEncryptionManager();
      this.encryptingFileIO = EncryptingFileIO.combine(io, encryptionManager);
    }
  }

  @Override
  public TableMetadata current() {
    return current;
  }

  @Override
  public TableMetadata refresh() {
    Endpoint.check(endpoints, Endpoint.V1_LOAD_TABLE);
    return updateCurrentMetadata(
        client.get(
            path,
            readQueryParams,
            LoadTableResponse.class,
            readHeaders,
            ErrorHandlers.tableErrorHandler()),
        true);
  }

  @Override
  public void commit(TableMetadata base, TableMetadata metadata) {
    Endpoint.check(endpoints, Endpoint.V1_UPDATE_TABLE);
    Consumer<ErrorResponse> errorHandler;
    List<UpdateRequirement> requirements;
    List<MetadataUpdate> updates;
    switch (updateType) {
      case CREATE:
        Preconditions.checkState(
            base == null, "Invalid base metadata for create transaction, expected null: %s", base);
        updates =
            ImmutableList.<MetadataUpdate>builder()
                .addAll(createChanges)
                .addAll(metadata.changes())
                .build();
        requirements = UpdateRequirements.forCreateTable(updates);
        errorHandler = ErrorHandlers.createTableErrorHandler();
        break;

      case REPLACE:
        Preconditions.checkState(base != null, "Invalid base metadata: null");
        updates =
            ImmutableList.<MetadataUpdate>builder()
                .addAll(createChanges)
                .addAll(metadata.changes())
                .build();
        // use the original replace base metadata because the transaction will refresh
        requirements = UpdateRequirements.forReplaceTable(replaceBase, updates);
        errorHandler = ErrorHandlers.tableCommitHandler();
        break;

      case SIMPLE:
        Preconditions.checkState(base != null, "Invalid base metadata: null");
        updates = metadata.changes();
        requirements = UpdateRequirements.forUpdateTable(base, updates);
        errorHandler = ErrorHandlers.tableCommitHandler();
        break;

      default:
        throw new UnsupportedOperationException(
            String.format("Update type %s is not supported", updateType));
    }

    if (base != null) {
      boolean encryptionKeyRemoved =
          base.properties().containsKey(TableProperties.ENCRYPTION_TABLE_KEY)
              && !metadata.properties().containsKey(TableProperties.ENCRYPTION_TABLE_KEY);
      Preconditions.checkArgument(
          !encryptionKeyRemoved, "Cannot remove key ID from an encrypted table");

      boolean encryptionKeyAdded =
          !base.properties().containsKey(TableProperties.ENCRYPTION_TABLE_KEY)
              && metadata.properties().containsKey(TableProperties.ENCRYPTION_TABLE_KEY);
      Preconditions.checkArgument(!encryptionKeyAdded, "Cannot add key ID to an existing table");

      boolean encryptionKeyUnchanged =
          Objects.equals(
              base.properties().get(TableProperties.ENCRYPTION_TABLE_KEY),
              metadata.properties().get(TableProperties.ENCRYPTION_TABLE_KEY));
      Preconditions.checkArgument(
          encryptionKeyUnchanged, "Cannot modify key ID of an encrypted table");
    } else {
      // a create transaction writes its files with tableKeyId, read from the staged table
      Preconditions.checkArgument(
          Objects.equals(
              tableKeyId, metadata.properties().get(TableProperties.ENCRYPTION_TABLE_KEY)),
          "Cannot change key ID in a create transaction");
    }

    UpdateTableRequest request = new UpdateTableRequest(requirements, updates);

    // the error handler will throw necessary exceptions like CommitFailedException and
    // UnknownCommitStateException
    // TODO: ensure that the HTTP client lib passes HTTP client errors to the error handler
    LoadTableResponse response;
    try {
      response = client.post(path, request, LoadTableResponse.class, mutationHeaders, errorHandler);
    } catch (CommitStateUnknownException e) {
      // Lightweight reconciliation for snapshot-add-only updates on transient unknown commit state
      if (updateType == UpdateType.SIMPLE && reconcileOnSimpleUpdate(updates, e)) {
        return;
      }

      throw e;
    }

    // all future commits should be simple commits
    this.updateType = UpdateType.SIMPLE;

    updateCurrentMetadata(response, false);
  }

  /**
   * Attempt best-effort reconciliation for SIMPLE updates that only add a snapshot.
   *
   * <p>Returns true if the expected snapshot is observed in the refreshed table state. Returns
   * false if the expected snapshot cannot be determined, is not present after refresh, or if the
   * refresh fails. In case of refresh failure, the failure is recorded as suppressed on the
   * provided {@code original} exception to aid diagnostics.
   */
  private boolean reconcileOnSimpleUpdate(
      List<MetadataUpdate> updates, CommitStateUnknownException original) {
    Long expectedSnapshotId = expectedSnapshotIdIfSnapshotAddOnly(updates);
    if (expectedSnapshotId == null) {
      return false;
    }

    try {
      TableMetadata refreshed = refresh();
      return refreshed != null && refreshed.snapshot(expectedSnapshotId) != null;
    } catch (RuntimeException reconEx) {
      original.addSuppressed(reconEx);
      return false;
    }
  }

  // TODO: Integrate and test encryption with REST scan planning, see
  // https://github.com/apache/iceberg/issues/19198
  @Override
  public FileIO io() {
    if (tableKeyId == null) {
      return io;
    }

    if (encryptingFileIO == null) {
      encryptingFileIO = EncryptingFileIO.combine(io, encryption());
    }

    return encryptingFileIO;
  }

  /** Returns the FileIO this was created with; {@link #io()} wraps it for encrypted tables. */
  FileIO underlyingIO() {
    return io;
  }

  @Override
  public EncryptionManager encryption() {
    if (encryptionManager != null) {
      return encryptionManager;
    }

    if (tableKeyId != null) {
      encryptionManager = newEncryptionManager();
    } else {
      return PlaintextEncryptionManager.instance();
    }

    return encryptionManager;
  }

  private EncryptionManager newEncryptionManager() {
    Preconditions.checkArgument(
        keyManagementClient != null,
        "Cannot create encryption manager without a key management client. Consider setting the '%s' or '%s' catalog property",
        CatalogProperties.ENCRYPTION_KMS_TYPE,
        CatalogProperties.ENCRYPTION_KMS_IMPL);

    Map<String, String> encryptionProperties =
        ImmutableMap.of(
            TableProperties.ENCRYPTION_TABLE_KEY,
            tableKeyId,
            TableProperties.ENCRYPTION_DEK_LENGTH,
            String.valueOf(encryptionDekLength));

    return EncryptionUtil.createEncryptionManager(
        encryptedKeys, encryptionProperties, keyManagementClient);
  }

  private static Long expectedSnapshotIdIfSnapshotAddOnly(List<MetadataUpdate> updates) {
    Long addedSnapshotId = null;
    Long mainRefSnapshotId = null;

    for (MetadataUpdate update : updates) {
      if (update instanceof MetadataUpdate.AddSnapshot) {
        if (addedSnapshotId != null) {
          return null; // multiple snapshot adds -> not safe
        }
        addedSnapshotId = ((MetadataUpdate.AddSnapshot) update).snapshot().snapshotId();
      } else if (update instanceof MetadataUpdate.SetSnapshotRef) {
        MetadataUpdate.SetSnapshotRef setRef = (MetadataUpdate.SetSnapshotRef) update;
        if (!SnapshotRef.MAIN_BRANCH.equals(setRef.name())) {
          return null; // only allow main ref update
        }
        mainRefSnapshotId = setRef.snapshotId();
      } else {
        // any other update type makes this not a pure snapshot-add
        return null;
      }
    }

    if (addedSnapshotId == null) {
      return null;
    }

    if (mainRefSnapshotId != null && !addedSnapshotId.equals(mainRefSnapshotId)) {
      // Only handle "append to main" here. In this request, main is being set to a snapshot ID
      // that is different from the snapshot we just added (e.g., rollback or move main elsewhere).
      // In that case, finding the added snapshot in history doesn't tell us whether main moved to
      // it, so skip reconciliation.
      return null;
    }

    return addedSnapshotId;
  }

  private void encryptionPropsFromMetadata(TableMetadata metadata) {
    if (metadata == null || metadata.properties() == null) {
      return;
    }

    // Refresh encryption-related properties and keys on new/refreshed metadata
    Map<String, String> tableProperties = metadata.properties();
    tableKeyId = tableProperties.get(TableProperties.ENCRYPTION_TABLE_KEY);

    if (tableKeyId != null) {
      encryptionDekLength =
          PropertyUtil.propertyAsInt(
              tableProperties,
              TableProperties.ENCRYPTION_DEK_LENGTH,
              TableProperties.ENCRYPTION_DEK_LENGTH_DEFAULT);

      // Open transactions may still need keys that are not in committed metadata. After an
      // earlier refresh discarded the manager, those keys are only in encryptedKeys.
      Iterable<EncryptedKey> knownKeys =
          encryptionManager != null
              ? EncryptionUtil.encryptionKeys(encryptionManager).values()
              : encryptedKeys;
      Map<String, EncryptedKey> keysById = Maps.newLinkedHashMap();
      metadata.encryptionKeys().forEach(key -> keysById.put(key.keyId(), key));
      knownKeys.forEach(key -> keysById.putIfAbsent(key.keyId(), key));
      encryptedKeys = List.copyOf(keysById.values());
    }

    // Force re-creation of encryption manager with updated keys
    encryptingFileIO = null;
    encryptionManager = null;
  }

  private TableMetadata updateCurrentMetadata(
      LoadTableResponse response, boolean attachSnapshotsSupplier) {
    // LoadTableResponse is used to deserialize the response, but config is not allowed by the REST
    // spec so it can be
    // safely ignored. there is no requirement to update config on refresh or commit.
    if (current == null
        || !Objects.equals(current.metadataFileLocation(), response.metadataLocation())) {
      TableMetadata newMetadata = checkUUID(current, response.tableMetadata());
      this.current =
          attachSnapshotsSupplier
              ? withSnapshotsSupplier(
                  response, client, path, readQueryParams, readHeaders, endpoints)
              : newMetadata;
      encryptionPropsFromMetadata(current);
    }

    return current;
  }

  static Map<String, String> snapshotModeToParam(SnapshotMode mode) {
    return ImmutableMap.of(
        RESTCatalogProperties.SNAPSHOTS_QUERY_PARAMETER, mode.name().toLowerCase(Locale.ROOT));
  }

  static TableMetadata withSnapshotsSupplier(
      LoadTableResponse response,
      RESTClient client,
      String path,
      Map<String, String> readQueryParams,
      Supplier<Map<String, String>> readHeaders,
      Set<Endpoint> endpoints) {
    if (!isRefsSnapshotMode(readQueryParams)) {
      return response.tableMetadata();
    }

    Map<String, String> allSnapshotsParams =
        RESTUtil.merge(readQueryParams, snapshotModeToParam(SnapshotMode.ALL));
    return TableMetadata.buildFrom(response.tableMetadata())
        .withMetadataLocation(response.metadataLocation())
        .setPreviousFileLocation(null)
        .setSnapshotsSupplier(
            () -> {
              Endpoint.check(endpoints, Endpoint.V1_LOAD_TABLE);
              return client
                  .get(
                      path,
                      allSnapshotsParams,
                      LoadTableResponse.class,
                      readHeaders,
                      ErrorHandlers.tableErrorHandler())
                  .tableMetadata()
                  .snapshots();
            })
        .discardChanges()
        .build();
  }

  private static boolean isRefsSnapshotMode(Map<String, String> queryParams) {
    return queryParams != null
        && SnapshotMode.REFS
            .name()
            .equalsIgnoreCase(queryParams.get(RESTCatalogProperties.SNAPSHOTS_QUERY_PARAMETER));
  }

  private static TableMetadata checkUUID(TableMetadata currentMetadata, TableMetadata newMetadata) {
    String newUUID = newMetadata.uuid();
    if (currentMetadata != null && currentMetadata.uuid() != null && newUUID != null) {
      Preconditions.checkState(
          newUUID.equals(currentMetadata.uuid()),
          "Table UUID does not match: current=%s != refreshed=%s",
          currentMetadata.uuid(),
          newUUID);
    }

    return newMetadata;
  }

  private static String metadataFileLocation(TableMetadata metadata, String filename) {
    String metadataLocation = metadata.properties().get(TableProperties.WRITE_METADATA_LOCATION);

    if (metadataLocation != null) {
      return String.format("%s/%s", LocationUtil.stripTrailingSlash(metadataLocation), filename);
    } else {
      return String.format("%s/%s/%s", metadata.location(), METADATA_FOLDER_NAME, filename);
    }
  }

  @Override
  public String metadataFileLocation(String filename) {
    return metadataFileLocation(current(), filename);
  }

  @Override
  public LocationProvider locationProvider() {
    return LocationProviders.locationsFor(current().location(), current().properties());
  }

  @Override
  public TableOperations temp(TableMetadata uncommittedMetadata) {
    return new TableOperations() {
      @Override
      public TableMetadata current() {
        return uncommittedMetadata;
      }

      @Override
      public TableMetadata refresh() {
        throw new UnsupportedOperationException(
            "Cannot call refresh on temporary table operations");
      }

      @Override
      public void commit(TableMetadata base, TableMetadata metadata) {
        throw new UnsupportedOperationException("Cannot call commit on temporary table operations");
      }

      @Override
      public String metadataFileLocation(String fileName) {
        return RESTTableOperations.metadataFileLocation(uncommittedMetadata, fileName);
      }

      @Override
      public LocationProvider locationProvider() {
        return LocationProviders.locationsFor(
            uncommittedMetadata.location(), uncommittedMetadata.properties());
      }

      @Override
      public FileIO io() {
        return RESTTableOperations.this.io();
      }

      @Override
      public EncryptionManager encryption() {
        return RESTTableOperations.this.encryption();
      }

      @Override
      public long newSnapshotId() {
        return RESTTableOperations.this.newSnapshotId();
      }
    };
  }
}
