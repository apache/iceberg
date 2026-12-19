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
package org.apache.iceberg.encryption;

import java.util.List;
import java.util.Map;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;

public class EncryptionTestHelpers {

  private EncryptionTestHelpers() {}

  public static EncryptionManager createEncryptionManager() {
    return createEncryptionManager(List.of());
  }

  public static EncryptionManager createEncryptionManager(List<EncryptedKey> keys) {
    Map<String, String> catalogProperties = Maps.newHashMap();
    catalogProperties.put(
        CatalogProperties.ENCRYPTION_KMS_IMPL, UnitestKMS.class.getCanonicalName());
    Map<String, String> tableProperties = Maps.newHashMap();
    tableProperties.put(TableProperties.ENCRYPTION_TABLE_KEY, UnitestKMS.MASTER_KEY_NAME1);

    return EncryptionUtil.createEncryptionManager(
        keys, tableProperties, EncryptionUtil.createKmsClient(catalogProperties));
  }

  /**
   * Creates an encryption manager for a table of the given format version.
   *
   * <p>Encrypted data, delete and manifest files are allowed in all format versions, but manifest
   * list encryption stores its keys in the table's {@code encryption-keys}, which requires v3. For
   * v1 and v2, the returned manager encrypts all files except manifest lists, like a custom {@link
   * EncryptionManager} would. Standard encryption cannot be enabled below v3, because {@code
   * encryption.key-id} is rejected for v1 and v2 tables.
   */
  public static EncryptionManager createEncryptionManager(int formatVersion) {
    EncryptionManager em = createEncryptionManager();
    return formatVersion >= 3 ? em : new PlaintextManifestListEncryptionManager(em);
  }

  public static String keyEncryptionKeyID(EncryptionManager em) {
    Preconditions.checkState(
        em instanceof StandardEncryptionManager,
        "Retrieving key encryption key requires a StandardEncryptionManager");
    return ((StandardEncryptionManager) em).keyEncryptionKeyID();
  }

  public static void shiftEncryptionManagerTime(EncryptionManager em, long shiftMillis) {
    Preconditions.checkState(
        em instanceof StandardEncryptionManager,
        "Shifting test clock requires a StandardEncryptionManager");
    ((StandardEncryptionManager) em).setTestTimeShift(shiftMillis);
  }

  /**
   * Delegates to a {@link StandardEncryptionManager} without being one, so that manifest lists are
   * not encrypted and no keys are added to the table metadata.
   */
  private static class PlaintextManifestListEncryptionManager implements EncryptionManager {
    private final EncryptionManager delegate;

    private PlaintextManifestListEncryptionManager(EncryptionManager delegate) {
      this.delegate = delegate;
    }

    @Override
    public InputFile decrypt(EncryptedInputFile encrypted) {
      return delegate.decrypt(encrypted);
    }

    @Override
    public Iterable<InputFile> decrypt(Iterable<EncryptedInputFile> encrypted) {
      return delegate.decrypt(encrypted);
    }

    @Override
    public EncryptedOutputFile encrypt(OutputFile rawOutput) {
      return delegate.encrypt(rawOutput);
    }

    @Override
    public Iterable<EncryptedOutputFile> encrypt(Iterable<OutputFile> rawOutput) {
      return delegate.encrypt(rawOutput);
    }
  }
}
