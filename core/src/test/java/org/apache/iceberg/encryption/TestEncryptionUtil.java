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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatNoException;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.lang.reflect.InvocationTargetException;
import java.util.Map;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;

public class TestEncryptionUtil {
  @Test
  public void testClassLoader()
      throws NoSuchMethodException, InvocationTargetException, IllegalAccessException {
    Map<String, String> arg =
        Map.of(CatalogProperties.ENCRYPTION_KMS_IMPL, UnitestKMS.class.getName());

    UnitTestCustomClassLoader customClassLoader = new UnitTestCustomClassLoader();

    Class<?> aClass = customClassLoader.findClass(EncryptionUtil.class.getName());

    // Load the UnitestKMS into the customClassLoader instead of looking it up
    // in its parent class loader
    customClassLoader.findClass(UnitestKMS.class.getName());

    Object kmsClientObj = aClass.getDeclaredMethod("createKmsClient", Map.class).invoke(null, arg);

    assertThat(kmsClientObj.getClass().getClassLoader())
        .isNotInstanceOf(Thread.currentThread().getContextClassLoader().getClass());

    assertThat(kmsClientObj.getClass().getClassLoader()).isSameAs(customClassLoader);
  }

  @Test
  public void testInvalidTypeAndImpl() {
    assertThatThrownBy(
            () ->
                EncryptionUtil.createKmsClient(
                    ImmutableMap.of(
                        CatalogProperties.ENCRYPTION_KMS_TYPE,
                        CatalogProperties.ENCRYPTION_KMS_TYPE_AWS,
                        CatalogProperties.ENCRYPTION_KMS_IMPL,
                        CatalogProperties.ENCRYPTION_KMS_IMPL_AWS)))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage(
            "Cannot set both KMS type (aws) and KMS impl (org.apache.iceberg.aws.AwsKeyManagementClient)");
  }

  @Test
  void validateKeyIdUnchangedRejectsRemovedKeyId() {
    TableMetadata base = tableMetadata(Map.of(TableProperties.ENCRYPTION_TABLE_KEY, "keyA"));
    TableMetadata metadata = base.replaceProperties(Map.of());

    assertThatThrownBy(() -> EncryptionUtil.validateKeyIdUnchanged(base, metadata))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Cannot remove key ID from an encrypted table");
  }

  @Test
  void validateKeyIdUnchangedRejectsAddedKeyId() {
    TableMetadata base = tableMetadata(Map.of());
    TableMetadata metadata =
        base.replaceProperties(Map.of(TableProperties.ENCRYPTION_TABLE_KEY, "keyA"));

    assertThatThrownBy(() -> EncryptionUtil.validateKeyIdUnchanged(base, metadata))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Cannot add key ID to an existing table");
  }

  @Test
  void validateKeyIdUnchangedRejectsChangedKeyId() {
    TableMetadata base = tableMetadata(Map.of(TableProperties.ENCRYPTION_TABLE_KEY, "keyA"));
    TableMetadata metadata =
        base.replaceProperties(Map.of(TableProperties.ENCRYPTION_TABLE_KEY, "keyB"));

    assertThatThrownBy(() -> EncryptionUtil.validateKeyIdUnchanged(base, metadata))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Cannot modify key ID of an encrypted table");
  }

  @Test
  void validateKeyIdUnchangedAcceptsNewTable() {
    TableMetadata metadata = tableMetadata(Map.of(TableProperties.ENCRYPTION_TABLE_KEY, "keyA"));

    assertThatNoException().isThrownBy(() -> EncryptionUtil.validateKeyIdUnchanged(null, metadata));
  }

  @Test
  void validateKeyIdUnchangedAcceptsSameKeyId() {
    TableMetadata base = tableMetadata(Map.of(TableProperties.ENCRYPTION_TABLE_KEY, "keyA"));
    TableMetadata metadata =
        base.replaceProperties(Map.of(TableProperties.ENCRYPTION_TABLE_KEY, "keyA", "k", "v"));

    assertThatNoException().isThrownBy(() -> EncryptionUtil.validateKeyIdUnchanged(base, metadata));
  }

  private static TableMetadata tableMetadata(Map<String, String> properties) {
    Map<String, String> withFormatVersion = Maps.newHashMap(properties);
    withFormatVersion.put(TableProperties.FORMAT_VERSION, "3");
    return TableMetadata.newTableMetadata(
        new Schema(Types.NestedField.required(1, "id", Types.LongType.get())),
        PartitionSpec.unpartitioned(),
        SortOrder.unsorted(),
        "file:/tmp/table",
        withFormatVersion);
  }

  static class UnitTestCustomClassLoader extends ClassLoader {

    @Override
    public String getName() {
      return "UnitTestCustomClassLoader";
    }

    @Override
    public Class<?> findClass(String name) {
      byte[] classData = loadClassData(name);
      return defineClass(name, classData, 0, classData.length);
    }

    private byte[] loadClassData(String fileName) {
      try (InputStream inputStream =
              getClass()
                  .getClassLoader()
                  .getResourceAsStream(fileName.replace('.', File.separatorChar) + ".class");
          ByteArrayOutputStream byteStream = new ByteArrayOutputStream()) {
        int nextValue;

        while ((nextValue = inputStream.read()) != -1) {
          byteStream.write(nextValue);
        }

        return byteStream.toByteArray();
      } catch (IOException e) {
        throw new RuntimeException(e);
      }
    }
  }
}
