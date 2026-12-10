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
package org.apache.iceberg;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.List;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;

public class TestFormatVersions extends TestBase {
  protected static List<Object> parameters() {
    return TestHelpers.ALL_VERSIONS.stream()
        // skip the latest supported format version
        .filter(version -> version < TestHelpers.MAX_FORMAT_VERSION)
        .collect(Collectors.toList());
  }

  @Test
  public void testDefaultFormatVersion() {
    assertThat(table.ops().current().formatVersion()).isEqualTo(formatVersion);
  }

  @Test
  public void testFormatVersionUpgrade() {
    TableOperations ops = table.ops();
    int newFormatVersion = formatVersion + 1;

    TableMetadata newTableMetadata = ops.current().upgradeToFormatVersion(newFormatVersion);

    assertThat(
            newTableMetadata.changes().stream()
                .filter(MetadataUpdate.UpgradeFormatVersion.class::isInstance)
                .map(MetadataUpdate.UpgradeFormatVersion.class::cast)
                .map(MetadataUpdate.UpgradeFormatVersion::formatVersion))
        .containsExactly(newFormatVersion);

    ops.commit(ops.current(), newTableMetadata);

    assertThat(ops.current().formatVersion()).isEqualTo(newFormatVersion);
  }

  @Test
  public void testFormatVersionUpgradeToLatest() {
    TableOperations ops = table.ops();

    TableMetadata newTableMetadata =
        ops.current().upgradeToFormatVersion(TableMetadata.SUPPORTED_TABLE_FORMAT_VERSION);

    assertThat(
            newTableMetadata.changes().stream()
                .filter(MetadataUpdate.UpgradeFormatVersion.class::isInstance)
                .map(MetadataUpdate.UpgradeFormatVersion.class::cast)
                .map(MetadataUpdate.UpgradeFormatVersion::formatVersion))
        .isEqualTo(List.of(TableMetadata.SUPPORTED_TABLE_FORMAT_VERSION));

    ops.commit(ops.current(), newTableMetadata);

    assertThat(ops.current().formatVersion())
        .isEqualTo(TableMetadata.SUPPORTED_TABLE_FORMAT_VERSION);
  }

  @Test
  public void testFormatVersionDowngrade() {
    TableOperations ops = table.ops();
    int newFormatVersion = formatVersion + 1;
    ops.commit(ops.current(), ops.current().upgradeToFormatVersion(newFormatVersion));

    assertThat(ops.current().formatVersion()).isEqualTo(newFormatVersion);

    assertThatThrownBy(() -> ops.current().upgradeToFormatVersion(formatVersion))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Cannot downgrade v%d table to v%d", newFormatVersion, formatVersion);

    assertThat(ops.current().formatVersion()).isEqualTo(newFormatVersion);
  }

  @Test
  public void testFormatVersionUpgradeNotSupported() {
    TableOperations ops = table.ops();
    TableMetadata base = ops.current();
    int unsupportedFormatVersion = TableMetadata.SUPPORTED_TABLE_FORMAT_VERSION + 1;

    assertThatThrownBy(
            () -> ops.commit(base, base.upgradeToFormatVersion(unsupportedFormatVersion)))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage(
            "Cannot upgrade table to unsupported format version: v%d (supported: v%d)",
            unsupportedFormatVersion, TableMetadata.SUPPORTED_TABLE_FORMAT_VERSION);

    assertThat(ops.current().formatVersion()).isEqualTo(formatVersion);
  }
}
