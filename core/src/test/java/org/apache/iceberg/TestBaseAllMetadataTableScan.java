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

import org.junit.jupiter.api.Test;

public class TestBaseAllMetadataTableScan {

  @Test
  public void testSelectByFirstRowId() {
    ManifestFile none = manifest(null);
    ManifestFile low = manifest(1L);
    ManifestFile high = manifest(3L);

    // a copy that has a first row ID wins over one that does not, in either order
    assertThat(BaseAllMetadataTableScan.selectByFirstRowId(none, low)).isSameAs(low);
    assertThat(BaseAllMetadataTableScan.selectByFirstRowId(low, none)).isSameAs(low);

    // among copies that have one, the smallest wins in either order
    assertThat(BaseAllMetadataTableScan.selectByFirstRowId(low, high)).isSameAs(low);
    assertThat(BaseAllMetadataTableScan.selectByFirstRowId(high, low)).isSameAs(low);

    // none have one
    assertThat(BaseAllMetadataTableScan.selectByFirstRowId(none, none)).isSameAs(none);
  }

  private static ManifestFile manifest(Long firstRowId) {
    return new GenericManifestFile(
        "/path/to/manifest.avro",
        10L,
        0,
        ManifestContent.DATA,
        1L,
        1L,
        1L,
        null,
        null,
        1,
        1L,
        0,
        0L,
        0,
        0L,
        firstRowId);
  }
}
