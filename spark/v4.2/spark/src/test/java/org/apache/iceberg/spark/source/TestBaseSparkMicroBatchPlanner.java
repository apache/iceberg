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

import static org.assertj.core.api.Assertions.assertThat;

import org.apache.spark.sql.connector.read.streaming.ReadLimit;
import org.junit.jupiter.api.Test;

public class TestBaseSparkMicroBatchPlanner {

  @Test
  public void testUnpackedLimitsWithFileOnlyLimit() {
    BaseSparkMicroBatchPlanner.UnpackedLimits limits =
        new BaseSparkMicroBatchPlanner.UnpackedLimits(ReadLimit.maxFiles(4));

    assertThat(limits.getMaxFiles()).isEqualTo(4L);
    assertThat(limits.getMaxRows()).isEqualTo(Long.MAX_VALUE);
  }

  @Test
  public void testUnpackedLimitsWithLongRowLimit() {
    long maxRows = 4_000_000_000L;
    BaseSparkMicroBatchPlanner.UnpackedLimits limits =
        new BaseSparkMicroBatchPlanner.UnpackedLimits(ReadLimit.maxRows(maxRows));

    assertThat(limits.getMaxRows()).isEqualTo(maxRows);
  }

  @Test
  public void testUnpackedLimitsWithCompositeLimit() {
    long maxRows = 4_000_000_000L;
    BaseSparkMicroBatchPlanner.UnpackedLimits limits =
        new BaseSparkMicroBatchPlanner.UnpackedLimits(
            ReadLimit.compositeLimit(
                new ReadLimit[] {ReadLimit.maxFiles(4), ReadLimit.maxRows(maxRows)}));

    assertThat(limits.getMaxFiles()).isEqualTo(4L);
    assertThat(limits.getMaxRows()).isEqualTo(maxRows);
  }
}
