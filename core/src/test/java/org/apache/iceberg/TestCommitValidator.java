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

import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.util.PartitionSet;
import org.junit.jupiter.api.Test;

class TestCommitValidator {

  @Test
  void conflictDetectionFilterAndPartitionSetAreMutuallyExclusive() {
    PartitionSet partitions =
        PartitionSet.create(ImmutableMap.of(0, PartitionSpec.unpartitioned()));

    assertThatThrownBy(
            () ->
                CommitValidator.newValidator()
                    .conflictDetectionFilter(Expressions.alwaysTrue())
                    .conflictDetectionPartitions(partitions))
        .isInstanceOf(IllegalStateException.class)
        .hasMessage("Conflict detection filter and partition set are mutually exclusive");

    assertThatThrownBy(
            () ->
                CommitValidator.newValidator()
                    .conflictDetectionPartitions(partitions)
                    .conflictDetectionFilter(Expressions.alwaysTrue()))
        .isInstanceOf(IllegalStateException.class)
        .hasMessage("Conflict detection filter and partition set are mutually exclusive");
  }

  @Test
  void setParentRejectsNullBase() {
    assertThatThrownBy(() -> CommitValidator.newValidator().setParent(null, null))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Invalid table metadata to validate: null");
  }

  @Test
  void validationFailsWhenSetParentNotCalled() {
    assertThatThrownBy(() -> CommitValidator.newValidator().assertNoAddedDataFiles())
        .isInstanceOf(IllegalStateException.class)
        .hasMessage("Invalid table metadata to validate: null");
  }
}
