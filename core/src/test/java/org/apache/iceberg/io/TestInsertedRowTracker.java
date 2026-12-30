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
package org.apache.iceberg.io;

import static org.apache.iceberg.types.Types.NestedField.required;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.apache.iceberg.io.BaseTaskWriter.InsertedRowTracker;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;

public class TestInsertedRowTracker {
  private static final Types.NestedField ID = required(3, "id", Types.IntegerType.get());
  private static final Types.NestedField DATA = required(4, "data", Types.StringType.get());

  private final InsertedRowTracker tracker = InsertedRowTracker.create(Types.StructType.of(ID));

  @Test
  public void testAcceptsItsOwnKeyType() {
    assertThat(tracker.keyType()).isEqualTo(Types.StructType.of(ID));
    assertThat(tracker.acceptsKeyType(Types.StructType.of(ID))).isTrue();
  }

  @Test
  public void testAcceptsKeyTypeWithOtherNameDocAndDefault() {
    Types.NestedField renamed =
        Types.NestedField.from(ID).withName("renamed").withDoc("doc").withWriteDefault(7).build();

    assertThat(tracker.acceptsKeyType(Types.StructType.of(renamed))).isTrue();
  }

  @Test
  public void testRejectsKeyTypeWithOtherFieldId() {
    Types.NestedField otherId = Types.NestedField.from(ID).withId(ID.fieldId() + 100).build();

    assertThat(tracker.acceptsKeyType(Types.StructType.of(otherId))).isFalse();
  }

  @Test
  public void testAcceptsKeyTypeWithOtherOptionality() {
    Types.NestedField optionalId = Types.NestedField.from(ID).isOptional(true).build();

    assertThat(tracker.acceptsKeyType(Types.StructType.of(optionalId))).isTrue();
  }

  @Test
  public void testRejectsPromotedKeyType() {
    Types.NestedField longId = Types.NestedField.from(ID).ofType(Types.LongType.get()).build();

    assertThat(tracker.acceptsKeyType(Types.StructType.of(longId))).isFalse();
  }

  @Test
  public void testRejectsKeyTypeWithOtherFieldCount() {
    assertThat(tracker.acceptsKeyType(Types.StructType.of(ID, DATA))).isFalse();
  }

  @Test
  public void testCreateRejectsNullKeyType() {
    assertThatThrownBy(() -> InsertedRowTracker.create(null))
        .isInstanceOf(NullPointerException.class)
        .hasMessage("Inserted-row tracker key type cannot be null");
  }
}
