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
package org.apache.iceberg.data;

import static org.apache.iceberg.types.Types.NestedField.optional;
import static org.apache.iceberg.types.Types.NestedField.required;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.List;
import java.util.Map;
import java.util.function.Function;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileMetadata;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.deletes.DeleteCounter;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableList;
import org.apache.iceberg.types.TypeUtil;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;

/** The schema a delete filter reads when equality deletes use columns the query does not read. */
public class TestDeleteFilterProjection {
  private static final Schema SCHEMA =
      new Schema(
          required(1, "id", Types.IntegerType.get()),
          optional(
              2,
              "st",
              Types.StructType.of(
                  optional(3, "k", Types.IntegerType.get()),
                  optional(4, "s", Types.StringType.get()),
                  optional(
                      5,
                      "inner",
                      Types.StructType.of(
                          optional(6, "a", Types.IntegerType.get()),
                          optional(7, "b", Types.IntegerType.get()))))),
          optional(8, "data", Types.StringType.get()),
          optional(9, "tags", Types.ListType.ofOptional(10, Types.IntegerType.get())),
          optional(
              11,
              "points",
              Types.ListType.ofOptional(
                  12, Types.StructType.of(optional(13, "x", Types.IntegerType.get())))),
          optional(
              14,
              "props",
              Types.MapType.ofOptional(
                  15,
                  16,
                  Types.StringType.get(),
                  Types.StructType.of(optional(17, "v", Types.IntegerType.get())))));

  @Test
  public void testTopLevelFieldIsAppended() {
    Schema required = requiredSchema(SCHEMA.select("id"), 8);

    assertThat(required.asStruct()).isEqualTo(SCHEMA.select("id", "data").asStruct());
  }

  @Test
  public void testNestedFieldIsAddedWithItsParent() {
    Schema required = requiredSchema(SCHEMA.select("id"), 3);

    assertThat(required.asStruct()).isEqualTo(SCHEMA.select("id", "st.k").asStruct());
    assertThat(required.columns()).hasSize(2);
    assertThat(required.findField(3)).isEqualTo(SCHEMA.findField(3));
  }

  @Test
  public void testNestedFieldIsAppendedToProjectedParent() {
    Schema required = requiredSchema(SCHEMA.select("id", "st.s"), 3);

    // st.s keeps its position, st.k follows it
    assertThat(required.findType("st").asStructType().fields())
        .containsExactly(SCHEMA.findField(4), SCHEMA.findField(3));
    assertThat(required.columns()).hasSize(2);
  }

  @Test
  public void testDeeplyNestedFields() {
    Schema required = requiredSchema(SCHEMA.select("id", "st.inner.a"), 7, 3);

    Types.StructType st = required.findType("st").asStructType();
    assertThat(st.fields()).extracting(Types.NestedField::fieldId).containsExactly(5, 3);
    assertThat(st.field(5).type().asStructType().fields())
        .extracting(Types.NestedField::fieldId)
        .containsExactly(6, 7);
  }

  @Test
  public void testNestedFieldsOfOneParentShareIt() {
    Schema required = requiredSchema(SCHEMA.select("id"), 3, 4);

    assertThat(required.columns()).hasSize(2);
    assertThat(required.findType("st").asStructType().fields())
        .extracting(Types.NestedField::fieldId)
        .containsExactly(3, 4);
  }

  @Test
  public void testProjectedNestedFieldIsNotAddedTwice() {
    Schema required = requiredSchema(SCHEMA.select("id", "st"), 3);

    assertThat(required.asStruct()).isEqualTo(SCHEMA.select("id", "st").asStruct());
  }

  @Test
  public void testFieldNestedInListIsRejected() {
    assertThatThrownBy(() -> requiredSchema(SCHEMA.select("id"), 13))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("only struct parents are supported");
  }

  @Test
  public void testFieldNestedInMapIsRejected() {
    // a field of the map's value struct
    assertThatThrownBy(() -> requiredSchema(SCHEMA.select("id"), 17))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("only struct parents are supported");

    // the map's key
    assertThatThrownBy(() -> requiredSchema(SCHEMA.select("id"), 15))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("only struct parents are supported");
  }

  @Test
  public void testParentLookupOverload() {
    // the overload used by readers that look fields up in historic schemas as well
    Schema required =
        new TestDeleteFilter(
                ImmutableList.of(equalityDeletes(3)),
                SCHEMA::findField,
                SCHEMA_PARENTS::get,
                SCHEMA.select("id"))
            .requiredSchema();

    assertThat(required.asStruct()).isEqualTo(SCHEMA.select("id", "st.k").asStruct());
  }

  private static final Map<Integer, Integer> SCHEMA_PARENTS =
      TypeUtil.indexParents(SCHEMA.asStruct());

  private static Schema requiredSchema(Schema expectedSchema, int... equalityFieldIds) {
    return new TestDeleteFilter(
            ImmutableList.of(equalityDeletes(equalityFieldIds)), SCHEMA, expectedSchema)
        .requiredSchema();
  }

  private static DeleteFile equalityDeletes(int... equalityFieldIds) {
    return FileMetadata.deleteFileBuilder(PartitionSpec.unpartitioned())
        .ofEqualityDeletes(equalityFieldIds)
        .withPath("/path/to/eq-deletes.parquet")
        .withFileSizeInBytes(10)
        .withRecordCount(1)
        .build();
  }

  private static class TestDeleteFilter extends DeleteFilter<Record> {
    TestDeleteFilter(List<DeleteFile> deletes, Schema tableSchema, Schema expectedSchema) {
      super(
          "/path/to/data.parquet", deletes, tableSchema, expectedSchema, new DeleteCounter(), true);
    }

    TestDeleteFilter(
        List<DeleteFile> deletes,
        Function<Integer, Types.NestedField> fieldLookup,
        Function<Integer, Integer> parentLookup,
        Schema expectedSchema) {
      super(
          "/path/to/data.parquet",
          deletes,
          fieldLookup,
          parentLookup,
          expectedSchema,
          new DeleteCounter(),
          true);
    }

    @Override
    protected StructLike asStructLike(Record record) {
      return record;
    }

    @Override
    protected InputFile getInputFile(String location) {
      throw new UnsupportedOperationException("Not read in this test");
    }
  }
}
