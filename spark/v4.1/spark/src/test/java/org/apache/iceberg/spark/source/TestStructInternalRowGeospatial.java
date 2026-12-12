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

import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.Map;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.spark.SparkSchemaUtil;
import org.apache.iceberg.types.Types;
import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.catalyst.util.ArrayData;
import org.apache.spark.sql.catalyst.util.MapData;
import org.apache.spark.sql.catalyst.util.STUtils;
import org.apache.spark.sql.types.DataType;
import org.apache.spark.unsafe.types.GeographyVal;
import org.apache.spark.unsafe.types.GeometryVal;
import org.junit.jupiter.api.Test;

class TestStructInternalRowGeospatial {

  // POINT(30 10) and LINESTRING(30 10, 10 30, 40 40) in little-endian WKB
  private static final byte[] POINT_WKB =
      HexFormat.of().parseHex("01010000000000000000003e400000000000002440");
  private static final byte[] LINESTRING_WKB =
      HexFormat.of()
          .parseHex(
              "0102000000030000000000000000003e400000000000002440"
                  + "00000000000024400000000000003e40"
                  + "00000000000044400000000000004440");

  private static final Types.GeometryType GEOMETRY = Types.GeometryType.of("OGC:CRS84");
  private static final Types.GeographyType GEOGRAPHY = Types.GeographyType.of("OGC:CRS84");

  @Test
  void arrayOfGeometry() {
    Types.StructType structType =
        Types.StructType.of(
            Types.NestedField.optional(1, "geoms", Types.ListType.ofOptional(2, GEOMETRY)));
    GenericRecord record = GenericRecord.create(structType);
    record.set(0, Arrays.asList(ByteBuffer.wrap(POINT_WKB), LINESTRING_WKB, null));

    InternalRow row = new StructInternalRow(structType).setStruct(record);
    ArrayData array = row.getArray(0);
    DataType sparkType = SparkSchemaUtil.convert(GEOMETRY);

    assertThat(array.numElements()).isEqualTo(3);
    GeometryVal point = (GeometryVal) array.get(0, sparkType);
    assertThat(STUtils.stAsBinary(point)).isEqualTo(POINT_WKB);
    assertThat(STUtils.stSrid(point)).isEqualTo(4326);
    GeometryVal lineString = (GeometryVal) array.get(1, sparkType);
    assertThat(STUtils.stAsBinary(lineString)).isEqualTo(LINESTRING_WKB);
    assertThat(STUtils.stSrid(lineString)).isEqualTo(4326);
    assertThat(array.get(2, sparkType)).isNull();
  }

  @Test
  void arrayOfGeography() {
    Types.StructType structType =
        Types.StructType.of(
            Types.NestedField.optional(1, "geogs", Types.ListType.ofOptional(2, GEOGRAPHY)));
    GenericRecord record = GenericRecord.create(structType);
    record.set(0, Arrays.asList(ByteBuffer.wrap(POINT_WKB), LINESTRING_WKB));

    InternalRow row = new StructInternalRow(structType).setStruct(record);
    ArrayData array = row.getArray(0);
    DataType sparkType = SparkSchemaUtil.convert(GEOGRAPHY);

    assertThat(array.numElements()).isEqualTo(2);
    GeographyVal point = (GeographyVal) array.get(0, sparkType);
    assertThat(STUtils.stAsBinary(point)).isEqualTo(POINT_WKB);
    assertThat(STUtils.stSrid(point)).isEqualTo(4326);
    GeographyVal lineString = (GeographyVal) array.get(1, sparkType);
    assertThat(STUtils.stAsBinary(lineString)).isEqualTo(LINESTRING_WKB);
    assertThat(STUtils.stSrid(lineString)).isEqualTo(4326);
  }

  @Test
  void mapOfGeospatialValues() {
    Types.StructType structType =
        Types.StructType.of(
            Types.NestedField.optional(
                1, "geoms", Types.MapType.ofOptional(2, 3, GEOMETRY, GEOGRAPHY)));
    Map<Object, Object> map = new LinkedHashMap<>();
    map.put(ByteBuffer.wrap(POINT_WKB), ByteBuffer.wrap(LINESTRING_WKB));

    GenericRecord record = GenericRecord.create(structType);
    record.set(0, map);

    InternalRow row = new StructInternalRow(structType).setStruct(record);
    MapData mapData = row.getMap(0);

    assertThat(mapData.numElements()).isEqualTo(1);
    GeometryVal key = (GeometryVal) mapData.keyArray().get(0, SparkSchemaUtil.convert(GEOMETRY));
    assertThat(STUtils.stAsBinary(key)).isEqualTo(POINT_WKB);
    assertThat(STUtils.stSrid(key)).isEqualTo(4326);
    GeographyVal value =
        (GeographyVal) mapData.valueArray().get(0, SparkSchemaUtil.convert(GEOGRAPHY));
    assertThat(STUtils.stAsBinary(value)).isEqualTo(LINESTRING_WKB);
    assertThat(STUtils.stSrid(value)).isEqualTo(4326);
  }

  @Test
  void topLevelGeometryUsesTheTypeSrid() {
    Types.StructType structType =
        Types.StructType.of(
            Types.NestedField.optional(1, "geom", Types.GeometryType.of("OGC:CRS84")));
    GenericRecord record = GenericRecord.create(structType);
    record.set(0, ByteBuffer.wrap(POINT_WKB));

    InternalRow row = new StructInternalRow(structType).setStruct(record);
    GeometryVal geom = row.getGeometry(0);

    assertThat(STUtils.stAsBinary(geom)).isEqualTo(POINT_WKB);
    assertThat(STUtils.stSrid(geom)).isEqualTo(4326);
  }

  @Test
  void topLevelGeographyUsesTheTypeSrid() {
    Types.StructType structType =
        Types.StructType.of(
            Types.NestedField.optional(1, "geog", Types.GeographyType.of("OGC:CRS84")));
    GenericRecord record = GenericRecord.create(structType);
    record.set(0, ByteBuffer.wrap(POINT_WKB));

    InternalRow row = new StructInternalRow(structType).setStruct(record);
    GeographyVal geog = row.getGeography(0);

    assertThat(STUtils.stAsBinary(geog)).isEqualTo(POINT_WKB);
    assertThat(STUtils.stSrid(geog)).isEqualTo(4326);
  }

  @Test
  void nullList() {
    Types.StructType structType =
        Types.StructType.of(
            Types.NestedField.optional(1, "geoms", Types.ListType.ofOptional(2, GEOMETRY)));
    GenericRecord record = GenericRecord.create(structType);
    record.set(0, null);

    InternalRow row = new StructInternalRow(structType).setStruct(record);
    assertThat(row.isNullAt(0)).isTrue();
    assertThat(row.getArray(0)).isNull();
  }
}
