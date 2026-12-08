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

import java.io.Serializable;
import java.util.List;
import org.apache.iceberg.types.Types;

class GeoBoundStruct implements GeoBound, StructLike, Serializable {
  private final int[] fromProjectionPos;

  @SuppressWarnings("checkstyle:MemberName")
  private Double x = null;

  @SuppressWarnings("checkstyle:MemberName")
  private Double y = null;

  @SuppressWarnings("checkstyle:MemberName")
  private Double z = null;

  @SuppressWarnings("checkstyle:MemberName")
  private Double m = null;

  GeoBoundStruct(Types.StructType projection) {
    this.fromProjectionPos = new int[4];
    List<Types.NestedField> fields = projection.fields();
    for (int pos = 0; pos < fields.size(); pos += 1) {
      Types.NestedField field = fields.get(pos);
      switch (StatsUtil.statOffset(field.fieldId())) {
        case StatsUtil.GEO_LOWER_X_OFFSET, StatsUtil.GEO_UPPER_X_OFFSET ->
            fromProjectionPos[pos] = 0;
        case StatsUtil.GEO_LOWER_Y_OFFSET, StatsUtil.GEO_UPPER_Y_OFFSET ->
            fromProjectionPos[pos] = 1;
        case StatsUtil.GEO_LOWER_Z_OFFSET, StatsUtil.GEO_UPPER_Z_OFFSET ->
            fromProjectionPos[pos] = 2;
        case StatsUtil.GEO_LOWER_M_OFFSET, StatsUtil.GEO_UPPER_M_OFFSET ->
            fromProjectionPos[pos] = 3;
        default -> throw new IllegalArgumentException("Cannot project unknown field: " + field);
      }
    }
  }

  @SuppressWarnings("checkstyle:ParameterName")
  GeoBoundStruct(Types.StructType projection, double x, double y, Double z, Double m) {
    this(projection);
    this.x = x;
    this.y = y;
    this.z = z;
    this.m = m;
  }

  @Override
  @SuppressWarnings("checkstyle:MethodName")
  public double x() {
    return x;
  }

  @Override
  @SuppressWarnings("checkstyle:MethodName")
  public double y() {
    return y;
  }

  @Override
  @SuppressWarnings("checkstyle:MethodName")
  public Double z() {
    return z;
  }

  @Override
  @SuppressWarnings("checkstyle:MethodName")
  public Double m() {
    return m;
  }

  @Override
  public int size() {
    return 4;
  }

  @Override
  public <T> T get(int pos, Class<T> javaClass) {
    int index = fromProjectionPos[pos];
    Double result =
        switch (index) {
          case 0 -> x;
          case 1 -> y;
          case 2 -> z;
          case 3 -> m;
          default -> throw new UnsupportedOperationException("Unknown field ordinal: " + index);
        };

    return javaClass.cast(result);
  }

  @Override
  public <T> void set(int pos, T value) {
    int index = fromProjectionPos[pos];
    switch (index) {
      case 0 -> this.x = (Double) value;
      case 1 -> this.y = (Double) value;
      case 2 -> this.z = (Double) value;
      case 3 -> this.m = (Double) value;
    }
  }
}
