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
package org.apache.iceberg.geospatial;

/** The lower or upper corner of a geospatial bounding box. */
public interface GeoBound {
  /**
   * Returns the X coordinate (longitude/easting).
   *
   * @return X coordinate value, defined only when set
   */
  @SuppressWarnings("MethodName")
  double x();

  /**
   * Returns the Y coordinate (latitude/northing).
   *
   * @return Y coordinate value, defined only when set
   */
  @SuppressWarnings("MethodName")
  double y();

  /**
   * Returns the Z coordinate (typically elevation).
   *
   * @return Z coordinate value or NaN if not set
   */
  @SuppressWarnings("MethodName")
  double z();

  /**
   * Returns the M value (measure).
   *
   * @return M value or NaN if not set
   */
  @SuppressWarnings("MethodName")
  double m();

  /**
   * Returns whether this bound has a Z coordinate.
   *
   * @return true if Z is not NaN
   */
  default boolean hasZ() {
    return !Double.isNaN(z());
  }

  /**
   * Returns whether this bound has an M value.
   *
   * @return true if M is not NaN
   */
  default boolean hasM() {
    return !Double.isNaN(m());
  }
}
