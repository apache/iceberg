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

/**
 * A {@link Constraint} declaring that rows with equal values for a source field have equal values
 * for a target field.
 *
 * <p>Comparisons are null-safe, so two null values are equal. When {@link #direction()} is set, the
 * constraint also declares that ordering rows by the source field orders them by the target field
 * in that direction.
 */
public interface FunctionalDependencyConstraint extends Constraint {
  /** Returns the ID of the field that determines the target field. */
  int sourceFieldId();

  /** Returns the ID of the field determined by the source field. */
  int targetFieldId();

  /**
   * Returns the direction of the target field relative to the source field, or null if no ordering
   * is declared.
   *
   * <p>{@link SortDirection#ASC} means a smaller source value implies a smaller or equal target
   * value. {@link SortDirection#DESC} means a smaller source value implies a greater or equal
   * target value.
   */
  SortDirection direction();
}
