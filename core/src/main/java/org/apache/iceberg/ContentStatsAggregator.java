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

import java.util.Comparator;
import java.util.List;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.types.Comparators;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;

/**
 * Aggregates {@link ContentStats} into stats that are accurate for the combined content.
 *
 * <p>A stat is produced only when it is present for every input. If any input is missing a bound or
 * a count, that stat is omitted from the result because a value computed from partial data is not
 * reliable. An input with all null or NaN values does not prevent bounds from being produced.
 */
class ContentStatsAggregator {
  private final Types.StructType statsType;
  private final List<FieldStatsAggregator> fieldAggregators;
  private int updateCount = 0;

  /**
   * Create an aggregator for a content stats struct.
   *
   * @see StatsUtil#statsWriteSchema
   * @param statsType a content stats struct type
   */
  ContentStatsAggregator(Types.StructType statsType) {
    Preconditions.checkArgument(statsType != null, "Invalid content stats type: null");
    this.statsType = statsType;
    this.fieldAggregators = Lists.newArrayList();
    for (Types.NestedField field : statsType.fields()) {
      fieldAggregators.add(new FieldStatsAggregator(field.type().asStructType()));
    }
  }

  /**
   * Update the aggregate with the stats of one content file.
   *
   * <p>A file without stats leaves every stat in the aggregate unknown.
   *
   * @param stats content stats to add to the aggregate, or null if the file has none
   */
  void update(ContentStats stats) {
    for (FieldStatsAggregator aggregator : fieldAggregators) {
      aggregator.update(stats != null ? stats.statsFor(aggregator.fieldId()) : null);
    }

    this.updateCount += 1;
  }

  /**
   * Returns a new {@link ContentStats} with the aggregated stats, or null if the aggregate has no
   * bounds or counts, such as when {@link #update} was never called or a file had no stats.
   */
  ContentStatsStruct result() {
    if (updateCount < 1 || allUnknown()) {
      return null;
    }

    ContentStatsStruct result = new ContentStatsStruct(statsType);
    for (FieldStatsAggregator aggregator : fieldAggregators) {
      result.setStats(aggregator.fieldId(), aggregator.result());
    }

    return result;
  }

  private boolean allUnknown() {
    if (fieldAggregators.isEmpty()) {
      return false;
    }

    for (FieldStatsAggregator aggregator : fieldAggregators) {
      if (aggregator.hasStats()) {
        return false;
      }
    }

    return true;
  }

  private static class FieldStatsAggregator {
    private final Types.StructType struct;
    private final int fieldId;
    private final BoundsAggregator bounds;

    // each count is null once any input is missing it
    private Long valueCount = 0L;
    private Long nullValueCount = 0L;
    private Long nanValueCount = 0L;

    private FieldStatsAggregator(Types.StructType struct) {
      this.struct = struct;
      this.fieldId = StatsUtil.toFieldId(struct.fields().get(0).fieldId());
      this.bounds = boundsAggregator(struct);
    }

    public int fieldId() {
      return fieldId;
    }

    private void update(FieldStats<?> stats) {
      if (stats == null) {
        this.valueCount = null;
        this.nullValueCount = null;
        this.nanValueCount = null;
      } else {
        if (valueCount != null) {
          this.valueCount = stats.hasValueCount() ? valueCount + stats.valueCount() : null;
        }

        if (nullValueCount != null) {
          this.nullValueCount =
              stats.hasNullValueCount() ? nullValueCount + stats.nullValueCount() : null;
        }

        if (nanValueCount != null) {
          this.nanValueCount =
              stats.hasNanValueCount() ? nanValueCount + stats.nanValueCount() : null;
        }
      }

      if (bounds != null && !allNullOrNaN(stats)) {
        bounds.update(stats);
      }
    }

    /** Returns whether the counts in {@code stats} show that every value is null or NaN. */
    private static boolean allNullOrNaN(FieldStats<?> stats) {
      if (stats != null && stats.hasValueCount() && stats.hasNullValueCount()) {
        long nanValueCount = stats.hasNanValueCount() ? stats.nanValueCount() : 0L;
        long nonNullNonNaNValues = stats.valueCount() - stats.nullValueCount() - nanValueCount;
        return nonNullNonNaNValues == 0;
      }

      return false;
    }

    private boolean hasStats() {
      return valueCount != null
          || nullValueCount != null
          || nanValueCount != null
          || (bounds != null && (bounds.lowerBound() != null || bounds.upperBound() != null));
    }

    private FieldStatsStruct<?> result() {
      return new FieldStatsStruct<>(
          struct,
          bounds != null ? bounds.lowerBound() : null,
          bounds != null ? bounds.upperBound() : null,
          valueCount,
          nullValueCount,
          nanValueCount,
          null);
    }

    private static BoundsAggregator boundsAggregator(Types.StructType fieldStatsStruct) {
      Types.NestedField lowerField = fieldStatsStruct.field(StatsUtil.LOWER_BOUND_NAME);
      Types.NestedField upperField = fieldStatsStruct.field(StatsUtil.UPPER_BOUND_NAME);
      if (lowerField == null || upperField == null) {
        // bounds are not tracked for this field
        return null;
      }

      Type boundType = lowerField.type();
      if (boundType.isPrimitiveType()) {
        return new PrimitiveBoundAggregator<>(Comparators.forType(boundType.asPrimitiveType()));
      }

      // geo bounds will be added once a geo bound interface is available
      // variant bounds cannot be compared as a single value, so no bounds are produced
      return null;
    }
  }

  private interface BoundsAggregator {
    void update(FieldStats<?> stats);

    Object lowerBound();

    Object upperBound();
  }

  private static class PrimitiveBoundAggregator<T> implements BoundsAggregator {
    private final Comparator<T> comparator;

    // each bound is null until the first update, or once any update is missing it
    private T lowerBound = null;
    private T upperBound = null;
    private boolean lowerBoundMissing = false;
    private boolean upperBoundMissing = false;

    private PrimitiveBoundAggregator(Comparator<T> comparator) {
      this.comparator = comparator;
    }

    @SuppressWarnings("unchecked")
    private void updateLower(FieldStats<?> stats) {
      if (!lowerBoundMissing) {
        T lower = stats != null ? (T) stats.lowerBound() : null;
        if (lower == null) {
          this.lowerBoundMissing = true;
          this.lowerBound = null;
        } else if (lowerBound == null || comparator.compare(lower, lowerBound) < 0) {
          this.lowerBound = lower;
        }
      }
    }

    @SuppressWarnings("unchecked")
    private void updateUpper(FieldStats<?> stats) {
      if (!upperBoundMissing) {
        T upper = stats != null ? (T) stats.upperBound() : null;
        if (upper == null) {
          this.upperBoundMissing = true;
          this.upperBound = null;
        } else if (upperBound == null || comparator.compare(upper, upperBound) > 0) {
          this.upperBound = upper;
        }
      }
    }

    @Override
    public void update(FieldStats<?> stats) {
      updateLower(stats);
      updateUpper(stats);
    }

    @Override
    public T lowerBound() {
      return lowerBound;
    }

    @Override
    public T upperBound() {
      return upperBound;
    }
  }
}
