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
package org.apache.iceberg.expressions.v2;

import java.nio.ByteBuffer;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.Schema;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.expressions.v2.Aggregate.Operation;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.types.Conversions;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.NaNUtil;

/** Evaluates aggregates over rows or file metrics. */
public final class AggregateEvaluator {
  private final List<Aggregator> aggregators;
  private final Types.StructType resultType;

  private AggregateEvaluator(List<BoundAggregate<?>> aggregates) {
    List<Aggregator> newAggregators = Lists.newArrayList();
    List<Types.NestedField> fields = Lists.newArrayList();
    for (int pos = 0; pos < aggregates.size(); pos += 1) {
      BoundAggregate<?> aggregate = aggregates.get(pos);
      Preconditions.checkArgument(aggregate != null, "Invalid aggregate at position %s: null", pos);
      newAggregators.add(new Aggregator(aggregate));
      fields.add(Types.NestedField.optional(pos, aggregate.toString(), aggregate.type()));
    }

    this.aggregators = newAggregators;
    this.resultType = Types.StructType.of(fields);
  }

  /**
   * Creates an evaluator for bound aggregates.
   *
   * @param aggregates the bound aggregates
   * @return an evaluator
   */
  public static AggregateEvaluator create(List<BoundAggregate<?>> aggregates) {
    Preconditions.checkArgument(aggregates != null, "Invalid aggregates: null");
    return new AggregateEvaluator(aggregates);
  }

  /**
   * Binds aggregates to a schema and creates an evaluator.
   *
   * @param schema the schema used to bind references
   * @param aggregates the unbound aggregates
   * @return an evaluator
   */
  public static AggregateEvaluator create(Schema schema, List<UnboundAggregate> aggregates) {
    Preconditions.checkArgument(schema != null, "Invalid schema: null");
    Preconditions.checkArgument(aggregates != null, "Invalid aggregates: null");
    Binder binder = Binder.of(schema.asStruct());
    List<BoundAggregate<?>> bound = Lists.newArrayList();
    for (UnboundAggregate aggregate : aggregates) {
      Preconditions.checkArgument(aggregate != null, "Invalid aggregate: null");
      bound.add(aggregate.bind(binder));
    }

    return new AggregateEvaluator(bound);
  }

  /**
   * Adds a row to the aggregate results.
   *
   * @param row the row to aggregate
   */
  public void update(StructLike row) {
    Preconditions.checkArgument(row != null, "Invalid row: null");
    for (Aggregator aggregator : aggregators) {
      aggregator.update(row);
    }
  }

  /**
   * Adds file metrics to the aggregate results where sufficient metrics are available.
   *
   * <p>Aggregates other than COUNT_STAR require a field reference and sufficient metrics. An
   * aggregate that cannot be evaluated remains invalid for subsequent updates.
   *
   * <p>For float and double values, a zero MIN or MAX derived from file metrics has the sign of the
   * bound, which may differ from the values in the file.
   *
   * @param file the file to aggregate
   */
  public void update(DataFile file) {
    Preconditions.checkArgument(file != null, "Invalid file: null");
    for (Aggregator aggregator : aggregators) {
      aggregator.update(file);
    }
  }

  /**
   * Returns the type of the aggregate results.
   *
   * @return the result type
   */
  public Types.StructType resultType() {
    return resultType;
  }

  /**
   * Returns whether every aggregate has sufficient file metrics to produce a result.
   *
   * @return true if all aggregate results are valid
   */
  public boolean allAggregatorsValid() {
    for (Aggregator aggregator : aggregators) {
      if (!aggregator.valid) {
        return false;
      }
    }

    return true;
  }

  /**
   * Returns the current aggregate results, with null for invalid aggregates.
   *
   * @return the aggregate results
   */
  public StructLike result() {
    Object[] values = new Object[aggregators.size()];
    for (int pos = 0; pos < values.length; pos += 1) {
      Aggregator aggregator = aggregators.get(pos);
      values[pos] = aggregator.valid ? aggregator.result : null;
    }

    return new ArrayStructLike(values);
  }

  private static class Aggregator {
    private final BoundAggregate<?> aggregate;
    private final Comparator<Object> comparator;
    private boolean valid = true;
    private Object result;

    private Aggregator(BoundAggregate<?> aggregate) {
      this.aggregate = aggregate;
      this.comparator =
          aggregate.op() == Operation.MIN || aggregate.op() == Operation.MAX
              ? SpecComparators.totalOrder(aggregate.type())
              : null;
      this.result = comparator == null ? 0L : null;
    }

    private void update(StructLike row) {
      if (!valid) {
        return;
      }

      Object value = aggregate.child() != null ? aggregate.child().eval(row) : null;
      switch (aggregate.op()) {
        case COUNT_STAR -> addCount(1L);
        case COUNT -> addCount(value != null ? 1L : 0L);
        case COUNT_NULL -> addCount(value == null ? 1L : 0L);
        case MIN, MAX -> updateValue(value);
      }
    }

    private void update(DataFile file) {
      if (!valid) {
        return;
      }

      if (aggregate.op() == Operation.COUNT_STAR) {
        if (file.recordCount() < 0) {
          this.valid = false;
        } else {
          addCount(file.recordCount());
        }

        return;
      }

      if (!(aggregate.child() instanceof BoundReference<?>)) {
        this.valid = false;
        return;
      }

      int fieldId = ((BoundReference<?>) aggregate.child()).id();
      Long nullCount = value(file.nullValueCounts(), fieldId);
      Long valueCount = value(file.valueCounts(), fieldId);
      switch (aggregate.op()) {
        case COUNT -> {
          if (valueCount == null || nullCount == null) {
            this.valid = false;
          } else {
            addCount(valueCount - nullCount);
          }
        }
        case COUNT_NULL -> {
          if (nullCount == null) {
            this.valid = false;
          } else {
            addCount(nullCount);
          }
        }
        case MIN, MAX -> updateBound(file, fieldId, valueCount, nullCount);
        case COUNT_STAR ->
            throw new IllegalStateException("Unexpected aggregate: " + aggregate.op());
      }
    }

    private void updateBound(DataFile file, int fieldId, Long valueCount, Long nullCount) {
      Long nanCount = value(file.nanValueCounts(), fieldId);
      if (nanCount != null && nanCount > 0) {
        this.valid = false;
        return;
      }

      Map<Integer, ByteBuffer> bounds =
          aggregate.op() == Operation.MIN ? file.lowerBounds() : file.upperBounds();
      ByteBuffer bound = value(bounds, fieldId);
      boolean allNull =
          valueCount != null && valueCount > 0 && nullCount != null && valueCount.equals(nullCount);
      if (bound == null && !allNull) {
        this.valid = false;
      } else if (bound != null) {
        updateValue(Conversions.fromByteBuffer(aggregate.type().asPrimitiveType(), bound));
      }
    }

    private void addCount(long count) {
      this.result = (Long) result + count;
    }

    private void updateValue(Object value) {
      if (value != null
          && (result == null
              || (aggregate.op() == Operation.MIN && compare(value, result) < 0)
              || (aggregate.op() == Operation.MAX && compare(value, result) > 0))) {
        this.result = value;
      }
    }

    private int compare(Object left, Object right) {
      if (NaNUtil.isNaN(left)) {
        return NaNUtil.isNaN(right) ? 0 : 1;
      } else if (NaNUtil.isNaN(right)) {
        return -1;
      }

      return comparator.compare(left, right);
    }

    private static <T> T value(Map<Integer, T> map, int fieldId) {
      return map != null ? map.get(fieldId) : null;
    }
  }

  private static class ArrayStructLike implements StructLike {
    private final Object[] values;

    private ArrayStructLike(Object[] values) {
      this.values = values;
    }

    @Override
    public int size() {
      return values.length;
    }

    @Override
    public <T> T get(int pos, Class<T> javaClass) {
      return javaClass.cast(values[pos]);
    }

    @Override
    public <T> void set(int pos, T value) {
      values[pos] = value;
    }
  }
}
