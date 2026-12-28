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
package org.apache.iceberg.expressions;

import java.nio.ByteBuffer;
import java.util.Objects;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.types.Conversions;

class ValueAggregate<T> extends BoundAggregate<T, T> {
  private final SingleValueStruct valueStruct = new SingleValueStruct();

  protected ValueAggregate(Operation op, BoundTerm<T> term) {
    super(op, term);
  }

  @Override
  public T eval(StructLike struct) {
    return term().eval(struct);
  }

  @Override
  public T eval(DataFile file) {
    valueStruct.setValue(evaluateRef(file));
    return term().eval(valueStruct);
  }

  @Override
  protected boolean hasValue(DataFile file) {
    if (file.recordCount() == 0 || tightBound(file) != null) {
      return true;
    } else if (!file.tightStats()) {
      return false;
    }

    int fieldId = ref().fieldId();
    Long valueCount = safeGet(file.valueCounts(), fieldId);
    return valueCount != null
        && valueCount >= 0
        && valueCount.equals(safeGet(file.nullValueCounts(), fieldId));
  }

  protected Object evaluateRef(DataFile file) {
    return Conversions.fromByteBuffer(ref().type(), tightBound(file));
  }

  private ByteBuffer tightBound(DataFile file) {
    if (!file.tightStats() || file.recordCount() == 0) {
      return null;
    }

    int fieldId = ref().fieldId();
    boolean exact =
        switch (ref().type().typeId()) {
          case BOOLEAN, INTEGER, LONG, DECIMAL, DATE, TIME, TIMESTAMP, TIMESTAMP_NANO, FIXED ->
              true;
            // Bounds exclude NaNs; an absent NaN count is not a count of zero.
          case FLOAT, DOUBLE -> Objects.equals(0L, safeGet(file.nanValueCounts(), fieldId));
            // Strings and binary may be truncated. UUID.compareTo uses signed, not unsigned, order.
          default -> false;
        };

    return exact
        ? safeGet(op() == Operation.MIN ? file.lowerBounds() : file.upperBounds(), fieldId)
        : null;
  }

  /** Used to pass a referenced value through term evaluation. */
  private static class SingleValueStruct implements StructLike {
    private Object value;

    private void setValue(Object value) {
      this.value = value;
    }

    @Override
    public int size() {
      return 1;
    }

    @Override
    @SuppressWarnings("unchecked")
    public <T> T get(int pos, Class<T> javaClass) {
      if (javaClass == StructLike.class) {
        return (T) this;
      } else {
        return (T) value;
      }
    }

    @Override
    public <T> void set(int pos, T value1) {
      throw new UnsupportedOperationException("Cannot update a read-only struct");
    }
  }
}
