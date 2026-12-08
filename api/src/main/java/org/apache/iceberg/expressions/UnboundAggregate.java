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

import org.apache.iceberg.Schema;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.types.Types;

public class UnboundAggregate<T> extends Aggregate<UnboundTerm<T>>
    implements Unbound<T, Expression> {

  UnboundAggregate(Operation op, UnboundTerm<T> term) {
    super(op, term);
  }

  @Override
  public NamedReference<?> ref() {
    return term().ref();
  }

  /** Needed to avoid breaking binary compatibility. */
  @Override
  public Expression bind(Types.StructType struct, boolean caseSensitive) {
    return bind(
        struct != null ? struct.asSchema() : null, caseSensitive, IcebergFunctions.INSTANCE);
  }

  @Override
  public Expression bind(Schema schema, boolean caseSensitive, FunctionBinder functionBinder) {
    switch (op()) {
      case COUNT_STAR:
        return new CountStar<>(null);
      case COUNT:
        return new CountNonNull<>(boundTerm(schema, caseSensitive, functionBinder));
      case COUNT_NULL:
        return new CountNull<>(boundTerm(schema, caseSensitive, functionBinder));
      case MAX:
        return new MaxAggregate<>(boundTerm(schema, caseSensitive, functionBinder));
      case MIN:
        return new MinAggregate<>(boundTerm(schema, caseSensitive, functionBinder));
      default:
        throw new UnsupportedOperationException("Unsupported aggregate type: " + op());
    }
  }

  private BoundTerm<T> boundTerm(
      Schema schema, boolean caseSensitive, FunctionBinder functionBinder) {
    Preconditions.checkArgument(term() != null, "Invalid aggregate term: null");
    return term().bind(schema, caseSensitive, functionBinder);
  }
}
