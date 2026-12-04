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

import java.util.List;

class IcebergFunctions implements FunctionBinder {
  static final IcebergFunctions INSTANCE = new IcebergFunctions();

  static final String CATALOG = "iceberg_functions";

  private IcebergFunctions() {}

  @Override
  public Function<?> apply(FunctionReference function, List<? extends Expression> arguments) {
    throw new UnsupportedOperationException("Function binding is not yet implemented");
  }
}
