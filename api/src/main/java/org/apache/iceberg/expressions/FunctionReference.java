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

import java.io.Serializable;
import org.apache.iceberg.relocated.com.google.common.base.Joiner;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;

public class FunctionReference implements Serializable {
  private static final Joiner DOT = Joiner.on('.');
  private final String catalog;
  private final String[] identifier;

  FunctionReference(String catalog, String... identifier) {
    Preconditions.checkArgument(identifier != null, "Invalid function identifier: null");
    Preconditions.checkArgument(
        identifier.length > 0, "Invalid function identifier: missing function name");
    this.catalog = catalog;
    this.identifier = identifier;
  }

  public String catalog() {
    return catalog;
  }

  public String[] identifier() {
    return identifier;
  }

  public String name() {
    return identifier[identifier.length - 1];
  }

  @Override
  public String toString() {
    String identString = DOT.join(identifier);
    return catalog != null ? catalog + "." + identString : identString;
  }
}
