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
package org.apache.iceberg.io;

import org.slf4j.Logger;

/**
 * Callback invoked once for each per-file failure during a bulk operation.
 *
 * <p>Implementations must be thread-safe, as failures may be reported concurrently. Exceptions
 * thrown by a handler are logged and ignored.
 */
@FunctionalInterface
public interface FailureHandler {
  /** Handler that drops every failure. */
  FailureHandler NOOP = failure -> {};

  void onFailure(FileFailure failure);

  /** Invokes {@code handler} for a failure, logging to {@code logger} if the handler throws. */
  static void safeNotify(Logger logger, FailureHandler handler, FileFailure failure) {
    try {
      handler.onFailure(failure);
    } catch (RuntimeException handlerError) {
      logger.warn(
          "FailureHandler threw while reporting failure for {}", failure.path(), handlerError);
    }
  }
}
