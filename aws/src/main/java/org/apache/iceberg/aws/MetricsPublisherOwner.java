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
package org.apache.iceberg.aws;

/** Internal lifecycle bridge for Iceberg AWS client factories that own a metrics publisher. */
public interface MetricsPublisherOwner {
  /** Releases only the metrics publisher owned by this factory, after its clients are closed. */
  void closeMetricsPublisher();

  static void close(Object factory) {
    if (factory instanceof MetricsPublisherOwner owner) {
      owner.closeMetricsPublisher();
    }
  }

  static void closeOnFailure(Throwable failure, Runnable close) {
    try {
      close.run();
    } catch (RuntimeException | Error closeFailure) {
      if (closeFailure != failure) {
        failure.addSuppressed(closeFailure);
      }
    }
  }
}
