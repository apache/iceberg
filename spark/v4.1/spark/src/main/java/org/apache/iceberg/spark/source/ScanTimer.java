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
package org.apache.iceberg.spark.source;

/**
 * Accumulates wall time between {@link #start()} and {@link #stop()}, ignoring a start while
 * running and a stop while stopped.
 *
 * <p>Readers time the whole task instead of each row because two clock reads per row measurably
 * slow down narrow row-based scans.
 */
class ScanTimer {
  private long startNanos = 0L;
  private long elapsedNanos = 0L;
  private boolean running = false;

  void start() {
    if (!running) {
      this.startNanos = System.nanoTime();
      this.running = true;
    }
  }

  void stop() {
    if (running) {
      this.elapsedNanos += System.nanoTime() - startNanos;
      this.running = false;
    }
  }

  /** Returns the measured wall time in nanoseconds, including the window still running. */
  long elapsedNanos() {
    return running ? elapsedNanos + (System.nanoTime() - startNanos) : elapsedNanos;
  }
}
