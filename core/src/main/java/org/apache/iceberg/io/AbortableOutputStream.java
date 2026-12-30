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

import java.io.Closeable;
import java.io.IOException;

/**
 * An output stream that can discard incomplete data instead of publishing it on close. Writers that
 * detect a failure outside the stream can call {@link #abort()} to release resources.
 */
public interface AbortableOutputStream extends Closeable {
  /**
   * Releases resources without publishing staged data. Subsequent calls to abort or close have no
   * effect. Aborting a closed stream does not undo a completed upload.
   *
   * @throws IOException if cleanup fails
   */
  void abort() throws IOException;
}
