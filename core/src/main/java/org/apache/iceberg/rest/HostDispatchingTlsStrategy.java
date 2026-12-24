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
package org.apache.iceberg.rest;

import java.io.IOException;
import java.net.Socket;
import java.util.Map;
import javax.net.ssl.SSLSocket;
import org.apache.hc.client5.http.ssl.TlsSocketStrategy;
import org.apache.hc.core5.http.HttpHost;
import org.apache.hc.core5.http.URIScheme;
import org.apache.hc.core5.http.protocol.HttpContext;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;

/** Selects the TLS strategy for each handshake by the target host and port. */
final class HostDispatchingTlsStrategy implements TlsSocketStrategy {

  private final TlsSocketStrategy fallback;
  private final Map<HttpHost, TlsSocketStrategy> strategiesByTarget;

  /** The keys of {@code strategiesByTarget} must be built with {@link #target(String, int)}. */
  HostDispatchingTlsStrategy(
      TlsSocketStrategy fallback, Map<HttpHost, TlsSocketStrategy> strategiesByTarget) {
    this.fallback = fallback;
    this.strategiesByTarget = ImmutableMap.copyOf(strategiesByTarget);
  }

  static HttpHost target(String hostname, int port) {
    return new HttpHost(URIScheme.HTTPS.id, hostname, port);
  }

  @Override
  public SSLSocket upgrade(
      Socket socket, String target, int port, Object attachment, HttpContext context)
      throws IOException {
    TlsSocketStrategy strategy = strategiesByTarget.getOrDefault(target(target, port), fallback);
    return strategy.upgrade(socket, target, port, attachment, context);
  }
}
