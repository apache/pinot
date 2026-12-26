/**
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
package org.apache.pinot.spi.trace;

import java.util.IdentityHashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import javax.annotation.Nullable;


/// Carries cursor dependencies for the lifetime of a query whose tracer uses the default dependency methods.
/// The broker opens one tracker for the query and all handlers continue to see the original tracer context.
/// Registration is synchronized, and query workers can update the tracked dependencies concurrently.
public final class CursorDependencyTracker implements AutoCloseable {
  private static final Map<RequestContext, CursorDependencyTracker> ACTIVE = new IdentityHashMap<>();

  private final RequestContext _context;
  private final Set<String> _authorizedQueryTables = ConcurrentHashMap.newKeySet();
  private final Set<String> _logicalTables = ConcurrentHashMap.newKeySet();
  private final Set<String> _physicalTables = ConcurrentHashMap.newKeySet();
  private final Set<String> _queryTables = ConcurrentHashMap.newKeySet();
  private final Set<String> _lookupTables = ConcurrentHashMap.newKeySet();

  private CursorDependencyTracker(RequestContext context) {
    _context = context;
  }

  public static synchronized CursorDependencyTracker open(RequestContext context) {
    if (ACTIVE.containsKey(context)) {
      throw new IllegalStateException("The request context is already tracking cursor dependencies");
    }
    CursorDependencyTracker tracker = new CursorDependencyTracker(context);
    ACTIVE.put(context, tracker);
    return tracker;
  }

  @Nullable
  static synchronized CursorDependencyTracker get(RequestContext context) {
    return ACTIVE.get(context);
  }

  Set<String> authorizedQueryTables() {
    return _authorizedQueryTables;
  }

  Set<String> logicalTables() {
    return _logicalTables;
  }

  Set<String> physicalTables() {
    return _physicalTables;
  }

  Set<String> queryTables() {
    return _queryTables;
  }

  Set<String> lookupTables() {
    return _lookupTables;
  }

  @Override
  public void close() {
    synchronized (CursorDependencyTracker.class) {
      ACTIVE.remove(_context, this);
    }
  }
}
