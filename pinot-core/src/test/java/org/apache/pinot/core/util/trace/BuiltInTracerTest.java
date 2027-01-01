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
package org.apache.pinot.core.util.trace;

import java.util.concurrent.atomic.AtomicLong;
import org.apache.pinot.spi.trace.InvocationScope;
import org.testng.annotations.Test;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;


/// Tests operator timing with a per-test clock and thread-local trace registration.
public class BuiltInTracerTest {
  @Test
  public void testElapsedMillis() {
    // A nanoTime counter can wrap during a scope. Subtract before converting to milliseconds.
    AtomicLong nanos = new AtomicLong(Long.MAX_VALUE - 100_000);
    BuiltInTracer tracer = new BuiltInTracer(nanos::get);
    tracer.register();
    try {
      try (InvocationScope ignored = tracer.createScope(BuiltInTracerTest.class)) {
        nanos.addAndGet(2_750_000);
      }
      assertEquals(TraceContext.getTraceInfo(), "[{\"0\":[{\"BuiltInTracerTest Time\":2}]}]");
    } finally {
      tracer.unregister();
    }
  }

  @Test
  public void testDisabledTracingDoesNotReadClock() {
    BuiltInTracer tracer = new BuiltInTracer(() -> {
      throw new AssertionError("Unexpected clock read with tracing disabled");
    });
    try (InvocationScope scope = tracer.createScope(BuiltInTracerTest.class)) {
      assertFalse(scope.isEnabled());
    }
  }
}
