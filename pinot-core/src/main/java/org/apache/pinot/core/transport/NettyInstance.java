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

package org.apache.pinot.core.transport;

import java.lang.reflect.Constructor;
import javax.annotation.Nullable;

/// Exposes Netty direct memory and JVM diagnostics for the bundled transport and any additional Netty instances.
public abstract class NettyInstance {
  private static final Constructor<DummyClass> CONSTRUCTOR;

  static {
    try {
      CONSTRUCTOR = DummyClass.class.getConstructor();
    } catch (NoSuchMethodException e) {
      throw new RuntimeException("This should never happen, DummyClass has a default constructor", e);
    }
  }

  /// The name of the Netty instance. It will be used on logs but also on metric names, so it should be
  /// something short and without spaces like "Unshaded", "Pinot", "gRPC".
  /// Add underscores if you need to separate words, but avoid other special characters.
  public abstract String getName();

  public abstract String getShadePrefix();

  public abstract boolean isExplicitTryReflectionSetAccessible();

  /// Returns whether this Netty instance uses `sun.misc.Unsafe`.
  public abstract boolean hasUnsafe();

  /// Returns why `sun.misc.Unsafe` is not available to this Netty instance, or `null` if it is available.
  @Nullable
  public abstract Throwable getUnsafeUnavailabilityCause();

  public abstract long getUsedDirectMemory();

  public abstract long getMaxDirectMemory();

  public static class UnshadedNettyInstance extends NettyInstance {
    @Override
    public String getName() {
      return "unshaded";
    }

    @Override
    public String getShadePrefix() {
      return "";
    }

    @Override
    public boolean isExplicitTryReflectionSetAccessible() {
      return io.netty.util.internal.ReflectionUtil.trySetAccessible(CONSTRUCTOR, true) == null;
    }

    @Override
    public boolean hasUnsafe() {
      return io.netty.util.internal.PlatformDependent.hasUnsafe();
    }

    @Nullable
    @Override
    public Throwable getUnsafeUnavailabilityCause() {
      return io.netty.util.internal.PlatformDependent.getUnsafeUnavailabilityCause();
    }

    @Override
    public long getUsedDirectMemory() {
      return io.netty.util.internal.PlatformDependent.usedDirectMemory();
    }

    @Override
    public long getMaxDirectMemory() {
      return io.netty.util.internal.PlatformDependent.maxDirectMemory();
    }
  }

  /// Keeps the legacy gRPC metric names for the shared Netty instance.
  public static class GrpcNettyInstance extends UnshadedNettyInstance {
    @Override
    public String getName() {
      return "gRPC";
    }
  }

  private static class DummyClass {
    public DummyClass() {
      // This does nothing, but it is used to test if we can set accessible to a class that is not related to Netty,
      // which is what we do in the isExplicitTryReflectionSetAccessible() method of NettyInspector.
    }
  }
}
