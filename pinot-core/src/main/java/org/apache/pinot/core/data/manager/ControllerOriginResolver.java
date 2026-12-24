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
package org.apache.pinot.core.data.manager;

import com.google.common.cache.CacheBuilder;
import com.google.common.cache.CacheLoader;
import com.google.common.cache.LoadingCache;
import java.net.URI;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import javax.annotation.Nullable;
import org.apache.helix.HelixDataAccessor;
import org.apache.helix.HelixManager;
import org.apache.helix.PropertyKey;
import org.apache.helix.model.InstanceConfig;
import org.apache.helix.model.LiveInstance;
import org.apache.pinot.common.helix.ExtraInstanceConfig;
import org.apache.pinot.common.utils.URIUtils.HttpOrigin;
import org.apache.pinot.spi.utils.CommonConstants;


/// Discovers controller endpoints for managed segment downloads. Each resolver coalesces concurrent Helix reads
/// and publishes immutable snapshots so cached hits do not wait for a refresh.
final class ControllerOriginResolver {
  private static final long TTL_NANOS = TimeUnit.SECONDS.toNanos(30);
  private static final long MISS_INTERVAL_NANOS = TimeUnit.SECONDS.toNanos(1);

  // Weak keys compare manager identity. The resolver must not retain the manager or its accessor.
  private static final LoadingCache<HelixManager, ControllerOriginResolver> BY_MANAGER =
      CacheBuilder.newBuilder().weakKeys().build(CacheLoader.from(ignored -> new ControllerOriginResolver()));

  @Nullable
  private volatile Snapshot _snapshot;

  static ControllerOriginResolver forManager(HelixManager manager) {
    return BY_MANAGER.getUnchecked(manager);
  }

  boolean contains(HttpOrigin origin, Supplier<HelixDataAccessor> accessor) {
    Snapshot snapshot = _snapshot;
    if (snapshot != null && !snapshot.expired() && snapshot.origins().contains(origin)) {
      return true;
    }
    return refresh(origin, accessor);
  }

  private synchronized boolean refresh(HttpOrigin origin, Supplier<HelixDataAccessor> accessor) {
    Snapshot snapshot = _snapshot;
    if (snapshot != null && !snapshot.expired()) {
      if (snapshot.origins().contains(origin)) {
        return true;
      }
      if (origin.equals(snapshot.missedOrigin())
          && System.nanoTime() - snapshot.loadedNanos() < MISS_INTERVAL_NANOS) {
        return false;
      }
    }
    Set<HttpOrigin> origins = getControllerOrigins(accessor.get());
    boolean found = origins.contains(origin);
    // Throttle only repeats of this miss. Other tables may need to discover a newly registered VIP.
    _snapshot = new Snapshot(origins, System.nanoTime(), found ? null : origin);
    return found;
  }

  private record Snapshot(Set<HttpOrigin> origins, long loadedNanos, @Nullable HttpOrigin missedOrigin) {
    boolean expired() {
      return System.nanoTime() - loadedNanos >= TTL_NANOS;
    }
  }

  private static Set<HttpOrigin> getControllerOrigins(HelixDataAccessor accessor) {
    if (accessor == null) {
      return Set.of();
    }
    Set<HttpOrigin> origins = new HashSet<>();
    PropertyKey.Builder keys = accessor.keyBuilder();
    List<PropertyKey> controllerKeys = accessor.getChildNames(keys.instanceConfigs()).stream()
        .filter(name -> name.startsWith(CommonConstants.Helix.PREFIX_OF_CONTROLLER_INSTANCE))
        .map(keys::instanceConfig).toList();
    for (InstanceConfig instance : accessor.<InstanceConfig>getProperty(controllerKeys, true)) {
      if (instance != null && instance.getInstanceName().startsWith(CommonConstants.Helix.PREFIX_OF_CONTROLLER_INSTANCE)
          && instance.containsTag(CommonConstants.Helix.CONTROLLER_INSTANCE)) {
        ExtraInstanceConfig extraConfig = new ExtraInstanceConfig(instance);
        addOrigin(origins, CommonConstants.HTTP_PROTOCOL, instance.getHostName(), instance.getPort());
        addOrigin(origins, CommonConstants.HTTPS_PROTOCOL, instance.getHostName(), extraConfig.getTlsPort());
        addControllerVip(origins, extraConfig.getControllerVipUrl());
      }
    }
    // In legacy deployments the cluster leader need not have a tagged controller participant.
    LiveInstance leader = accessor.getProperty(keys.controllerLeader());
    if (leader != null) {
      String instanceName = leader.getInstanceName();
      int portSeparator = instanceName.lastIndexOf('_');
      if (portSeparator > 0) {
        addOrigin(origins, CommonConstants.HTTP_PROTOCOL, instanceName.substring(0, portSeparator),
            instanceName.substring(portSeparator + 1));
      }
    }
    return Set.copyOf(origins);
  }

  private static void addControllerVip(Set<HttpOrigin> origins, @Nullable String vipUrl) {
    if (vipUrl != null) {
      try {
        URI vip = URI.create(vipUrl);
        if (vip.getRawQuery() == null && ("".equals(vip.getPath()) || "/".equals(vip.getPath()))) {
          origins.add(HttpOrigin.from(vip));
        }
      } catch (IllegalArgumentException e) {
        // Ignore incomplete controller registrations.
      }
    }
  }

  private static void addOrigin(Set<HttpOrigin> origins, String scheme, @Nullable String host, @Nullable String port) {
    if (host != null && !host.isBlank() && port != null) {
      try {
        int parsedPort = Integer.parseInt(port);
        if (parsedPort > 0 && parsedPort <= 65535) {
          // URI.getHost() retains brackets for IPv6 literals.
          if (host.indexOf(':') >= 0 && !host.startsWith("[")) {
            host = "[" + host + "]";
          }
          origins.add(new HttpOrigin(scheme, host, parsedPort));
        }
      } catch (NumberFormatException e) {
        // Ignore incomplete controller registrations.
      }
    }
  }
}
