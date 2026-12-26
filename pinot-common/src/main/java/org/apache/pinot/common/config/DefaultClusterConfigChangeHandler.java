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
package org.apache.pinot.common.config;

import com.google.common.base.Preconditions;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.StringJoiner;
import java.util.TreeMap;
import java.util.TreeSet;
import org.apache.helix.HelixManager;
import org.apache.helix.NotificationContext;
import org.apache.helix.api.listeners.BatchMode;
import org.apache.helix.api.listeners.ClusterConfigChangeListener;
import org.apache.helix.model.ClusterConfig;
import org.apache.pinot.common.utils.ExceptionUtils;
import org.apache.pinot.spi.config.provider.PinotClusterConfigChangeListener;
import org.apache.pinot.spi.config.provider.PinotClusterConfigProvider;
import org.apache.pinot.spi.env.LocalConfigReferenceResolver;
import org.apache.pinot.spi.env.PinotConfiguration;
import org.apache.pinot.spi.services.ServiceRole;
import org.apache.pinot.spi.utils.CommonConstants.Accounting;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;


/// Bridges Helix cluster config callbacks to [PinotClusterConfigChangeListener]s. Instance configs captured at
/// construction override cluster configs in the effective view exposed to listeners and [#getClusterConfigs()]. All
/// access is serialized on this instance, so a listener sees the snapshot handed to it at registration and every later
/// change in order.
@BatchMode(enabled = false)
public class DefaultClusterConfigChangeHandler implements ClusterConfigChangeListener, PinotClusterConfigProvider {
  private static final Logger LOGGER = LoggerFactory.getLogger(DefaultClusterConfigChangeHandler.class);
  private static final Comparator<String> CONFIG_KEY_COMPARATOR =
      Comparator.comparing(DefaultClusterConfigChangeHandler::normalizeConfigKey);

  private final List<PinotClusterConfigChangeListener> _listeners = new ArrayList<>();
  private final List<PinotClusterConfigChangeListener> _policyListeners = new ArrayList<>();
  private Map<String, String> _instanceConfigs;
  private final String _roleConfigPrefix;
  private final Set<String> _customRemovedConfigs = new TreeSet<>(CONFIG_KEY_COMPARATOR);
  private Map<String, String> _effectiveConfigs;
  private volatile boolean _initialSnapshotApplied;
  private boolean _subscriptionFailed;

  public DefaultClusterConfigChangeHandler() {
    this(Map.of(), null);
  }

  /// Snapshots the instance config at construction time. Callers must construct the handler before folding cluster
  /// configs into the instance config.
  /// @param instanceConfig instance config to snapshot
  public DefaultClusterConfigChangeHandler(PinotConfiguration instanceConfig) {
    this(snapshot(instanceConfig), null);
  }

  /// Captures the original instance config before cluster config is folded into it. The role is used to map
  /// `pinot.all.*` cluster settings to the same role-specific keys used at startup.
  public DefaultClusterConfigChangeHandler(PinotConfiguration instanceConfig, ServiceRole role) {
    this(snapshot(instanceConfig), role);
  }

  DefaultClusterConfigChangeHandler(Map<String, String> instanceConfigs) {
    this(instanceConfigs, null);
  }

  private DefaultClusterConfigChangeHandler(Map<String, String> instanceConfigs, ServiceRole role) {
    _instanceConfigs = immutableConfigMap(instanceConfigs);
    _roleConfigPrefix = role == null ? null : "pinot." + role.name().toLowerCase(Locale.ROOT) + ".";
    _effectiveConfigs = _instanceConfigs;
  }

  /// Seeds the full config read by startup consumers after ZK cluster settings have been folded in. This must happen
  /// before registering any listeners, so their first callback cannot temporarily omit cluster-only values.
  public synchronized void initializeEffectiveConfigs(PinotConfiguration effectiveConfig) {
    if (!_listeners.isEmpty()) {
      throw new IllegalStateException("Cannot initialize effective configs after listener registration");
    }
    _effectiveConfigs = immutableConfigMap(resolveLocalReferences(snapshot(effectiveConfig)));
  }

  /// Captures values added, changed, or removed by a startup custom-config hook. Those changes take precedence over
  /// cluster values on subsequent Helix callbacks, just as they did for startup consumers.
  public synchronized void initializeEffectiveConfigs(PinotConfiguration beforeCustomConfigs,
      PinotConfiguration effectiveConfig) {
    if (!_listeners.isEmpty()) {
      throw new IllegalStateException("Cannot initialize effective configs after listener registration");
    }
    Map<String, String> before = snapshot(beforeCustomConfigs);
    Map<String, String> after = snapshot(effectiveConfig);
    Map<String, String> instanceConfigs = new TreeMap<>(CONFIG_KEY_COMPARATOR);
    instanceConfigs.putAll(_instanceConfigs);
    for (Map.Entry<String, String> entry : after.entrySet()) {
      if (!entry.getValue().equals(before.get(entry.getKey()))) {
        instanceConfigs.put(entry.getKey(), entry.getValue());
      }
    }
    for (String key : before.keySet()) {
      if (!after.containsKey(key)) {
        instanceConfigs.remove(key);
        _customRemovedConfigs.add(key);
      }
    }
    _instanceConfigs = immutableConfigMap(instanceConfigs);
    _effectiveConfigs = immutableConfigMap(resolveLocalReferences(after));
  }

  /// Registers a cluster-only policy listener before the startup configuration is folded into the instance.
  /// Instance overrides, normalized aliases and interpolated values must never enable ingestion Groovy.
  public synchronized void registerClusterPolicyListener(PinotClusterConfigChangeListener listener) {
    Preconditions.checkState(!_initialSnapshotApplied, "Cluster policy listeners must register before subscription");
    _policyListeners.add(listener);
    listener.onChange(Set.of(), Map.of());
  }

  /// Registers this fresh handler at startup. Helix delivers INIT synchronously but can swallow initialization errors.
  /// On failure, runs the policy cleanup before disconnecting, then releases resources in the given order.
  public void subscribe(HelixManager manager, Runnable beforeDisconnect, Runnable... failureCleanup) {
    try {
      manager.addClusterfigChangeListener(this);
      Preconditions.checkState(_initialSnapshotApplied, "Helix did not deliver the initial cluster config");
    } catch (Exception e) {
      synchronized (this) {
        // Prevent late callbacks, including FINALIZE during disconnect, from overwriting fail-closed cleanup.
        _subscriptionFailed = true;
      }
      runCleanup(beforeDisconnect, e);
      runCleanup(manager::disconnect, e);
      for (Runnable cleanup : failureCleanup) {
        runCleanup(cleanup, e);
      }
      throw new IllegalStateException("Failed to subscribe to cluster config", e);
    }
  }

  private static void runCleanup(Runnable cleanup, Exception cause) {
    try {
      cleanup.run();
    } catch (RuntimeException e) {
      ExceptionUtils.suppress(e, cause);
    }
  }

  @Override
  public synchronized void onClusterConfigChange(ClusterConfig clusterConfig, NotificationContext context) {
    if (_subscriptionFailed) {
      return;
    }
    Map<String, String> clusterConfigs = copyWithoutNullValues(clusterConfig.getRecord().getSimpleFields());
    for (PinotClusterConfigChangeListener listener : _policyListeners) {
      listener.onChange(clusterConfigs.keySet(), clusterConfigs);
    }
    Map<String, String> effectiveConfigs = getEffectiveConfigs(clusterConfigs);
    Set<String> changedConfigs = getChangedEffectiveProperties(_effectiveConfigs, effectiveConfigs);
    LOGGER.info("Cluster configs changed: {}", changedConfigs);
    _effectiveConfigs = effectiveConfigs;
    for (PinotClusterConfigChangeListener listener : _listeners) {
      listener.onChange(changedConfigs, effectiveConfigs);
    }
    if (context != null && context.getType() == NotificationContext.Type.INIT) {
      _initialSnapshotApplied = true;
    }
  }

  @Override
  public synchronized Map<String, String> getClusterConfigs() {
    return _effectiveConfigs;
  }

  @Override
  public synchronized boolean registerClusterConfigChangeListener(PinotClusterConfigChangeListener listener) {
    LOGGER.info("Registering cluster config change listener: {}", listener.getClass().getName());
    _listeners.add(listener);
    // Treat every key as newly added so that the listener picks up the current values
    listener.onChange(_effectiveConfigs.keySet(), _effectiveConfigs);
    return true;
  }

  private Map<String, String> getEffectiveConfigs(Map<String, String> clusterConfigs) {
    Map<String, String> effectiveConfigs = new TreeMap<>(CONFIG_KEY_COMPARATOR);
    // A role-specific cluster key takes precedence over the shared alias. Instance keys override both.
    if (_roleConfigPrefix != null) {
      for (Map.Entry<String, String> entry : clusterConfigs.entrySet()) {
        if (entry.getKey().startsWith("pinot.all.")) {
          effectiveConfigs.put(_roleConfigPrefix + entry.getKey().substring("pinot.all.".length()), entry.getValue());
        }
      }
    }
    for (Map.Entry<String, String> entry : clusterConfigs.entrySet()) {
      if (_roleConfigPrefix == null || !entry.getKey().startsWith("pinot.all.")) {
        effectiveConfigs.put(entry.getKey(), entry.getValue());
      }
    }
    effectiveConfigs.putAll(_instanceConfigs);
    for (String key : _customRemovedConfigs) {
      effectiveConfigs.remove(key);
    }

    return Collections.unmodifiableMap(resolveLocalReferences(effectiveConfigs));
  }

  private static Map<String, String> resolveLocalReferences(Map<String, String> effectiveConfigs) {
    // Only local whole-value references are expanded. External namespaces stay opaque in listener payloads/logs.
    Map<String, String> resolved = new TreeMap<>(CONFIG_KEY_COMPARATOR);
    resolved.putAll(effectiveConfigs);
    for (Map.Entry<String, String> entry : effectiveConfigs.entrySet()) {
      // Accounting resolves references after extracting its legacy and role-specific subsets. A same-named
      // top-level setting must not shadow a local key or turn an unresolved expression into a different value.
      String key = entry.getKey();
      if (entry.getValue().startsWith("${") && !key.startsWith(Accounting.COMMON_PREFIX + ".")
          && !key.startsWith(Accounting.BROKER_PREFIX + ".") && !key.startsWith(Accounting.SERVER_PREFIX + ".")) {
        resolved.put(entry.getKey(), LocalConfigReferenceResolver.resolve(entry.getValue(), effectiveConfigs));
      }
    }
    return resolved;
  }

  private static Set<String> getChangedEffectiveProperties(Map<String, String> oldConfigs,
      Map<String, String> newConfigs) {
    Set<String> changedConfigs = new TreeSet<>(CONFIG_KEY_COMPARATOR);
    for (Map.Entry<String, String> entry : newConfigs.entrySet()) {
      if (!entry.getValue().equals(oldConfigs.get(entry.getKey()))) {
        changedConfigs.add(entry.getKey());
      }
    }
    for (String key : oldConfigs.keySet()) {
      if (!newConfigs.containsKey(key)) {
        changedConfigs.add(key);
      }
    }
    return changedConfigs;
  }

  private static Map<String, String> snapshot(PinotConfiguration instanceConfig) {
    Map<String, String> snapshot = new TreeMap<>(CONFIG_KEY_COMPARATOR);
    for (String key : instanceConfig.getKeys()) {
      Object rawValue = instanceConfig.getRawProperty(key);
      String rawExpression = rawExpressionValue(rawValue);
      String value = rawExpression != null ? rawExpression : instanceConfig.getProperty(key);
      if (value != null) {
        snapshot.put(key, value);
      }
    }
    return snapshot;
  }

  private static String rawExpressionValue(Object rawValue) {
    if (rawValue == null) {
      return null;
    }
    if (rawValue instanceof String) {
      String stringValue = (String) rawValue;
      return stringValue.contains("${") ? stringValue : null;
    }
    if (rawValue instanceof Collection<?>) {
      return rawExpressionList((Collection<?>) rawValue);
    }
    if (rawValue instanceof Object[]) {
      return rawExpressionList(Arrays.asList((Object[]) rawValue));
    }
    // Unknown raw value types are kept opaque if they contain an expression, rather than interpolated into a
    // listener payload. Ordinary numeric and other non-expression values still use PinotConfiguration rendering.
    String stringValue = rawValue.toString();
    return stringValue.contains("${") ? stringValue : null;
  }

  private static String rawExpressionList(Collection<?> values) {
    StringJoiner joined = new StringJoiner(",");
    boolean containsExpression = false;
    for (Object value : values) {
      String stringValue = String.valueOf(value);
      joined.add(stringValue);
      containsExpression |= stringValue.contains("${");
    }
    return containsExpression ? joined.toString() : null;
  }

  private static Map<String, String> immutableConfigMap(Map<String, String> configs) {
    Map<String, String> copy = new TreeMap<>(CONFIG_KEY_COMPARATOR);
    for (Map.Entry<String, String> entry : configs.entrySet()) {
      if (entry.getValue() != null) {
        copy.put(entry.getKey(), entry.getValue());
      }
    }
    return Collections.unmodifiableMap(copy);
  }

  // PinotConfiguration applies this normalization to instance config keys. Using the same ordering here lets a
  // normalized snapshot override the original spelling of a ZK key and preserves relaxed lookups for listeners.
  private static String normalizeConfigKey(String key) {
    return key.replace("-", "").replace("_", "").toLowerCase();
  }
}
