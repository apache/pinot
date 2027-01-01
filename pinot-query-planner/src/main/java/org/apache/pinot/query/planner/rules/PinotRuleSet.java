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
package org.apache.pinot.query.planner.rules;

import java.util.ArrayList;
import java.util.Collections;
import java.util.EnumMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.ServiceLoader;
import java.util.Set;
import org.apache.calcite.plan.RelOptRule;
import org.apache.pinot.query.planner.spi.Phase;
import org.apache.pinot.query.planner.spi.RuleSetCustomizer;
import org.apache.pinot.spi.plugin.PluginManager;


/// Owns the multi-stage planner's per-phase Calcite rule lists. Constructed
/// once at broker startup; lists are immutable for the process lifetime.
///
/// Construction sequence:
///
/// 1. Allocate an empty mutable list per [Phase].
/// 2. For every [RuleSetCustomizer] (in supplied order), call
///    `customize(phase, list)` once per phase. The OSS defaults are themselves
///    contributed by [DefaultRuleSetCustomizer] which is registered as a
///    `ServiceLoader` entry; plugin customizers run after and observe a list
///    pre-populated with the OSS defaults.
/// 3. Defensively copy each per-phase list to an immutable [List] and freeze
///    the map.
///
/// `QueryEnvironment` reads `rulesFor(phase)` and applies per-query
/// `usePlannerRules` / `skipPlannerRules` filters on top.
public final class PinotRuleSet {
  /// The phases whose rules `QueryEnvironment#getOptProgram` filters by name. Keep both in sync.
  private static final List<Phase> CONFIGURABLE_PHASES =
      List.of(Phase.BASIC, Phase.FILTER_PUSHDOWN, Phase.PROJECT_PUSHDOWN, Phase.PRUNE);

  private final Map<Phase, List<RelOptRule>> _rulesByPhase;

  /// Builds a rule set from the supplied customizers. Customizers run in the
  /// order of the iterable; the framework freezes the per-phase lists after
  /// every customizer has run.
  public PinotRuleSet(Iterable<RuleSetCustomizer> customizers) {
    EnumMap<Phase, List<RelOptRule>> mutable = new EnumMap<>(Phase.class);
    for (Phase phase : Phase.values()) {
      mutable.put(phase, new ArrayList<>());
    }
    for (RuleSetCustomizer customizer : customizers) {
      for (Phase phase : Phase.values()) {
        customizer.customize(phase, mutable.get(phase));
      }
    }
    EnumMap<Phase, List<RelOptRule>> frozen = new EnumMap<>(Phase.class);
    for (Map.Entry<Phase, List<RelOptRule>> entry : mutable.entrySet()) {
      frozen.put(entry.getKey(), List.copyOf(entry.getValue()));
    }
    _rulesByPhase = Collections.unmodifiableMap(frozen);
  }

  /// Discovers every [RuleSetCustomizer] via [ServiceLoader] and builds a
  /// rule set from them. Used by [#defaultInstance()] and by callers that
  /// don't have an externally-managed customizer list.
  ///
  /// Discovery order:
  /// 1. Application-classpath customizers (context classloader) — picks up
  ///    [DefaultRuleSetCustomizer] and any customizer bundled with the broker.
  /// 2. Plugin classloaders enumerated by [PluginManager#getPluginClassLoaders()] —
  ///    picks up customizers registered in plugin JARs via
  ///    `META-INF/services/org.apache.pinot.query.planner.spi.RuleSetCustomizer`.
  ///
  /// Call after all plugins have been loaded via [PluginManager]; plugins loaded
  /// after this method returns will not be included.
  public static PinotRuleSet loadFromServiceLoader() {
    List<RuleSetCustomizer> customizers = new ArrayList<>();
    // Dedup by class name: the context classloader and a plugin classloader may both see the same
    // META-INF/services file if their classpaths overlap (e.g. fat-jar + plugin realm).
    Set<String> seen = new LinkedHashSet<>();
    for (RuleSetCustomizer customizer : ServiceLoader.load(RuleSetCustomizer.class)) {
      if (seen.add(customizer.getClass().getName())) {
        customizers.add(customizer);
      }
    }
    for (ClassLoader pluginClassLoader : PluginManager.get().getPluginClassLoaders()) {
      for (RuleSetCustomizer customizer : ServiceLoader.load(RuleSetCustomizer.class, pluginClassLoader)) {
        if (seen.add(customizer.getClass().getName())) {
          customizers.add(customizer);
        }
      }
    }
    return new PinotRuleSet(customizers);
  }

  /// Lazily-initialized process-wide singleton built from the
  /// `ServiceLoader`-discovered customizers. Used as the `@Value.Default` of
  /// `QueryEnvironment.Config#getRuleSet()` so per-query `Config` instances
  /// don't repeat the discovery work.
  public static PinotRuleSet defaultInstance() {
    return DefaultInstanceHolder.INSTANCE;
  }

  /// Returns the rule list for the given phase, after every customization
  /// was applied. Per-query filtering by `usePlannerRules` /
  /// `skipPlannerRules` is the caller's responsibility (see
  /// `QueryEnvironment#getOptProgram`).
  public List<RelOptRule> rulesFor(Phase phase) {
    return _rulesByPhase.getOrDefault(phase, List.of());
  }

  /// Returns the names of the rules that can be enabled and disabled by name. The rules of the post-logical phases are
  /// not included, because the planner does not filter them by name.
  public Set<String> getConfigurableRuleNames() {
    Set<String> names = new LinkedHashSet<>();
    for (Phase phase : CONFIGURABLE_PHASES) {
      for (RelOptRule rule : rulesFor(phase)) {
        names.add(rule.toString());
      }
    }
    return names;
  }

  private static final class DefaultInstanceHolder {
    static final PinotRuleSet INSTANCE = loadFromServiceLoader();
  }
}
