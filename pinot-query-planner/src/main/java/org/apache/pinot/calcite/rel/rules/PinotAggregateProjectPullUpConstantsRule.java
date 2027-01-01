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
package org.apache.pinot.calcite.rel.rules;

import org.apache.calcite.plan.RelOptRuleCall;
import org.apache.calcite.rel.core.Aggregate;
import org.apache.calcite.rel.rules.AggregateProjectPullUpConstantsRule;


/// [AggregateProjectPullUpConstantsRule] that keeps a group key that can hold an `ARRAY_TO_MV` value, see
/// [PinotRuleUtils#arrayToMvColumns].
///
/// The Calcite rule removes a group key that the input predicates make constant, for example `m = 'a'`, and projects
/// the constant instead. For an `ARRAY_TO_MV` column, such a predicate does not make the column constant: each row has
/// several values, and the leaf stage matches the row when any value matches. For example,
/// `m IN (SELECT id FROM t WHERE id = 'a')` with `m` an alias of `ARRAY_TO_MV(tags)` gives the semi-join the
/// predicate `m = 'a'`, but `GROUP BY grp, m` must still give one group for each value of the matching rows, for
/// example `b` for a row with the values `a` and `b`.
///
/// When a group key can hold an `ARRAY_TO_MV` value, the rule does nothing for that aggregate. Otherwise it is the
/// Calcite rule. Skipping only keeps a group key, so it never changes the rows of a query.
public class PinotAggregateProjectPullUpConstantsRule extends AggregateProjectPullUpConstantsRule {

  public static PinotAggregateProjectPullUpConstantsRule instanceWithDescription(String description) {
    return new PinotAggregateProjectPullUpConstantsRule((Config) Config.ANY.withDescription(description));
  }

  private PinotAggregateProjectPullUpConstantsRule(Config config) {
    super(config);
  }

  @Override
  public boolean matches(RelOptRuleCall call) {
    Aggregate aggregate = call.rel(0);
    return !PinotRuleUtils.arrayToMvColumns(aggregate.getInput()).intersects(aggregate.getGroupSet());
  }
}
