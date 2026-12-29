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

import com.google.common.base.Preconditions;
import org.apache.calcite.rel.RelDistribution;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.core.Exchange;
import org.apache.calcite.rel.core.Join;
import org.apache.pinot.calcite.rel.hint.PinotHintOptions;


/// Rejects the plans that can repeat the rows of a table hinted `is_replicated='true'`.
///
/// Every worker that scans such a table reads the whole table, so the only exchange that does not repeat its rows is a
/// LOCAL one into a join, where the rows of the other side decide which worker emits a joined row. The join is a hash
/// join, or a dynamic broadcast join that reads the table as its right side. A lookup join emits each left row it
/// receives, so it does not count.
///
/// The join also has to know which rows each worker holds, so the rows must not be [ReplicatedScan.Rows#UNKNOWN].
///
/// This class is stateless and thread-safe.
public class ReplicatedTableValidator {
  private ReplicatedTableValidator() {
  }

  /// Validates a plan that has all its exchanges.
  ///
  /// @throws IllegalArgumentException if the rows of a replicated table are sent other than LOCAL into a join, or are
  ///         [ReplicatedScan.Rows#UNKNOWN]
  public static void validate(RelNode root) {
    ReplicatedScan replicatedScan = ReplicatedScan.find(root);
    if (replicatedScan != null) {
      throw cannotSend(replicatedScan, "the broker");
    }
    validateExchanges(root);
  }

  private static void validateExchanges(RelNode receiver) {
    for (RelNode input : receiver.getInputs()) {
      if (input instanceof Exchange exchange) {
        ReplicatedScan replicatedScan = ReplicatedScan.find(exchange.getInput());
        if (replicatedScan != null) {
          validateExchange(replicatedScan, exchange, receiver);
        }
      }
      validateExchanges(input);
    }
  }

  private static void validateExchange(ReplicatedScan replicatedScan, Exchange exchange, RelNode receiver) {
    if (!isLocalExchangeIntoJoin(exchange, receiver)) {
      throw cannotSend(replicatedScan,
          receiver.getRelTypeName() + " through a " + exchange.getDistribution() + " exchange");
    }
    Preconditions.checkArgument(replicatedScan.rows() != ReplicatedScan.Rows.UNKNOWN,
        "Cannot tell which rows of table: %s each worker holds: the table is hinted is_replicated='true', and before "
            + "its rows reach the join they go through an operator that does not support such a table, or an "
            + "expression whose value differs on each worker, like RAND() or the $hostName column. Remove the hint",
        getTableName(replicatedScan));
  }

  private static boolean isLocalExchangeIntoJoin(Exchange exchange, RelNode receiver) {
    return exchange.getDistribution().getType() == RelDistribution.Type.SINGLETON
        && receiver instanceof Join join
        && !PinotHintOptions.JoinHintOptions.useLookupJoinStrategy(join);
  }

  private static IllegalArgumentException cannotSend(ReplicatedScan replicatedScan, String receiver) {
    return new IllegalArgumentException(String.format(
        "Cannot send the rows of table: %s to %s: the table is hinted is_replicated='true', so each row would be "
            + "repeated once per worker that scans it. Only a hash join or a dynamic broadcast join can read the "
            + "table, with distribution type 'local'. A dynamic broadcast join only takes the type from a hint that "
            + "also sets join_strategy='dynamic_broadcast'. Remove the is_replicated hint for any other use",
        getTableName(replicatedScan), receiver));
  }

  private static String getTableName(ReplicatedScan replicatedScan) {
    return String.join(".", replicatedScan.scan().getTable().getQualifiedName());
  }
}
