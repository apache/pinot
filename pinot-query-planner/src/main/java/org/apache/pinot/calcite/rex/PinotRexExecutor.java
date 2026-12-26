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
package org.apache.pinot.calcite.rex;

import java.util.ArrayList;
import java.util.List;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexExecutor;
import org.apache.calcite.rex.RexNode;


/// Reduces constant Calcite [RexNode] expressions using Pinot's runtime semantics via [PinotConstantEvaluator],
/// without Janino code generation.
///
/// Unifies SQL-to-rel and `RexSimplify` constant folding with
/// [org.apache.pinot.calcite.rel.rules.PinotEvaluateLiteralRule] so folded literals match what Pinot's query runtime
/// produces on column values. Honors Calcite's all-or-nothing batch reduction contract: if evaluating any expression in
/// a batch throws, the entire batch is retained unchanged.
///
/// This executor holds no mutable state and is thread-safe.
public final class PinotRexExecutor implements RexExecutor {
  public static final PinotRexExecutor INSTANCE = new PinotRexExecutor();

  private PinotRexExecutor() {
  }

  @Override
  public void reduce(RexBuilder rexBuilder, List<RexNode> constExps, List<RexNode> reducedValues) {
    List<RexNode> evaluated = new ArrayList<>(constExps.size());
    try {
      for (RexNode expression : constExps) {
        evaluated.add(PinotConstantEvaluator.evaluateTreeForExecutor(expression, rexBuilder));
      }
    } catch (RuntimeException e) {
      // Calcite treats reduction as all-or-nothing: retain the entire batch unchanged when evaluation fails so
      // invalid literals or runtime-only expressions are not partially reduced.
      reducedValues.addAll(constExps);
      return;
    }
    reducedValues.addAll(evaluated);
  }
}
