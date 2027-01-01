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
package org.apache.pinot.query.runtime.operator.window.range;

import java.util.ArrayList;
import java.util.List;
import javax.annotation.Nullable;
import org.apache.calcite.rel.RelFieldCollation;
import org.apache.pinot.common.utils.DataSchema;
import org.apache.pinot.query.planner.logical.RexExpression;
import org.apache.pinot.query.runtime.operator.window.RangeWindowFrameBounds;
import org.apache.pinot.query.runtime.operator.window.WindowFrame;


public class RankWindowFunction extends RankBasedWindowFunction {

  public RankWindowFunction(RexExpression.FunctionCall aggCall, DataSchema inputSchema,
      List<RelFieldCollation> collations, WindowFrame windowFrame) {
    super(aggCall, inputSchema, collations, windowFrame);
  }

  @Override
  public List<Object> processRows(List<Object[]> rows, @Nullable RangeWindowFrameBounds.Frames rangeFrames) {
    int numRows = rows.size();
    List<Object> result = new ArrayList<>(numRows);
    Object[] prevRow = null;
    int rank = 1;
    for (int i = 0; i < numRows; i++) {
      Object[] row = rows.get(i);
      if (prevRow != null && compareRows(prevRow, row) != 0) {
        rank = i + 1;
      }
      result.add(rank);
      prevRow = row;
    }
    return result;
  }
}
