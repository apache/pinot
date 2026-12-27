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
package org.apache.pinot.query.runtime.operator;

import com.google.common.base.Preconditions;
import java.util.ArrayList;
import java.util.List;
import javax.annotation.Nullable;
import org.apache.pinot.common.datatable.StatMap;
import org.apache.pinot.common.utils.DataSchema;
import org.apache.pinot.common.utils.config.QueryOptionsUtils;
import org.apache.pinot.query.planner.logical.RexExpression;
import org.apache.pinot.query.planner.plannode.ProjectNode;
import org.apache.pinot.query.runtime.blocks.MseBlock;
import org.apache.pinot.query.runtime.blocks.RowHeapDataBlock;
import org.apache.pinot.query.runtime.operator.operands.TransformOperand;
import org.apache.pinot.query.runtime.operator.operands.TransformOperandFactory;
import org.apache.pinot.query.runtime.plan.OpChainExecutionContext;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;


/// This basic `TransformOperator` implement basic transformations.
///
/// This operator performs three kinds of transform
/// - InputRef transform, which reads from certain input column based on column index
/// - Literal transform, which outputs literal value
/// - Function transform, which runs a function on function operands. Function operands and be any of 3 the transform.
/// Note: Function transform only runs functions from v1 engine scalar function factory, which only does argument count
/// and canonicalized function name matching (lower case).
public class TransformOperator extends MultiStageOperator {
  private static final Logger LOGGER = LoggerFactory.getLogger(TransformOperator.class);
  private static final String EXPLAIN_NAME = "TRANSFORM";

  private final MultiStageOperator _input;
  private final List<TransformOperand> _transformOperandsList;
  private final int _resultColumnSize;
  // TODO: Check type matching between resultSchema and the actual result.
  private final DataSchema _resultSchema;
  /// When every projection is a column reference, the input column of each output column. A block is then projected
  /// as a view instead of being copied row by row. Null otherwise.
  @Nullable
  private final int[] _columnMap;
  private final StatMap<StatKey> _statMap = new StatMap<>(StatKey.class);

  public TransformOperator(OpChainExecutionContext context, MultiStageOperator input, DataSchema inputSchema,
      ProjectNode node) {
    super(context);
    _input = input;
    List<RexExpression> projects = node.getProjects();
    _resultColumnSize = projects.size();
    _resultSchema = node.getDataSchema();
    _columnMap = toColumnMap(projects, inputSchema);
    if (_columnMap != null) {
      // Blocks are projected as views, so the operands are never used.
      _transformOperandsList = List.of();
    } else {
      _transformOperandsList = new ArrayList<>(_resultColumnSize);
      boolean nullHandlingEnabled = QueryOptionsUtils.isNullHandlingEnabled(context.getOpChainMetadata());
      for (RexExpression rexExpression : projects) {
        _transformOperandsList.add(
            TransformOperandFactory.getTransformOperand(rexExpression, inputSchema, nullHandlingEnabled));
      }
    }
  }

  /// Returns the input column of each output column when every projection is a column reference, or null otherwise.
  /// Fails on a reference to a column that the input does not have, as the operand of the reference would.
  @Nullable
  private static int[] toColumnMap(List<RexExpression> projects, DataSchema inputSchema) {
    int[] columnMap = new int[projects.size()];
    for (int i = 0; i < columnMap.length; i++) {
      if (!(projects.get(i) instanceof RexExpression.InputRef)) {
        return null;
      }
      int index = ((RexExpression.InputRef) projects.get(i)).getIndex();
      Preconditions.checkArgument(index >= 0 && index < inputSchema.size(),
          "Column reference %s is out of the bounds of the input schema with %s columns", index, inputSchema.size());
      columnMap[i] = index;
    }
    return columnMap;
  }

  @Override
  public void registerExecution(long time, int numRows, long memoryUsedBytes, long gcTimeMs) {
    _statMap.merge(StatKey.EXECUTION_TIME_MS, time);
    _statMap.merge(StatKey.EMITTED_ROWS, numRows);
    _statMap.merge(StatKey.ALLOCATED_MEMORY_BYTES, memoryUsedBytes);
    _statMap.merge(StatKey.GC_TIME_MS, gcTimeMs);
  }

  @Override
  protected Logger logger() {
    return LOGGER;
  }

  @Override
  public List<MultiStageOperator> getChildOperators() {
    return List.of(_input);
  }

  @Override
  public Type getOperatorType() {
    return Type.TRANSFORM;
  }

  @Override
  public String toExplainString() {
    return EXPLAIN_NAME;
  }

  @Override
  protected MseBlock getNextBlock() {
    MseBlock block = _input.nextBlock();
    if (block.isEos()) {
      return block;
    }
    MseBlock.Data dataBlock = (MseBlock.Data) block;
    if (_columnMap != null) {
      // ReferenceOperand returns the input value unchanged, so a view gives the same rows without copying them now.
      // A remote mailbox serializes the view without creating the rows at all.
      return dataBlock.asRowHeap().project(_columnMap, _resultSchema);
    }
    List<Object[]> container = dataBlock.asRowHeap().getRows();
    List<Object[]> resultRows = new ArrayList<>(container.size());
    for (Object[] row : container) {
      Object[] resultRow = new Object[_resultColumnSize];
      for (int i = 0; i < _resultColumnSize; i++) {
        resultRow[i] = _transformOperandsList.get(i).apply(row);
      }
      resultRows.add(resultRow);
    }
    return new RowHeapDataBlock(resultRows, _resultSchema);
  }

  @Override
  public StatMap<StatKey> copyStatMaps() {
    return new StatMap<>(_statMap);
  }

  public enum StatKey implements StatMap.Key {
    EXECUTION_TIME_MS(StatMap.Type.LONG) {
      @Override
      public boolean includeDefaultInJson() {
        return true;
      }
    },
    EMITTED_ROWS(StatMap.Type.LONG),
    /// Allocated memory in bytes for this operator or its children in the same stage.
    ALLOCATED_MEMORY_BYTES(StatMap.Type.LONG),
    /// Time spent on GC while this operator or its children in the same stage were running.
    GC_TIME_MS(StatMap.Type.LONG);

    private final StatMap.Type _type;

    StatKey(StatMap.Type type) {
      _type = type;
    }

    @Override
    public StatMap.Type getType() {
      return _type;
    }
  }
}
