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
package org.apache.pinot.query.runtime.operator.window.aggregate;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import javax.annotation.Nullable;
import org.apache.calcite.rel.RelFieldCollation;
import org.apache.pinot.common.utils.DataSchema;
import org.apache.pinot.core.data.table.Key;
import org.apache.pinot.query.planner.logical.RexExpression;
import org.apache.pinot.query.planner.plannode.WindowNode;
import org.apache.pinot.query.runtime.operator.utils.AggregationUtils;
import org.apache.pinot.query.runtime.operator.window.RangeWindowFrameBounds;
import org.apache.pinot.query.runtime.operator.window.WindowFrame;
import org.apache.pinot.query.runtime.operator.window.WindowFunction;


public class AggregateWindowFunction extends WindowFunction {
  private final WindowValueAggregator<Object> _windowValueAggregator;
  private final String _functionName;

  public AggregateWindowFunction(RexExpression.FunctionCall aggCall, DataSchema inputSchema,
      List<RelFieldCollation> collations, WindowFrame windowFrame) {
    super(aggCall, inputSchema, collations, windowFrame);
    _functionName = aggCall.getFunctionName();
    // Removal support is required for sliding ROWS frames and whenever an EXCLUDE clause takes values out of a frame.
    boolean nonDefaultExclude = !windowFrame.isExcludeNoOthers();
    // Removal is also required for a RANGE frame with an offset bound, which slides over the ORDER BY value.
    boolean supportRemoval = nonDefaultExclude || windowFrame.isRangeOffsetFrame() || (windowFrame.isRowType() && !(
        windowFrame.isUnboundedPreceding() && windowFrame.isUnboundedFollowing()));
    _windowValueAggregator = WindowValueAggregatorFactory.getWindowValueAggregator(_functionName, _dataType,
        supportRemoval, nonDefaultExclude);
  }

  @Override
  public final List<Object> processRows(List<Object[]> rows, @Nullable RangeWindowFrameBounds.Frames rangeFrames) {
    _windowValueAggregator.clear();
    if (_windowFrame.isRangeOffsetFrame()) {
      return _windowFrame.isExcludeNoOthers() ? processRangeOffsetWindow(rows, rangeFrames)
          : processRangeOffsetWindowWithExclude(rows, rangeFrames);
    }
    if (_windowFrame.isExcludeNoOthers()) {
      return _windowFrame.isRowType() ? processRowsWindow(rows) : processRangeWindow(rows);
    }
    return _windowFrame.isRowType() ? processRowsWindowWithExclude(rows) : processRangeWindowWithExclude(rows);
  }

  /// Process windows where both ends are unbounded. Both ROWS and RANGE windows can be processed similarly.
  private List<Object> processUnboundedPrecedingAndFollowingWindow(List<Object[]> rows) {
    // Process all rows at once
    for (Object[] row : rows) {
      _windowValueAggregator.addValue(extractValueFromRow(row));
    }
    return Collections.nCopies(rows.size(), _windowValueAggregator.getCurrentAggregatedValue());
  }

  private List<Object> processRowsWindow(List<Object[]> rows) {
    if (_windowFrame.isUnboundedPreceding() && _windowFrame.isUnboundedFollowing()) {
      return processUnboundedPrecedingAndFollowingWindow(rows);
    }

    int numRows = rows.size();

    int lowerBound = _windowFrame.getLowerBound();
    int upperBound = Math.min(_windowFrame.getUpperBound(), numRows - 1);

    // Add elements from first window
    for (int i = Math.max(0, lowerBound); i <= upperBound; i++) {
      _windowValueAggregator.addValue(extractValueFromRow(rows.get(i)));
    }

    List<Object> result = new ArrayList<>(numRows);
    for (int i = 0; i < numRows; i++) {
      if (lowerBound >= numRows) {
        // Fill the remaining rows with null since all subsequent windows will be out of bounds
        for (int j = i; j < numRows; j++) {
          result.add(null);
        }
        return result;
      }
      result.add(_windowValueAggregator.getCurrentAggregatedValue());

      // Slide the window forward by one
      if (lowerBound >= 0) {
        _windowValueAggregator.removeValue(extractValueFromRow(rows.get(lowerBound)));
      }
      lowerBound++;

      if (upperBound < numRows - 1) {
        upperBound++;
        if (upperBound >= 0) {
          _windowValueAggregator.addValue(extractValueFromRow(rows.get(upperBound)));
        }
      }
    }
    return result;
  }

  private List<Object> processRangeWindow(List<Object[]> rows) {
    // A RANGE frame with an offset PRECEDING / FOLLOWING bound is handled by processRangeOffsetWindow, so here the
    // lower bound is either UNBOUNDED PRECEDING or CURRENT ROW and the upper bound is either UNBOUNDED FOLLOWING or
    // CURRENT ROW.

    if (_windowFrame.isUnboundedPreceding() && _windowFrame.isUnboundedFollowing()) {
      return processUnboundedPrecedingAndFollowingWindow(rows);
    }

    List<Object> results = new ArrayList<>(rows.size());
    if (_windowFrame.isUnboundedPreceding() && _windowFrame.isUpperBoundCurrentRow()) {
      // The window frame is RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW - this means that the result for rows
      // with the same order key will be the same - equal to the aggregated result from the first row of the partition
      // to the last row with that order key.
      Map<Key, Object> keyedResult = new HashMap<>();
      for (Object[] row : rows) {
        Key orderKey = AggregationUtils.extractRowKey(row, _orderKeys);
        _windowValueAggregator.addValue(extractValueFromRow(row));
        keyedResult.put(orderKey, _windowValueAggregator.getCurrentAggregatedValue());
      }

      for (Object[] row : rows) {
        Key orderKey = AggregationUtils.extractRowKey(row, _orderKeys);
        results.add(keyedResult.get(orderKey));
      }
      return results;
    } else if (_windowFrame.isLowerBoundCurrentRow() && _windowFrame.isUnboundedFollowing()) {
      // The window frame is RANGE BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING - this means that the result for rows
      // with the same order key will be the same - equal to the aggregated result from the first row with that order
      // key to the last row of the partition.
      Map<Key, Object> keyedResult = new HashMap<>();
      // Do a reverse iteration
      for (int i = rows.size() - 1; i >= 0; i--) {
        Object[] row = rows.get(i);
        Key orderKey = AggregationUtils.extractRowKey(row, _orderKeys);
        _windowValueAggregator.addValue(extractValueFromRow(row));
        keyedResult.put(orderKey, _windowValueAggregator.getCurrentAggregatedValue());
      }

      for (Object[] row : rows) {
        Key orderKey = AggregationUtils.extractRowKey(row, _orderKeys);
        results.add(keyedResult.get(orderKey));
      }
      return results;
    } else if (_windowFrame.isLowerBoundCurrentRow() && _windowFrame.isUpperBoundCurrentRow()) {
      // The window frame is RANGE BETWEEN CURRENT ROW AND CURRENT ROW - this means that the result for rows with the
      // same order key will be the same - equal to the aggregated result from the first row with that order key to the
      // last row with that order key.
      Map<Key, WindowValueAggregator<Object>> keyedAggregator = new HashMap<>();
      for (Object[] row : rows) {
        Key orderKey = AggregationUtils.extractRowKey(row, _orderKeys);
        keyedAggregator.computeIfAbsent(orderKey,
                k -> WindowValueAggregatorFactory.getWindowValueAggregator(_functionName, _dataType, false))
            .addValue(extractValueFromRow(row));
      }

      for (Object[] row : rows) {
        Key orderKey = AggregationUtils.extractRowKey(row, _orderKeys);
        results.add(keyedAggregator.get(orderKey).getCurrentAggregatedValue());
      }
      return results;
    } else {
      throw new IllegalStateException("Unexpected RANGE window frame: " + _windowFrame);
    }
  }

  /// RANGE frame with an offset PRECEDING / FOLLOWING bound (e.g. `RANGE BETWEEN 5 PRECEDING AND 5 FOLLOWING`). Slides
  /// the aggregator over the base frames. Both ends of the frame only move forward from one row to the next, so each
  /// row is added and removed at most once: O(n) aggregator updates per partition.
  private List<Object> processRangeOffsetWindow(List<Object[]> rows, RangeWindowFrameBounds.Frames rangeFrames) {
    int numRows = rows.size();
    int[] starts = rangeFrames.getStarts();
    int[] ends = rangeFrames.getEnds();

    List<Object> result = new ArrayList<>(numRows);
    // The aggregator currently holds the rows in [curLeft, curRight - 1]. Both pointers only move forward.
    int curLeft = 0;
    int curRight = 0;
    for (int i = 0; i < numRows; i++) {
      int start = starts[i];
      int end = ends[i];
      while (curRight <= end) {
        _windowValueAggregator.addValue(extractValueFromRow(rows.get(curRight)));
        curRight++;
      }
      // The start is at most one row after the end (see RangeWindowFrameBounds.Frames), so every row before the start
      // is in the aggregator at this point.
      while (curLeft < start) {
        _windowValueAggregator.removeValue(extractValueFromRow(rows.get(curLeft)));
        curLeft++;
      }
      // When the frame is empty (start > end) the aggregator holds no values and returns the identity (NULL for
      // SUM/AVG/MIN/MAX, 0 for COUNT), matching standard SQL semantics.
      result.add(_windowValueAggregator.getCurrentAggregatedValue());
    }
    return result;
  }

  /// ROWS frame with a non-default EXCLUDE clause. Slides the aggregator over the base frames like
  /// [#processRowsWindow], but keeps the rows that the EXCLUDE clause takes out of the frame of the current row out of
  /// the aggregator. These excluded rows are the peer group of the current row, without the current row itself for
  /// EXCLUDE TIES. When a row starts a new peer group, the excluded rows of the previous group that are in the frame
  /// are added back and the excluded rows of the new group that are in the frame are removed. Each group is added back
  /// and removed at most once, so this does O(n) aggregator updates per partition for peer groups of any size. EXCLUDE
  /// CURRENT ROW is handled with groups of one row.
  private List<Object> processRowsWindowWithExclude(List<Object[]> rows) {
    int numRows = rows.size();
    WindowNode.WindowExclusion exclude = _windowFrame.getExclude();
    boolean ties = exclude == WindowNode.WindowExclusion.TIES;
    // EXCLUDE CURRENT ROW needs no peer groups: each row is handled as a group of one row
    int[] peerEnd = null;
    if (needsPeerBoundaries(exclude)) {
      peerEnd = new int[numRows];
      computePeerBoundaries(rows, null, peerEnd);
    }

    int lowerBound = _windowFrame.getLowerBound();
    int upperBound = Math.min(_windowFrame.getUpperBound(), numRows - 1);
    addValues(rows, Math.max(0, lowerBound), upperBound);

    Object[] results = new Object[numRows];
    // The excluded rows are the rows of the peer group [groupStart, groupEnd] other than keptRow (the current row for
    // EXCLUDE TIES, -1 otherwise). No row is excluded before the first row.
    int groupStart = 0;
    int groupEnd = -1;
    for (int i = 0; i < numRows; i++) {
      if (lowerBound >= numRows) {
        // All the remaining frames are out of bounds, so their results stay null
        break;
      }
      int frameStart = Math.max(0, lowerBound);
      int frameEnd = upperBound;
      int keptRow = ties ? i : -1;
      if (i > groupEnd) {
        // The row starts a new peer group: add back the excluded rows of the previous group and remove the excluded
        // rows of the new group
        int previousKeptRow = ties ? i - 1 : -1;
        for (int j = Math.max(groupStart, frameStart); j <= Math.min(groupEnd, frameEnd); j++) {
          if (j != previousKeptRow) {
            _windowValueAggregator.addValue(extractValueFromRow(rows.get(j)));
          }
        }
        groupStart = i;
        groupEnd = peerEnd != null ? peerEnd[i] : i;
        for (int j = Math.max(groupStart, frameStart); j <= Math.min(groupEnd, frameEnd); j++) {
          if (j != keptRow) {
            _windowValueAggregator.removeValue(extractValueFromRow(rows.get(j)));
          }
        }
      } else if (ties) {
        // Same peer group with EXCLUDE TIES: the previous row is now excluded and the current row is not
        if (i - 1 >= frameStart && i - 1 <= frameEnd) {
          _windowValueAggregator.removeValue(extractValueFromRow(rows.get(i - 1)));
        }
        if (i >= frameStart && i <= frameEnd) {
          _windowValueAggregator.addValue(extractValueFromRow(rows.get(i)));
        }
      }
      results[i] = _windowValueAggregator.getCurrentAggregatedValue();

      // Slide the frame forward by one row. The excluded rows are not in the aggregator.
      if (lowerBound >= 0 && !isExcludedRow(lowerBound, groupStart, groupEnd, keptRow)) {
        _windowValueAggregator.removeValue(extractValueFromRow(rows.get(lowerBound)));
      }
      lowerBound++;
      if (upperBound < numRows - 1) {
        upperBound++;
        if (upperBound >= 0 && !isExcludedRow(upperBound, groupStart, groupEnd, keptRow)) {
          _windowValueAggregator.addValue(extractValueFromRow(rows.get(upperBound)));
        }
      }
    }
    return Arrays.asList(results);
  }

  /// Whether row `j` is in the peer group `[groupStart, groupEnd]` and is not `keptRow`.
  private static boolean isExcludedRow(int j, int groupStart, int groupEnd, int keptRow) {
    return j >= groupStart && j <= groupEnd && j != keptRow;
  }

  /// RANGE frame whose bounds are UNBOUNDED or CURRENT ROW, with a non-default EXCLUDE clause. The base frame of a row
  /// depends only on its peer group, so the aggregator is built peer group by peer group and
  /// [#setPeerGroupResultsWithExclude] applies the EXCLUDE clause once per group: O(n) aggregator updates per
  /// partition for peer groups of any size.
  private List<Object> processRangeWindowWithExclude(List<Object[]> rows) {
    int numRows = rows.size();
    int[] peerStart = new int[numRows];
    int[] peerEnd = new int[numRows];
    computePeerBoundaries(rows, peerStart, peerEnd);

    boolean lowerCurrentRow = _windowFrame.isLowerBoundCurrentRow();
    boolean upperCurrentRow = _windowFrame.isUpperBoundCurrentRow();
    WindowNode.WindowExclusion exclude = _windowFrame.getExclude();
    Object[] results = new Object[numRows];

    if (_windowFrame.isUnboundedPreceding() && _windowFrame.isUnboundedFollowing()) {
      // Frame = whole partition for every row
      addValues(rows, 0, numRows - 1);
      for (int groupStart = 0; groupStart < numRows; groupStart = peerEnd[groupStart] + 1) {
        int groupEnd = peerEnd[groupStart];
        setPeerGroupResultsWithExclude(rows, groupStart, groupEnd, true, exclude, results);
      }
    } else if (_windowFrame.isUnboundedPreceding() && upperCurrentRow) {
      // Frame of a group = [0, groupEnd]; the aggregator is built group by group
      for (int groupStart = 0; groupStart < numRows; groupStart = peerEnd[groupStart] + 1) {
        int groupEnd = peerEnd[groupStart];
        addValues(rows, groupStart, groupEnd);
        setPeerGroupResultsWithExclude(rows, groupStart, groupEnd, true, exclude, results);
      }
    } else if (lowerCurrentRow && _windowFrame.isUnboundedFollowing()) {
      // Frame of a group = [groupStart, numRows - 1]; the aggregator is built group by group, from the last group to
      // the first, so that the base frame only grows
      for (int groupEnd = numRows - 1; groupEnd >= 0; groupEnd = peerStart[groupEnd] - 1) {
        int groupStart = peerStart[groupEnd];
        addValues(rows, groupStart, groupEnd);
        setPeerGroupResultsWithExclude(rows, groupStart, groupEnd, true, exclude, results);
      }
    } else if (lowerCurrentRow && upperCurrentRow) {
      // Frame of a group = the group; each group is loaded separately
      for (int groupStart = 0; groupStart < numRows; groupStart = peerEnd[groupStart] + 1) {
        int groupEnd = peerEnd[groupStart];
        addValues(rows, groupStart, groupEnd);
        setPeerGroupResultsWithExclude(rows, groupStart, groupEnd, true, exclude, results);
        removeValues(rows, groupStart, groupEnd);
      }
    } else {
      throw new IllegalStateException("Unexpected RANGE window frame: " + _windowFrame);
    }
    return Arrays.asList(results);
  }

  /// RANGE frame with an offset PRECEDING / FOLLOWING bound and a non-default EXCLUDE clause. Slides the aggregator
  /// over the base frames like [#processRangeOffsetWindow] and applies the EXCLUDE clause on top with
  /// [#setPeerGroupResultsWithExclude]. The aggregator supports arbitrary removal (MIN / MAX use a sorted multiset)
  /// since EXCLUDE re-adds removed values.
  private List<Object> processRangeOffsetWindowWithExclude(List<Object[]> rows,
      RangeWindowFrameBounds.Frames rangeFrames) {
    int numRows = rows.size();
    int[] starts = rangeFrames.getStarts();
    int[] ends = rangeFrames.getEnds();
    WindowNode.WindowExclusion exclude = _windowFrame.getExclude();
    // EXCLUDE CURRENT ROW needs no peer groups: each row is handled as a group of one row
    int[] peerEnd = null;
    if (needsPeerBoundaries(exclude)) {
      peerEnd = new int[numRows];
      computePeerBoundaries(rows, null, peerEnd);
    }

    Object[] results = new Object[numRows];
    // The aggregator holds the base frame [curLeft, curRight - 1]; both pointers only move forward.
    int curLeft = 0;
    int curRight = 0;
    int groupStart = 0;
    while (groupStart < numRows) {
      int groupEnd = peerEnd != null ? peerEnd[groupStart] : groupStart;
      int start = starts[groupStart];
      int end = ends[groupStart];
      while (curRight <= end) {
        _windowValueAggregator.addValue(extractValueFromRow(rows.get(curRight)));
        curRight++;
      }
      while (curLeft < start) {
        _windowValueAggregator.removeValue(extractValueFromRow(rows.get(curLeft)));
        curLeft++;
      }
      // The group can be out of its base frame (e.g. for RANGE BETWEEN 2 PRECEDING AND 1 PRECEDING)
      setPeerGroupResultsWithExclude(rows, groupStart, groupEnd, start <= groupStart && groupEnd <= end, exclude,
          results);
      groupStart = groupEnd + 1;
    }
    return Arrays.asList(results);
  }

  /// Puts the result of each row of the peer group `[groupStart, groupEnd]` in `results`, when the aggregator holds the
  /// base frame of the group. In a RANGE frame, peers have the same ORDER BY key, so they have the same base frame, and
  /// the group is either all in that base frame (`groupInFrame`) or all out of it.
  ///
  /// This does O(group size) aggregator updates, and none for a group of one row with EXCLUDE GROUP or TIES. On return,
  /// the aggregator holds the base frame again.
  private void setPeerGroupResultsWithExclude(List<Object[]> rows, int groupStart, int groupEnd, boolean groupInFrame,
      WindowNode.WindowExclusion exclude, Object[] results) {
    if (!groupInFrame) {
      // The EXCLUDE clause takes no row out of the base frame
      Arrays.fill(results, groupStart, groupEnd + 1, _windowValueAggregator.getCurrentAggregatedValue());
      return;
    }
    switch (exclude) {
      case CURRENT_ROW:
        // Each row takes out only its own value
        for (int i = groupStart; i <= groupEnd; i++) {
          Object value = extractValueFromRow(rows.get(i));
          _windowValueAggregator.removeValue(value);
          results[i] = _windowValueAggregator.getCurrentAggregatedValue();
          _windowValueAggregator.addValue(value);
        }
        break;
      case GROUP:
        // All the rows of the group have the same result
        removeValues(rows, groupStart, groupEnd);
        Arrays.fill(results, groupStart, groupEnd + 1, _windowValueAggregator.getCurrentAggregatedValue());
        addValues(rows, groupStart, groupEnd);
        break;
      case TIES:
        // Each row keeps its own value: take out the group without its first row, then move the kept row through the
        // group
        removeValues(rows, groupStart + 1, groupEnd);
        results[groupStart] = _windowValueAggregator.getCurrentAggregatedValue();
        for (int i = groupStart + 1; i <= groupEnd; i++) {
          _windowValueAggregator.removeValue(extractValueFromRow(rows.get(i - 1)));
          _windowValueAggregator.addValue(extractValueFromRow(rows.get(i)));
          results[i] = _windowValueAggregator.getCurrentAggregatedValue();
        }
        addValues(rows, groupStart, groupEnd - 1);
        break;
      default:
        throw new IllegalStateException("Unsupported WindowExclusion: " + exclude);
    }
  }

  /// Adds the values of the rows `[from, to]` to the aggregator. Does nothing when `from > to`.
  private void addValues(List<Object[]> rows, int from, int to) {
    for (int i = from; i <= to; i++) {
      _windowValueAggregator.addValue(extractValueFromRow(rows.get(i)));
    }
  }

  /// Removes the values of the rows `[from, to]` from the aggregator. Does nothing when `from > to`.
  private void removeValues(List<Object[]> rows, int from, int to) {
    for (int i = from; i <= to; i++) {
      _windowValueAggregator.removeValue(extractValueFromRow(rows.get(i)));
    }
  }
}
