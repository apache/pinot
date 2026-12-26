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
package org.apache.pinot.query.runtime.operator.window;

import com.google.common.base.Preconditions;
import javax.annotation.Nullable;
import org.apache.pinot.query.planner.plannode.WindowNode;


/// Defines the window frame to be used for a window function. The 'lowerBound' and 'upperBound' indicate the frame
/// boundaries to be used. The frame can be of two types: ROWS or RANGE. Optionally an `EXCLUDE` clause may
/// specify a subset of rows around the current row to be excluded from the frame.
///
/// The bounds of a ROWS frame are row offsets from the current row: [#getLowerBound()] / [#getUpperBound()].
///
/// The bounds of a RANGE frame are not row offsets, so those two methods reject a RANGE frame. Each bound of a RANGE
/// frame is one of:
/// - UNBOUNDED: [#isUnboundedPreceding()] / [#isUnboundedFollowing()]
/// - CURRENT ROW: [#isLowerBoundCurrentRow()] / [#isUpperBoundCurrentRow()]
/// - an offset (e.g. `RANGE BETWEEN 5 PRECEDING AND 5 FOLLOWING`): [#isLowerBoundRangeOffset()] /
///   [#isUpperBoundRangeOffset()]. The offset is a distance on the value of the single ORDER BY key
///   ([#getLowerRangeOffset()] / [#getUpperRangeOffset()]) in the PRECEDING or FOLLOWING direction
///   ([#isLowerRangeOffsetPreceding()] / [#isUpperRangeOffsetFollowing()]).
public class WindowFrame {
  // Enum to denote the FRAME type, can be either ROWS or RANGE types
  private final WindowNode.WindowFrameType _type;
  // Both these bounds are relative to current row; 0 means current row, -1 means previous row, 1 means next row, etc.
  // Integer.MIN_VALUE represents UNBOUNDED PRECEDING which is only allowed for the lower bound (ensured by Calcite).
  // Integer.MAX_VALUE represents UNBOUNDED FOLLOWING which is only allowed for the upper bound (ensured by Calcite).
  // For an offset bound of a RANGE frame, the int is not a row offset. It only gives the direction, as the plan sends
  // it: negative for PRECEDING and positive for FOLLOWING. The distance is in _lowerRangeOffset / _upperRangeOffset.
  private final int _lowerBound;
  private final int _upperBound;
  private final WindowNode.WindowExclusion _exclude;
  // The distance of an offset bound of a RANGE frame, on the value of the single ORDER BY key. Null for any other
  // bound. It is not negative (planning rejects a negative offset).
  @Nullable
  private final Number _lowerRangeOffset;
  @Nullable
  private final Number _upperRangeOffset;

  public WindowFrame(WindowNode.WindowFrameType type, int lowerBound, int upperBound,
      WindowNode.WindowExclusion exclude) {
    this(type, lowerBound, upperBound, exclude, null, null);
  }

  public WindowFrame(WindowNode.WindowFrameType type, int lowerBound, int upperBound,
      WindowNode.WindowExclusion exclude, @Nullable Number lowerRangeOffset, @Nullable Number upperRangeOffset) {
    _type = type;
    _lowerBound = lowerBound;
    _upperBound = upperBound;
    _exclude = exclude;
    _lowerRangeOffset = lowerRangeOffset;
    _upperRangeOffset = upperRangeOffset;
  }

  public boolean isUnboundedPreceding() {
    return _lowerBound == Integer.MIN_VALUE;
  }

  public boolean isUnboundedFollowing() {
    return _upperBound == Integer.MAX_VALUE;
  }

  public boolean isLowerBoundCurrentRow() {
    return _lowerBound == 0;
  }

  public boolean isUpperBoundCurrentRow() {
    return _upperBound == 0;
  }

  public boolean isRowType() {
    return _type == WindowNode.WindowFrameType.ROWS;
  }

  public boolean isRangeType() {
    return _type == WindowNode.WindowFrameType.RANGE;
  }

  /// Whether the lower bound is an offset PRECEDING / FOLLOWING bound of a RANGE frame.
  public boolean isLowerBoundRangeOffset() {
    return _lowerRangeOffset != null;
  }

  /// Whether the upper bound is an offset PRECEDING / FOLLOWING bound of a RANGE frame.
  public boolean isUpperBoundRangeOffset() {
    return _upperRangeOffset != null;
  }

  /// Whether this is a RANGE frame with at least one offset PRECEDING / FOLLOWING bound.
  public boolean isRangeOffsetFrame() {
    return isLowerBoundRangeOffset() || isUpperBoundRangeOffset();
  }

  /// The distance of the lower bound of a RANGE frame on the value of the ORDER BY key, or null if the lower bound is
  /// not an offset bound.
  @Nullable
  public Number getLowerRangeOffset() {
    return _lowerRangeOffset;
  }

  /// The distance of the upper bound of a RANGE frame on the value of the ORDER BY key, or null if the upper bound is
  /// not an offset bound.
  @Nullable
  public Number getUpperRangeOffset() {
    return _upperRangeOffset;
  }

  /// Whether the offset lower bound of a RANGE frame is PRECEDING (and not FOLLOWING). Only defined when
  /// [#isLowerBoundRangeOffset()].
  public boolean isLowerRangeOffsetPreceding() {
    return _lowerBound < 0;
  }

  /// Whether the offset upper bound of a RANGE frame is FOLLOWING (and not PRECEDING). Only defined when
  /// [#isUpperBoundRangeOffset()].
  public boolean isUpperRangeOffsetFollowing() {
    return _upperBound > 0;
  }

  /// The lower bound of a ROWS frame as a row offset from the current row: negative for PRECEDING, 0 for CURRENT ROW,
  /// positive for FOLLOWING and [Integer#MIN_VALUE] for UNBOUNDED PRECEDING. A RANGE frame has no row offsets.
  public int getLowerBound() {
    Preconditions.checkState(isRowType(), "A RANGE window frame has no row offsets");
    return _lowerBound;
  }

  /// The upper bound of a ROWS frame as a row offset from the current row: negative for PRECEDING, 0 for CURRENT ROW,
  /// positive for FOLLOWING and [Integer#MAX_VALUE] for UNBOUNDED FOLLOWING. A RANGE frame has no row offsets.
  public int getUpperBound() {
    Preconditions.checkState(isRowType(), "A RANGE window frame has no row offsets");
    return _upperBound;
  }

  public WindowNode.WindowExclusion getExclude() {
    return _exclude;
  }

  public boolean isExcludeNoOthers() {
    return _exclude == WindowNode.WindowExclusion.NO_OTHERS;
  }

  @Override
  public String toString() {
    return "WindowFrame{type=" + _type + ", lowerBound=" + _lowerBound + ", upperBound=" + _upperBound
        + ", lowerRangeOffset=" + _lowerRangeOffset + ", upperRangeOffset=" + _upperRangeOffset + ", exclude="
        + _exclude + '}';
  }
}
