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
import java.math.BigDecimal;
import java.util.List;
import javax.annotation.Nullable;
import org.apache.pinot.common.utils.DataSchema.ColumnDataType;


/// Computes the base frame of each row of a partition for a value-based RANGE window frame, i.e. a RANGE frame with an
/// offset PRECEDING / FOLLOWING bound (e.g. `RANGE BETWEEN 5 PRECEDING AND 5 FOLLOWING`).
///
/// A ROWS frame counts physical rows. A RANGE frame is defined on the value of the single ORDER BY key instead: row `R`
/// is in the frame of the current row `C` iff the key of `R` is within the offsets of the key of `C`. PRECEDING and
/// FOLLOWING follow the sort direction, so `5 PRECEDING` means "at most 5 less" for an ascending key and "at most 5
/// more" for a descending one.
///
/// The rows must be sorted on the ORDER BY key (the window operator receives them sorted). Then both ends of the frame
/// only move forward as the current row advances, and a two-pointer sweep computes the frames of the whole partition
/// in O(n).
///
/// Some keys have no distance to other keys and match only themselves: NULL, and NaN for a FLOAT / DOUBLE key (the
/// sort places NaN after every other value). The frame of such a row is its peer group, and no other row has it in its
/// frame. An UNBOUNDED bound is a position, not a value, so it extends the frame of every row to the partition start /
/// end, across these rows too. This matches PostgreSQL.
///
/// An instance holds the frame definition. The window operator creates it once, calls [#compute] once per partition,
/// and shares the result across its window functions (they all have the same frame and ORDER BY key). Instances are
/// immutable and thread-safe.
public abstract class RangeWindowFrameBounds {
  private static final BigDecimal MIN_LONG = BigDecimal.valueOf(Long.MIN_VALUE);
  private static final BigDecimal MAX_LONG = BigDecimal.valueOf(Long.MAX_VALUE);

  protected final int _orderKeyIndex;
  protected final boolean _ascending;
  protected final boolean _unboundedPreceding;
  protected final boolean _unboundedFollowing;

  private RangeWindowFrameBounds(WindowFrame frame, int orderKeyIndex, boolean ascending) {
    _orderKeyIndex = orderKeyIndex;
    _ascending = ascending;
    _unboundedPreceding = frame.isUnboundedPreceding();
    _unboundedFollowing = frame.isUnboundedFollowing();
  }

  /// @param frame the window frame, which must be a RANGE frame with at least one offset bound
  /// @param orderKeyIndex the column index of the single ORDER BY key
  /// @param orderKeyStoredType the stored type of the ORDER BY key, which must be numeric
  /// @param ascending whether the ORDER BY key is sorted in ascending order
  public static RangeWindowFrameBounds create(WindowFrame frame, int orderKeyIndex, ColumnDataType orderKeyStoredType,
      boolean ascending) {
    Preconditions.checkArgument(frame.isRangeOffsetFrame(), "Not a RANGE window frame with an offset bound: %s", frame);
    checkOffset(frame.getLowerRangeOffset());
    checkOffset(frame.getUpperRangeOffset());
    switch (orderKeyStoredType) {
      case INT:
      case LONG:
        // An offset that is not a long (it has a fraction, or it is out of the long range) needs exact decimal
        // arithmetic. Converting it to a long would silently change the frame.
        if (isLong(frame.getLowerRangeOffset()) && isLong(frame.getUpperRangeOffset())) {
          return new LongKeys(frame, orderKeyIndex, ascending);
        }
        return new BigDecimalKeys(frame, orderKeyIndex, ascending);
      case FLOAT:
      case DOUBLE:
        return new DoubleKeys(frame, orderKeyIndex, ascending);
      case BIG_DECIMAL:
        return new BigDecimalKeys(frame, orderKeyIndex, ascending);
      default:
        throw new IllegalStateException(
            "RANGE window frame with offset PRECEDING / FOLLOWING is not supported for ORDER BY key stored type: "
                + orderKeyStoredType);
    }
  }

  /// Computes the base frame of each row of a partition. An EXCLUDE clause is not applied here: the window functions
  /// apply it on top of the base frame.
  ///
  /// @param rows the rows of the partition, sorted on the ORDER BY key
  public final Frames compute(List<Object[]> rows) {
    int numRows = rows.size();
    int[] starts = new int[numRows];
    int[] ends = new int[numRows];
    // There is a single ORDER BY key, so the sort places all the NULL keys together at one end of the partition
    int firstNonNull = 0;
    while (firstNonNull < numRows && rows.get(firstNonNull)[_orderKeyIndex] == null) {
      firstNonNull++;
    }
    int lastNonNull = numRows - 1;
    while (lastNonNull >= firstNonNull && rows.get(lastNonNull)[_orderKeyIndex] == null) {
      lastNonNull--;
    }
    fillPeerGroup(starts, ends, 0, firstNonNull - 1);
    fillPeerGroup(starts, ends, lastNonNull + 1, numRows - 1);
    if (firstNonNull <= lastNonNull) {
      computeNonNull(rows, firstNonNull, lastNonNull, starts, ends);
    }
    return new Frames(starts, ends);
  }

  /// Computes the frames of the rows in `[from, to]`, which are all the rows with a non-NULL key.
  protected abstract void computeNonNull(List<Object[]> rows, int from, int to, int[] starts, int[] ends);

  /// Sets the frame of each row in `[from, to]` to these rows, extended to the partition start / end for an UNBOUNDED
  /// bound. This is the frame of rows whose key matches only itself (NULL or NaN).
  protected final void fillPeerGroup(int[] starts, int[] ends, int from, int to) {
    int start = _unboundedPreceding ? 0 : from;
    int end = _unboundedFollowing ? ends.length - 1 : to;
    for (int i = from; i <= to; i++) {
      starts[i] = start;
      ends[i] = end;
    }
  }

  /// Planning rejects an offset that is negative or not finite. The sweeps rely on that, so check it again for a plan
  /// that comes from somewhere else.
  private static void checkOffset(@Nullable Number offset) {
    if (offset == null) {
      return;
    }
    boolean valid;
    if (offset instanceof BigDecimal) {
      valid = ((BigDecimal) offset).signum() >= 0;
    } else {
      double value = offset.doubleValue();
      // NaN fails both comparisons
      valid = value >= 0 && value < Double.POSITIVE_INFINITY;
    }
    Preconditions.checkArgument(valid,
        "RANGE window frame offset must be a finite number that is not negative, got: %s", offset);
  }

  /// Returns whether the offset is absent (the bound is not an offset bound) or an integer in the long range.
  private static boolean isLong(@Nullable Number offset) {
    if (offset == null || offset instanceof Long || offset instanceof Integer) {
      return true;
    }
    if (offset instanceof BigDecimal) {
      BigDecimal decimal = (BigDecimal) offset;
      return decimal.stripTrailingZeros().scale() <= 0 && decimal.compareTo(MIN_LONG) >= 0
          && decimal.compareTo(MAX_LONG) <= 0;
    }
    double value = offset.doubleValue();
    // 2^63 is out of the long range, and a cast to long would clamp it to Long.MAX_VALUE
    return value == Math.rint(value) && value >= -0x1p63 && value < 0x1p63;
  }

  private static BigDecimal toBigDecimal(Number value) {
    if (value instanceof BigDecimal) {
      return (BigDecimal) value;
    }
    if (value instanceof Long || value instanceof Integer) {
      return BigDecimal.valueOf(value.longValue());
    }
    // Only an offset can be a double here. A double that is an integer has that exact value, which its shortest
    // decimal form (BigDecimal.valueOf) rounds when it is larger than 2^53. A double with a fraction keeps the
    // shortest decimal form, so that the offset 0.3 is the decimal 0.3.
    double doubleValue = value.doubleValue();
    return doubleValue == Math.rint(doubleValue) ? new BigDecimal(doubleValue) : BigDecimal.valueOf(doubleValue);
  }

  /// The base frames of the rows of one partition. The frame of row `i` is the rows `[getStarts()[i], getEnds()[i]]`,
  /// both inclusive. It is empty when the start is after the end.
  ///
  /// From one row to the next, the start and the end never move back, and the start is never more than one row after
  /// the end. A window function can thus slide over the frames and visit each row once.
  public static final class Frames {
    private final int[] _starts;
    private final int[] _ends;

    public Frames(int[] starts, int[] ends) {
      _starts = starts;
      _ends = ends;
    }

    public int[] getStarts() {
      return _starts;
    }

    public int[] getEnds() {
      return _ends;
    }
  }

  // The implementations below differ only in the type of the key arithmetic. Each one reads the keys into an array in
  // ascending order: the keys of a descending sort are reversed with a function that keeps the distance between two
  // keys (negation, or bitwise NOT for a long, which is negation minus one and so cannot overflow). For both sort
  // directions, the frame of a row is then the rows whose key is in [key + startDelta, key + endDelta], where a delta
  // is the signed offset of the bound: negative for PRECEDING, positive for FOLLOWING and zero for CURRENT ROW.

  private static final class LongKeys extends RangeWindowFrameBounds {
    private final long _startDelta;
    private final long _endDelta;
    // Used for a partition where the long arithmetic can overflow
    private final BigDecimalKeys _exact;

    LongKeys(WindowFrame frame, int orderKeyIndex, boolean ascending) {
      super(frame, orderKeyIndex, ascending);
      Number lowerOffset = frame.getLowerRangeOffset();
      Number upperOffset = frame.getUpperRangeOffset();
      // An offset is never negative, so the negation cannot overflow
      _startDelta = lowerOffset == null ? 0
          : frame.isLowerRangeOffsetPreceding() ? -lowerOffset.longValue() : lowerOffset.longValue();
      _endDelta = upperOffset == null ? 0
          : frame.isUpperRangeOffsetFollowing() ? upperOffset.longValue() : -upperOffset.longValue();
      _exact = new BigDecimalKeys(frame, orderKeyIndex, ascending);
    }

    @Override
    protected void computeNonNull(List<Object[]> rows, int from, int to, int[] starts, int[] ends) {
      long[] keys = new long[to + 1];
      for (int i = from; i <= to; i++) {
        long key = ((Number) rows.get(i)[_orderKeyIndex]).longValue();
        keys[i] = _ascending ? key : ~key;
      }
      // The keys are sorted, so if no sum overflows for the first and the last key, no sum overflows. Checking this
      // once keeps the overflow handling out of the sweep.
      if (overflows(keys[from], keys[to], _startDelta) || overflows(keys[from], keys[to], _endDelta)) {
        _exact.computeNonNull(rows, from, to, starts, ends);
        return;
      }
      int numRows = starts.length;
      int start = from;
      int end = _unboundedFollowing ? to : from - 1;
      for (int i = from; i <= to; i++) {
        long key = keys[i];
        if (!_unboundedFollowing) {
          long endKey = key + _endDelta;
          while (end < to && keys[end + 1] <= endKey) {
            end++;
          }
        }
        if (!_unboundedPreceding) {
          long startKey = key + _startDelta;
          while (start <= end && keys[start] < startKey) {
            start++;
          }
        }
        starts[i] = _unboundedPreceding ? 0 : start;
        ends[i] = _unboundedFollowing ? numRows - 1 : end;
      }
    }

    /// Returns whether `key + delta` overflows for some key in `[minKey, maxKey]`.
    private static boolean overflows(long minKey, long maxKey, long delta) {
      return delta < 0 ? minKey < Long.MIN_VALUE - delta : maxKey > Long.MAX_VALUE - delta;
    }
  }

  private static final class DoubleKeys extends RangeWindowFrameBounds {
    private final double _startDelta;
    private final double _endDelta;

    DoubleKeys(WindowFrame frame, int orderKeyIndex, boolean ascending) {
      super(frame, orderKeyIndex, ascending);
      Number lowerOffset = frame.getLowerRangeOffset();
      Number upperOffset = frame.getUpperRangeOffset();
      _startDelta = lowerOffset == null ? 0
          : frame.isLowerRangeOffsetPreceding() ? -lowerOffset.doubleValue() : lowerOffset.doubleValue();
      _endDelta = upperOffset == null ? 0
          : frame.isUpperRangeOffsetFollowing() ? upperOffset.doubleValue() : -upperOffset.doubleValue();
      // A decimal offset can be too large for a double. The sum of an infinite key and an infinite delta can be NaN,
      // which the sweep cannot compare.
      Preconditions.checkArgument(Double.isFinite(_startDelta) && Double.isFinite(_endDelta),
          "RANGE window frame offset is out of range for a floating point ORDER BY key: %s", frame);
    }

    @Override
    protected void computeNonNull(List<Object[]> rows, int from, int to, int[] starts, int[] ends) {
      double[] keys = new double[to + 1];
      for (int i = from; i <= to; i++) {
        double key = ((Number) rows.get(i)[_orderKeyIndex]).doubleValue();
        keys[i] = _ascending ? key : -key;
      }
      // Every comparison with NaN is false, so the sweep cannot handle the NaN keys. The sort places all of them
      // together at one end of the non-NULL keys.
      int first = from;
      while (first <= to && Double.isNaN(keys[first])) {
        first++;
      }
      int last = to;
      while (last >= first && Double.isNaN(keys[last])) {
        last--;
      }
      fillPeerGroup(starts, ends, from, first - 1);
      fillPeerGroup(starts, ends, last + 1, to);

      // An infinite key needs no special handling: its sum with a delta (always finite) is the same infinity, so its
      // frame is the rows with that infinity. A sum that overflows to an infinity also compares correctly.
      int numRows = starts.length;
      int start = first;
      int end = _unboundedFollowing ? last : first - 1;
      for (int i = first; i <= last; i++) {
        double key = keys[i];
        if (!_unboundedFollowing) {
          double endKey = key + _endDelta;
          while (end < last && keys[end + 1] <= endKey) {
            end++;
          }
        }
        if (!_unboundedPreceding) {
          double startKey = key + _startDelta;
          while (start <= end && keys[start] < startKey) {
            start++;
          }
        }
        starts[i] = _unboundedPreceding ? 0 : start;
        ends[i] = _unboundedFollowing ? numRows - 1 : end;
      }
    }
  }

  private static final class BigDecimalKeys extends RangeWindowFrameBounds {
    private final BigDecimal _startDelta;
    private final BigDecimal _endDelta;

    BigDecimalKeys(WindowFrame frame, int orderKeyIndex, boolean ascending) {
      super(frame, orderKeyIndex, ascending);
      Number lowerOffset = frame.getLowerRangeOffset();
      Number upperOffset = frame.getUpperRangeOffset();
      _startDelta = lowerOffset == null ? BigDecimal.ZERO
          : frame.isLowerRangeOffsetPreceding() ? toBigDecimal(lowerOffset).negate() : toBigDecimal(lowerOffset);
      _endDelta = upperOffset == null ? BigDecimal.ZERO
          : frame.isUpperRangeOffsetFollowing() ? toBigDecimal(upperOffset) : toBigDecimal(upperOffset).negate();
    }

    @Override
    protected void computeNonNull(List<Object[]> rows, int from, int to, int[] starts, int[] ends) {
      BigDecimal[] keys = new BigDecimal[to + 1];
      for (int i = from; i <= to; i++) {
        BigDecimal key = toBigDecimal((Number) rows.get(i)[_orderKeyIndex]);
        keys[i] = _ascending ? key : key.negate();
      }
      int numRows = starts.length;
      int start = from;
      int end = _unboundedFollowing ? to : from - 1;
      for (int i = from; i <= to; i++) {
        BigDecimal key = keys[i];
        if (!_unboundedFollowing) {
          BigDecimal endKey = key.add(_endDelta);
          while (end < to && keys[end + 1].compareTo(endKey) <= 0) {
            end++;
          }
        }
        if (!_unboundedPreceding) {
          BigDecimal startKey = key.add(_startDelta);
          while (start <= end && keys[start].compareTo(startKey) < 0) {
            start++;
          }
        }
        starts[i] = _unboundedPreceding ? 0 : start;
        ends[i] = _unboundedFollowing ? numRows - 1 : end;
      }
    }
  }
}
