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

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Random;
import javax.annotation.Nullable;
import org.apache.pinot.common.utils.DataSchema.ColumnDataType;
import org.apache.pinot.query.planner.plannode.WindowNode.WindowExclusion;
import org.apache.pinot.query.planner.plannode.WindowNode.WindowFrameType;
import org.testng.annotations.Test;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;


/// Unit tests for [RangeWindowFrameBounds]. The ORDER BY key is always column 0. A frame is asserted as an inclusive
/// index range, and an empty frame as `{}` (the start and the end of an empty frame are an implementation detail).
public class RangeWindowFrameBoundsTest {
  private static final int UNBOUNDED_PRECEDING = Integer.MIN_VALUE;
  private static final int UNBOUNDED_FOLLOWING = Integer.MAX_VALUE;
  private static final int PRECEDING = -1;
  private static final int CURRENT_ROW = 0;
  private static final int FOLLOWING = 1;

  private static List<Object[]> rows(Object... orderKeyValues) {
    List<Object[]> rows = new ArrayList<>(orderKeyValues.length);
    for (Object value : orderKeyValues) {
      rows.add(new Object[]{value});
    }
    return rows;
  }

  /// Builds a RANGE frame. A bound is one of the constants of this class, and its offset is null unless the bound is
  /// PRECEDING or FOLLOWING.
  private static WindowFrame frame(int lowerBound, @Nullable Number lowerOffset, int upperBound,
      @Nullable Number upperOffset) {
    return new WindowFrame(WindowFrameType.RANGE, lowerBound, upperBound, WindowExclusion.NO_OTHERS, lowerOffset,
        upperOffset);
  }

  private static void assertFrames(List<Object[]> rows, ColumnDataType type, boolean ascending, WindowFrame frame,
      int[][] expectedFrames) {
    assertFrames(rows, type, ascending, frame, expectedFrames, "");
  }

  private static void assertFrames(List<Object[]> rows, ColumnDataType type, boolean ascending, WindowFrame frame,
      int[][] expectedFrames, String description) {
    RangeWindowFrameBounds.Frames frames = RangeWindowFrameBounds.create(frame, 0, type, ascending).compute(rows);
    int[] starts = frames.getStarts();
    int[] ends = frames.getEnds();
    int numRows = rows.size();
    assertEquals(starts.length, numRows, description);
    assertEquals(ends.length, numRows, description);
    for (int i = 0; i < numRows; i++) {
      String rowDescription = "row " + i + " " + description;
      int[] actual = starts[i] > ends[i] ? new int[]{} : new int[]{starts[i], ends[i]};
      assertEquals(actual, expectedFrames[i], "frame mismatch at " + rowDescription);
      // The window functions rely on these properties to slide over the frames
      assertTrue(starts[i] >= 0 && ends[i] < numRows, "frame out of the partition at " + rowDescription);
      assertTrue(starts[i] <= ends[i] + 1, "start more than one row after the end at " + rowDescription);
      if (i > 0) {
        assertTrue(starts[i] >= starts[i - 1], "start moved back at " + rowDescription);
        assertTrue(ends[i] >= ends[i - 1], "end moved back at " + rowDescription);
      }
    }
  }

  @Test
  public void testAscBetweenOnePrecedingAndOneFollowing() {
    // values: 1, 2, 2, 5, 7  |  frame value interval = [v-1, v+1]
    assertFrames(rows(1, 2, 2, 5, 7), ColumnDataType.INT, true, frame(PRECEDING, 1, FOLLOWING, 1),
        new int[][]{{0, 2}, {0, 2}, {0, 2}, {3, 3}, {4, 4}});
  }

  @Test
  public void testDescBetweenOnePrecedingAndOneFollowing() {
    // values sorted desc: 7, 5, 2, 2, 1  |  symmetric frame, value interval still [v-1, v+1]
    assertFrames(rows(7, 5, 2, 2, 1), ColumnDataType.INT, false, frame(PRECEDING, 1, FOLLOWING, 1),
        new int[][]{{0, 0}, {1, 1}, {2, 4}, {2, 4}, {2, 4}});
  }

  @Test
  public void testAscBetweenTwoPrecedingAndCurrentRow() {
    // values: 1, 2, 3, 10  |  frame = [v-2, v]
    assertFrames(rows(1, 2, 3, 10), ColumnDataType.INT, true, frame(PRECEDING, 2, CURRENT_ROW, null),
        new int[][]{{0, 0}, {0, 1}, {0, 2}, {3, 3}});
  }

  @Test
  public void testAscBetweenCurrentRowAndTwoFollowing() {
    // values: 1, 2, 3, 10  |  frame = [v, v+2]
    assertFrames(rows(1, 2, 3, 10), ColumnDataType.INT, true, frame(CURRENT_ROW, null, FOLLOWING, 2),
        new int[][]{{0, 2}, {1, 2}, {2, 2}, {3, 3}});
  }

  @Test
  public void testCurrentRowBoundIncludesPeers() {
    // values: 1, 2, 2, 2, 3  |  frame = [v, v+1]; CURRENT ROW starts at the first peer, not at the row itself
    assertFrames(rows(1, 2, 2, 2, 3), ColumnDataType.INT, true, frame(CURRENT_ROW, null, FOLLOWING, 1),
        new int[][]{{0, 3}, {1, 4}, {1, 4}, {1, 4}, {4, 4}});
    // frame = [v-1, v]; CURRENT ROW ends at the last peer
    assertFrames(rows(1, 2, 2, 2, 3), ColumnDataType.INT, true, frame(PRECEDING, 1, CURRENT_ROW, null),
        new int[][]{{0, 0}, {0, 3}, {0, 3}, {0, 3}, {1, 4}});
  }

  @Test
  public void testAscEmptyFrameBetweenOnePrecedingAndOnePreceding() {
    // values: 1, 2, 3  |  frame = [v-1, v-1]; the first row's frame is empty
    assertFrames(rows(1, 2, 3), ColumnDataType.INT, true, frame(PRECEDING, 1, PRECEDING, 1),
        new int[][]{{}, {0, 0}, {1, 1}});
  }

  @Test
  public void testAscBothFollowingWithTrailingEmptyFrame() {
    // values: 1, 2, 3, 4  |  frame = [v+1, v+2] (excludes current row); last row's frame is empty
    assertFrames(rows(1, 2, 3, 4), ColumnDataType.INT, true, frame(FOLLOWING, 1, FOLLOWING, 2),
        new int[][]{{1, 2}, {2, 3}, {3, 3}, {}});
  }

  @Test
  public void testFrameBeforeCurrentRow() {
    // values: 1, 4, 6, 9, 12, 20  |  frame = [v-10, v-5], which never has the current row
    assertFrames(rows(1, 4, 6, 9, 12, 20), ColumnDataType.INT, true, frame(PRECEDING, 10, PRECEDING, 5),
        new int[][]{{}, {}, {0, 0}, {0, 1}, {1, 2}, {4, 4}});
    // The same values sorted desc: frame = [v+5, v+10] in value terms
    assertFrames(rows(20, 12, 9, 6, 4, 1), ColumnDataType.INT, false, frame(PRECEDING, 10, PRECEDING, 5),
        new int[][]{{}, {0, 0}, {}, {1, 1}, {1, 2}, {2, 3}});
  }

  @Test
  public void testFrameAfterCurrentRow() {
    // values: 1, 4, 6, 9, 12, 20  |  frame = [v+5, v+10], which never has the current row
    assertFrames(rows(1, 4, 6, 9, 12, 20), ColumnDataType.INT, true, frame(FOLLOWING, 5, FOLLOWING, 10),
        new int[][]{{2, 3}, {3, 4}, {4, 4}, {}, {5, 5}, {}});
  }

  @Test
  public void testFrameWithLowerBoundAfterUpperBoundIsEmpty() {
    // 5 FOLLOWING AND 2 FOLLOWING, and 2 PRECEDING AND 5 PRECEDING: valid SQL, and no row is ever in the frame
    int[][] empty = {{}, {}, {}, {}};
    assertFrames(rows(1, 2, 3, 10), ColumnDataType.INT, true, frame(FOLLOWING, 5, FOLLOWING, 2), empty);
    assertFrames(rows(1, 2, 3, 10), ColumnDataType.INT, true, frame(PRECEDING, 2, PRECEDING, 5), empty);
    assertFrames(rows(10, 3, 2, 1), ColumnDataType.INT, false, frame(FOLLOWING, 5, FOLLOWING, 2), empty);
  }

  @Test
  public void testAscNullsFirstBetweenOnePrecedingAndOneFollowing() {
    // values: null, null, 1, 2, 3; NULL rows form their own peer group [0,1]
    assertFrames(rows(null, null, 1, 2, 3), ColumnDataType.INT, true, frame(PRECEDING, 1, FOLLOWING, 1),
        new int[][]{{0, 1}, {0, 1}, {2, 3}, {2, 4}, {3, 4}});
  }

  @Test
  public void testAscNullsFirstUnboundedPrecedingAndOneFollowing() {
    // values: null, null, 1, 2, 3; UNBOUNDED PRECEDING extends to index 0, including the leading NULL rows
    assertFrames(rows(null, null, 1, 2, 3), ColumnDataType.INT, true, frame(UNBOUNDED_PRECEDING, null, FOLLOWING, 1),
        new int[][]{{0, 1}, {0, 1}, {0, 3}, {0, 4}, {0, 4}});
  }

  @Test
  public void testAscNullsLastOnePrecedingAndUnboundedFollowing() {
    // values: 1, 2, 3, null, null; UNBOUNDED FOLLOWING extends to index n-1, including the trailing NULL rows
    assertFrames(rows(1, 2, 3, null, null), ColumnDataType.INT, true, frame(PRECEDING, 1, UNBOUNDED_FOLLOWING, null),
        new int[][]{{0, 4}, {0, 4}, {1, 4}, {3, 4}, {3, 4}});
  }

  @Test
  public void testUnboundedPrecedingFrameWithOnlyTheLeadingNulls() {
    // values: null, 1, 2, 10; frame = UNBOUNDED PRECEDING to v-5. No key is in the value range of the first two
    // non-NULL rows, but the frame still starts at the partition start, so it has the leading NULL row.
    assertFrames(rows(null, 1, 2, 10), ColumnDataType.INT, true, frame(UNBOUNDED_PRECEDING, null, PRECEDING, 5),
        new int[][]{{0, 0}, {0, 0}, {0, 0}, {0, 2}});
  }

  @Test
  public void testDoubleOrderKey() {
    // values: 1.0, 1.5, 2.0, 4.0  |  frame = [v-0.5, v+0.5]
    assertFrames(rows(1.0, 1.5, 2.0, 4.0), ColumnDataType.DOUBLE, true, frame(PRECEDING, 0.5, FOLLOWING, 0.5),
        new int[][]{{0, 1}, {0, 2}, {1, 2}, {3, 3}});
  }

  @Test
  public void testDoubleOrderKeyWithDecimalOffset() {
    // A decimal literal offset (e.g. 0.5) arrives as a BigDecimal, and the frame uses its double value
    assertFrames(rows(1.0, 1.5, 2.0, 4.0), ColumnDataType.DOUBLE, true,
        frame(PRECEDING, new BigDecimal("0.5"), FOLLOWING, new BigDecimal("0.5")),
        new int[][]{{0, 1}, {0, 2}, {1, 2}, {3, 3}});
  }

  @Test
  public void testBigDecimalOrderKey() {
    // values (BIG_DECIMAL): 1, 2, 2, 5, 7  |  frame = [v-1, v+1]
    assertFrames(rows(new BigDecimal(1), new BigDecimal(2), new BigDecimal("2.00"), new BigDecimal(5),
            new BigDecimal(7)), ColumnDataType.BIG_DECIMAL, true, frame(PRECEDING, 1, FOLLOWING, 1),
        new int[][]{{0, 2}, {0, 2}, {0, 2}, {3, 3}, {4, 4}});
  }

  @Test
  public void testBigDecimalOrderKeyIsExact() {
    // 0.1 + 0.2 is exactly 0.3 in decimal arithmetic (it is not in double arithmetic)
    assertFrames(rows(new BigDecimal("0.1"), new BigDecimal("0.3")), ColumnDataType.BIG_DECIMAL, true,
        frame(CURRENT_ROW, null, FOLLOWING, new BigDecimal("0.2")), new int[][]{{0, 1}, {1, 1}});
    // An offset with more digits than a double can hold
    BigDecimal offset = new BigDecimal("0.12345678901234567890123456789012345");
    assertFrames(rows(BigDecimal.ZERO, offset, offset.add(new BigDecimal("1e-35"))), ColumnDataType.BIG_DECIMAL, true,
        frame(CURRENT_ROW, null, FOLLOWING, offset), new int[][]{{0, 1}, {1, 2}, {2, 2}});
  }

  @Test
  public void testAllNullOrderKeys() {
    // All rows are NULL peers -> the frame is the whole (NULL) partition
    assertFrames(rows(null, null, null), ColumnDataType.INT, true, frame(PRECEDING, 1, FOLLOWING, 1),
        new int[][]{{0, 2}, {0, 2}, {0, 2}});
  }

  @Test
  public void testDescAsymmetricOffsets() {
    // values sorted desc: 5, 4, 3, 2, 1  |  frame BETWEEN 1 PRECEDING AND 2 FOLLOWING (asymmetric).
    // A swap of the lower/upper deltas in the DESC branch would produce a different result than this.
    assertFrames(rows(5, 4, 3, 2, 1), ColumnDataType.INT, false, frame(PRECEDING, 1, FOLLOWING, 2),
        new int[][]{{0, 2}, {0, 3}, {1, 4}, {2, 4}, {3, 4}});
  }

  @Test
  public void testDescBetweenTwoPrecedingAndCurrentRow() {
    // values sorted desc: 5, 4, 3, 2, 1  |  frame BETWEEN 2 PRECEDING AND CURRENT ROW.
    assertFrames(rows(5, 4, 3, 2, 1), ColumnDataType.INT, false, frame(PRECEDING, 2, CURRENT_ROW, null),
        new int[][]{{0, 0}, {0, 1}, {0, 2}, {1, 3}, {2, 4}});
  }

  @Test
  public void testDescNullsLastUnboundedPrecedingAndOneFollowing() {
    // values sorted desc: 5, 3, 1, null, null  |  UNBOUNDED PRECEDING extends to index 0, NULLs included via the edge.
    assertFrames(rows(5, 3, 1, null, null), ColumnDataType.INT, false, frame(UNBOUNDED_PRECEDING, null, FOLLOWING, 1),
        new int[][]{{0, 0}, {0, 1}, {0, 2}, {0, 4}, {0, 4}});
  }

  @Test
  public void testLongOrderKey() {
    assertFrames(rows(1L, 2L, 2L, 5L, 7L), ColumnDataType.LONG, true, frame(PRECEDING, 1, FOLLOWING, 1),
        new int[][]{{0, 2}, {0, 2}, {0, 2}, {3, 3}, {4, 4}});
  }

  @Test
  public void testFloatOrderKey() {
    assertFrames(rows(1.0f, 1.5f, 2.0f, 4.0f), ColumnDataType.FLOAT, true, frame(PRECEDING, 0.5, FOLLOWING, 0.5),
        new int[][]{{0, 1}, {0, 2}, {1, 2}, {3, 3}});
  }

  @Test
  public void testIntOrderKeyWithFractionalOffset() {
    // An offset with a fraction on an INT key needs exact decimal arithmetic. Truncating 1.5 to 1 would change the
    // frames. values: 1, 2, 3, 4  |  frame = [v-1.5, v+1.5]
    int[][] expected = {{0, 1}, {0, 2}, {1, 3}, {2, 3}};
    assertFrames(rows(1, 2, 3, 4), ColumnDataType.INT, true,
        frame(PRECEDING, new BigDecimal("1.5"), FOLLOWING, new BigDecimal("1.5")), expected);
    assertFrames(rows(1, 2, 3, 4), ColumnDataType.INT, true, frame(PRECEDING, 1.5, FOLLOWING, 1.5), expected);
    // values: 0, 1, 2  |  frame = [v+0.5, v+1.5], which truncation would turn into [v, v+1]
    assertFrames(rows(0, 1, 2), ColumnDataType.INT, true,
        frame(FOLLOWING, new BigDecimal("0.5"), FOLLOWING, new BigDecimal("1.5")), new int[][]{{1, 1}, {2, 2}, {}});
  }

  @Test
  public void testOffsetLargerThanLongRange() {
    // An offset out of the long range must not wrap around. Every key is within 10^20 of every other key, so each
    // frame is the whole partition.
    BigDecimal hugeOffset = new BigDecimal("100000000000000000000");
    int[][] all = {{0, 3}, {0, 3}, {0, 3}, {0, 3}};
    List<Object[]> ascending = rows(Long.MIN_VALUE, -5L, 7L, Long.MAX_VALUE);
    assertFrames(ascending, ColumnDataType.LONG, true, frame(PRECEDING, hugeOffset, FOLLOWING, hugeOffset), all);
    assertFrames(ascending, ColumnDataType.LONG, true, frame(PRECEDING, hugeOffset, CURRENT_ROW, null),
        new int[][]{{0, 0}, {0, 1}, {0, 2}, {0, 3}});
    assertFrames(ascending, ColumnDataType.LONG, true, frame(PRECEDING, 1e20, FOLLOWING, 1e20), all);
    assertFrames(rows(Long.MAX_VALUE, 7L, -5L, Long.MIN_VALUE), ColumnDataType.LONG, false,
        frame(PRECEDING, hugeOffset, FOLLOWING, hugeOffset), all);
    // No key is 10^20 after another one
    assertFrames(ascending, ColumnDataType.LONG, true, frame(FOLLOWING, hugeOffset, UNBOUNDED_FOLLOWING, null),
        new int[][]{{}, {}, {}, {}});
    assertFrames(rows(1, 2, 3), ColumnDataType.INT, true, frame(PRECEDING, hugeOffset, FOLLOWING, hugeOffset),
        new int[][]{{0, 2}, {0, 2}, {0, 2}});

    // 2^63 is the first offset out of the long range. Long.MAX_VALUE - Long.MIN_VALUE is 2^64 - 1, which is more.
    BigDecimal twoPow63 = new BigDecimal("9223372036854775808");
    assertFrames(rows(Long.MIN_VALUE, -1L, 0L, Long.MAX_VALUE), ColumnDataType.LONG, true,
        frame(PRECEDING, twoPow63, CURRENT_ROW, null), new int[][]{{0, 0}, {0, 1}, {0, 2}, {1, 3}});
  }

  @Test
  public void testLargeDoubleOffsetOnLongOrderKeyIsExact() {
    // A double that is an integer has that exact value, also when it is larger than 2^53. The double 2^63 must not
    // become its shortest decimal form 9223372036854776000, which is 192 more: 100 - 2^63 is after Long.MIN_VALUE.
    List<Object[]> rows = rows(Long.MIN_VALUE, 100L);
    int[][] expected = {{0, 0}, {1, 1}};
    assertFrames(rows, ColumnDataType.LONG, true, frame(PRECEDING, 0x1p63, CURRENT_ROW, null), expected);
    assertFrames(rows, ColumnDataType.LONG, true,
        frame(PRECEDING, new BigDecimal("9223372036854775808"), CURRENT_ROW, null), expected);
    // 2^53 + 2 is in the long range, so the long arithmetic handles it
    assertFrames(rows(0L, 9007199254740993L, 9007199254740994L), ColumnDataType.LONG, true,
        frame(PRECEDING, 0x1p53 + 2, CURRENT_ROW, null), new int[][]{{0, 0}, {0, 1}, {0, 2}});
    // A fraction keeps its shortest decimal form: the offset 0.3 reaches from 1.0 to 1.3
    assertFrames(rows(new BigDecimal("1.0"), new BigDecimal("1.3")), ColumnDataType.BIG_DECIMAL, true,
        frame(PRECEDING, 0.3, CURRENT_ROW, null), new int[][]{{0, 0}, {0, 1}});
  }

  @Test
  public void testLongOrderKeyNearMaxValue() {
    List<Object[]> ascending = rows(Long.MAX_VALUE - 12, Long.MAX_VALUE - 6, Long.MAX_VALUE - 1, Long.MAX_VALUE);
    // v+5 overflows for some keys. The frame must not lose rows.
    assertFrames(ascending, ColumnDataType.LONG, true, frame(PRECEDING, 5, FOLLOWING, 5),
        new int[][]{{0, 0}, {1, 2}, {1, 3}, {2, 3}});
    // frame = [v+5, v+10]. For the last two keys, v+5 is more than Long.MAX_VALUE, so the frame is empty. Clamping
    // v+5 to Long.MAX_VALUE would put the row with the key Long.MAX_VALUE in these frames.
    assertFrames(ascending, ColumnDataType.LONG, true, frame(FOLLOWING, 5, FOLLOWING, 10),
        new int[][]{{1, 1}, {2, 3}, {}, {}});
    // The same values sorted desc: PRECEDING is now towards the larger values
    List<Object[]> descending = rows(Long.MAX_VALUE, Long.MAX_VALUE - 1, Long.MAX_VALUE - 6, Long.MAX_VALUE - 12);
    assertFrames(descending, ColumnDataType.LONG, false, frame(PRECEDING, 10, PRECEDING, 5),
        new int[][]{{}, {}, {0, 1}, {2, 2}});
    assertFrames(descending, ColumnDataType.LONG, false, frame(PRECEDING, Long.MAX_VALUE, FOLLOWING, Long.MAX_VALUE),
        new int[][]{{0, 3}, {0, 3}, {0, 3}, {0, 3}});
  }

  @Test
  public void testLongOrderKeyNearMinValue() {
    List<Object[]> ascending = rows(Long.MIN_VALUE, Long.MIN_VALUE + 1, Long.MIN_VALUE + 6, Long.MIN_VALUE + 12);
    assertFrames(ascending, ColumnDataType.LONG, true, frame(PRECEDING, 5, FOLLOWING, 5),
        new int[][]{{0, 1}, {0, 2}, {1, 2}, {3, 3}});
    // frame = [v-10, v-5]. For the first two keys, v-5 is less than Long.MIN_VALUE, so the frame is empty.
    assertFrames(ascending, ColumnDataType.LONG, true, frame(PRECEDING, 10, PRECEDING, 5),
        new int[][]{{}, {}, {0, 1}, {2, 2}});
    List<Object[]> descending = rows(Long.MIN_VALUE + 12, Long.MIN_VALUE + 6, Long.MIN_VALUE + 1, Long.MIN_VALUE);
    assertFrames(descending, ColumnDataType.LONG, false, frame(FOLLOWING, 5, FOLLOWING, 10),
        new int[][]{{1, 1}, {2, 3}, {}, {}});
    // The largest long offset, and keys at both ends of the long range
    assertFrames(rows(Long.MIN_VALUE, 0L, Long.MAX_VALUE), ColumnDataType.LONG, true,
        frame(PRECEDING, Long.MAX_VALUE, FOLLOWING, Long.MAX_VALUE), new int[][]{{0, 0}, {1, 2}, {1, 2}});
  }

  @Test
  public void testNaNOrderKeyAscending() {
    // NaN sorts after every other value. A NaN row matches only the NaN rows, and no other row has it in its frame.
    double nan = Double.NaN;
    assertFrames(rows(1.0, 2.0, 3.0, nan, nan), ColumnDataType.DOUBLE, true, frame(PRECEDING, 1.0, FOLLOWING, 1.0),
        new int[][]{{0, 1}, {0, 2}, {1, 2}, {3, 4}, {3, 4}});
    assertFrames(rows(1.0, 2.0, 3.0, nan, nan), ColumnDataType.DOUBLE, true,
        frame(PRECEDING, 1000.0, FOLLOWING, 1000.0), new int[][]{{0, 2}, {0, 2}, {0, 2}, {3, 4}, {3, 4}});
    assertFrames(rows(1.0, 2.0, 3.0, nan, nan), ColumnDataType.DOUBLE, true, frame(FOLLOWING, 1.0, FOLLOWING, 2.0),
        new int[][]{{1, 2}, {2, 2}, {}, {3, 4}, {3, 4}});
    assertFrames(rows(nan, nan), ColumnDataType.DOUBLE, true, frame(PRECEDING, 1.0, PRECEDING, 1.0),
        new int[][]{{0, 1}, {0, 1}});
  }

  @Test
  public void testNaNOrderKeyDescending() {
    // NaN is first in a descending sort
    double nan = Double.NaN;
    assertFrames(rows(nan, nan, 3.0, 2.0, 1.0), ColumnDataType.DOUBLE, false, frame(PRECEDING, 1.0, FOLLOWING, 1.0),
        new int[][]{{0, 1}, {0, 1}, {2, 3}, {2, 4}, {3, 4}});
    assertFrames(rows(nan, nan, 3.0, 2.0, 1.0), ColumnDataType.DOUBLE, false, frame(PRECEDING, 2.0, PRECEDING, 1.0),
        new int[][]{{0, 1}, {0, 1}, {}, {2, 2}, {2, 3}});
  }

  @Test
  public void testNaNOrderKeyWithUnboundedBounds() {
    // An UNBOUNDED bound is a position, so it extends the frame across the NaN and the NULL rows
    double nan = Double.NaN;
    List<Object[]> ascendingNullsFirst = rows(null, 1.0, 2.0, nan, nan);
    assertFrames(ascendingNullsFirst, ColumnDataType.DOUBLE, true, frame(UNBOUNDED_PRECEDING, null, FOLLOWING, 1.0),
        new int[][]{{0, 0}, {0, 2}, {0, 2}, {0, 4}, {0, 4}});
    assertFrames(ascendingNullsFirst, ColumnDataType.DOUBLE, true, frame(PRECEDING, 1.0, UNBOUNDED_FOLLOWING, null),
        new int[][]{{0, 4}, {1, 4}, {1, 4}, {3, 4}, {3, 4}});
    // frame = v+5 to the partition end: no key is in the value range, and the frame is the NaN and NULL rows after
    assertFrames(rows(1.0, 2.0, nan, null), ColumnDataType.DOUBLE, true,
        frame(FOLLOWING, 5.0, UNBOUNDED_FOLLOWING, null), new int[][]{{2, 3}, {2, 3}, {2, 3}, {3, 3}});
    List<Object[]> descendingNullsLast = rows(nan, 2.0, 1.0, null);
    assertFrames(descendingNullsLast, ColumnDataType.DOUBLE, false, frame(UNBOUNDED_PRECEDING, null, FOLLOWING, 1.0),
        new int[][]{{0, 0}, {0, 2}, {0, 2}, {0, 3}});
    assertFrames(descendingNullsLast, ColumnDataType.DOUBLE, false, frame(PRECEDING, 1.0, UNBOUNDED_FOLLOWING, null),
        new int[][]{{0, 3}, {1, 3}, {1, 3}, {3, 3}});
  }

  @Test
  public void testNaNFloatOrderKey() {
    assertFrames(rows(1.0f, 1.5f, Float.NaN), ColumnDataType.FLOAT, true, frame(PRECEDING, 0.5, FOLLOWING, 0.5),
        new int[][]{{0, 1}, {0, 1}, {2, 2}});
  }

  @Test
  public void testInfiniteOrderKey() {
    // An infinite key plus or minus an offset is the same infinity, so it matches only the same infinity
    double negativeInfinity = Double.NEGATIVE_INFINITY;
    double positiveInfinity = Double.POSITIVE_INFINITY;
    List<Object[]> ascending = rows(negativeInfinity, negativeInfinity, -1.0, 1.0, positiveInfinity, Double.NaN);
    assertFrames(ascending, ColumnDataType.DOUBLE, true, frame(PRECEDING, 5.0, FOLLOWING, 5.0),
        new int[][]{{0, 1}, {0, 1}, {2, 3}, {2, 3}, {4, 4}, {5, 5}});
    assertFrames(ascending, ColumnDataType.DOUBLE, true, frame(PRECEDING, Double.MAX_VALUE, FOLLOWING, 1.0),
        new int[][]{{0, 1}, {0, 1}, {2, 2}, {2, 3}, {4, 4}, {5, 5}});
    assertFrames(ascending, ColumnDataType.DOUBLE, true, frame(FOLLOWING, 1.0, FOLLOWING, 5.0),
        new int[][]{{0, 1}, {0, 1}, {3, 3}, {}, {4, 4}, {5, 5}});
    assertFrames(rows(positiveInfinity, 1.0, negativeInfinity), ColumnDataType.DOUBLE, false,
        frame(PRECEDING, 5.0, FOLLOWING, 5.0), new int[][]{{0, 0}, {1, 1}, {2, 2}});
  }

  @Test
  public void testDoubleSumOverflowsToInfinity() {
    // v + offset overflows to infinity for the largest key, and the comparison is still correct
    double max = Double.MAX_VALUE;
    assertFrames(rows(-max, 0.0, max, Double.POSITIVE_INFINITY), ColumnDataType.DOUBLE, true,
        frame(PRECEDING, max, FOLLOWING, max), new int[][]{{0, 1}, {0, 2}, {1, 3}, {3, 3}});
  }

  @Test
  public void testSingleRowAndEmptyPartition() {
    assertFrames(rows(5), ColumnDataType.INT, true, frame(PRECEDING, 1, FOLLOWING, 1), new int[][]{{0, 0}});
    assertFrames(rows(5), ColumnDataType.INT, true, frame(FOLLOWING, 1, FOLLOWING, 2), new int[][]{{}});
    assertFrames(rows(), ColumnDataType.INT, true, frame(PRECEDING, 1, FOLLOWING, 1), new int[][]{});
  }

  @Test
  public void testRejectsInvalidFrames() {
    // An offset is a distance, so it cannot be negative
    assertThrows(IllegalArgumentException.class,
        () -> RangeWindowFrameBounds.create(frame(PRECEDING, -5, CURRENT_ROW, null), 0, ColumnDataType.INT, true));
    assertThrows(IllegalArgumentException.class,
        () -> RangeWindowFrameBounds.create(frame(CURRENT_ROW, null, FOLLOWING, new BigDecimal("-0.5")), 0,
            ColumnDataType.BIG_DECIMAL, true));
    assertThrows(IllegalArgumentException.class,
        () -> RangeWindowFrameBounds.create(frame(PRECEDING, -1.5, CURRENT_ROW, null), 0, ColumnDataType.DOUBLE, true));
    // An offset must be finite
    assertThrows(IllegalArgumentException.class,
        () -> RangeWindowFrameBounds.create(frame(PRECEDING, Double.NaN, CURRENT_ROW, null), 0, ColumnDataType.DOUBLE,
            true));
    assertThrows(IllegalArgumentException.class,
        () -> RangeWindowFrameBounds.create(frame(PRECEDING, Double.POSITIVE_INFINITY, CURRENT_ROW, null), 0,
            ColumnDataType.DOUBLE, true));
    // A decimal offset that is infinite as a double is valid for an exact key only
    BigDecimal outOfDoubleRange = new BigDecimal("1e400");
    assertThrows(IllegalArgumentException.class,
        () -> RangeWindowFrameBounds.create(frame(PRECEDING, outOfDoubleRange, CURRENT_ROW, null), 0,
            ColumnDataType.DOUBLE, true));
    assertFrames(rows(1L, 2L), ColumnDataType.LONG, true, frame(PRECEDING, outOfDoubleRange, CURRENT_ROW, null),
        new int[][]{{0, 0}, {0, 1}});
    // Not a RANGE frame with an offset bound
    assertThrows(IllegalArgumentException.class,
        () -> RangeWindowFrameBounds.create(frame(UNBOUNDED_PRECEDING, null, CURRENT_ROW, null), 0, ColumnDataType.INT,
            true));
    // The ORDER BY key must be numeric
    assertThrows(IllegalStateException.class,
        () -> RangeWindowFrameBounds.create(frame(PRECEDING, 1, CURRENT_ROW, null), 0, ColumnDataType.STRING, true));
  }

  @Test
  public void testRangeFrameHasNoRowOffsets() {
    WindowFrame rangeFrame = frame(PRECEDING, 5, FOLLOWING, 10);
    assertThrows(IllegalStateException.class, rangeFrame::getLowerBound);
    assertThrows(IllegalStateException.class, rangeFrame::getUpperBound);
    assertTrue(rangeFrame.isRangeOffsetFrame());
    assertTrue(rangeFrame.isLowerRangeOffsetPreceding());
    assertTrue(rangeFrame.isUpperRangeOffsetFollowing());
    assertEquals(rangeFrame.getLowerRangeOffset(), 5);
    assertEquals(rangeFrame.getUpperRangeOffset(), 10);

    WindowFrame rowsFrame = new WindowFrame(WindowFrameType.ROWS, -5, 10, WindowExclusion.NO_OTHERS);
    assertEquals(rowsFrame.getLowerBound(), -5);
    assertEquals(rowsFrame.getUpperBound(), 10);
    assertFalse(rowsFrame.isRangeOffsetFrame());
  }

  /// Compares the frames of many random partitions with a reference implementation that checks each pair of rows
  /// against the definition of the frame. The random values are small and repeat often, so the partitions have many
  /// peers, empty frames, NULL keys, NaN keys, infinite keys and keys at both ends of the long range.
  @Test
  public void testRandomPartitionsMatchReferenceImplementation() {
    Random random = new Random(20261218);
    ColumnDataType[] types = {
        ColumnDataType.INT, ColumnDataType.LONG, ColumnDataType.FLOAT, ColumnDataType.DOUBLE,
        ColumnDataType.BIG_DECIMAL
    };
    for (int iteration = 0; iteration < 50_000; iteration++) {
      ColumnDataType type = types[random.nextInt(types.length)];
      boolean ascending = random.nextBoolean();
      boolean nullsFirst = random.nextBoolean();
      List<Object[]> rows = randomSortedRows(random, type, ascending, nullsFirst);
      WindowFrame frame = randomFrame(random, type);
      StringBuilder keys = new StringBuilder();
      for (Object[] row : rows) {
        keys.append(row[0]).append(", ");
      }
      String description =
          "(iteration: " + iteration + ", type: " + type + ", ascending: " + ascending + ", frame: " + frame
              + ", keys: " + keys + ")";
      assertFrames(rows, type, ascending, frame, referenceFrames(rows, type, ascending, frame, description),
          description);
    }
  }

  private static List<Object[]> randomSortedRows(Random random, ColumnDataType type, boolean ascending,
      boolean nullsFirst) {
    int numRows = 1 + random.nextInt(12);
    // 0: small values only, 1: also values at the high end of the type, 2: also at the low end, 3: both ends
    int extremes = random.nextInt(4);
    int nullPercent = random.nextBoolean() ? 0 : 20;
    List<Object[]> rows = new ArrayList<>(numRows);
    for (int i = 0; i < numRows; i++) {
      rows.add(new Object[]{random.nextInt(100) < nullPercent ? null : randomKey(random, type, extremes)});
    }
    Comparator<Object[]> comparator = (left, right) -> {
      Object leftKey = left[0];
      Object rightKey = right[0];
      if (leftKey == null || rightKey == null) {
        if (leftKey == null && rightKey == null) {
          return 0;
        }
        return (leftKey == null) == nullsFirst ? -1 : 1;
      }
      // The same order as the sort of the window operator: NaN is after every other value
      @SuppressWarnings({"unchecked", "rawtypes"})
      int comparison = ((Comparable) leftKey).compareTo(rightKey);
      return ascending ? comparison : -comparison;
    };
    rows.sort(comparator);
    return rows;
  }

  private static Object randomKey(Random random, ColumnDataType type, int extremes) {
    int small = random.nextInt(13) - 6;
    boolean high = (extremes == 1 || extremes == 3) && random.nextInt(4) == 0;
    boolean low = (extremes == 2 || extremes == 3) && random.nextInt(4) == 0;
    switch (type) {
      case INT:
        return high ? Integer.MAX_VALUE - random.nextInt(8) : low ? Integer.MIN_VALUE + random.nextInt(8) : small;
      case LONG:
        return high ? Long.MAX_VALUE - random.nextInt(8) : low ? Long.MIN_VALUE + random.nextInt(8) : (long) small;
      case FLOAT:
        return high ? (random.nextBoolean() ? Float.NaN : Float.POSITIVE_INFINITY)
            : low ? Float.NEGATIVE_INFINITY : small * 0.5f;
      case DOUBLE:
        if (high) {
          return random.nextBoolean() ? Double.NaN : random.nextBoolean() ? Double.POSITIVE_INFINITY : Double.MAX_VALUE;
        }
        if (low) {
          return random.nextBoolean() ? Double.NEGATIVE_INFINITY : -Double.MAX_VALUE;
        }
        // Multiples of 0.1 are not exact in binary, so their sums are rounded
        return random.nextBoolean() ? small * 0.5 : small * 0.1;
      case BIG_DECIMAL:
        // Different scales for equal values, e.g. 2.0 and 2.00
        BigDecimal value = BigDecimal.valueOf(small, random.nextInt(2)).setScale(random.nextInt(3) + 1);
        return high ? value.add(new BigDecimal("1e30")) : low ? value.subtract(new BigDecimal("1e30")) : value;
      default:
        throw new IllegalStateException();
    }
  }

  private static WindowFrame randomFrame(Random random, ColumnDataType type) {
    int[] lowerBounds = {UNBOUNDED_PRECEDING, PRECEDING, CURRENT_ROW, FOLLOWING};
    int[] upperBounds = {PRECEDING, CURRENT_ROW, FOLLOWING, UNBOUNDED_FOLLOWING};
    while (true) {
      int lowerBound = lowerBounds[random.nextInt(lowerBounds.length)];
      int upperBound = upperBounds[random.nextInt(upperBounds.length)];
      boolean lowerIsOffset = lowerBound == PRECEDING || lowerBound == FOLLOWING;
      boolean upperIsOffset = upperBound == PRECEDING || upperBound == FOLLOWING;
      if (lowerIsOffset || upperIsOffset) {
        return frame(lowerBound, lowerIsOffset ? randomOffset(random, type) : null, upperBound,
            upperIsOffset ? randomOffset(random, type) : null);
      }
    }
  }

  private static Number randomOffset(Random random, ColumnDataType type) {
    switch (random.nextInt(10)) {
      case 0:
        return random.nextInt(5);
      case 1:
        return new BigDecimal(random.nextBoolean() ? "1.5" : "2.00");
      case 2:
        return random.nextBoolean() ? 0.5 : 0.1 * random.nextInt(8);
      case 3:
        // Large offsets: at the end of the long range, and out of it
        switch (random.nextInt(5)) {
          case 0:
            return Long.MAX_VALUE - random.nextInt(3);
          case 1:
            return new BigDecimal("9223372036854775808");
          case 2:
            return new BigDecimal("100000000000000000000");
          case 3:
            return isFloatingPoint(type) ? Double.MAX_VALUE : random.nextBoolean() ? 1e19 : 0x1p63;
          default:
            return (long) Integer.MAX_VALUE + random.nextInt(3);
        }
      default:
        return (long) random.nextInt(8);
    }
  }

  /// Computes the frame of each row from the definition of the frame, with one check per pair of rows. It does not
  /// rely on the sort order of the keys. For a floating point key it uses the same arithmetic as PostgreSQL (the
  /// offset is added to or subtracted from the key of the current row, and the result is compared with the other
  /// key), and exact decimal arithmetic for any other key.
  private static int[][] referenceFrames(List<Object[]> rows, ColumnDataType type, boolean ascending,
      WindowFrame frame, String description) {
    int numRows = rows.size();
    int[][] frames = new int[numRows][];
    for (int i = 0; i < numRows; i++) {
      int first = -1;
      int last = -1;
      for (int j = 0; j < numRows; j++) {
        if (isInFrame(rows, type, ascending, frame, i, j)) {
          if (first < 0) {
            first = j;
          }
          assertTrue(last < 0 || last == j - 1, "The reference frame of row " + i + " has a gap " + description);
          last = j;
        }
      }
      frames[i] = first < 0 ? new int[]{} : new int[]{first, last};
    }
    return frames;
  }

  /// Returns whether row `j` is in the frame of the current row `i`.
  private static boolean isInFrame(List<Object[]> rows, ColumnDataType type, boolean ascending, WindowFrame frame,
      int i, int j) {
    Number current = (Number) rows.get(i)[0];
    Number other = (Number) rows.get(j)[0];
    // NULL and NaN have no distance to another key. Such a row matches only its peers.
    boolean currentHasDistance = current != null && !Double.isNaN(current.doubleValue());
    boolean otherHasDistance = other != null && !Double.isNaN(other.doubleValue());
    boolean peers;
    if (current == null || other == null) {
      peers = current == other;
    } else if (currentHasDistance != otherHasDistance) {
      peers = false;
    } else {
      // Two NaN keys are peers
      peers = !currentHasDistance || compare(type, current, other) == 0;
    }

    boolean afterLowerBound;
    if (frame.isUnboundedPreceding()) {
      afterLowerBound = true;
    } else if (frame.isLowerBoundCurrentRow() || !currentHasDistance) {
      afterLowerBound = j >= i || peers;
    } else if (!otherHasDistance) {
      // The frame starts at a row with a key in the value range, or after all of them
      afterLowerBound = j > i;
    } else {
      // The edge is before the current key for PRECEDING, which is a smaller value for an ascending sort
      boolean subtract = frame.isLowerRangeOffsetPreceding() == ascending;
      int comparison = compareWithEdge(type, other, current, frame.getLowerRangeOffset(), subtract);
      afterLowerBound = ascending ? comparison >= 0 : comparison <= 0;
    }

    boolean beforeUpperBound;
    if (frame.isUnboundedFollowing()) {
      beforeUpperBound = true;
    } else if (frame.isUpperBoundCurrentRow() || !currentHasDistance) {
      beforeUpperBound = j <= i || peers;
    } else if (!otherHasDistance) {
      beforeUpperBound = j < i;
    } else {
      boolean subtract = frame.isUpperRangeOffsetFollowing() != ascending;
      int comparison = compareWithEdge(type, other, current, frame.getUpperRangeOffset(), subtract);
      beforeUpperBound = ascending ? comparison <= 0 : comparison >= 0;
    }
    return afterLowerBound && beforeUpperBound;
  }

  private static boolean isFloatingPoint(ColumnDataType type) {
    return type == ColumnDataType.FLOAT || type == ColumnDataType.DOUBLE;
  }

  private static int compare(ColumnDataType type, Number left, Number right) {
    // Adding 0.0 turns -0.0 into 0.0, which Double.compare does not treat as equal
    return isFloatingPoint(type) ? Double.compare(left.doubleValue() + 0.0, right.doubleValue() + 0.0)
        : exact(left).compareTo(exact(right));
  }

  /// Compares `value` with `current - offset` or `current + offset`.
  private static int compareWithEdge(ColumnDataType type, Number value, Number current, Number offset,
      boolean subtract) {
    if (isFloatingPoint(type)) {
      double edge =
          subtract ? current.doubleValue() - offset.doubleValue() : current.doubleValue() + offset.doubleValue();
      return Double.compare(value.doubleValue() + 0.0, edge + 0.0);
    }
    BigDecimal edge = subtract ? exact(current).subtract(exact(offset)) : exact(current).add(exact(offset));
    return exact(value).compareTo(edge);
  }

  private static BigDecimal exact(Number value) {
    if (value instanceof BigDecimal) {
      return (BigDecimal) value;
    }
    if (value instanceof Double || value instanceof Float) {
      // An integer has its exact value, a fraction has its shortest decimal form (0.3 is the decimal 0.3)
      double doubleValue = value.doubleValue();
      return doubleValue == Math.rint(doubleValue) ? new BigDecimal(doubleValue) : BigDecimal.valueOf(doubleValue);
    }
    return BigDecimal.valueOf(value.longValue());
  }
}
