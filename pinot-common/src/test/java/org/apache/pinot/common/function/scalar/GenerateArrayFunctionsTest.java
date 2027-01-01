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
package org.apache.pinot.common.function.scalar;

import org.testng.annotations.Test;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertThrows;


/// Tests the `generate*Array` sequence generators, in particular the bounds that keep a literal call from producing
/// an unusable array on the broker.
public class GenerateArrayFunctionsTest {

  @Test
  public void testAscendingSequence() {
    assertEquals(ArrayFunctions.generateLongArray(0, 10, 2), new long[]{0, 2, 4, 6, 8, 10});
    assertEquals(ArrayFunctions.generateLongArray(0, 4), new long[]{0, 1, 2, 3, 4});
  }

  @Test
  public void testDescendingSequence() {
    assertEquals(ArrayFunctions.generateLongArray(10, 0, -5), new long[]{10, 5, 0});
    assertEquals(ArrayFunctions.generateLongArray(2, -2), new long[]{2, 1, 0, -1, -2});
  }

  @Test
  public void testEndNotOnAStepIsNotPassed() {
    assertEquals(ArrayFunctions.generateLongArray(0, 9, 4), new long[]{0, 4, 8});
    assertEquals(ArrayFunctions.generateLongArray(0, -9, -4), new long[]{0, -4, -8});
  }

  @Test
  public void testSingleElementSequence() {
    // A zero span is a legitimate one bucket grid rather than an error.
    assertEquals(ArrayFunctions.generateLongArray(7, 7, 1), new long[]{7});
    assertEquals(ArrayFunctions.generateLongArray(7, 7, -1), new long[]{7});
    assertEquals(ArrayFunctions.generateLongArray(7, 7), new long[]{7});
  }

  @Test
  public void testTimeGrid() {
    // The motivating case: a 30 minute grid over 3 hours, as used to gap fill a sparse time series.
    long[] grid = ArrayFunctions.generateLongArray(1633078800000L, 1633089600000L, 1800000L);
    assertEquals(grid.length, 7);
    assertEquals(grid[0], 1633078800000L);
    assertEquals(grid[6], 1633089600000L);
  }

  @Test
  public void testTimestampsBeyondDoublePrecision() {
    // Nanosecond timestamps exceed 2^53, so the length must not be computed in floating point.
    long start = 1633078800000000000L;
    assertEquals(ArrayFunctions.generateLongArray(start, start + 4, 2), new long[]{start, start + 2, start + 4});
  }

  @Test
  public void testZeroIncrementRejected() {
    assertThrows(IllegalArgumentException.class, () -> ArrayFunctions.generateLongArray(0, 10, 0));
    assertThrows(IllegalArgumentException.class, () -> ArrayFunctions.generateIntArray(0, 10, 0));
    assertThrows(IllegalArgumentException.class, () -> ArrayFunctions.generateFloatArray(0, 10, 0));
    assertThrows(IllegalArgumentException.class, () -> ArrayFunctions.generateDoubleArray(0, 10, 0));
  }

  @Test
  public void testIncrementPointingAwayFromEndRejected() {
    assertThrows(IllegalArgumentException.class, () -> ArrayFunctions.generateLongArray(10, 0, 1));
    assertThrows(IllegalArgumentException.class, () -> ArrayFunctions.generateLongArray(0, 10, -1));
    assertThrows(IllegalArgumentException.class, () -> ArrayFunctions.generateIntArray(10, 0, 1));
    assertThrows(IllegalArgumentException.class, () -> ArrayFunctions.generateFloatArray(10, 0, 1));
    assertThrows(IllegalArgumentException.class, () -> ArrayFunctions.generateDoubleArray(10, 0, 1));
  }

  @Test
  public void testOversizedSequenceRejected() {
    assertEquals(ArrayFunctions.generateLongArray(1, 100000, 1).length, 100000);
    // One element past the limit, so the rejection is the limit and not an incidental overflow.
    assertThrows(IllegalArgumentException.class, () -> ArrayFunctions.generateLongArray(0, 100000, 1));
    assertThrows(IllegalArgumentException.class, () -> ArrayFunctions.generateDoubleArray(0, 1, 0.000001));
    // Boundary with decimal step snapping: 99,999 steps (100,000 elements) is accepted, 100,000 steps is rejected.
    assertEquals(ArrayFunctions.generateDoubleArray(0.1, 10000.0, 0.1).length, 100000);
    assertThrows(IllegalArgumentException.class, () -> ArrayFunctions.generateDoubleArray(0.1, 10000.1, 0.1));
    assertEquals(ArrayFunctions.generateFloatArray(0.1f, 10000.0f, 0.1f).length, 100000);
    assertThrows(IllegalArgumentException.class, () -> ArrayFunctions.generateFloatArray(0.1f, 10000.1f, 0.1f));
    // A genuinely fractional step count near the limit must not snap up past the limit, even 1-2 ULPs below 100,000.
    assertEquals(ArrayFunctions.generateFloatArray(0f, 99999.96f, 1f).length, 100000);
    assertEquals(ArrayFunctions.generateFloatArray(99999.96f, 0f, -1f).length, 100000);
    assertEquals(ArrayFunctions.generateFloatArray(0f, 99999.984375f, 1f).length, 100000);
    assertEquals(ArrayFunctions.generateFloatArray(99999.984375f, 0f, -1f).length, 100000);
    float floatJustBelowLimit = Math.nextDown(100000f);
    assertEquals(ArrayFunctions.generateFloatArray(0f, floatJustBelowLimit, 1f).length, 100000);
    assertEquals(ArrayFunctions.generateFloatArray(floatJustBelowLimit, 0f, -1f).length, 100000);
    assertEquals(ArrayFunctions.generateFloatArray(0f, 49999.9921875f, 0.5f).length, 100000);
    assertEquals(ArrayFunctions.generateFloatArray(49999.9921875f, 0f, -0.5f).length, 100000);
    assertEquals(ArrayFunctions.generateFloatArray(0f, Math.nextDown(10000.0f), 0.1f).length, 100000);
    assertEquals(ArrayFunctions.generateFloatArray(Math.nextDown(10000.0f), 0f, -0.1f).length, 100000);

    double doubleJustBelowLimit = Math.nextDown(100000.0);
    assertEquals(ArrayFunctions.generateDoubleArray(0.0, doubleJustBelowLimit, 1.0).length, 100000);
    assertEquals(ArrayFunctions.generateDoubleArray(doubleJustBelowLimit, 0.0, -1.0).length, 100000);
    assertEquals(ArrayFunctions.generateDoubleArray(0.0, Math.nextDown(10000.0), 0.1).length, 100000);
    assertEquals(ArrayFunctions.generateDoubleArray(Math.nextDown(10000.0), 0.0, -0.1).length, 100000);
  }

  @Test
  public void testRangeWiderThanLongRejected() {
    // The span overflows a long. It used to be truncated to an int, silently yielding an empty array.
    assertThrows(IllegalArgumentException.class,
        () -> ArrayFunctions.generateLongArray(Long.MIN_VALUE, Long.MAX_VALUE, 1));
    assertThrows(IllegalArgumentException.class, () -> ArrayFunctions.generateLongArray(0, Long.MAX_VALUE, 1));
    assertThrows(IllegalArgumentException.class,
        () -> ArrayFunctions.generateDoubleArray(-Double.MAX_VALUE, Double.MAX_VALUE, 1.0));
    assertThrows(IllegalArgumentException.class,
        () -> ArrayFunctions.generateFloatArray(-Float.MAX_VALUE, Float.MAX_VALUE, 1.0f));
  }

  @Test
  public void testNonFiniteBoundsRejected() {
    assertThrows(IllegalArgumentException.class,
        () -> ArrayFunctions.generateDoubleArray(0, Double.POSITIVE_INFINITY, 1));
    assertThrows(IllegalArgumentException.class, () -> ArrayFunctions.generateDoubleArray(0, 10, Double.NaN));
  }

  @Test
  public void testInfiniteIncrementRejected() {
    // The first element is start + 0 * inc, which is NaN for an infinite increment.
    assertThrows(IllegalArgumentException.class,
        () -> ArrayFunctions.generateDoubleArray(0, 1, Double.POSITIVE_INFINITY));
    assertThrows(IllegalArgumentException.class,
        () -> ArrayFunctions.generateDoubleArray(1, 0, Double.NEGATIVE_INFINITY));
    assertThrows(IllegalArgumentException.class,
        () -> ArrayFunctions.generateFloatArray(0f, 1f, Float.POSITIVE_INFINITY));
    assertThrows(IllegalArgumentException.class,
        () -> ArrayFunctions.generateFloatArray(1f, 0f, Float.NEGATIVE_INFINITY));
  }

  @Test
  public void testIntAndFloatSequences() {
    assertEquals(ArrayFunctions.generateIntArray(0, 10, 5), new int[]{0, 5, 10});
    assertEquals(ArrayFunctions.generateFloatArray(0f, 1f, 0.5f), new float[]{0f, 0.5f, 1f});
  }

  @Test
  public void testFloatingPointStepDoesNotDrift() {
    // Accumulating the step would leave the last element short of 1.0.
    double[] values = ArrayFunctions.generateDoubleArray(0, 1, 0.1);
    assertEquals(values.length, 11);
    assertEquals(values[10], 1.0, 1e-12);
  }

  @Test
  public void testFloatingPointStepKeepsInexactEnd() {
    // Decimal steps such as 0.1 are not exact in binary floating point, so (end - start) / inc can land slightly
    // below an integer (e.g. (0.7 - 0.1) / 0.1 == 5.999999999999999). Snapping within ULP tolerance keeps the end.
    assertEquals(ArrayFunctions.generateDoubleArray(0.1, 0.3, 0.1), new double[]{0.1, 0.1 + 0.1, 0.1 + 0.1 * 2});
    assertEquals(ArrayFunctions.generateDoubleArray(0.3, 0.1, -0.1).length, 3);
    assertEquals(ArrayFunctions.generateFloatArray(0.1f, 0.3f, 0.1f).length, 3);
    assertEquals(ArrayFunctions.generateFloatArray(0.3f, 0.1f, -0.1f).length, 3);

    double[] doubleZeroOneToZeroSeven = ArrayFunctions.generateDoubleArray(0.1, 0.7, 0.1);
    assertEquals(doubleZeroOneToZeroSeven.length, 7);
    assertEquals(doubleZeroOneToZeroSeven[6], 0.7, 1e-12);
    assertEquals(ArrayFunctions.generateDoubleArray(0.7, 0.1, -0.1).length, 7);

    float[] floatZeroOneToZeroSeven = ArrayFunctions.generateFloatArray(0.1f, 0.7f, 0.1f);
    assertEquals(floatZeroOneToZeroSeven.length, 7);
    assertEquals(floatZeroOneToZeroSeven[6], 0.7f, 1e-6f);
    assertEquals(ArrayFunctions.generateFloatArray(0.7f, 0.1f, -0.1f).length, 7);

    // Additional decimal step combinations across positive, negative, tiny, and large magnitudes.
    assertEquals(ArrayFunctions.generateDoubleArray(0.0, 0.3, 0.1).length, 4);
    assertEquals(ArrayFunctions.generateDoubleArray(0.0, 0.6, 0.1).length, 7);
    assertEquals(ArrayFunctions.generateDoubleArray(0.0, 0.7, 0.1).length, 8);
    assertEquals(ArrayFunctions.generateDoubleArray(0.0, 0.9, 0.3).length, 4);
    assertEquals(ArrayFunctions.generateDoubleArray(0.0, 0.6, 0.2).length, 4);
    assertEquals(ArrayFunctions.generateDoubleArray(0.0, 1.0, 0.05).length, 21);
    assertEquals(ArrayFunctions.generateDoubleArray(-0.7, -0.1, 0.1).length, 7);
    assertEquals(ArrayFunctions.generateDoubleArray(-0.1, -0.7, -0.1).length, 7);
    assertEquals(ArrayFunctions.generateDoubleArray(0.0, 1e-10, 1e-11).length, 11);
    assertEquals(ArrayFunctions.generateDoubleArray(1e6 + 0.1, 1e6 + 0.3, 0.1).length, 3);
    assertEquals(ArrayFunctions.generateDoubleArray(1e6 + 0.1, 1e6 + 0.7, 0.1).length, 7);

    assertEquals(ArrayFunctions.generateFloatArray(0.0f, 0.3f, 0.1f).length, 4);
    assertEquals(ArrayFunctions.generateFloatArray(0.0f, 0.6f, 0.1f).length, 7);
    assertEquals(ArrayFunctions.generateFloatArray(0.0f, 0.7f, 0.1f).length, 8);
    assertEquals(ArrayFunctions.generateFloatArray(0.0f, 0.9f, 0.3f).length, 4);
    assertEquals(ArrayFunctions.generateFloatArray(0.0f, 0.6f, 0.2f).length, 4);
    assertEquals(ArrayFunctions.generateFloatArray(0.0f, 1.0f, 0.05f).length, 21);
    assertEquals(ArrayFunctions.generateFloatArray(-0.7f, -0.1f, 0.1f).length, 7);
    assertEquals(ArrayFunctions.generateFloatArray(-0.1f, -0.7f, -0.1f).length, 7);
  }

  @Test
  public void testFloatingPointEndBetweenStepsIsExcluded() {
    assertEquals(ArrayFunctions.generateDoubleArray(0, 0.95, 0.1).length, 10);
    assertEquals(ArrayFunctions.generateDoubleArray(0, 0.2999, 0.1).length, 3);
    assertEquals(ArrayFunctions.generateDoubleArray(0.1, 0.6999, 0.1).length, 6);
    assertEquals(ArrayFunctions.generateDoubleArray(0, 0.999999, 0.1).length, 10);
    assertEquals(ArrayFunctions.generateFloatArray(0f, 0.95f, 0.1f).length, 10);
    assertEquals(ArrayFunctions.generateFloatArray(0f, 0.2999f, 0.1f).length, 3);
    assertEquals(ArrayFunctions.generateFloatArray(0.1f, 0.6999f, 0.1f).length, 6);

    // Snapping must not append a non-finite element when start + nearest * inc overflows past MAX_VALUE.
    double doubleMaxHalfNext = Math.nextUp(Math.nextUp(Double.MAX_VALUE / 2));
    assertEquals(ArrayFunctions.generateDoubleArray(0, Double.MAX_VALUE, doubleMaxHalfNext),
        new double[]{0.0, doubleMaxHalfNext});
    assertEquals(ArrayFunctions.generateDoubleArray(0, -Double.MAX_VALUE, -doubleMaxHalfNext),
        new double[]{0.0, -doubleMaxHalfNext});

    float floatMaxHalfNext = Math.nextUp(Math.nextUp(Float.MAX_VALUE / 2f));
    assertEquals(ArrayFunctions.generateFloatArray(0f, Float.MAX_VALUE, floatMaxHalfNext),
        new float[]{0f, floatMaxHalfNext});
    assertEquals(ArrayFunctions.generateFloatArray(0f, -Float.MAX_VALUE, -floatMaxHalfNext),
        new float[]{0f, -floatMaxHalfNext});
  }
}
