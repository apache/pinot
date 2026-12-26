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

import org.testng.Assert;
import org.testng.annotations.Test;


/// Tests for array scalar functions.
public class ArrayFunctionsTest {

  @Test
  public void testIntersectIndices() {
    int[] left = {1, 3, 4, 6};
    int[] right = {0, 1, 2, 4, 6, 7};
    int[] expected = {1, 4, 6};

    Assert.assertEquals(ArrayFunctions.intersectIndices(left, right), expected);
    Assert.assertEquals(ArrayFunctions.intersectIndices(right, left), expected);
    Assert.assertEquals(ArrayFunctions.intersectIndices(left, new int[]{0, 2, 5}), new int[0]);
    Assert.assertEquals(ArrayFunctions.intersectIndices(new int[0], right), new int[0]);
  }

  @Test
  public void testBytesArrayValueConstructor() {
    byte[][] expected = {{0}, {1, 2}};

    Assert.assertEquals(ArrayFunctions.arrayValueConstructor(expected[0], expected[1]), expected);
  }
}
