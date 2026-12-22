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
package org.apache.pinot.segment.local.utils;

import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import org.testng.annotations.Test;

import static org.testng.Assert.assertEquals;


public class UltraLogLogUtilsTest {

  @Test
  public void testPrimitiveHashes() {
    List<Long> bits = new ArrayList<>(List.of(0L, -1L, 1L, Long.MIN_VALUE, Long.MAX_VALUE));
    // Bits of -0.0, infinities and NaNs (the canonical one, and others whose raw bits differ from it)
    for (float value : new float[]{-0.0f, Float.POSITIVE_INFINITY, Float.NEGATIVE_INFINITY, Float.NaN}) {
      bits.add((long) Float.floatToRawIntBits(value));
    }
    bits.add(0x7fc00001L);
    bits.add(0xffc00000L);
    for (double value : new double[]{-0.0, Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY, Double.NaN}) {
      bits.add(Double.doubleToRawLongBits(value));
    }
    bits.add(0x7ff8000000000001L);
    bits.add(0xfff8000000000000L);
    Random random = new Random();
    for (int i = 0; i < 10000; i++) {
      bits.add(random.nextLong());
    }

    for (long value : bits) {
      int intValue = (int) value;
      assertEquals(UltraLogLogUtils.hashInt(intValue), (long) UltraLogLogUtils.hashObject(intValue).get(),
          "Value: " + intValue);
      assertEquals(UltraLogLogUtils.hashLong(value), (long) UltraLogLogUtils.hashObject(value).get(),
          "Value: " + value);
      float floatValue = Float.intBitsToFloat(intValue);
      assertEquals(UltraLogLogUtils.hashFloat(floatValue), (long) UltraLogLogUtils.hashObject(floatValue).get(),
          "Bits: " + intValue);
      double doubleValue = Double.longBitsToDouble(value);
      assertEquals(UltraLogLogUtils.hashDouble(doubleValue), (long) UltraLogLogUtils.hashObject(doubleValue).get(),
          "Bits: " + value);
    }
  }
}
