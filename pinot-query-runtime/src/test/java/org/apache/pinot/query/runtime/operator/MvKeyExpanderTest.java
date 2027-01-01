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

import it.unimi.dsi.fastutil.longs.LongArrayList;
import java.math.BigDecimal;
import java.util.List;
import org.apache.pinot.spi.utils.ByteArray;
import org.testng.annotations.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;


public class MvKeyExpanderTest {

  @Test
  public void testNullIsOneNullElement() {
    assertThat(MvKeyExpander.elements(null)).containsExactly((Object) null);
  }

  @Test
  public void testEmptyArraysHaveNoElement() {
    assertThat(MvKeyExpander.elements(new int[0])).isEmpty();
    assertThat(MvKeyExpander.elements(new long[0])).isEmpty();
    assertThat(MvKeyExpander.elements(new float[0])).isEmpty();
    assertThat(MvKeyExpander.elements(new double[0])).isEmpty();
    assertThat(MvKeyExpander.elements(new String[0])).isEmpty();
    assertThat(MvKeyExpander.elements(new byte[0][])).isEmpty();
    assertThat(MvKeyExpander.elements(List.of())).isEmpty();
  }

  @Test
  public void testPrimitiveArrays() {
    assertThat(MvKeyExpander.elements(new int[]{1, 1, 2})).containsExactly(1, 1, 2);
    assertThat(MvKeyExpander.elements(new long[]{3L})).containsExactly(3L);
    assertThat(MvKeyExpander.elements(new float[]{1.5f})).containsExactly(1.5f);
    assertThat(MvKeyExpander.elements(new double[]{2.5, 2.5})).containsExactly(2.5, 2.5);
  }

  @Test
  public void testObjectArraysAndLists() {
    assertThat(MvKeyExpander.elements(new String[]{"a", "a", "b"})).containsExactly("a", "a", "b");
    assertThat(MvKeyExpander.elements(new BigDecimal[]{BigDecimal.ONE})).containsExactly(BigDecimal.ONE);
    assertThat(MvKeyExpander.elements(new LongArrayList(new long[]{1L, 2L}))).containsExactly(1L, 2L);
    assertThat(MvKeyExpander.elements(List.of("x"))).containsExactly("x");
  }

  @Test
  public void testBytesAreWrapped() {
    Object[] expected = new Object[]{new ByteArray(new byte[]{1}), new ByteArray(new byte[]{2})};
    assertThat(MvKeyExpander.elements(new byte[][]{{1}, {2}})).isEqualTo(expected);
    assertThat(MvKeyExpander.elements(new Object[]{new byte[]{1}, new byte[]{2}})).isEqualTo(expected);
    assertThat(MvKeyExpander.elements(List.of(new byte[]{1}, new byte[]{2}))).isEqualTo(expected);
    assertThat(MvKeyExpander.elements(new ByteArray[]{new ByteArray(new byte[]{1}), new ByteArray(new byte[]{2})}))
        .isEqualTo(expected);
  }

  @Test
  public void testUnsupportedValue() {
    assertThatThrownBy(() -> MvKeyExpander.elements("not an array"))
        .isInstanceOf(IllegalArgumentException.class);
  }
}
