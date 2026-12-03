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
package org.apache.pinot.core.operator.filter.predicate;

import java.util.BitSet;
import java.util.List;
import org.apache.pinot.common.request.context.ExpressionContext;
import org.apache.pinot.common.request.context.FunctionContext;
import org.apache.pinot.common.request.context.predicate.EqPredicate;
import org.apache.pinot.common.request.context.predicate.Predicate;
import org.apache.pinot.segment.spi.index.reader.Dictionary;
import org.apache.pinot.spi.data.FieldSpec.DataType;
import org.testng.annotations.Test;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertSame;
import static org.testng.Assert.assertTrue;


public class DictIdSetPredicateEvaluatorTest {
  private static final int NUM_DICT_IDS = 5;
  private static final Predicate PREDICATE = new EqPredicate(ExpressionContext.forFunction(
      new FunctionContext(FunctionContext.Type.TRANSFORM, "bitand",
          List.of(ExpressionContext.forIdentifier("col"), ExpressionContext.forLiteral(DataType.INT, 33)))), "0");

  @Test
  public void testFewMatchingIdsUseInclusiveForm() {
    DictIdSetPredicateEvaluator evaluator = newEvaluator(true, 1, 3);
    assertSame(evaluator.getPredicate(), PREDICATE);
    assertEquals(evaluator.getPredicateType(), Predicate.Type.IN);
    assertFalse(evaluator.isExclusive());
    assertTrue(evaluator.isDictionaryBased());
    assertFalse(evaluator.isAlwaysTrue());
    assertFalse(evaluator.isAlwaysFalse());
    assertEquals(evaluator.getMatchingDictIds(), new int[]{1, 3});
    assertEquals(evaluator.getNonMatchingDictIds(), new int[]{0, 2, 4});
    assertEquals(evaluator.getNumMatchingItems(), 2);
    assertMatches(evaluator, 1, 3);
  }

  @Test
  public void testFewNonMatchingIdsUseExclusiveFormOnSingleValueColumn() {
    DictIdSetPredicateEvaluator evaluator = newEvaluator(true, 0, 1, 2, 4);
    assertEquals(evaluator.getPredicateType(), Predicate.Type.NOT_IN);
    assertTrue(evaluator.isExclusive());
    assertEquals(evaluator.getMatchingDictIds(), new int[]{0, 1, 2, 4});
    assertEquals(evaluator.getNonMatchingDictIds(), new int[]{3});
    // A negative count gives the number of non-matching ids, like the NOT_IN evaluators
    assertEquals(evaluator.getNumMatchingItems(), -1);
    assertMatches(evaluator, 0, 1, 2, 4);
  }

  @Test
  public void testMultiValueColumnNeverUsesExclusiveForm() {
    DictIdSetPredicateEvaluator evaluator = newEvaluator(false, 0, 1, 2, 4);
    assertEquals(evaluator.getPredicateType(), Predicate.Type.IN);
    assertFalse(evaluator.isExclusive());
    assertEquals(evaluator.getNumMatchingItems(), 4);
    // One matching value is enough for the row to match
    assertTrue(evaluator.applyMV(new int[]{3, 4}, 2));
    assertTrue(evaluator.applyMV(new int[]{3, 0, 3}, 3));
    assertFalse(evaluator.applyMV(new int[]{3, 3}, 2));
    assertFalse(evaluator.applyMV(new int[]{3, 1}, 1));
    assertFalse(evaluator.applyMV(new int[0], 0));
  }

  @Test
  public void testExclusiveFormStillMatchesMultiValueRowsWithOneMatchingValue() {
    // applyMV gives the "one element matches" semantics whatever the form, so the scan of a multi-value column is right
    DictIdSetPredicateEvaluator evaluator = newEvaluator(true, 0, 1, 2, 4);
    assertTrue(evaluator.applyMV(new int[]{3, 4}, 2));
    assertFalse(evaluator.applyMV(new int[]{3, 3}, 2));
  }

  @Test
  public void testAlwaysTrue() {
    DictIdSetPredicateEvaluator evaluator = newEvaluator(true, 0, 1, 2, 3, 4);
    assertTrue(evaluator.isAlwaysTrue());
    assertFalse(evaluator.isAlwaysFalse());
    assertEquals(evaluator.getNonMatchingDictIds(), new int[0]);
    assertMatches(evaluator, 0, 1, 2, 3, 4);
  }

  @Test
  public void testAlwaysFalse() {
    DictIdSetPredicateEvaluator evaluator = newEvaluator(true);
    assertFalse(evaluator.isAlwaysTrue());
    assertTrue(evaluator.isAlwaysFalse());
    assertEquals(evaluator.getMatchingDictIds(), new int[0]);
    assertEquals(evaluator.getNonMatchingDictIds(), new int[]{0, 1, 2, 3, 4});
    assertMatches(evaluator);
  }

  @Test
  public void testBatchApply() {
    DictIdSetPredicateEvaluator evaluator = newEvaluator(true, 1, 3);
    int[] docIds = {10, 11, 12, 13, 14};
    int[] dictIds = {0, 1, 2, 3, 4};
    assertEquals(evaluator.applySV(5, docIds, dictIds), 2);
    assertEquals(docIds[0], 11);
    assertEquals(docIds[1], 13);
  }

  private static DictIdSetPredicateEvaluator newEvaluator(boolean singleValue, int... matchingDictIds) {
    Dictionary dictionary = mock(Dictionary.class);
    when(dictionary.length()).thenReturn(NUM_DICT_IDS);
    BitSet matchingDictIdSet = new BitSet(NUM_DICT_IDS);
    for (int dictId : matchingDictIds) {
      matchingDictIdSet.set(dictId);
    }
    return new DictIdSetPredicateEvaluator(PREDICATE, dictionary, matchingDictIdSet, NUM_DICT_IDS, singleValue);
  }

  private static void assertMatches(DictIdSetPredicateEvaluator evaluator, int... matchingDictIds) {
    BitSet expected = new BitSet();
    for (int dictId : matchingDictIds) {
      expected.set(dictId);
    }
    for (int dictId = 0; dictId < NUM_DICT_IDS; dictId++) {
      assertEquals(evaluator.applySV(dictId), expected.get(dictId), "dictId: " + dictId);
    }
  }
}
