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
package org.apache.pinot.segment.local.segment.index.readers.text;

import org.apache.lucene.analysis.standard.StandardAnalyzer;
import org.apache.lucene.queryparser.classic.ParseException;
import org.apache.lucene.queryparser.classic.QueryParser;
import org.apache.lucene.search.BooleanQuery;
import org.testng.annotations.Test;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNull;


/// Covers strict shape checks for common-scoring terms and a complete minimum-match filter.
public class ThresholdRankQueryTest {
  @Test
  public void testFoldOnlyExhaustiveThreshold()
      throws ParseException {
    try (var analyzer = new StandardAnalyzer()) {
      var parser = new QueryParser("body", analyzer);
      var score = parser.parse("a OR b OR c");
      var allPairs = parser.parse("(b AND c) OR (a AND c) OR (b AND a)");
      var result = (BooleanQuery) ThresholdRankQuery.fold(score, allPairs);
      assertEquals(result.getMinimumNumberShouldMatch(), 2);
      assertEquals(result.clauses(), ((BooleanQuery) score).clauses());
      for (String unsafe : new String[]{
          "(a AND b) OR (a AND c)",
          "(a AND b) OR (b AND a) OR (b AND c)",
          "(a AND b) OR (a AND c) OR (b AND d)",
          "(a AND b) OR (a AND c) OR (b AND b)",
          "(a AND b) OR (a AND c) OR (b AND NOT c)",
          "(a AND b) OR (a AND c) OR (b OR c)",
          "(a AND b) OR (a AND c) OR (b AND c AND a)",
          "(a AND b) AND (a AND c) AND (b AND c)"}) {
        assertNull(ThresholdRankQuery.fold(score, parser.parse(unsafe)), unsafe);
      }
      for (String unsafe : new String[]{"a OR b OR c^2", "a OR b OR c OR c", "a OR (b AND c)", "a OR b OR d"}) {
        assertNull(ThresholdRankQuery.fold(parser.parse(unsafe), allPairs), unsafe);
      }
    }
  }
}
