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
package org.apache.pinot.core.operator.transform;

import it.unimi.dsi.fastutil.ints.Int2FloatMap;
import it.unimi.dsi.fastutil.ints.Int2FloatOpenHashMap;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.apache.pinot.spi.exception.EarlyTerminationException;
import org.apache.pinot.spi.query.QueryThreadContext;
import org.testng.annotations.Test;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;


public class TextScoreCandidateAdmissionTest {
  private record Hit(int segment, int id, float score) {
  }

  @Test
  public void testFloorUsesOnlyPreviouslyAdmittedOccurrences() {
    TextScoreCandidateAdmission admission = new TextScoreCandidateAdmission(2);
    Int2FloatMap scores = new Int2FloatOpenHashMap();
    scores.put(0, 1.25f);
    admission.admit(scores);
    assertEquals(admission.minCompetitiveScore(), 0f);
    scores.put(0, 0f);
    admission.admit(scores);
    assertEquals(admission.minCompetitiveScore(), Math.nextUp(0f));
    scores.put(0, 1.25f);
    admission.admit(scores);
    assertEquals(admission.minCompetitiveScore(), Math.nextUp(1.25f));
  }

  @Test
  public void testExactBoundaryScoresUnderConcurrentSegmentCompletion()
      throws Exception {
    for (int[] site : List.of(new int[]{50, 50}, new int[]{63, 60}, new int[]{0, 800})) {
      int above = site[0];
      int tied = site[1];
      int segments = 16;
      int k = 100;
      TextScoreCandidateAdmission admission = new TextScoreCandidateAdmission(k);
      List<List<Hit>> inputs = new ArrayList<>();
      List<Hit> all = new ArrayList<>();
      for (int segment = 0; segment < segments; segment++) {
        List<Hit> local = new ArrayList<>();
        for (int doc = 0; doc < 100; doc++) {
          int i = doc * segments + segment;
          float score = i < above ? 1000 - i : i < above + tied ? 7 : 1;
          local.add(new Hit(segment, doc, score));
        }
        inputs.add(local);
        all.addAll(local);
      }
      List<Callable<List<Hit>>> tasks = new ArrayList<>();
      for (List<Hit> input : inputs) {
        tasks.add(() -> {
          Int2FloatMap scores = new Int2FloatOpenHashMap();
          input.forEach(h -> scores.put(h.id(), h.score()));
          List<Hit> admitted = new ArrayList<>();
          for (int id : admission.admit(scores)) {
            admitted.add(input.get(id));
          }
          return admitted;
        });
      }
      List<Hit> passed = new ArrayList<>();
      ExecutorService pool = Executors.newFixedThreadPool(4);
      try {
        for (Future<List<Hit>> future : pool.invokeAll(tasks)) {
          passed.addAll(future.get());
        }
      } finally {
        pool.shutdownNow();
      }
      Comparator<Hit> byScore = Comparator.comparing(Hit::score).reversed();
      List<Hit> winners = passed.stream().sorted(byScore).limit(k).toList();
      List<Hit> expected = all.stream().sorted(byScore).limit(k).toList();
      assertEquals(winners.stream().map(Hit::score).toList(), expected.stream().map(Hit::score).toList());
      assertTrue(winners.containsAll(all.stream().filter(h -> h.score() > 7).toList()));
      assertEquals(winners.stream().distinct().count(), (long) k);
    }
  }

  @Test
  public void testCancelledAdmissionPublishesNoWitness() {
    TextScoreCandidateAdmission admission = new TextScoreCandidateAdmission(1);
    Int2FloatMap scores = new Int2FloatOpenHashMap();
    scores.put(4, 0f);
    try (QueryThreadContext ignored = QueryThreadContext.openForSseTest()) {
      Thread.currentThread().interrupt();
      expectThrows(EarlyTerminationException.class, () -> admission.admit(scores));
      assertEquals(admission.admit(scores), new int[]{4});
      assertEquals(admission.admit(scores).length, 0);
    } finally {
      Thread.interrupted();
    }
  }
}
