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

import it.unimi.dsi.fastutil.floats.FloatHeapPriorityQueue;
import it.unimi.dsi.fastutil.ints.Int2FloatMap;
import it.unimi.dsi.fastutil.ints.Int2FloatMaps;
import it.unimi.dsi.fastutil.ints.IntArrayList;
import org.apache.pinot.spi.query.QueryThreadContext;


/// Shares the best K scores already emitted by the segment operators of one server selection plan.
/// Each heap entry witnesses a distinct occurrence handed to the ordinary selection path. Rejecting a score tied
/// with the minimum of a full heap is safe for a single descending order key with unspecified tie order.
public final class TextScoreCandidateAdmission {
  private final int _limit;
  private final FloatHeapPriorityQueue _scores = new FloatHeapPriorityQueue();

  public TextScoreCandidateAdmission(int limit) {
    _limit = limit;
  }

  /// A full heap witnesses K previously admitted rows. Its threshold can only rise.
  synchronized float minCompetitiveScore() {
    if (_scores.size() < _limit) {
      return 0f;
    }
    float boundary = _scores.firstFloat();
    return Float.isFinite(boundary) && boundary >= 0f && boundary < Float.MAX_VALUE ? Math.nextUp(boundary) : 0f;
  }

  int[] admit(Int2FloatMap candidates) {
    QueryThreadContext.checkTerminationAndSampleUsage("TextScoreCandidateAdmission");
    IntArrayList admitted = new IntArrayList(candidates.size());
    // Score based admission and its witness update are atomic across concurrently returning segments. No Lucene,
    // Parquet, or potentially pausing query-accountant call runs under this lock.
    synchronized (this) {
      for (Int2FloatMap.Entry hit : Int2FloatMaps.fastIterable(candidates)) {
        float score = hit.getFloatValue();
        if (_scores.size() == _limit) {
          if (Float.compare(score, _scores.firstFloat()) <= 0) {
            continue;
          }
          _scores.dequeueFloat();
        }
        _scores.enqueue(score);
        admitted.add(hit.getIntKey());
      }
    }
    return admitted.toIntArray();
  }
}
