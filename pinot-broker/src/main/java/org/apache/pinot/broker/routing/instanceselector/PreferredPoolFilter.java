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
package org.apache.pinot.broker.routing.instanceselector;

import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import javax.annotation.Nullable;
import org.apache.pinot.broker.routing.adaptiveserverselector.ServerSelectionContext;


/// Narrows the candidates of each segment to the ones in the query's ordered preferred pools (the
/// `orderedPreferredPools` query option), for the selections that do not use adaptive server selection. The adaptive
/// selection applies the preference itself, see
/// [PriorityPoolInstanceSelector][org.apache.pinot.broker.routing.adaptiveserverselector.PriorityPoolInstanceSelector].
///
/// For a candidate group, the considered candidates are the ones in the first preferred pool, in order, that has a
/// candidate in the group. When no preferred pool has one, all the candidates are considered: the fallback is per group
/// of segments, so the preference never makes a segment unavailable. A selection keeps its own rule and only applies it
/// to the considered candidates, through [#select(GroupRouting, int)].
///
/// All the segments of a group share the same candidates, so they get the same considered candidates. In particular,
/// strict replica-group routing still selects the same instance for all the segments of a partition.
///
/// Not thread safe. One instance per query.
final class PreferredPoolFilter {
  // Marks a group where no candidate is in a preferred pool, so all the candidates are considered
  private static final int[] ALL_CANDIDATES = new int[0];

  private final int[] _preferredPools;
  // Considered candidate indexes per routing; the routings of a query are few as they are shared by the groups
  private final Map<GroupRouting, int[]> _candidateIndexesByRouting = new IdentityHashMap<>();
  // Last looked up routing, as consecutive segments often belong to the same group
  private GroupRouting _lastRouting;
  private int[] _lastCandidateIndexes;

  private PreferredPoolFilter(List<Integer> orderedPreferredPools) {
    int numPools = orderedPreferredPools.size();
    _preferredPools = new int[numPools];
    for (int i = 0; i < numPools; i++) {
      _preferredPools[i] = orderedPreferredPools.get(i);
    }
  }

  /// Returns the filter for the ordered preferred pools of the given query, or `null` when the query has none.
  @Nullable
  static PreferredPoolFilter forQuery(ServerSelectionContext ctx) {
    List<Integer> orderedPreferredPools = ctx.getOrderedPreferredPools();
    return orderedPreferredPools.isEmpty() ? null : new PreferredPoolFilter(orderedPreferredPools);
  }

  /// Returns the number of considered candidates of the given routing, which must have candidates.
  int getNumCandidates(GroupRouting routing) {
    int[] candidateIndexes = getCandidateIndexes(routing);
    return candidateIndexes == ALL_CANDIDATES ? routing.getNumCandidates() : candidateIndexes.length;
  }

  /// Returns the index, in the given routing, of the considered candidate at index `floorMod(index, n)`, where `n` is
  /// the number of considered candidates. The routing must have candidates.
  int select(GroupRouting routing, int index) {
    int[] candidateIndexes = getCandidateIndexes(routing);
    if (candidateIndexes == ALL_CANDIDATES) {
      return Math.floorMod(index, routing.getNumCandidates());
    }
    return candidateIndexes[Math.floorMod(index, candidateIndexes.length)];
  }

  private int[] getCandidateIndexes(GroupRouting routing) {
    if (routing != _lastRouting) {
      _lastCandidateIndexes = _candidateIndexesByRouting.computeIfAbsent(routing, this::computeCandidateIndexes);
      _lastRouting = routing;
    }
    return _lastCandidateIndexes;
  }

  private int[] computeCandidateIndexes(GroupRouting routing) {
    List<SegmentInstanceCandidate> candidates = routing.getCandidates();
    int numCandidates = candidates.size();
    for (int pool : _preferredPools) {
      int numInPool = 0;
      for (int i = 0; i < numCandidates; i++) {
        if (candidates.get(i).getPool() == pool) {
          numInPool++;
        }
      }
      if (numInPool > 0) {
        int[] candidateIndexes = new int[numInPool];
        int index = 0;
        for (int i = 0; i < numCandidates; i++) {
          if (candidates.get(i).getPool() == pool) {
            candidateIndexes[index++] = i;
          }
        }
        return candidateIndexes;
      }
    }
    return ALL_CANDIDATES;
  }
}
