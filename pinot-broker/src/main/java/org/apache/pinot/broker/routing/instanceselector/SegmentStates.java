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

import com.google.common.collect.Sets;
import it.unimi.dsi.fastutil.ints.IntArrayList;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Set;
import javax.annotation.concurrent.Immutable;


/// The routing state of a table read by the query threads: the candidate group of every online segment (see
/// [SegmentGroups]), and how each group is routed under the enabled instances (see [GroupRouting]).
///
/// For old segments, the candidates are always online, and a segment without enabled candidate is unavailable. For
/// new segments, the online flag of a candidate tells whether the instance is online, and a segment is never reported
/// as unavailable, because it is valid for a new segment to be offline.
///
/// Published as a whole through one volatile write, and read once per query, so that the group of every segment, the
/// routing of every group and the state derived from them stay consistent with each other. Never modified once
/// published.
@Immutable
public final class SegmentStates {
  /// Group id of a segment that is not tracked, e.g. because the routing components are updated one after another.
  public static final int UNKNOWN_SEGMENT = -1;

  final SegmentGroups _segmentGroups;
  // Routing of each group under the enabled instances
  final GroupRouting[] _routings;
  final boolean[] _enabledBySlot;
  // Whether the instance of each slot can be used by fail-open routing: it is not administratively disabled, even
  // though it can be excluded from the enabled instances by the failure detection
  final boolean[] _failOpenEligibleBySlot;
  private final Set<String> _servingInstances;
  private final TableReplicaHealth _replicaHealth;
  // Whether any group is fail-open eligible, so that the query threads can skip the per-segment check otherwise
  private final boolean _hasFailOpenEligibleSegments;
  // Number of segments with at least one enabled candidate. With the per-slot fields below, a hint to presize the
  // per-query segment lists of each slot.
  final int _numRoutableSegments;
  // Number of segments of the groups the slot is an enabled candidate of
  final int[] _numHostedSegmentsBySlot;
  // Whether the groups the slot is an enabled candidate of all have the same enabled candidates (mirror assignment)
  final boolean[] _mirroredBySlot;
  // Number of segments the slot gets when every group spreads its segments evenly over its enabled candidates
  final int[] _numSpreadSegmentsBySlot;

  /// Creates the segment states with every instance eligible for fail-open routing.
  SegmentStates(SegmentGroups segmentGroups, GroupRouting[] routings, boolean[] enabledBySlot,
      TableReplicaHealth replicaHealth) {
    this(segmentGroups, routings, enabledBySlot, allEligible(enabledBySlot.length), replicaHealth);
  }

  private static boolean[] allEligible(int numSlots) {
    boolean[] failOpenEligibleBySlot = new boolean[numSlots];
    Arrays.fill(failOpenEligibleBySlot, true);
    return failOpenEligibleBySlot;
  }

  SegmentStates(SegmentGroups segmentGroups, GroupRouting[] routings, boolean[] enabledBySlot,
      boolean[] failOpenEligibleBySlot, TableReplicaHealth replicaHealth) {
    _segmentGroups = segmentGroups;
    _routings = routings;
    _enabledBySlot = enabledBySlot;
    _failOpenEligibleBySlot = failOpenEligibleBySlot;
    _replicaHealth = replicaHealth;

    // Every slot is a candidate of a group, so the enabled slots are the union of the enabled candidates
    int numSlots = segmentGroups.getNumSlots();
    Set<String> servingInstances = Sets.newHashSetWithExpectedSize(numSlots);
    for (int slot = 0; slot < numSlots; slot++) {
      if (enabledBySlot[slot]) {
        servingInstances.add(segmentGroups._slotInstances[slot]);
      }
    }
    _servingInstances = servingInstances;

    int numRoutableSegments = 0;
    int[] numHostedSegmentsBySlot = new int[numSlots];
    boolean[] mirroredBySlot = new boolean[numSlots];
    Arrays.fill(mirroredBySlot, true);
    // Enabled slots of the first group each slot is an enabled candidate of
    int[][] firstGroupSlotsBySlot = new int[numSlots][];
    double[] numSpreadSegmentsBySlot = new double[numSlots];
    int numGroups = routings.length;
    boolean hasFailOpenEligibleSegments = false;
    for (int groupId = 0; groupId < numGroups; groupId++) {
      GroupRouting routing = routings[groupId];
      int numCandidates = routing.getNumCandidates();
      if (numCandidates == 0) {
        hasFailOpenEligibleSegments |= isFailOpenEligible(groupId);
      } else {
        int groupSize = segmentGroups._groupSizes[groupId];
        numRoutableSegments += groupSize;
        int[] slots = routing._slots;
        double numSegmentsPerCandidate = (double) groupSize / numCandidates;
        for (int slot : slots) {
          numHostedSegmentsBySlot[slot] += groupSize;
          int[] firstGroupSlots = firstGroupSlotsBySlot[slot];
          if (firstGroupSlots == null) {
            firstGroupSlotsBySlot[slot] = slots;
          } else if (mirroredBySlot[slot] && !Arrays.equals(firstGroupSlots, slots)) {
            mirroredBySlot[slot] = false;
          }
          numSpreadSegmentsBySlot[slot] += numSegmentsPerCandidate;
        }
      }
    }
    _hasFailOpenEligibleSegments = hasFailOpenEligibleSegments;
    _numRoutableSegments = numRoutableSegments;
    _numHostedSegmentsBySlot = numHostedSegmentsBySlot;
    _mirroredBySlot = mirroredBySlot;
    _numSpreadSegmentsBySlot = new int[numSlots];
    for (int slot = 0; slot < numSlots; slot++) {
      _numSpreadSegmentsBySlot[slot] = (int) Math.round(numSpreadSegmentsBySlot[slot]);
    }
  }

  /// Returns the id of the group of the given segment, or [#UNKNOWN_SEGMENT] if the segment is not tracked.
  public int getGroupId(String segment) {
    return _segmentGroups._segmentToGroupId.getInt(segment);
  }

  /// Returns the routing of the given group under the enabled instances.
  public GroupRouting getGroupRouting(int groupId) {
    return _routings[groupId];
  }

  /// Returns whether the segments of the given group are unavailable: old segments without enabled candidate.
  public boolean isUnavailable(int groupId) {
    return _routings[groupId].getNumCandidates() == 0 && !_segmentGroups._groups[groupId]._new;
  }

  /// Returns the slots of the candidates of the given group that fail-open routing can use, in instance order: the
  /// ones whose instance is not administratively disabled, and is among the given unhealthy instances.
  int[] getFailOpenSlots(int groupId, Set<String> unhealthyInstances) {
    int[] slots = _segmentGroups._groups[groupId]._routing._slots;
    IntArrayList failOpenSlots = new IntArrayList(slots.length);
    for (int slot : slots) {
      if (_failOpenEligibleBySlot[slot] && unhealthyInstances.contains(_segmentGroups._slotInstances[slot])) {
        failOpenSlots.add(slot);
      }
    }
    return failOpenSlots.toIntArray();
  }

  /// Returns the routing over the candidates of the given group that fail-open routing can use, in instance order:
  /// the ones whose instance is excluded from the enabled instances without being administratively disabled, and is
  /// among the given unhealthy instances. Unlike [#getFailOpenSlots], this also applies to a group that still has
  /// enabled candidates, whose fail-open candidates are a last resort for a selection that must keep several groups
  /// on the same instances (see [MultiStageReplicaGroupSelector]).
  GroupRouting getFailOpenRouting(int groupId, Set<String> unhealthyInstances) {
    GroupRouting routing = _segmentGroups._groups[groupId]._routing;
    int numCandidates = routing.getNumCandidates();
    List<SegmentInstanceCandidate> failOpenCandidates = null;
    IntArrayList failOpenSlots = null;
    for (int i = 0; i < numCandidates; i++) {
      int slot = routing.getSlot(i);
      if (!_enabledBySlot[slot] && _failOpenEligibleBySlot[slot]
          && unhealthyInstances.contains(_segmentGroups._slotInstances[slot])) {
        if (failOpenCandidates == null) {
          failOpenCandidates = new ArrayList<>(numCandidates);
          failOpenSlots = new IntArrayList(numCandidates);
        }
        failOpenCandidates.add(routing.getCandidates().get(i));
        failOpenSlots.add(slot);
      }
    }
    return failOpenCandidates != null ? new GroupRouting(failOpenCandidates, failOpenSlots.toIntArray())
        : GroupRouting.EMPTY;
  }

  /// Returns whether the given segment is a new segment that an enabled instance might not have loaded yet: it is not
  /// online on all of its enabled candidates, or it is not tracked yet, which a segment only is while it is being
  /// added, because the routing components learn about it one after another.
  ///
  /// A tracked segment is new only until the given expiration time has passed since its creation, as of the given
  /// current time. The states are rebuilt only when the assignment changes, so on their own they keep a segment new
  /// for as long as the assignment stays the same.
  public boolean isNewAndNotFullyOnline(String segment, long currentTimeMs, long newSegmentExpirationMillis) {
    int groupId = getGroupId(segment);
    if (groupId == UNKNOWN_SEGMENT) {
      return true;
    }
    GroupRouting routing = _routings[groupId];
    boolean newAndNotFullyOnline =
        routing.getNumCandidates() > 0 ? !routing._allOnline : _segmentGroups._groups[groupId]._new;
    if (!newAndNotFullyOnline) {
      return false;
    }
    long creationTimeMs = _segmentGroups._newSegmentCreationTimeMap.getLong(segment);
    return InstanceSelector.isNewSegment(creationTimeMs, currentTimeMs, newSegmentExpirationMillis);
  }

  int getNumSlots() {
    return _enabledBySlot.length;
  }

  /// Returns the slot of the given instance, or [SegmentGroups#NO_SLOT] if it is not a candidate of any group.
  int getSlot(String instance) {
    return _segmentGroups._instanceToSlot.getInt(instance);
  }

  /// Returns the enabled instances serving the table.
  public Set<String> getServingInstances() {
    return _servingInstances;
  }

  /// Returns how well the segments are replicated across the enabled instances.
  public TableReplicaHealth getReplicaHealth() {
    return _replicaHealth;
  }

  /// Returns whether the segments of the given group are fail-open eligible: unavailable, but with a candidate that is
  /// excluded without being administratively disabled, as opposed to old segments without any such candidate.
  boolean isFailOpenEligible(int groupId) {
    return isUnavailable(groupId) && hasFailOpenEligibleCandidate(_segmentGroups._groups[groupId],
        _failOpenEligibleBySlot);
  }

  /// Returns whether the given group has a candidate whose instance is not administratively disabled.
  static boolean hasFailOpenEligibleCandidate(CandidateGroup group, boolean[] failOpenEligibleBySlot) {
    for (int slot : group._routing._slots) {
      if (failOpenEligibleBySlot[slot]) {
        return true;
      }
    }
    return false;
  }

  /// Returns whether any segment is fail-open eligible (see [#isFailOpenEligible]).
  boolean hasFailOpenEligibleSegments() {
    return _hasFailOpenEligibleSegments;
  }
}
