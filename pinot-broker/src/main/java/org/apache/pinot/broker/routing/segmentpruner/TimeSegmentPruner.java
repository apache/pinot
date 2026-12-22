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
package org.apache.pinot.broker.routing.segmentpruner;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import javax.annotation.Nullable;
import org.apache.commons.lang3.StringUtils;
import org.apache.helix.model.ExternalView;
import org.apache.helix.model.IdealState;
import org.apache.helix.zookeeper.datamodel.ZNRecord;
import org.apache.pinot.broker.routing.segmentpruner.interval.Interval;
import org.apache.pinot.broker.routing.segmentpruner.interval.IntervalTree;
import org.apache.pinot.common.request.BrokerRequest;
import org.apache.pinot.common.request.Expression;
import org.apache.pinot.common.request.Function;
import org.apache.pinot.common.request.Identifier;
import org.apache.pinot.common.request.Literal;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.data.DateTimeFieldSpec;
import org.apache.pinot.spi.data.DateTimeFormatSpec;
import org.apache.pinot.spi.data.FieldSpec.DataType;
import org.apache.pinot.spi.utils.CommonConstants;
import org.apache.pinot.spi.utils.CommonConstants.Query.Range;
import org.apache.pinot.sql.FilterKind;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;


/// The `TimeSegmentPruner` prunes segments based on their time column start & end time metadata stored in ZK.
/// The pruner
/// supports queries with filter (or nested filter) of EQUALITY and RANGE predicates.
///
/// The pruner compares the times that values and literals name, while the server compares the column's stored values.
/// A range predicate prunes only when the values sort as the times they name (see [#valuesSortAsTimes]), and an
/// exclusive bound or a NOT moves by a millisecond only when no two values share one (see [#isExactInMillis]). A
/// literal must also be written as the format writes its time (see [#isWrittenAsFormatted]).
///
/// A segment whose custom map holds [CommonConstants.Segment#PRUNING_START_TIME_MS] is also kept for times from that
/// value, when it is earlier than the segment's start time, and one that holds
/// [CommonConstants.Segment#PRUNING_END_TIME_MS] for times up to that value, when it is later than the end time. The
/// start and end times can then describe the segment's data while the segment still serves a placeholder outside them.
public class TimeSegmentPruner implements SegmentPruner {
  private static final Logger LOGGER = LoggerFactory.getLogger(TimeSegmentPruner.class);
  /// Not 0: a value can name a time before 1970, such as a `1900-01-01` placeholder, which `< '1950-01-01'` matches.
  private static final long MIN_START_TIME = Long.MIN_VALUE;
  private static final long MAX_END_TIME = Long.MAX_VALUE;
  private static final Interval DEFAULT_INTERVAL = new Interval(MIN_START_TIME, MAX_END_TIME);
  /// The rank of the hour in a simple date format pattern (see [#fieldRank]).
  private static final int HOUR_RANK = 3;

  private final String _tableNameWithType;
  private final String _timeColumn;
  private final DateTimeFormatSpec _timeFormatSpec;
  /// Whether the server's order of the column's values is the order of the times they name, so the range of values a
  /// range predicate matches covers the same times. Range predicates are not pruned otherwise.
  private final boolean _valuesSortAsTimes;
  /// Whether each value names a whole millisecond and no two values name the same one, so a value above (or below) a
  /// literal is at least a millisecond above (or below) it. An exclusive bound and a NOT can only use the millisecond
  /// interval then.
  private final boolean _exactInMillis;

  /// Rebuilt under the lock on this pruner and read by [#prune(BrokerRequest, Set)] without locking. Each tree is
  /// immutable, so a query always sees a complete tree.
  private volatile IntervalTree<String> _intervalTree;
  /// Guarded by the lock on this pruner, except in [#init], which runs before the pruner is used.
  private final Map<String, Interval> _intervalMap = new HashMap<>();
  /// True while [#_intervalTree] may lag [#_intervalMap]: set before the map is updated and cleared once the tree
  /// matches it again. If an update throws part way (e.g. with an OutOfMemoryError), the next update rebuilds the tree
  /// even when it changes nothing, instead of skipping the rebuild and leaving segments missing from the tree. Guarded
  /// by the lock on this pruner.
  private boolean _intervalTreeStale;

  public TimeSegmentPruner(TableConfig tableConfig, DateTimeFieldSpec timeFieldSpec) {
    _tableNameWithType = tableConfig.getTableName();
    _timeColumn = timeFieldSpec.getName();
    _timeFormatSpec = timeFieldSpec.getFormatSpec();
    _valuesSortAsTimes = valuesSortAsTimes(timeFieldSpec);
    _exactInMillis = isExactInMillis(timeFieldSpec);
  }

  /// Whether the column's values sort as the times they name. An epoch or timestamp number does, but not its text:
  /// `"999"` sorts after `"1000"`. Text in a simple date format does when [#patternSortsAsTime] holds for its pattern;
  /// with a clock time it also needs a fixed time zone, since text repeats when daylight saving time ends.
  @VisibleForTesting
  static boolean valuesSortAsTimes(DateTimeFieldSpec timeFieldSpec) {
    DateTimeFormatSpec formatSpec = timeFieldSpec.getFormatSpec();
    switch (formatSpec.getTimeFormat()) {
      case EPOCH:
      case TIMESTAMP:
        return timeFieldSpec.getDataType().getStoredType().isNumeric();
      case SIMPLE_DATE_FORMAT:
        int finestField = finestFieldSortingAsTime(formatSpec.getSDFPattern());
        return finestField >= 0 && (finestField < HOUR_RANK || formatSpec.getDateTimezone().isFixed());
      default:
        return false;
    }
  }

  /// Whether text in the simple date format `pattern` sorts as the times it names: each field is a number of fixed
  /// width, and each is finer than the one before it. That holds for `yyyy-MM-dd` and `yyyyMMddHH`, but not for
  /// `dd-MM-yyyy`, a month or weekday name, a two-digit year, a 12-hour clock or a zone.
  @VisibleForTesting
  static boolean patternSortsAsTime(String pattern) {
    return finestFieldSortingAsTime(pattern) >= 0;
  }

  /// The rank of the finest field in `pattern` (see [#fieldRank]), or -1 if its text does not sort as the times it
  /// names.
  private static int finestFieldSortingAsTime(String pattern) {
    int previousRank = -1;
    int length = pattern.length();
    int i = 0;
    while (i < length) {
      char c = pattern.charAt(i);
      if (c == '\'') {
        // Quoted literal text, in which '' is a quote
        int end = i + 1;
        while (end < length && pattern.charAt(end) != '\'') {
          end++;
        }
        if (end == length) {
          return -1;
        }
        i = end + 1;
        continue;
      }
      if (!(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z')) {
        i++;
        continue;
      }
      int start = i;
      while (i < length && pattern.charAt(i) == c) {
        i++;
      }
      int rank = fieldRank(c, i - start);
      if (rank <= previousRank) {
        return -1;
      }
      previousRank = rank;
    }
    return previousRank;
  }

  /// The significance of a pattern field that prints as a number of fixed width, from the year (0) down to the
  /// fraction of a second (6), or -1 for any other field.
  private static int fieldRank(char letter, int width) {
    switch (letter) {
      case 'y':
      case 'Y':
        return width >= 4 ? 0 : -1;
      case 'M':
        return width == 2 ? 1 : -1;
      case 'd':
        return width == 2 ? 2 : -1;
      case 'D':
        return width == 3 ? 2 : -1;
      case 'H':
        return width == 2 ? HOUR_RANK : -1;
      case 'm':
        return width == 2 ? 4 : -1;
      case 's':
        return width == 2 ? 5 : -1;
      case 'S':
        return 6;
      default:
        return -1;
    }
  }

  /// Whether the column's values name whole milliseconds, one value to a millisecond at most. An epoch in microseconds
  /// or nanoseconds does not: many values share a millisecond, and converting one truncates it. Neither does an epoch
  /// that is not stored as a whole number, nor text with more than three fraction digits. Text that does not sort as
  /// its times may name one time in two ways, as with a zone.
  @VisibleForTesting
  static boolean isExactInMillis(DateTimeFieldSpec timeFieldSpec) {
    DateTimeFormatSpec formatSpec = timeFieldSpec.getFormatSpec();
    DataType storedType = timeFieldSpec.getDataType().getStoredType();
    boolean wholeNumber = storedType == DataType.INT || storedType == DataType.LONG;
    switch (formatSpec.getTimeFormat()) {
      case EPOCH:
        long stepNanos = formatSpec.getColumnUnit().toNanos(formatSpec.getColumnSize());
        return wholeNumber && stepNanos % TimeUnit.MILLISECONDS.toNanos(1) == 0;
      case TIMESTAMP:
        return wholeNumber;
      case SIMPLE_DATE_FORMAT:
        // The fraction is one run of 'S' in a pattern that sorts as its times
        return valuesSortAsTimes(timeFieldSpec) && !formatSpec.getSDFPattern().contains("SSSS");
      default:
        return false;
    }
  }

  /// Whether `text` is what the simple date format writes for `timeMs`, the time it parses to. `2026-3-1` parses as
  /// `yyyy-MM-dd` but sorts after `2026-12-01`, so the values it bounds are not the ones its time bounds. The format
  /// writes digits past the millisecond as zeros, so text that differs only in digits passes: it has the format's
  /// width in every field, and sorts as its time does.
  private boolean isWrittenAsFormatted(String text, long timeMs) {
    String formatted = _timeFormatSpec.fromMillisToFormat(timeMs);
    int length = text.length();
    if (length != formatted.length()) {
      return false;
    }
    for (int i = 0; i < length; i++) {
      char c = text.charAt(i);
      if (c != formatted.charAt(i) && !(isDigit(c) && isDigit(formatted.charAt(i)))) {
        return false;
      }
    }
    return true;
  }

  private static boolean isDigit(char c) {
    return c >= '0' && c <= '9';
  }

  @Override
  public void init(IdealState idealState, ExternalView externalView, List<String> onlineSegments,
      List<ZNRecord> znRecords) {
    // Bulk load time info for all online segments
    for (int idx = 0; idx < onlineSegments.size(); idx++) {
      String segment = onlineSegments.get(idx);
      Interval interval = extractIntervalFromSegmentZKMetaZNRecord(segment, znRecords.get(idx));
      _intervalMap.put(segment, interval);
    }
    _intervalTree = new IntervalTree<>(_intervalMap);
  }

  private Interval extractIntervalFromSegmentZKMetaZNRecord(String segment, @Nullable ZNRecord znRecord) {
    // Segments without metadata or with invalid time interval will be set with [min_start, max_end] and will not be
    // pruned
    if (znRecord == null) {
      LOGGER.warn("Failed to find segment ZK metadata for segment: {}, table: {}", segment, _tableNameWithType);
      return DEFAULT_INTERVAL;
    }

    // Validate time interval
    long startTime = znRecord.getLongField(CommonConstants.Segment.START_TIME, -1);
    long endTime = znRecord.getLongField(CommonConstants.Segment.END_TIME, -1);
    if (startTime < 0 || endTime < 0 || startTime > endTime) {
      // Consuming and committing segments don't have time interval
      return DEFAULT_INTERVAL;
    }

    TimeUnit timeUnit = znRecord.getEnumField(CommonConstants.Segment.TIME_UNIT, TimeUnit.class, TimeUnit.DAYS);
    long startTimeMs = timeUnit.toMillis(startTime);
    long endTimeMs = timeUnit.toMillis(endTime);
    // A segment may serve times outside its start and end times, such as a placeholder for a null time
    Map<String, String> customMap = znRecord.getMapField(CommonConstants.Segment.CUSTOM_MAP);
    if (customMap != null) {
      String pruningStartTime = customMap.get(CommonConstants.Segment.PRUNING_START_TIME_MS);
      String pruningEndTime = customMap.get(CommonConstants.Segment.PRUNING_END_TIME_MS);
      try {
        if (pruningStartTime != null) {
          startTimeMs = Math.min(startTimeMs, Long.parseLong(pruningStartTime));
        }
        if (pruningEndTime != null) {
          endTimeMs = Math.max(endTimeMs, Long.parseLong(pruningEndTime));
        }
      } catch (NumberFormatException e) {
        LOGGER.warn("Invalid pruning start time: {} or end time: {} for segment: {}, table: {}", pruningStartTime,
            pruningEndTime, segment, _tableNameWithType);
        return DEFAULT_INTERVAL;
      }
    }
    return new Interval(startTimeMs, endTimeMs);
  }

  @Override
  public synchronized void onAssignmentChange(IdealState idealState, ExternalView externalView,
      Set<String> onlineSegments, List<String> pulledSegments, List<ZNRecord> znRecords) {
    // NOTE: We don't update all the segment ZK metadata for every external view change, but only the new added/removed
    //       ones. The refreshed segment ZK metadata change won't be picked up.
    boolean treeWasStale = _intervalTreeStale;
    _intervalTreeStale = true;
    int numSegmentsBefore = _intervalMap.size();
    for (int idx = 0; idx < pulledSegments.size(); idx++) {
      String segment = pulledSegments.get(idx);
      ZNRecord zNrecord = znRecords.get(idx);
      _intervalMap.computeIfAbsent(segment, k -> extractIntervalFromSegmentZKMetaZNRecord(k, zNrecord));
    }
    // Only insertions can change the size because computeIfAbsent never replaces an existing interval. An external
    // view change that adds and removes no segment (e.g. a replica changing state) leaves the tree correct as is.
    boolean segmentsChanged = _intervalMap.size() != numSegmentsBefore;
    segmentsChanged |= _intervalMap.keySet().retainAll(onlineSegments);
    if (segmentsChanged || treeWasStale) {
      _intervalTree = new IntervalTree<>(_intervalMap);
    }
    _intervalTreeStale = false;
  }

  @Override
  public synchronized void refreshSegment(String segment, @Nullable ZNRecord znRecord) {
    Interval interval = extractIntervalFromSegmentZKMetaZNRecord(segment, znRecord);
    boolean treeWasStale = _intervalTreeStale;
    _intervalTreeStale = true;
    Interval previousInterval = _intervalMap.put(segment, interval);
    // A segment is commonly refreshed onto the time interval it already has (e.g. an OFFLINE segment replaced with a
    // new build of the same time range), which leaves the tree correct as is
    if (treeWasStale || !interval.equals(previousInterval)) {
      _intervalTree = new IntervalTree<>(_intervalMap);
    }
    _intervalTreeStale = false;
  }

  @VisibleForTesting
  IntervalTree<String> getIntervalTree() {
    return _intervalTree;
  }

  /// NOTE: Pruning is done by searching \_intervalTree based on request time interval and check if the results
  ///       are in the input segments. By doing so we will have run time O(M \* logN) (N: # of all online segments,
  ///       M: # of qualified intersected segments).
  @Override
  public Set<String> prune(BrokerRequest brokerRequest, Set<String> segments) {
    IntervalTree<String> intervalTree = _intervalTree;
    Expression filterExpression = brokerRequest.getPinotQuery().getFilterExpression();
    if (filterExpression == null) {
      return segments;
    }

    List<Interval> intervals = getFilterTimeIntervals(filterExpression, false);
    if (intervals == null) {
      // Cannot prune based on time for input request
      return segments;
    }
    if (intervals.isEmpty()) {
      // Invalid query time interval
      return Set.of();
    }

    Set<String> selectedSegments = new HashSet<>();
    for (Interval interval : intervals) {
      for (String segment : intervalTree.searchAll(interval)) {
        if (segments.contains(segment)) {
          selectedSegments.add(segment);
        }
      }
    }
    return selectedSegments;
  }

  /// @return Null if no time condition or cannot filter base on the condition (e.g. 'SELECT \* from myTable where time
  ///         < 50 OR firstName = Jason')
  ///         Empty list if time condition is specified but invalid (e.g. 'SELECT * from myTable where time < 50 AND
  ///         time > 100')
  ///         Sorted time intervals without overlapping if time condition is valid
  ///
  /// An AND may ignore a child it cannot place, such as `MOD(time, 2) = 1`, since its other children's intervals still
  /// hold every time it matches. Their complement does not hold every time a NOT of it matches, so with `exact`, set
  /// below a NOT, such an AND returns null.
  ///
  /// TODO: 1. Merge adjacent intervals
  ///       2. Set interval boundary using time granularity instead of millis
  @Nullable
  private List<Interval> getFilterTimeIntervals(Expression filterExpression, boolean exact) {
    Function function = filterExpression.getFunctionCall();
    FilterKind filterKind = FilterKind.valueOf(function.getOperator());
    List<Expression> operands = function.getOperands();
    switch (filterKind) {
      case AND:
        List<List<Interval>> andIntervals = new ArrayList<>();
        boolean ignoredChild = false;
        for (Expression child : operands) {
          List<Interval> childIntervals = getFilterTimeIntervals(child, exact);
          if (childIntervals != null) {
            if (childIntervals.isEmpty()) {
              return List.of();
            }
            andIntervals.add(childIntervals);
          } else {
            ignoredChild = true;
          }
        }
        if (andIntervals.isEmpty() || exact && ignoredChild) {
          return null;
        }
        return getIntersectionSortedIntervals(andIntervals);
      case OR:
        List<List<Interval>> orIntervals = new ArrayList<>();
        for (Expression child : operands) {
          List<Interval> childIntervals = getFilterTimeIntervals(child, exact);
          if (childIntervals == null) {
            return null;
          } else {
            orIntervals.add(childIntervals);
          }
        }
        return getUnionSortedIntervals(orIntervals);
      case NOT:
        assert operands.size() == 1;
        if (!_exactInMillis) {
          // The child's millisecond intervals hold every value it matches, and values it does not match too, so their
          // complement may leave out values the NOT matches
          return null;
        }
        List<Interval> childIntervals = getFilterTimeIntervals(operands.get(0), true);
        if (childIntervals == null) {
          return null;
        } else {
          return getComplementSortedIntervals(childIntervals);
        }
      case EQUALS:
        if (isTimeColumn(operands.get(0))) {
          Long timestamp = toMillisSinceEpoch(operands.get(1));
          return timestamp != null ? List.of(new Interval(timestamp, timestamp)) : null;
        }
        return null;
      case IN:
        if (isTimeColumn(operands.get(0))) {
          int numOperands = operands.size();
          List<Interval> intervals = new ArrayList<>(numOperands - 1);
          for (int i = 1; i < numOperands; i++) {
            Long timestamp = toMillisSinceEpoch(operands.get(i));
            if (timestamp == null) {
              return null;
            }
            intervals.add(new Interval(timestamp, timestamp));
          }
          // The query lists the values in any order, and the callers need sorted intervals
          Collections.sort(intervals);
          return intervals;
        }
        return null;
      case GREATER_THAN:
        if (isTimeRange(operands.get(0))) {
          Long lower = toMillisSinceEpoch(operands.get(1));
          return lower != null ? getInterval(lower + exclusiveStep(), MAX_END_TIME) : null;
        }
        return null;
      case GREATER_THAN_OR_EQUAL:
        if (isTimeRange(operands.get(0))) {
          Long lower = toMillisSinceEpoch(operands.get(1));
          return lower != null ? getInterval(lower, MAX_END_TIME) : null;
        }
        return null;
      case LESS_THAN:
        if (isTimeRange(operands.get(0))) {
          Long upper = toMillisSinceEpoch(operands.get(1));
          return upper != null ? getInterval(MIN_START_TIME, upper - exclusiveStep()) : null;
        }
        return null;
      case LESS_THAN_OR_EQUAL:
        if (isTimeRange(operands.get(0))) {
          Long upper = toMillisSinceEpoch(operands.get(1));
          return upper != null ? getInterval(MIN_START_TIME, upper) : null;
        }
        return null;
      case BETWEEN:
        if (isTimeRange(operands.get(0))) {
          Long lower = toMillisSinceEpoch(operands.get(1));
          Long upper = toMillisSinceEpoch(operands.get(2));
          return lower != null && upper != null ? getInterval(lower, upper) : null;
        }
        return null;
      case RANGE:
        if (isTimeRange(operands.get(0))) {
          return parseInterval(operands.get(1).getLiteral().getStringValue());
        }
        return null;
      default:
        return null;
    }
  }

  private List<Interval> getIntersectionSortedIntervals(List<List<Interval>> intervals) {
    // Requires input intervals are sorted, the return intervals will be sorted
    return getIntersectionSortedIntervals(intervals, 0, intervals.size());
  }

  private List<Interval> getIntersectionSortedIntervals(List<List<Interval>> intervals, int start, int end) {
    if (start + 1 == end) {
      return intervals.get(start);
    }

    int mid = start + (end - start) / 2;
    List<Interval> interval1 = getIntersectionSortedIntervals(intervals, start, mid);
    List<Interval> interval2 = getIntersectionSortedIntervals(intervals, mid, end);
    return getIntersectionTwoSortedIntervals(interval1, interval2);
  }

  /// Intersect two list of non-overlapping sorted intervals.
  /// E.g. {\[1, 3\], \[4, 6\], \[7, 8\], \[10, 10\]} and {\[2, 5\], \[7, 9\]} are merged as {\[2, 3\], \[4, 5\], \[7,
  /// 8\]}
  private List<Interval> getIntersectionTwoSortedIntervals(List<Interval> intervals1, List<Interval> intervals2) {
    List<Interval> res = new ArrayList<>();
    int size1 = intervals1.size();
    int size2 = intervals2.size();
    int i = 0;
    int j = 0;
    while (i < size1 && j < size2) {
      Interval interval1 = intervals1.get(i);
      Interval interval2 = intervals2.get(j);
      if (interval1.intersects(interval2)) {
        res.add(Interval.getIntersection(interval1, interval2));
      }
      if (interval1._max <= interval2._max) {
        i++;
      } else {
        j++;
      }
    }
    return res;
  }

  private List<Interval> getUnionSortedIntervals(List<List<Interval>> intervals) {
    // Requires input intervals are sorted, the return intervals will be sorted
    return getUnionSortedIntervals(intervals, 0, intervals.size());
  }

  private List<Interval> getUnionSortedIntervals(List<List<Interval>> intervals, int start, int end) {
    if (start + 1 == end) {
      return intervals.get(start);
    }

    int mid = start + (end - start) / 2;
    List<Interval> intervals1 = getUnionSortedIntervals(intervals, start, mid);
    List<Interval> intervals2 = getUnionSortedIntervals(intervals, mid, end);
    return getUnionTwoSortedIntervals(intervals1, intervals2);
  }

  /// Union two list of non-overlapping sorted intervals.
  /// E.g. {\[1, 2\], \[5, 7\], \[9, 10\]} and {\[2, 3\], \[4, 8\]} are merged as {\[1, 3\], \[4, 8\], \[9, 10\]}
  private List<Interval> getUnionTwoSortedIntervals(List<Interval> intervals1, List<Interval> intervals2) {
    List<Interval> res = new ArrayList<>();
    int size1 = intervals1.size();
    int size2 = intervals2.size();
    int i = 0;
    int j = 0;
    while (i < size1 || j < size2) {
      // Get the `smaller` interval
      Interval interval = null;
      if (j == size2 || i < size1 && intervals1.get(i).compareTo(intervals2.get(j)) <= 0) {
        interval = intervals1.get(i++);
      } else {
        interval = intervals2.get(j++);
      }
      // If not overlapping with current result, add as a new interval
      int resSize = res.size();
      if (res.isEmpty() || !interval.intersects(res.get(resSize - 1))) {
        res.add(interval);
      } else {
        // If overlaps with the result, union with current result
        res.set(resSize - 1, Interval.getUnion(interval, res.get(resSize - 1)));
      }
    }
    return res;
  }

  /// Returns the complement (non-overlapping sorted intervals) of the given non-overlapping sorted intervals.
  private List<Interval> getComplementSortedIntervals(List<Interval> intervals) {
    List<Interval> res = new ArrayList<>();
    long startTime = MIN_START_TIME;
    for (Interval interval : intervals) {
      if (interval._min > startTime) {
        res.add(new Interval(startTime, interval._min - 1));
      }
      if (interval._max == MAX_END_TIME) {
        return res;
      }
      startTime = interval._max + 1;
    }
    res.add(new Interval(startTime, MAX_END_TIME));
    return res;
  }

  private boolean isTimeColumn(Expression expression) {
    Identifier identifier = expression.getIdentifier();
    return identifier != null && identifier.getName().equals(_timeColumn);
  }

  /// Whether `expression` is the time column and a range predicate on it can be pruned.
  private boolean isTimeRange(Expression expression) {
    return _valuesSortAsTimes && isTimeColumn(expression);
  }

  /// How far an exclusive bound moves the interval past the literal's millisecond. A value of a format that is not
  /// exact in milliseconds may share the literal's millisecond, so the bound keeps that millisecond.
  private long exclusiveStep() {
    return _exactInMillis ? 1 : 0;
  }

  /// The time a literal names, or null if it cannot be placed among the column's values (see
  /// [#toMillisSinceEpoch(String)]).
  @Nullable
  private Long toMillisSinceEpoch(Expression expression) {
    Literal literal = expression.getLiteral();
    Preconditions.checkArgument(literal != null, "Literal is required for time column filter, got: %s", expression);
    String value;
    Literal._Fields type = literal.getSetField();
    switch (type) {
      case INT_VALUE:
        value = Integer.toString(literal.getIntValue());
        break;
      case LONG_VALUE:
        value = Long.toString(literal.getLongValue());
        break;
      case STRING_VALUE:
        value = literal.getStringValue();
        break;
      default:
        throw new IllegalStateException("Unsupported literal type: " + type + " as time column filter");
    }
    return toMillisSinceEpoch(value);
  }

  /// The time `text` names, or null if it cannot be placed among the column's values: they sort as their times, and
  /// the format would write this one differently, so it sorts apart from the time it names.
  @Nullable
  private Long toMillisSinceEpoch(String text) {
    long timeMs = _timeFormatSpec.fromFormatToMillis(text);
    boolean placed = !_valuesSortAsTimes
        || _timeFormatSpec.getTimeFormat() != DateTimeFieldSpec.TimeFormat.SIMPLE_DATE_FORMAT
        || isWrittenAsFormatted(text, timeMs);
    return placed ? timeMs : null;
  }

  /// Parse interval to millisecond as \[min, max\] with both sides included, or null if a bound cannot be placed.
  /// E.g. '(\* 16311\]' is parsed as \[MIN_START_TIME, 16311\], '(1455 16311)' is parsed as \[1456, 16310\] when
  /// values are exact in milliseconds (see [#exclusiveStep])
  @Nullable
  private List<Interval> parseInterval(String rangeString) {
    long startTime = MIN_START_TIME;
    long endTime = MAX_END_TIME;
    int length = rangeString.length();
    boolean startExclusive = rangeString.charAt(0) == Range.LOWER_EXCLUSIVE;
    boolean endExclusive = rangeString.charAt(length - 1) == Range.UPPER_EXCLUSIVE;
    String interval = rangeString.substring(1, length - 1);
    String[] split = StringUtils.split(interval, Range.DELIMITER);
    if (!split[0].equals(Range.UNBOUNDED)) {
      Long lower = toMillisSinceEpoch(split[0]);
      if (lower == null) {
        return null;
      }
      startTime = startExclusive ? lower + exclusiveStep() : lower;
    }
    if (!split[1].equals(Range.UNBOUNDED)) {
      Long upper = toMillisSinceEpoch(split[1]);
      if (upper == null) {
        return null;
      }
      endTime = endExclusive ? upper - exclusiveStep() : upper;
    }
    return getInterval(startTime, endTime);
  }

  private static List<Interval> getInterval(long inclusiveStart, long inclusiveEnd) {
    return inclusiveStart <= inclusiveEnd ? List.of(new Interval(inclusiveStart, inclusiveEnd)) : List.of();
  }
}
