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
package org.apache.pinot.core.query.pruner;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ExecutorService;
import javax.annotation.Nullable;
import org.apache.pinot.common.request.context.ExpressionContext;
import org.apache.pinot.common.request.context.FilterContext;
import org.apache.pinot.common.request.context.predicate.EqPredicate;
import org.apache.pinot.common.request.context.predicate.InPredicate;
import org.apache.pinot.common.request.context.predicate.Predicate;
import org.apache.pinot.common.request.context.predicate.RangePredicate;
import org.apache.pinot.common.utils.config.QueryOptionsUtils;
import org.apache.pinot.core.query.request.context.QueryContext;
import org.apache.pinot.core.util.QueryMultiThreadingUtils;
import org.apache.pinot.segment.local.segment.index.readers.bloom.GuavaBloomFilterReaderUtils;
import org.apache.pinot.segment.spi.FetchContext;
import org.apache.pinot.segment.spi.IndexSegment;
import org.apache.pinot.segment.spi.datasource.DataSource;
import org.apache.pinot.segment.spi.index.reader.BloomFilterReader;
import org.apache.pinot.spi.data.FieldSpec.DataType;
import org.apache.pinot.spi.env.PinotConfiguration;
import org.apache.pinot.spi.exception.BadQueryRequestException;
import org.apache.pinot.spi.exception.QueryCancelledException;
import org.apache.pinot.spi.exception.QueryException;
import org.apache.pinot.spi.utils.CommonConstants.Server;


/// The `ValueBasedSegmentPruner` prunes segments based on values inside the filter and segment metadata and data.
@SuppressWarnings({"rawtypes", "unchecked"})
abstract public class ValueBasedSegmentPruner implements SegmentPruner {
  public static final String IN_PREDICATE_THRESHOLD = "inpredicate.threshold";
  private static final int TARGET_NUM_SEGMENTS_PER_THREAD = 10;
  protected int _inPredicateThreshold;

  @Override
  public void init(PinotConfiguration config) {
    _inPredicateThreshold =
        config.getProperty(IN_PREDICATE_THRESHOLD, Server.DEFAULT_VALUE_PRUNER_IN_PREDICATE_THRESHOLD);
  }

  @Override
  public boolean isApplicableTo(QueryContext query) {
    if (query.getFilter() == null) {
      return false;
    }
    return isApplicableToFilter(query.getFilter(), query.getQueryOptions());
  }

  /// 1. NOT is not applicable for segment pruning;
  /// 2. For OR, if one of the child filter is not applicable for pruning, the parent filter is not applicable;
  /// 3. For AND, if one of the child filter is applicable for pruning, the parent filter is applicable, but it
  ///    doesn't mean this child filter can prune the segment.
  /// 4. The specific pruners decide their own applicable predicate types.
  private boolean isApplicableToFilter(FilterContext filter, Map<String, String> queryOptions) {
    switch (filter.getType()) {
      case AND:
        assert filter.getChildren() != null;
        for (FilterContext child : filter.getChildren()) {
          if (isApplicableToFilter(child, queryOptions)) {
            return true;
          }
        }
        return false;
      case OR:
        assert filter.getChildren() != null;
        for (FilterContext child : filter.getChildren()) {
          if (!isApplicableToFilter(child, queryOptions)) {
            return false;
          }
        }
        return true;
      case NOT:
        // Do not prune NOT filter
        return false;
      case PREDICATE:
        return isApplicableToPredicate(filter.getPredicate(), queryOptions);
      default:
        throw new IllegalStateException();
    }
  }

  /// Returns whether IN-pruning should run. Negative threshold means always prune.
  protected boolean shouldPruneInPredicate(int numValues, Map<String, String> queryOptions) {
    int threshold = getEffectiveInPredicateThreshold(queryOptions);
    return threshold < 0 || numValues <= threshold;
  }

  /// Returns the query override when set, otherwise the server threshold.
  protected int getEffectiveInPredicateThreshold(Map<String, String> queryOptions) {
    Integer threshold = QueryOptionsUtils.getInPredicatePruningThreshold(queryOptions);
    return threshold != null ? threshold : _inPredicateThreshold;
  }

  abstract boolean isApplicableToPredicate(Predicate predicate, Map<String, String> queryOptions);

  @Override
  public List<IndexSegment> prune(List<IndexSegment> segments, QueryContext query) {
    return prune(segments, query, null, null);
  }

  @Override
  public List<IndexSegment> prune(List<IndexSegment> segments, QueryContext query,
      @Nullable ExecutorService executorService) {
    return prune(segments, query, executorService, null);
  }

  /// Each worker owns its caches. Parallel pruning may return segments in a different order.
  protected List<IndexSegment> prune(List<IndexSegment> segments, QueryContext query,
      @Nullable ExecutorService executorService, @Nullable FetchContext[] fetchContexts) {
    if (segments.isEmpty()) {
      return segments;
    }
    if (executorService == null || segments.size() <= TARGET_NUM_SEGMENTS_PER_THREAD) {
      FilterContext filter = Objects.requireNonNull(query.getFilter());
      ValueCache cachedValues = new ValueCache();
      Map<String, DataSource> dataSourceCache = new HashMap<>();
      List<IndexSegment> selectedSegments = new ArrayList<>(segments.size());
      int i = 0;
      for (IndexSegment segment : segments) {
        dataSourceCache.clear();
        FetchContext fetchContext = fetchContexts != null ? fetchContexts[i++] : null;
        if (!pruneSegmentWithFetchContext(segment, fetchContext, filter, dataSourceCache, cachedValues, query)) {
          selectedSegments.add(segment);
        }
      }
      return selectedSegments;
    }
    int numSegments = segments.size();
    int numTasks = QueryMultiThreadingUtils.getNumTasks(numSegments, TARGET_NUM_SEGMENTS_PER_THREAD,
        query.getMaxExecutionThreads());
    List<IndexSegment> allSelectedSegments = new ArrayList<>(numSegments);
    QueryMultiThreadingUtils.runTasksWithDeadline(numTasks, index -> {
      FilterContext filter = Objects.requireNonNull(query.getFilter());
      ValueCache cachedValues = new ValueCache();
      Map<String, DataSource> dataSourceCache = new HashMap<>();
      List<IndexSegment> selectedSegments = new ArrayList<>();
      for (int i = index; i < numSegments; i += numTasks) {
        if (Thread.currentThread().isInterrupted()) {
          throw new QueryCancelledException("Cancelled while running " + getClass().getSimpleName());
        }
        dataSourceCache.clear();
        IndexSegment segment = segments.get(i);
        FetchContext fetchContext = fetchContexts != null ? fetchContexts[i] : null;
        if (!pruneSegmentWithFetchContext(segment, fetchContext, filter, dataSourceCache, cachedValues, query)) {
          selectedSegments.add(segment);
        }
      }
      return selectedSegments;
    }, taskRes -> {
      if (taskRes != null) {
        allSelectedSegments.addAll(taskRes);
      }
    }, e -> {
      Throwable cause = e.getCause();
      if (cause instanceof QueryException) {
        throw (QueryException) cause;
      }
      if (e instanceof InterruptedException) {
        throw new QueryCancelledException("Cancelled while running " + getClass().getSimpleName(), e);
      }
      throw new RuntimeException("Caught exception while running " + getClass().getSimpleName(), e);
    }, executorService, query.getEndTimeMs());
    return allSelectedSegments;
  }

  private boolean pruneSegmentWithFetchContext(IndexSegment segment, @Nullable FetchContext fetchContext,
      FilterContext filter, Map<String, DataSource> dataSourceCache, ValueCache cachedValues, QueryContext query) {
    if (fetchContext == null) {
      return pruneSegment(segment, filter, dataSourceCache, cachedValues, query);
    }
    segment.acquire(fetchContext);
    try {
      return pruneSegment(segment, filter, dataSourceCache, cachedValues, query);
    } finally {
      segment.release(fetchContext);
    }
  }

  protected boolean pruneSegment(IndexSegment segment, FilterContext filter, Map<String, DataSource> dataSourceCache,
      ValueCache cachedValues, QueryContext query) {
    switch (filter.getType()) {
      case AND:
        assert filter.getChildren() != null;
        for (FilterContext child : filter.getChildren()) {
          if (pruneSegment(segment, child, dataSourceCache, cachedValues, query)) {
            return true;
          }
        }
        return false;
      case OR:
        assert filter.getChildren() != null;
        for (FilterContext child : filter.getChildren()) {
          if (!pruneSegment(segment, child, dataSourceCache, cachedValues, query)) {
            return false;
          }
        }
        return true;
      case NOT:
        // Do not prune NOT filter
        return false;
      case PREDICATE:
        Predicate predicate = filter.getPredicate();
        assert predicate != null;
        // Only prune columns
        if (predicate.getLhs().getType() != ExpressionContext.Type.IDENTIFIER) {
          return false;
        }
        return pruneSegmentWithPredicate(segment, predicate, dataSourceCache, cachedValues, query);
      default:
        throw new IllegalStateException();
    }
  }

  abstract boolean pruneSegmentWithPredicate(IndexSegment segment, Predicate predicate,
      Map<String, DataSource> dataSourceCache, ValueCache cachedValues, QueryContext query);

  protected static Comparable convertValue(String stringValue, DataType dataType) {
    try {
      return dataType.convertInternal(stringValue);
    } catch (Exception e) {
      throw new BadQueryRequestException(e);
    }
  }

  protected static class ValueCache {
    // As Predicates are recursive structures, their hashCode is quite expensive.
    // By using an IdentityHashMap here we don't need to iterate over the recursive
    // structure. This is specially useful in the IN expression.
    private final Map<Predicate, Object> _cache = new IdentityHashMap<>();

    private CachedValue add(EqPredicate pred) {
      CachedValue val = new CachedValue(pred.getValue());
      _cache.put(pred, val);
      return val;
    }

    public CachedValue get(EqPredicate pred, DataType dt) {
      CachedValue cachedValue = (CachedValue) _cache.get(pred);
      if (cachedValue == null) {
        cachedValue = add(pred);
      }
      cachedValue.ensureDataType(dt);
      return cachedValue;
    }

    public List<CachedValue> get(InPredicate pred, DataType dt) {
      return getInValues(pred, dt)._values;
    }

    List<Comparable<?>> getComparableValues(InPredicate pred, DataType dt) {
      CachedInValues cached = getInValues(pred, dt);
      if (cached._comparables == null) {
        List<Comparable<?>> comparables = new ArrayList<>(cached._values.size());
        for (CachedValue value : cached._values) {
          comparables.add(value.getComparableValue());
        }
        cached._comparables = comparables;
      }
      return cached._comparables;
    }

    private CachedInValues getInValues(InPredicate pred, DataType dt) {
      CachedInValues cached = (CachedInValues) _cache.get(pred);
      if (cached == null) {
        cached = new CachedInValues(pred.getValues());
        _cache.put(pred, cached);
      }
      if (dt != cached._dataType) {
        for (CachedValue value : cached._values) {
          value.ensureDataType(dt);
        }
        cached._dataType = dt;
        cached._comparables = null;
      }
      return cached;
    }

    CachedRange get(RangePredicate pred, DataType dt) {
      CachedRange cached = (CachedRange) _cache.get(pred);
      if (cached == null || cached.dataType() != dt) {
        String lower = pred.getLowerBound();
        String upper = pred.getUpperBound();
        Comparable lowerValue = lower.equals(RangePredicate.UNBOUNDED) ? null : convertValue(lower, dt);
        Comparable upperValue = upper.equals(RangePredicate.UNBOUNDED) ? null : convertValue(upper, dt);
        // TODO: Range validation should be performed on the broker.
        boolean empty = false;
        if (lowerValue != null && upperValue != null) {
          int comparison = lowerValue.compareTo(upperValue);
          empty = comparison > 0 || (comparison == 0 && !(pred.isLowerInclusive() && pred.isUpperInclusive()));
        }
        cached = new CachedRange(dt, lowerValue, upperValue, empty);
        _cache.put(pred, cached);
      }
      return cached;
    }

    record CachedRange(DataType dataType, @Nullable Comparable<?> lower, @Nullable Comparable<?> upper,
                       boolean empty) {
    }

    private static class CachedInValues {
      private final List<CachedValue> _values;
      private DataType _dataType;
      @Nullable
      private List<Comparable<?>> _comparables;

      private CachedInValues(List<String> values) {
        _values = new ArrayList<>(values.size());
        for (String value : values) {
          _values.add(new CachedValue(value));
        }
      }
    }

    public static class CachedValue {
      private final String _value;
      private boolean _hashed = false;
      private long _hash1;
      private long _hash2;
      private boolean _hasNormalizedHash;
      private long _normalizedHash1;
      private long _normalizedHash2;
      private DataType _dt;
      private Comparable _comparableValue;

      private CachedValue(String value) {
        _value = value;
      }

      public String getValue() {
        return _value;
      }

      public Comparable getComparableValue() {
        assert _dt != null;
        return _comparableValue;
      }

      public void ensureDataType(DataType dt) {
        if (dt != _dt) {
          _dt = dt;
          _comparableValue = convertValue(_value, dt);
          _hashed = false;
        }
      }

      public boolean mightBeContained(BloomFilterReader bloomFilter) {
        if (!_hashed) {
          hash();
        }
        return bloomFilter.mightContain(_hash1, _hash2)
            || (_hasNormalizedHash && bloomFilter.mightContain(_normalizedHash1, _normalizedHash2));
      }

      private void hash() {
        String value = _comparableValue.toString();
        GuavaBloomFilterReaderUtils.Hash128AsLongs hash128AsLongs = GuavaBloomFilterReaderUtils.hashAsLongs(value);
        _hash1 = hash128AsLongs.getHash1();
        _hash2 = hash128AsLongs.getHash2();
        _hasNormalizedHash = false;
        if (_comparableValue instanceof BigDecimal) {
          // Ingestion strips trailing zeros by default, so the bloom filter holds e.g. 1E+2 for a stored 100. Also
          // check that form, so that 100, 100.0 and 1e2 all match it.
          String normalizedValue = normalizeBigDecimal((BigDecimal) _comparableValue);
          if (normalizedValue != null && !normalizedValue.equals(value)) {
            GuavaBloomFilterReaderUtils.Hash128AsLongs normalizedHash =
                GuavaBloomFilterReaderUtils.hashAsLongs(normalizedValue);
            _normalizedHash1 = normalizedHash.getHash1();
            _normalizedHash2 = normalizedHash.getHash2();
            _hasNormalizedHash = true;
          }
        }
        _hashed = true;
      }

      /// Returns null when the value cannot be normalized (stripping the trailing zeros of e.g. 100e2147483647
      /// overflows the scale), in which case only the original form is checked.
      @Nullable
      private static String normalizeBigDecimal(BigDecimal value) {
        try {
          return value.stripTrailingZeros().toString();
        } catch (ArithmeticException e) {
          return null;
        }
      }
    }
  }
}
