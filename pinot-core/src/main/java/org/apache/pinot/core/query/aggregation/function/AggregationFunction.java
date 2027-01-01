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
package org.apache.pinot.core.query.aggregation.function;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.List;
import java.util.Map;
import javax.annotation.Nullable;
import javax.annotation.concurrent.ThreadSafe;
import org.apache.pinot.common.CustomObject;
import org.apache.pinot.common.request.context.ExpressionContext;
import org.apache.pinot.common.utils.DataSchema.ColumnDataType;
import org.apache.pinot.core.common.BlockValSet;
import org.apache.pinot.core.query.aggregation.AggregationResultHolder;
import org.apache.pinot.core.query.aggregation.groupby.GroupByResultHolder;
import org.apache.pinot.segment.local.utils.ObjectSerDeUtils.SizedObjectSerDe;
import org.apache.pinot.segment.spi.AggregationFunctionType;
import org.apache.pinot.segment.spi.memory.PinotOutputStream;


/// Interface for aggregation functions.
///
/// The implementation should be stateless, and can be shared among multiple segments in multiple threads. The result
/// for each segment should be stored and passed in via the result holder.
///
/// ## Null contract
///
/// Null handling is a per-query flag, and the two modes place different requirements on an implementation.
///
/// ### Null handling disabled
///
/// Null values are read as the column's default, so no input value is ever null. An implementation keeps a primitive
/// result holder, performs no null tracking, and needs no null check while aggregating.
///
/// A row that aggregated the column's default is indistinguishable from one that aggregated nothing, so this mode has
/// no answer to give for the empty input other than the accumulator's identity: `0` for `SUM`, `+Infinity` for `MIN`.
/// Those answers are a backward-compatibility constraint rather than an attempt at SQL conformance, and must not
/// change.
///
/// The identity is rendered by [#extractFinalResult], not carried by the accumulator. An untouched holder yields a
/// `null` **intermediate result** in this mode too, and [#extractFinalResult] turns that `null` into the identity.
/// Doing it there rather than substituting an empty accumulator upstream keeps one decision point, and is the only
/// option for the types that have no empty value to substitute — `MAXSTRING`, `MINSTRING` and `ANYVALUE` are
/// object-backed and have none.
///
/// ### Null handling enabled
///
/// SQL evaluates an aggregate over its **non-null** input values only, and separately defines what the result is when
/// there are none. This mode models those as two distinct things:
/// - A `null` **intermediate result** means nothing was aggregated, either because no row matched or because every
///   matching value was null. It carries no per-function meaning, which is what makes it correct for the aggregation
///   methods to skip null rows outright rather than fold them in.
///   `null` is not the only way that state is represented, though: an empty accumulator — an empty set, value list,
///   digest, sketch or map — means the same thing, and still arrives. A peer that serialized one sends it, and so
///   does any function whose disabled-mode answer is an empty accumulator rather than a constant, since it
///   substitutes one in that mode to keep the answer it has always given. So [#extractFinalResult] accepts both.
///   `null` is the representation to produce where there is a choice, because it is the only one always available:
///   `MAXSTRING`, `MINSTRING` and `ANYVALUE` are object-backed and have no empty value to substitute.
/// - [#extractFinalResult] decides what that means for this aggregation, and is the only method that does. `COUNT`
///   and the distinct counts return `0`; `SUM`, `MIN`, `MAX`, `AVG` and the percentiles return `null`.
///
/// An implementation switches to a nullable result holder only in this mode, which keeps the boxing cost on the opt-in
/// path.
///
/// ### Both modes
///
/// A `null` operand is the identity of merging, and that carries no per-function meaning, so it is resolved once by the
/// caller rather than in every implementation: merge intermediate results through [AggregationFunctionUtils#merge] and
/// final results through [AggregationFunctionUtils#mergeFinalResult], which settle `null` operands before delegating.
/// [#merge] and [#mergeFinalResult] are therefore handed two real values and must not be called with `null`.
///
/// A `null` is safe to put on the wire in either mode. The data table writer supports nulls for every column type
/// independent of the query's option: types with an in-band null encoding keep it, and the rest are written as the
/// column's null placeholder with the row recorded in a per-column null bitmap. So returning `null` rather than
/// substituting an empty accumulator costs nothing in fidelity.
///
/// Nullability is declared rather than discovered. Whether an intermediate result can be `null` is decided by
/// [#extractAggregationResult] and [#extractGroupByResult]; whether a final result can be is decided by
/// [#extractFinalResult]. The `@Nullable` annotation on each is the statement of it, and everything downstream —
/// merging, serialization, rendering — may rely on it: a function whose [#extractFinalResult] is not `@Nullable`
/// never produces a `null` final result, so no caller needs to handle one for it. Adding `@Nullable` to one of
/// these is therefore a behavioural change and not a documentation fix, because it widens what the rest of the
/// engine must carry.
///
/// ### Multi-input functions
///
/// A function that reads more than one column decides for itself which of them a `null` disqualifies the row on,
/// because that follows from what each column is for rather than from a single rule. The covariances skip a row
/// unless both value columns are non-null. A funnel skips a row whose timestamp or correlation key is null, since
/// neither an event with no position in the window nor a row belonging to no key can contribute, but it does not
/// skip a row for a null step: a step expression is a predicate, and a predicate over a null operand is UNKNOWN,
/// which SQL treats as not satisfied wherever a boolean is consumed, so a null step already means that step did not
/// match.
///
/// ### Functions outside this contract
///
/// Every user-facing aggregation receives the option. Three do not, and none of them is an aggregate a query can
/// ask for by name: `ParentExprMinMax` and `ChildExprMinMax` are produced by the query rewriter rather than written
/// by users, and `TimeSeriesAggregationFunction` is built from time-series plan context rather than from a
/// [org.apache.pinot.common.request.context.FunctionContext]. Whether a function takes the option is visible at its
/// construction site in [AggregationFunctionFactory], which is the reliable way to tell.
///
/// TODO: Known deviation from the above.
///   The multi-stage engine constructs every aggregation function with null handling enabled and never consults the
///   query's null handling option, so a query that disables it still gets enabled-mode semantics there. The two
///   engines can therefore answer the same query differently: with null handling disabled, `SUM` over a query
///   whose segments are all pruned is `NULL` on the multi-stage engine and `0` on the single-stage engine. This
///   may be intended, the multi-stage engine being the SQL-conformant one, but it means the mode described above
///   is not actually per-query everywhere.
///
/// @param <IntermediateResult> Intermediate result generated from segment
/// @param <FinalResult> Final result, in the stored form of [#getFinalResultColumnType()], see [#extractFinalResult]
@ThreadSafe
public interface AggregationFunction<IntermediateResult, FinalResult> {

  /// Returns the type of the aggregation function.
  AggregationFunctionType getType();

  /// Returns the column name to be used in the data schema of results.
  /// e.g. 'MINMAXRANGEMV( foo)' -> 'minmaxrangemv(foo)', 'PERCENTILE75(bar)' -> 'percentile75(bar)'
  String getResultColumnName();

  /// Returns a list of input expressions needed for performing aggregation.
  List<ExpressionContext> getInputExpressions();

  /// Returns an aggregation result holder for this function (aggregation only).
  ///
  /// A nullable holder is only warranted with null handling enabled, so that the boxing cost stays on the opt-in path.
  /// See the null contract on [AggregationFunction].
  AggregationResultHolder createAggregationResultHolder();

  /// Returns a group-by result holder with the given initial capacity and max capacity for this function (aggregation
  /// group-by).
  ///
  /// A nullable holder is only warranted with null handling enabled, so that the boxing cost stays on the opt-in path.
  /// See the null contract on [AggregationFunction].
  GroupByResultHolder createGroupByResultHolder(int initialCapacity, int maxCapacity);

  /// Performs aggregation on the given block value sets (aggregation only).
  ///
  /// With null handling enabled, null rows must be skipped rather than folded in as the column's default. See the null
  /// contract on [AggregationFunction].
  void aggregate(int length, AggregationResultHolder aggregationResultHolder,
      Map<ExpressionContext, BlockValSet> blockValSetMap);

  /// Performs aggregation on the given group key array and block value sets (aggregation group-by on single-value
  /// columns).
  ///
  /// With null handling enabled, null rows must be skipped rather than folded in as the column's default. See the null
  /// contract on [AggregationFunction].
  void aggregateGroupBySV(int length, int[] groupKeyArray, GroupByResultHolder groupByResultHolder,
      Map<ExpressionContext, BlockValSet> blockValSetMap);

  /// Performs aggregation on the given group keys array and block value sets (aggregation group-by on multi-value
  /// columns).
  ///
  /// With null handling enabled, null rows must be skipped rather than folded in as the column's default. See the null
  /// contract on [AggregationFunction].
  void aggregateGroupByMV(int length, int[][] groupKeysArray, GroupByResultHolder groupByResultHolder,
      Map<ExpressionContext, BlockValSet> blockValSetMap);

  /// Extracts the intermediate result from the aggregation result holder (aggregation only).
  ///
  /// The holder may be untouched, which is how a query that matched no row arrives here. With null handling enabled
  /// that means nothing was aggregated and this returns `null`. With it disabled this returns the accumulator's
  /// identity instead, unless the accumulator is object-backed and its type has no identity to render, in which case it
  /// is `null` there too. See the null contract on [AggregationFunction].
  @Nullable
  IntermediateResult extractAggregationResult(AggregationResultHolder aggregationResultHolder);

  /// Extracts the intermediate result from the group-by result holder for the given group key (aggregation group-by).
  ///
  /// With null handling enabled, returns `null` when nothing was aggregated into the group. With it disabled a group
  /// normally holds at least one value, but an object-backed accumulator still returns `null` for a group this
  /// aggregation never wrote to: group keys are shared across the aggregations of a query, so a filtered aggregation
  /// whose predicate matched no row in the group leaves its slot untouched. See the null contract on
  /// [AggregationFunction].
  @Nullable
  IntermediateResult extractGroupByResult(GroupByResultHolder groupByResultHolder, int groupKey);

  /// Merges two intermediate results, neither of which is `null`.
  ///
  /// Call [AggregationFunctionUtils#merge] instead of calling this directly: it settles the `null` operand, which is
  /// the identity of this operation and means the same thing for every implementation. See the null contract on
  /// [AggregationFunction].
  IntermediateResult merge(IntermediateResult intermediateResult1, IntermediateResult intermediateResult2);

  /// Merges a serialized intermediate result into `intermediateResult`, which may be `null`, and returns the merged
  /// result. The result may be `intermediateResult` itself, modified in place.
  ///
  /// The default deserializes `serialized` and merges it with [#merge]. Override it when the function can read the
  /// serialized form straight into `intermediateResult`, to skip a full-size copy of the incoming value. This matters
  /// for large intermediate results, such as the value list of an exact percentile, which are humongous objects for G1.
  /// As for [#deserializeIntermediateResult], the returned result must not reference the buffer of `serialized`.
  ///
  /// Call [AggregationFunctionUtils#mergeSerialized] instead of calling this directly: it settles a `null` serialized
  /// value.
  @Nullable
  default IntermediateResult mergeSerializedIntermediateResult(@Nullable IntermediateResult intermediateResult,
      CustomObject serialized) {
    IntermediateResult incoming = deserializeIntermediateResult(serialized);
    if (intermediateResult == null) {
      return incoming;
    }
    if (incoming == null) {
      return intermediateResult;
    }
    return merge(intermediateResult, incoming);
  }

  /// Returns the [ColumnDataType] of the intermediate result.
  ///
  /// This column data type is used for transferring data in data table.
  ColumnDataType getIntermediateResultColumnType();

  /// Serializes the intermediate result. This method should be implemented if the intermediate result type is OBJECT.
  default SerializedResult serializeIntermediateResult(IntermediateResult intermediateResult) {
    throw new UnsupportedOperationException("Cannot serialize intermediate result for function: " + getType());
  }

  /// An intermediate result in its serialized form: the wire type value, the payload size, and the payload, written to
  /// either kind of destination. The type is a value the aggregation function declares as its own constant to tell
  /// apart the payload formats it produces, so values only need to be distinct within one function. A function
  /// deserializes only the types it serializes.
  ///
  /// Data table and data block builders write the payload into their paged streams with [#getSize()] and
  /// [#writeTo(PinotOutputStream)]. A destination that holds one contiguous buffer, such as an Arrow vector, reserves
  /// [#getSize()] bytes and fills them with [#writeTo(ByteBuffer)]. An implementation may read the intermediate result
  /// when the payload is written, so the payload must be written before the intermediate result changes. A caller that
  /// keeps the serialized form for later takes a snapshot instead: `new SerializedBytes(serialized.getType(),
  /// serialized.getBytes())`.
  interface SerializedResult {

    /// Returns the wire type value of the intermediate result.
    int getType();

    /// Returns the number of payload bytes.
    int getSize();

    /// Returns the payload.
    byte[] getBytes();

    /// Writes the payload at the current position of the big-endian `buffer`, which has at least [#getSize()] bytes
    /// remaining, and advances the position by the payload size. Only the position changes, and the buffer is not
    /// retained.
    void writeTo(ByteBuffer buffer);

    /// Writes the payload to `output`.
    void writeTo(PinotOutputStream output)
        throws IOException;
  }

  /// Serialized intermediate result backed by its payload bytes.
  final class SerializedBytes implements SerializedResult {
    private final int _type;
    private final byte[] _bytes;

    public SerializedBytes(int type, byte[] bytes) {
      _type = type;
      _bytes = bytes;
    }

    @Override
    public int getType() {
      return _type;
    }

    @Override
    public int getSize() {
      return _bytes.length;
    }

    @Override
    public byte[] getBytes() {
      return _bytes;
    }

    @Override
    public void writeTo(ByteBuffer buffer) {
      buffer.put(_bytes);
    }

    @Override
    public void writeTo(PinotOutputStream output)
        throws IOException {
      output.write(_bytes);
    }
  }

  /// Serialized intermediate result that serializes its value on demand through a [SizedObjectSerDe]: the size comes
  /// from the codec without serializing, and the payload is written straight into a buffer or an output stream. The
  /// value must not change until the payload is written.
  ///
  /// @param <T> Type of the value
  final class SerializedValue<T> implements SerializedResult {
    private final int _type;
    private final T _value;
    private final SizedObjectSerDe<T> _serDe;

    public SerializedValue(int type, T value, SizedObjectSerDe<T> serDe) {
      _type = type;
      _value = value;
      _serDe = serDe;
    }

    @Override
    public int getType() {
      return _type;
    }

    @Override
    public int getSize() {
      return _serDe.getSerializedSize(_value);
    }

    @Override
    public byte[] getBytes() {
      return _serDe.serialize(_value);
    }

    @Override
    public void writeTo(ByteBuffer buffer) {
      _serDe.serialize(_value, buffer);
    }

    @Override
    public void writeTo(PinotOutputStream output)
        throws IOException {
      _serDe.serialize(_value, output);
    }
  }

  /// Deserializes the intermediate result from the custom object. This method should be implemented if the intermediate
  /// result type is OBJECT.
  ///
  /// The returned result must not reference the buffer of `customObject` or any view of it: the caller may reuse or
  /// release that memory, which can be off-heap, as soon as this method returns. A result that reads lazily from its
  /// serialized form has to read from a heap copy of the bytes.
  default IntermediateResult deserializeIntermediateResult(CustomObject customObject) {
    throw new UnsupportedOperationException("Cannot deserialize intermediate result for function: " + getType());
  }

  /// Returns the [ColumnDataType] of the final result.
  ///
  /// This column data type is used for constructing the result table
  ColumnDataType getFinalResultColumnType();

  // TODO: Make final results behave the same in SSE and MSE, and before and after transport. Each change below alters
  //   the types on the wire or in MSE plans, so it needs a rollout gate for mixed-version clusters.
  //   - Raw sketch functions order their STRING final results by the sketch estimate where the object is compared (SSE
  //     group trim and reduce of intermediate results, MSE group trim), but by the serialized sketch after transport
  //     (SSE reduce of final results, MSE sort). Return a custom object that keeps the estimate order everywhere.
  //   - SUMPRECISION returns a STRING final result in SSE but BIG_DECIMAL in MSE, so SSE orders it as a string after
  //     transport and cannot merge the final results of several servers. Return BIG_DECIMAL in SSE as well.
  //   - OBJECT final results have no serialization of their own: an aggregation cannot return them from servers, and a
  //     group-by serializes them as intermediate results.
  /// Extracts the final result used in the broker response from the given intermediate result.
  /// When final results are extracted for group-by sorting, preserve the intermediate information needed for
  /// subsequent merging and final extraction.
  ///
  /// The final result is the value a column of [#getFinalResultColumnType()] stores, e.g. `int[]` for `INT_ARRAY` and
  /// `int` for `BOOLEAN`, so it can be transported, sorted and merged without conversion. Sorting compares it in the
  /// order of the column type, see [org.apache.pinot.spi.utils.StoredValueComparator]. A `STRING` final result may
  /// instead be an object that is stored as its [Object#toString()] and orders by its own [Comparable] implementation,
  /// e.g. the serialized sketch of a raw sketch function, which orders by the estimate of the sketch. An `OBJECT` final
  /// result is a custom object, which must implement [Comparable] to be sorted.
  ///
  /// A `null` intermediate result means nothing was aggregated, and this method decides what that means for this
  /// particular aggregation. It is the only place where that per-function answer is expressed, so it must never
  /// propagate the `null` blindly: `COUNT` and the distinct counts return `0`, while `SUM`, `MIN`, `MAX`, `AVG` and the
  /// percentiles return `null`.
  ///
  /// That is the null-handling-enabled answer. With null handling disabled that state is normally rendered as the
  /// accumulator's identity, but an object-backed accumulator still hands this method a `null`, and for `MAXSTRING`,
  /// `MINSTRING` and `ANYVALUE` there is no identity to render in the first place. A `null` argument is therefore part
  /// of the contract in both modes, not a defensive case. See the null contract on [AggregationFunction].
  @Nullable
  FinalResult extractFinalResult(@Nullable IntermediateResult intermediateResult);

  /// Merges two final results, neither of which is `null`. This can be used to optimize certain functions (e.g.
  /// DISTINCT_COUNT) when data is partitioned on each server, where we may directly request servers to return final
  /// result and merge them on broker. Final results are only merged across partitions of the aggregated values, so no
  /// value is aggregated into both final results.
  ///
  /// Final results are merged in the form they are transported in, the value their column stores: a `STRING` final
  /// result is a string even where [#extractFinalResult] returns an object stored as its string, e.g. the serialized
  /// sketch of a raw sketch function. The merged result takes the same form. Like other column values, a final result
  /// can be shared, e.g. when the multi-stage engine broadcasts a block to several stages, so the merge must not modify
  /// either final result. It may return one of them unchanged.
  ///
  /// Call [AggregationFunctionUtils#mergeFinalResult] instead of calling this directly, on the same terms as [#merge].
  default FinalResult mergeFinalResult(FinalResult finalResult1, FinalResult finalResult2) {
    throw new UnsupportedOperationException("Cannot merge final results for function: " + getType());
  }

  /// Returns whether [#extractFinalResult] has returned an approximate result for a function that can also answer
  /// exactly. The SMART functions start exact and switch a group to a sketch once it crosses their conversion
  /// threshold. A merge with a sketch always returns a sketch, so the extraction sees the switch, and records it here.
  /// Read it after extracting, to report the result as approximate.
  ///
  /// A function instance belongs to one query, and so does the flag. Group trimming also extracts final results, so a
  /// group that is trimmed away can still set it. Functions that are always exact or always approximate keep the
  /// default.
  default boolean hasApproximatedResult() {
    return false;
  }

  /// Returns whether a star-tree index with the specified properties can be used for this aggregation function.
  default boolean canUseStarTree(Map<String, Object> functionParameters) {
    // Implementations can override this method to perform additional checks on the function parameters
    return true;
  }

  /// Returns whether intermediate results of DIFFERENT groups may be merged together. Most functions merge
  /// intermediates commutatively regardless of which group produced them, but some are only mergeable across
  /// SEGMENTS for the SAME group: e.g. SEGMENTPARTITIONEDDISTINCTCOUNT and partitioned FUNNELCOUNT keep a count
  /// that is already final within one segment and one group, so merging two groups of the same segment
  /// double-counts entities present in both. The grouping-sets base-aggregation derive merges base groups into
  /// coarser grouping sets and must not be used for such functions.
  default boolean canMergeIntermediatesAcrossGroups() {
    return true;
  }

  /// Returns whether `other` builds exactly the same intermediate result as this function from the same rows, so a
  /// group-by can accumulate once and give `other` a copy (for example `PERCENTILETDIGEST(x, 50)` and
  /// `PERCENTILETDIGEST(x, 99)`, which only differ in the quantile they extract). Implementations that return true
  /// must also implement [#copySharedIntermediateResult].
  default boolean canShareIntermediateResult(AggregationFunction<?, ?> other) {
    return false;
  }

  /// Returns an independent copy of an intermediate result accumulated by a function that
  /// [#canShareIntermediateResult] this one. The copy must answer exactly as the original, and later merges into either
  /// must not affect the other.
  default IntermediateResult copySharedIntermediateResult(IntermediateResult intermediateResult) {
    throw new UnsupportedOperationException("Intermediate results of " + getType() + " cannot be shared");
  }

  /// @return Description of this operator for Explain Plan
  String toExplainString();
}
