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
package org.apache.pinot.query.runtime.blocks;

import com.google.common.base.Preconditions;
import com.google.common.collect.Iterators;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import javax.annotation.Nullable;
import org.apache.pinot.common.CustomObject;
import org.apache.pinot.common.utils.DataSchema;
import org.apache.pinot.common.utils.DataSchema.ColumnDataType;
import org.apache.pinot.core.common.datablock.DataBlockBuilder;
import org.apache.pinot.core.data.table.Record;
import org.apache.pinot.core.data.table.Table;
import org.apache.pinot.core.query.aggregation.function.AggregationFunction;
import org.apache.pinot.spi.query.QueryThreadContext;


/// A block that contains data in row heap format.
/// Each row is an array of objects and each object is a reference to the cell value. Rows are stored in a List
/// or retained in an owned, finished table that can be consumed through [#getRowIterator()].
/// This representation is expensive in terms of memory and should be avoided if possible, although it is used almost
/// everytime a [org.apache.pinot.query.runtime.operator.MultiStageOperator] is used.
///
/// This class is a subclass of [MseBlock.Data] and is used to store data in row heap format.
/// This is probably the less efficient way to store data, but it is also the easiest to work with.
/// At the time of writing, this class is used almost every time we need to read or create data blocks.
/// The only place where this class is not used is when we need to shuffle data through the network, in which case
/// we use [SerializedDataBlock].
///
/// Thread-safety: a block can be read by several threads at the same time.
/// [org.apache.pinot.query.runtime.operator.exchange.BroadcastExchange] shares blocks without OBJECT columns by
/// reference with every destination, so several receivers, and the sender that serializes the block for a remote
/// mailbox, can read the same instance concurrently. A projected view (see [#project(int[], DataSchema)]) is safe too:
/// its source rows and its column map never change, and it publishes the rows that it creates through a final field.
public class RowHeapDataBlock implements MseBlock.Data {
  private final DataSchema _dataSchema;
  /// The rows of a regular block. For a projected view, the rows that the view reads from, which have more columns
  /// than the view. A block created from a finished table uses [#_tableRows] instead.
  @Nullable
  private final List<Object[]> _rows;
  @Nullable
  private final TableRows _tableRows;
  /// For a projected view, the column of [#_rows] for each column of this block. Null for a regular block.
  @Nullable
  private final int[] _columnMap;
  /// For a projected view, the projected rows, created on the first call to [#getRows()]. Two threads can create them
  /// at the same time. Both results are equal, and either one is kept.
  ///
  /// The field is not volatile: [ProjectedRows] publishes the rows through a final field, so a thread that reads a
  /// non-null value also sees the complete list (JLS 17.5). A volatile write is a release store, which waits for every
  /// store of the new rows to be visible; on ARM that doubled the cost of [#getRows()] for a view.
  @Nullable
  private ProjectedRows _projectedRows;
  /// This is a hack we created to support different hash exchange distributions.
  /// We should find a new way to keep this information that is more solid than the current one.
  /// This information is only set in [org.apache.pinot.query.runtime.operator.LeafOperator] and
  /// [org.apache.pinot.query.runtime.operator.AggregateOperator] and consumed in
  /// [org.apache.pinot.query.runtime.operator.exchange.HashExchange] when we need to shuffle data.
  /// This means that the value of this attribute is the same for all blocks in the stage, so we should be able to
  /// pass this static information from the operator to the exchange without the need to store it in the block.
  /// Also, some operators in the middle (like [org.apache.pinot.query.runtime.operator.FilterOperator]) may remove
  /// the aggregation functions from the block, which may be problematic.
  @Nullable
  @Deprecated
  @SuppressWarnings("rawtypes")
  private final AggregationFunction[] _aggFunctions;

  /// Creates a new block with the given rows and schema.
  /// @param rows The rows in the block. Once received, the list should not be mutated from outside this class.
  /// @param dataSchema The schema of the data in the block.
  public RowHeapDataBlock(List<Object[]> rows, DataSchema dataSchema) {
    this(rows, dataSchema, null);
  }

  /// Creates a new block with the given rows, schema and aggregation functions.
  /// @param rows The rows in the block. Once received, the list should not be mutated from outside this class.
  /// @param dataSchema The schema of the data in the block.
  @SuppressWarnings("rawtypes")
  public RowHeapDataBlock(List<Object[]> rows, DataSchema dataSchema,
      @Nullable AggregationFunction[] aggFunctions) {
    this(rows, null, dataSchema, aggFunctions);
  }

  @SuppressWarnings("rawtypes")
  private RowHeapDataBlock(List<Object[]> sourceRows, @Nullable int[] columnMap, DataSchema dataSchema,
      @Nullable AggregationFunction[] aggFunctions) {
    _dataSchema = dataSchema;
    _rows = sourceRows;
    _tableRows = null;
    _columnMap = columnMap;
    _aggFunctions = aggFunctions;
  }

  /// Takes ownership of a finished table. The producer must never update or finish the table again.
  /// Each cursor can read the records independently, even after [#getRows()] releases the table.
  @SuppressWarnings("rawtypes")
  public RowHeapDataBlock(Table table, DataSchema dataSchema, @Nullable AggregationFunction[] aggFunctions) {
    _dataSchema = dataSchema;
    _rows = null;
    _tableRows = new TableRows(table);
    _columnMap = null;
    _aggFunctions = aggFunctions;
  }

  /// Returns a view of this block that holds only some of its columns.
  ///
  /// Column `i` of the view is column `columnMap[i]` of this block, and `projectedSchema` describes the columns of
  /// the view. The view does not copy the rows: [#asSerialized()] reads this block directly, and [#getRows()] creates
  /// the projected rows only when someone calls it. So a view that is only serialized, for example to send it to a
  /// remote mailbox, creates no row.
  ///
  /// A view keeps every column of the source rows alive for as long as the view lives, also after [#getRows()]
  /// creates the projected rows. A local receiver can therefore queue wider rows than with a copy, up to the capacity
  /// of its mailbox queue. A view can be shared between threads, see the class Javadoc.
  ///
  /// The view keeps only the rows of this block, not the list that holds them. Operators such as `FullSortOperator`
  /// emit a [List#subList(int, int)] of a larger buffer. If the view kept that list, it would keep the whole buffer
  /// alive, also the rows that the block does not contain. So the view copies the row references of any list that
  /// is not an [ArrayList] into a new one. This copies one reference per row, not the rows.
  @SuppressWarnings("rawtypes")
  public RowHeapDataBlock project(int[] columnMap, DataSchema projectedSchema) {
    Preconditions.checkArgument(columnMap.length == projectedSchema.size(),
        "The column map has %s columns, but the projected schema has %s", columnMap.length, projectedSchema.size());
    int numColumns = _dataSchema.size();
    int[] sourceColumnMap = new int[columnMap.length];
    for (int i = 0; i < columnMap.length; i++) {
      int column = columnMap[i];
      Preconditions.checkArgument(column >= 0 && column < numColumns, "Column %s is not a column of the block",
          column);
      sourceColumnMap[i] = _columnMap != null ? _columnMap[column] : column;
    }
    // One aggregation function per column of the view, so that the convention of the last columns being the
    // aggregation columns holds for the view too.
    AggregationFunction[] projectedAggFunctions = null;
    if (_aggFunctions != null) {
      projectedAggFunctions = new AggregationFunction[columnMap.length];
      for (int i = 0; i < columnMap.length; i++) {
        int aggIndex = columnMap[i] + _aggFunctions.length - numColumns;
        projectedAggFunctions[i] = aggIndex >= 0 ? _aggFunctions[aggIndex] : null;
      }
    }
    // Keep only the result rows, so a view cannot retain a table's discarded groups or a sort buffer.
    // A nested view reads the original rows through the composed column map.
    List<Object[]> sourceRows = _columnMap != null ? _rows : getRows();
    if (_columnMap == null && !(sourceRows instanceof ArrayList)) {
      sourceRows = new ArrayList<>(sourceRows);
    }
    return new RowHeapDataBlock(sourceRows, sourceColumnMap, projectedSchema, projectedAggFunctions);
  }

  @Override
  public int getNumRows() {
    return _tableRows != null ? _tableRows._size : _rows.size();
  }

  @Override
  public DataSchema getDataSchema() {
    return _dataSchema;
  }

  /// Returns whether a cursor can still read the finished table directly. Once the list is cached this is false.
  public boolean isTableBacked() {
    return _tableRows != null && _tableRows.isTableBacked();
  }

  /// Returns a fresh cursor over this block's rows. As with [#getRows()], the arrays and their cells are shared.
  /// The cursor does not support removal.
  public Iterator<Object[]> getRowIterator() {
    return _tableRows != null ? _tableRows.iterator() : Iterators.unmodifiableIterator(getRows().iterator());
  }

  /// Returns the rows in the block, materializing and caching a list for table-backed blocks.
  /// The returned list should be considered immutable.
  public List<Object[]> getRows() {
    int[] columnMap = _columnMap;
    if (columnMap == null) {
      return _tableRows != null ? _tableRows.getRows() : _rows;
    }
    ProjectedRows projectedRows = _projectedRows;
    if (projectedRows == null) {
      List<Object[]> rows = new ArrayList<>(_rows.size());
      for (Object[] sourceRow : _rows) {
        Object[] row = new Object[columnMap.length];
        for (int i = 0; i < columnMap.length; i++) {
          row[i] = sourceRow[columnMap[i]];
        }
        rows.add(row);
      }
      projectedRows = new ProjectedRows(rows);
      _projectedRows = projectedRows;
    }
    return projectedRows._rows;
  }

  /// Only table-backed blocks need synchronization. Cursor creation and the switch to the cached list share
  /// the same lock. Iteration can proceed outside the lock because the producer has finished the table.
  private static final class TableRows {
    private final int _size;
    @Nullable
    private Table _table;
    @Nullable
    private List<Object[]> _rows;

    private TableRows(Table table) {
      _size = table.size();
      _table = table;
    }

    private synchronized boolean isTableBacked() {
      return _table != null;
    }

    private synchronized Iterator<Object[]> iterator() {
      if (_table != null) {
        return Iterators.transform(Iterators.unmodifiableIterator(_table.iterator()), Record::getValues);
      }
      assert _rows != null;
      return Iterators.unmodifiableIterator(_rows.iterator());
    }

    private synchronized List<Object[]> getRows() {
      if (_rows == null) {
        assert _table != null;
        List<Object[]> rows = new ArrayList<>(_size);
        Iterator<Record> records = _table.iterator();
        while (records.hasNext()) {
          QueryThreadContext.checkTerminationAndSampleUsagePeriodically(rows.size(), "RowHeapDataBlock#getRows");
          rows.add(records.next().getValues());
        }
        _rows = rows;
        _table = null;
      }
      return _rows;
    }
  }

  /// Holds the projected rows of a view in a final field, so that the rows are safely published when another thread
  /// reads [#_projectedRows] without synchronization.
  private static final class ProjectedRows {
    private final List<Object[]> _rows;

    private ProjectedRows(List<Object[]> rows) {
      _rows = rows;
    }
  }

  @Deprecated
  @Nullable
  @SuppressWarnings("rawtypes")
  public AggregationFunction[] getAggFunctions() {
    return _aggFunctions;
  }

  /// Returns this same object.
  @Override
  public RowHeapDataBlock asRowHeap() {
    return this;
  }

  /// Returns whether this block contains [OBJECT][ColumnDataType#OBJECT] columns, which hold mutable aggregation
  /// intermediate results — the only cell values downstream operators mutate in place. Blocks that contain them must
  /// not be shared by reference across receivers; see [#copyObjectColumns()]. Extend both methods if operators ever
  /// start to mutate other cell types.
  public boolean containsObjectColumns() {
    for (ColumnDataType storedType : _dataSchema.getStoredColumnDataTypes()) {
      if (storedType == ColumnDataType.OBJECT) {
        return true;
      }
    }
    return false;
  }

  /// Returns a copy of this block whose [OBJECT][ColumnDataType#OBJECT] cells do not share state with this block.
  ///
  /// OBJECT cells hold aggregation intermediate results (e.g. priority queues or sketches) that downstream operators
  /// mutate in place when they merge them or extract final results, so the same instance must not reach two
  /// receivers. This method copies them by round-tripping them through the corresponding aggregation function's
  /// intermediate result serde, which requires the aggregation functions to be attached to this block whenever a
  /// non-null OBJECT cell is present (the same requirement [DataBlockBuilder] imposes to serialize such blocks).
  ///
  /// The row arrays are cloned, but cells of all other column types are shared with the returned block, even though
  /// some of them are backed by mutable objects (maps, arrays, byte arrays): downstream operators do not mutate
  /// them. Extend this method if that ever changes.
  @SuppressWarnings({"rawtypes", "unchecked"})
  public RowHeapDataBlock copyObjectColumns() {
    ColumnDataType[] storedTypes = _dataSchema.getStoredColumnDataTypes();
    int numColumns = storedTypes.length;
    List<Object[]> copiedRows = new ArrayList<>(getNumRows());
    int numCellsProcessed = 0;
    Iterator<Object[]> iterator = getRowIterator();
    while (iterator.hasNext()) {
      Object[] row = iterator.next();
      Object[] copiedRow = row.clone();
      for (int colId = 0; colId < numColumns; colId++) {
        Object value = copiedRow[colId];
        if (value != null && storedTypes[colId] == ColumnDataType.OBJECT) {
          Preconditions.checkState(_aggFunctions != null,
              "Cannot copy OBJECT column: %s without aggregation functions", _dataSchema.getColumnName(colId));
          QueryThreadContext.checkTerminationAndSampleUsagePeriodically(numCellsProcessed++,
              "RowHeapDataBlock#copyObjectColumns");
          // NOTE: The first (numColumns - numAggFunctions) columns are key columns
          AggregationFunction aggFunction = _aggFunctions[colId + _aggFunctions.length - numColumns];
          AggregationFunction.SerializedResult serialized = aggFunction.serializeIntermediateResult(value);
          copiedRow[colId] = aggFunction.deserializeIntermediateResult(
              new CustomObject(serialized.getType(), ByteBuffer.wrap(serialized.getBytes())));
        }
      }
      copiedRows.add(copiedRow);
    }
    return new RowHeapDataBlock(copiedRows, _dataSchema, _aggFunctions);
  }

  @Override
  public SerializedDataBlock asSerialized() {
    try {
      if (_columnMap != null) {
        return new SerializedDataBlock(
            DataBlockBuilder.buildFromProjectedRows(_rows, _dataSchema, _aggFunctions, _columnMap));
      }
      return new SerializedDataBlock(DataBlockBuilder.buildFromRows(getRows(), _dataSchema, _aggFunctions));
    } catch (IOException ex) {
      throw new UncheckedIOException(ex);
    }
  }

  @Override
  public boolean isRowHeap() {
    return true;
  }

  @Override
  public <R, A> R accept(Data.Visitor<R, A> visitor, A arg) {
    return visitor.visit(this, arg);
  }

  @Override
  public String toString() {
    return "{\"type\": \"rowHeap\", \"numRows\": " + getNumRows() + "}";
  }
}
