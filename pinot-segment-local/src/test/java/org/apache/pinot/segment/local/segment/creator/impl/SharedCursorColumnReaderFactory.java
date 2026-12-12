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
package org.apache.pinot.segment.local.segment.creator.impl;

import com.google.common.base.Preconditions;
import java.io.IOException;
import java.math.BigDecimal;
import java.util.HashMap;
import java.util.Map;
import javax.annotation.Nullable;
import org.apache.pinot.spi.data.readers.ColumnReader;
import org.apache.pinot.spi.data.readers.ColumnReaderFactory;
import org.apache.pinot.spi.data.readers.MultiValueResult;
import org.apache.pinot.spi.utils.PinotDataType;


/// A [ColumnReaderFactory] whose readers share one forward-only cursor, as the readers of a sequential scan may. A read
/// behind the cursor fails until [ColumnReader#rewind()] moves the cursor of every reader back to the first document.
/// The values come from the readers of the wrapped factory, which [#close()] closes.
///
/// This class is not thread-safe.
class SharedCursorColumnReaderFactory implements ColumnReaderFactory {
  private final ColumnReaderFactory _factory;
  private final Map<String, ColumnReader> _columnReaders = new HashMap<>();
  private int _cursor;
  private int _numClosedReaders;

  SharedCursorColumnReaderFactory(ColumnReaderFactory factory) {
    _factory = factory;
  }

  /// Returns the number of readers of this factory closed through [ColumnReader#close()].
  int getNumClosedReaders() {
    return _numClosedReaders;
  }

  @Override
  public int getTotalDocs() {
    return _factory.getTotalDocs();
  }

  @Nullable
  @Override
  public ColumnReader getColumnReader(String columnName) {
    ColumnReader columnReader = _factory.getColumnReader(columnName);
    if (columnReader == null) {
      return null;
    }
    return _columnReaders.computeIfAbsent(columnName, k -> new SharedCursorColumnReader(columnReader));
  }

  @Override
  public void close()
      throws IOException {
    _factory.close();
  }

  private class SharedCursorColumnReader implements ColumnReader {
    private final ColumnReader _reader;

    SharedCursorColumnReader(ColumnReader reader) {
      _reader = reader;
    }

    /// Moves the shared cursor to the given document, which must not be behind it, and returns the wrapped reader.
    private ColumnReader read(int docId) {
      Preconditions.checkState(docId >= _cursor, "Column: %s reads docId: %s behind the shared cursor at docId: %s",
          _reader.getColumnName(), docId, _cursor);
      _cursor = docId;
      return _reader;
    }

    @Override
    public String getColumnName() {
      return _reader.getColumnName();
    }

    @Nullable
    @Override
    public PinotDataType getValueType() {
      return _reader.getValueType();
    }

    @Override
    public int getTotalDocs() {
      return _reader.getTotalDocs();
    }

    @Override
    public void rewind()
        throws IOException {
      _cursor = 0;
      _reader.rewind();
    }

    @Override
    public boolean isNull(int docId)
        throws IOException {
      return read(docId).isNull(docId);
    }

    @Nullable
    @Override
    public Object getValue(int docId)
        throws IOException {
      return read(docId).getValue(docId);
    }

    @Override
    public int getInt(int docId)
        throws IOException {
      return read(docId).getInt(docId);
    }

    @Override
    public long getLong(int docId)
        throws IOException {
      return read(docId).getLong(docId);
    }

    @Override
    public float getFloat(int docId)
        throws IOException {
      return read(docId).getFloat(docId);
    }

    @Override
    public double getDouble(int docId)
        throws IOException {
      return read(docId).getDouble(docId);
    }

    @Override
    public BigDecimal getBigDecimal(int docId)
        throws IOException {
      return read(docId).getBigDecimal(docId);
    }

    @Override
    public String getString(int docId)
        throws IOException {
      return read(docId).getString(docId);
    }

    @Override
    public byte[] getBytes(int docId)
        throws IOException {
      return read(docId).getBytes(docId);
    }

    @Override
    public MultiValueResult<int[]> getIntMV(int docId)
        throws IOException {
      return read(docId).getIntMV(docId);
    }

    @Override
    public MultiValueResult<long[]> getLongMV(int docId)
        throws IOException {
      return read(docId).getLongMV(docId);
    }

    @Override
    public MultiValueResult<float[]> getFloatMV(int docId)
        throws IOException {
      return read(docId).getFloatMV(docId);
    }

    @Override
    public MultiValueResult<double[]> getDoubleMV(int docId)
        throws IOException {
      return read(docId).getDoubleMV(docId);
    }

    @Override
    public BigDecimal[] getBigDecimalMV(int docId)
        throws IOException {
      return read(docId).getBigDecimalMV(docId);
    }

    @Override
    public String[] getStringMV(int docId)
        throws IOException {
      return read(docId).getStringMV(docId);
    }

    @Override
    public byte[][] getBytesMV(int docId)
        throws IOException {
      return read(docId).getBytesMV(docId);
    }

    /// Records the close; the wrapped reader is closed with the wrapped factory.
    @Override
    public void close() {
      _numClosedReaders++;
    }
  }
}
