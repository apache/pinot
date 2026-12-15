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
package org.apache.pinot.plugin.inputformat.arrow;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.math.BigDecimal;
import javax.annotation.Nullable;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.types.Types;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.pinot.spi.data.readers.ColumnReader;
import org.apache.pinot.spi.data.readers.MultiValueResult;
import org.apache.pinot.spi.utils.PinotDataType;


/// A [ColumnReader] over one column of a [BatchedArrowFileSource]. Reads are served by delegating to a per-batch
/// [ArrowColumnReader] over the current record batch's column vector; the source loads at most one batch at a time, so
/// peak resident memory is one batch (see [BatchedArrowFileSource]).
///
/// Random access (`getXxx(docId)`) seeks to the owning batch and reads it. The value type is derived from the column's
/// (decoded) Arrow [Field], so it needs no batch load.
///
/// The per-batch delegate is invalidated when the shared source moves to another batch (whether this reader advanced
/// it or a different one did); [#delegate(int)] documents why and rebuilds it. Interleaving readers therefore stays
/// correct even across batch scans.
///
/// This class is not thread-safe.
public class BatchedArrowColumnReader implements ColumnReader {
  private final BatchedArrowFileSource _source;
  private final String _columnName;
  private final boolean _extractRawTimeValues;
  private final Field _effectiveField;

  private int _delegateBatchIdx = -1;
  private long _delegateGeneration;
  private ArrowColumnReader _delegate;

  BatchedArrowColumnReader(BatchedArrowFileSource source, String columnName) {
    _source = source;
    _columnName = columnName;
    _extractRawTimeValues = source.extractRawTimeValues();
    _effectiveField = source.effectiveField(columnName);
  }

  @Override
  public String getColumnName() {
    return _columnName;
  }

  @Override
  @Nullable
  public PinotDataType getValueType() {
    // Map the element type to the value type, mirroring ArrowColumnReader; the per-batch delegate serves the reads.
    return ArrowToPinotTypeConverter.toValueType(Types.getMinorTypeForArrowType(elementType()),
        !isList(_effectiveField.getType()));
  }

  @Override
  public int getTotalDocs() {
    try {
      return _source.getTotalDocs();
    } catch (IOException e) {
      throw new UncheckedIOException("Failed reading row count for column " + _columnName, e);
    }
  }

  // Random access seeks to the owning batch and reads it.
  @Override
  public boolean isNull(int docId) {
    try {
      checkBounds(docId);
      int batchIdx = _source.batchIndexForDoc(docId);
      return delegate(batchIdx).isNull(localRow(docId, batchIdx));
    } catch (IOException e) {
      throw new UncheckedIOException("Failed reading column " + _columnName + " at doc " + docId, e);
    }
  }

  @Override
  @Nullable
  public Object getValue(int docId)
      throws IOException {
    checkBounds(docId);
    int batchIdx = _source.batchIndexForDoc(docId);
    return delegate(batchIdx).getValue(localRow(docId, batchIdx));
  }

  // Single-value accessors

  @Override
  public int getInt(int docId)
      throws IOException {
    checkBounds(docId);
    int batchIdx = _source.batchIndexForDoc(docId);
    return delegate(batchIdx).getInt(localRow(docId, batchIdx));
  }

  @Override
  public long getLong(int docId)
      throws IOException {
    checkBounds(docId);
    int batchIdx = _source.batchIndexForDoc(docId);
    return delegate(batchIdx).getLong(localRow(docId, batchIdx));
  }

  @Override
  public float getFloat(int docId)
      throws IOException {
    checkBounds(docId);
    int batchIdx = _source.batchIndexForDoc(docId);
    return delegate(batchIdx).getFloat(localRow(docId, batchIdx));
  }

  @Override
  public double getDouble(int docId)
      throws IOException {
    checkBounds(docId);
    int batchIdx = _source.batchIndexForDoc(docId);
    return delegate(batchIdx).getDouble(localRow(docId, batchIdx));
  }

  @Override
  public BigDecimal getBigDecimal(int docId)
      throws IOException {
    checkBounds(docId);
    int batchIdx = _source.batchIndexForDoc(docId);
    return delegate(batchIdx).getBigDecimal(localRow(docId, batchIdx));
  }

  @Override
  public String getString(int docId)
      throws IOException {
    checkBounds(docId);
    int batchIdx = _source.batchIndexForDoc(docId);
    return delegate(batchIdx).getString(localRow(docId, batchIdx));
  }

  @Override
  public byte[] getBytes(int docId)
      throws IOException {
    checkBounds(docId);
    int batchIdx = _source.batchIndexForDoc(docId);
    return delegate(batchIdx).getBytes(localRow(docId, batchIdx));
  }

  // Multi-value accessors

  @Override
  public MultiValueResult<int[]> getIntMV(int docId)
      throws IOException {
    checkBounds(docId);
    int batchIdx = _source.batchIndexForDoc(docId);
    return delegate(batchIdx).getIntMV(localRow(docId, batchIdx));
  }

  @Override
  public MultiValueResult<long[]> getLongMV(int docId)
      throws IOException {
    checkBounds(docId);
    int batchIdx = _source.batchIndexForDoc(docId);
    return delegate(batchIdx).getLongMV(localRow(docId, batchIdx));
  }

  @Override
  public MultiValueResult<float[]> getFloatMV(int docId)
      throws IOException {
    checkBounds(docId);
    int batchIdx = _source.batchIndexForDoc(docId);
    return delegate(batchIdx).getFloatMV(localRow(docId, batchIdx));
  }

  @Override
  public MultiValueResult<double[]> getDoubleMV(int docId)
      throws IOException {
    checkBounds(docId);
    int batchIdx = _source.batchIndexForDoc(docId);
    return delegate(batchIdx).getDoubleMV(localRow(docId, batchIdx));
  }

  @Override
  public BigDecimal[] getBigDecimalMV(int docId)
      throws IOException {
    checkBounds(docId);
    int batchIdx = _source.batchIndexForDoc(docId);
    return delegate(batchIdx).getBigDecimalMV(localRow(docId, batchIdx));
  }

  @Override
  public String[] getStringMV(int docId)
      throws IOException {
    checkBounds(docId);
    int batchIdx = _source.batchIndexForDoc(docId);
    return delegate(batchIdx).getStringMV(localRow(docId, batchIdx));
  }

  @Override
  public byte[][] getBytesMV(int docId)
      throws IOException {
    checkBounds(docId);
    int batchIdx = _source.batchIndexForDoc(docId);
    return delegate(batchIdx).getBytesMV(localRow(docId, batchIdx));
  }

  private ArrowColumnReader delegate(int batchIdx)
      throws IOException {
    // Rebuild the per-batch delegate when this reader advances to a new batch, OR when the shared
    // source has since been moved to a different batch (another reader advanced the cursor) — the
    // delegate wraps the source's current-batch vector, which is refilled (raw) or released
    // (decoded) once the source loads a different batch.
    if (_delegate == null || _delegateBatchIdx != batchIdx || _delegateGeneration != _source.batchGeneration()) {
      FieldVector vector = _source.columnVector(_columnName, batchIdx);
      _delegate = new ArrowColumnReader(_columnName, vector, _extractRawTimeValues);
      _delegateBatchIdx = batchIdx;
      _delegateGeneration = _source.batchGeneration();
    }
    return _delegate;
  }

  private int localRow(int docId, int batchIdx) {
    return docId - _source.batchStartDoc(batchIdx);
  }

  private void checkBounds(int docId)
      throws IOException {
    int totalDocs = _source.getTotalDocs();
    if (docId < 0 || docId >= totalDocs) {
      throw new IndexOutOfBoundsException(
          "docId " + docId + " is out of range [0, " + totalDocs + ") for column " + _columnName);
    }
  }

  private ArrowType elementType() {
    Field field = _effectiveField;
    if (isList(field.getType())) {
      field = field.getChildren().get(0);
    }
    return field.getType();
  }

  private static boolean isList(ArrowType type) {
    return type instanceof ArrowType.List || type instanceof ArrowType.LargeList
        || type instanceof ArrowType.FixedSizeList;
  }

  @Override
  public void close() {
    // The shared BatchedArrowFileSource owns the file, reader, and allocator; the owning factory
    // closes it. Closing one column reader must not tear down the source the others still use.
  }
}
