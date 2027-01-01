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
package org.apache.pinot.core.segment.processing.partitioner;

import org.apache.pinot.segment.spi.partition.PartitionFunction;
import org.apache.pinot.segment.spi.partition.PartitionFunctionFactory;
import org.apache.pinot.spi.config.table.ColumnPartitionConfig;
import org.apache.pinot.spi.data.FieldSpec;
import org.apache.pinot.spi.data.FieldSpec.DataType;
import org.apache.pinot.spi.data.readers.GenericRow;


/// Partitioner which computes partition values based on the ColumnPartitionConfig from the table config.
///
/// The column value is expected in its stored form (e.g. `byte[]` for `BYTES` and `UUID`). It is converted to a string
/// with [DataType#toString(Object)] of the column before the partition function is applied, which is the form the
/// segment partition metadata is computed from: a `UUID` value is hashed as its canonical RFC 4122 string, not as the
/// hex of its bytes.
public class TableConfigPartitioner implements Partitioner {
  private final String _column;
  private final DataType _dataType;
  private final PartitionFunction _partitionFunction;

  public TableConfigPartitioner(FieldSpec fieldSpec, ColumnPartitionConfig columnPartitionConfig) {
    _column = fieldSpec.getName();
    _dataType = fieldSpec.getDataType();
    _partitionFunction = PartitionFunctionFactory.getPartitionFunction(columnPartitionConfig);
  }

  @Override
  public String getPartition(GenericRow genericRow) {
    return getPartition(genericRow.getValue(_column));
  }

  @Override
  public String[] getPartitionColumns() {
    return new String[]{_column};
  }

  @Override
  public String getPartitionFromColumns(Object[] columnValues) {
    if (columnValues.length != 1) {
      throw new IllegalArgumentException(
          "TableConfigPartitioner expects exactly 1 column value, got " + columnValues.length);
    }
    return getPartition(columnValues[0]);
  }

  private String getPartition(Object value) {
    return String.valueOf(_partitionFunction.getPartition(_dataType.toString(value)));
  }
}
