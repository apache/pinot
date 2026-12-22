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
package org.apache.pinot.segment.local.segment.virtualcolumn;

import com.google.common.collect.MapMaker;
import java.util.Map;
import java.util.concurrent.ConcurrentMap;
import javax.annotation.Nullable;
import org.apache.pinot.segment.local.segment.index.map.ImmutableMapDataSource;
import org.apache.pinot.segment.local.segment.index.readers.constant.ConstantMapForwardIndexReader;
import org.apache.pinot.segment.spi.datasource.DataSource;
import org.apache.pinot.segment.spi.index.metadata.ColumnMetadataImpl;
import org.apache.pinot.segment.spi.index.reader.Dictionary;
import org.apache.pinot.segment.spi.index.reader.ForwardIndexReader;
import org.apache.pinot.segment.spi.index.reader.InvertedIndexReader;


/// Provides the default null value of a MAP column for every document, such as for a MAP column that was added to the
/// schema and that a segment does not hold yet.
///
/// MAP has no dictionary, so it cannot use the single-entry dictionary that [BaseConstantValueVirtualColumnProvider]
/// gives the other types. The column reads like a stored MAP column instead: a raw forward index, and a MAP data
/// source, so that a key lookup (`col['key']`) resolves.
///
/// A query builds the data source of a missing column for each segment, and for each reference to the column. The
/// reader of a default is built once instead, and shared by every segment and query, since it is immutable and closing
/// it does nothing. The cache is keyed by the default map itself, by identity: a schema keeps its default for as long
/// as it lives, and the entry goes when the map does.
public class DefaultNullValueMapVirtualColumnProvider implements VirtualColumnProvider {
  private static final ConcurrentMap<Map<String, Object>, ConstantMapForwardIndexReader> READERS =
      new MapMaker().weakKeys().makeMap();

  @SuppressWarnings("unchecked")
  private static Map<String, Object> getValue(VirtualColumnContext context) {
    return (Map<String, Object>) context.getFieldSpec().getDefaultNullValue();
  }

  @Override
  public ForwardIndexReader<?> buildForwardIndex(VirtualColumnContext context) {
    return READERS.computeIfAbsent(getValue(context), ConstantMapForwardIndexReader::new);
  }

  @Nullable
  @Override
  public Dictionary buildDictionary(VirtualColumnContext context) {
    return null;
  }

  @Nullable
  @Override
  public InvertedIndexReader<?> buildInvertedIndex(VirtualColumnContext context) {
    return null;
  }

  /// Like for a stored MAP column, the cardinality counts the keys, and the min/max are unset.
  @Override
  public ColumnMetadataImpl buildMetadata(VirtualColumnContext context) {
    return new ColumnMetadataImpl.Builder().setFieldSpec(context.getFieldSpec())
        .setTotalDocs(context.getTotalDocCount())
        .setTotalNumberOfEntries(context.getTotalDocCount())
        .setCardinality(getValue(context).size())
        .build();
  }

  @Override
  public DataSource buildDataSource(VirtualColumnContext context) {
    return new ImmutableMapDataSource(buildMetadata(context), buildColumnIndexContainer(context));
  }
}
