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
package org.apache.pinot.core.minion;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import java.io.File;
import java.io.IOException;
import java.util.Set;
import java.util.function.Supplier;
import javax.annotation.Nullable;
import org.apache.commons.lang3.StringUtils;
import org.apache.pinot.segment.local.segment.creator.impl.SegmentIndexCreationDriverImpl;
import org.apache.pinot.segment.local.segment.readers.PinotSegmentRecordReader;
import org.apache.pinot.segment.spi.creator.SegmentGeneratorConfig;
import org.apache.pinot.segment.spi.creator.SegmentGeneratorCustomConfigs;
import org.apache.pinot.segment.spi.index.metadata.SegmentMetadataImpl;
import org.apache.pinot.segment.spi.utils.SegmentMetadataUtils;
import org.apache.pinot.spi.config.instance.InstanceType;
import org.apache.pinot.spi.config.table.SegmentZKPropsConfig;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.data.readers.GenericRow;
import org.apache.pinot.spi.data.readers.RecordReader;
import org.apache.pinot.spi.data.readers.RecordReaderConfig;
import org.apache.pinot.spi.utils.builder.TableNameBuilder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;


/// The `SegmentPurger` class takes a segment and purges/modifies its records and generate a new segment with
/// the remaining modified records.
public class SegmentPurger {
  private static final Logger LOGGER = LoggerFactory.getLogger(SegmentPurger.class);

  private final File _indexDir;
  private final File _workingDir;
  private final TableConfig _tableConfig;
  private final Schema _schema;
  private final RecordPurger _recordPurger;
  private final RecordModifier _recordModifier;
  private final SegmentGeneratorCustomConfigs _segmentGeneratorCustomConfigs;
  private final Supplier<SegmentZKPropsConfig> _streamOffsetsSupplier;
  private SegmentGeneratorConfig _segmentGeneratorConfig;
  private int _numRecordsPurged;
  private int _numRecordsModified;

  public SegmentPurger(File indexDir, File workingDir, TableConfig tableConfig, Schema schema,
      @Nullable RecordPurger recordPurger, @Nullable RecordModifier recordModifier,
      @Nullable SegmentGeneratorCustomConfigs segmentGeneratorCustomConfigs) {
    this(indexDir, workingDir, tableConfig, schema, recordPurger, recordModifier, segmentGeneratorCustomConfigs, null);
  }

  /// Creates a purger that can be given the stream offsets to keep in the purged segment.
  ///
  /// @param streamOffsetsSupplier Supplies the stream start/end offsets to keep in the purged segment, which are
  ///                              preferred over the ones recorded in the original segment. `null` if there are
  ///                              none, in which case the ones recorded in the original segment are kept, same as
  ///                              when it supplies `null` or only one of the offsets. It is only asked when a
  ///                              segment is rebuilt under the same name, so that an expensive lookup is not paid
  ///                              for a segment that is left as is.
  public SegmentPurger(File indexDir, File workingDir, TableConfig tableConfig, Schema schema,
      @Nullable RecordPurger recordPurger, @Nullable RecordModifier recordModifier,
      @Nullable SegmentGeneratorCustomConfigs segmentGeneratorCustomConfigs,
      @Nullable Supplier<SegmentZKPropsConfig> streamOffsetsSupplier) {
    Preconditions.checkArgument(recordPurger != null || recordModifier != null,
        "At least one of record purger and modifier should be non-null");
    _indexDir = indexDir;
    _workingDir = workingDir;
    _tableConfig = tableConfig;
    _schema = schema;
    _recordPurger = recordPurger;
    _recordModifier = recordModifier;
    _segmentGeneratorCustomConfigs = segmentGeneratorCustomConfigs;
    _streamOffsetsSupplier = streamOffsetsSupplier;
  }

  public File purgeSegment()
      throws Exception {
    SegmentMetadataImpl segmentMetadata = new SegmentMetadataImpl(_indexDir);
    String segmentName = segmentMetadata.getName();
    String tableNameWithType = _tableConfig.getTableName();
    LOGGER.info("Start purging table: {}, segment: {}", tableNameWithType, segmentName);

    try (PurgeRecordReader purgeRecordReader = new PurgeRecordReader()) {
      // Make a first pass through the data to see if records need to be purged or modified
      while (purgeRecordReader.hasNext()) {
        purgeRecordReader.next();
      }

      if (_numRecordsModified == 0 && _numRecordsPurged == 0) {
        // Returns null if no records to be modified or purged
        return null;
      }

      initSegmentGeneratorConfig(segmentName);

      // Keep index creation time the same as original segment because both segments use the same raw data.
      // This way, for REFRESH case, when new segment gets pushed to controller, we can use index creation time to
      // identify if the new pushed segment has newer data than the existing one.
      _segmentGeneratorConfig.setCreationTime(String.valueOf(segmentMetadata.getIndexCreationTime()));

      // The time column type info is not stored in the segment metadata.
      // Keep segment start/end time to properly handle time column type other than EPOCH (e.g.SIMPLE_FORMAT).
      if (segmentMetadata.getTimeInterval() != null) {
        _segmentGeneratorConfig.setTimeColumnName(_tableConfig.getValidationConfig().getTimeColumnName());
        _segmentGeneratorConfig.setStartTime(Long.toString(segmentMetadata.getStartTime()));
        _segmentGeneratorConfig.setEndTime(Long.toString(segmentMetadata.getEndTime()));
        _segmentGeneratorConfig.setSegmentTimeUnit(segmentMetadata.getTimeUnit());
      }

      // The stream start/end offsets are not derived from the data, so they are lost unless carried over to the
      // rebuilt segment. Keep them when the segment name is kept, so that the rebuilt segment still describes the
      // stream range it was consumed from, which a segment with LLC segment name needs in order to be uploaded as a
      // new segment (e.g. to another table). A renamed segment is a different segment, so it does not inherit them.
      // The offsets supplied by the caller are preferred over the ones recorded in the original segment, which are
      // kept when the caller has none. Both offsets come from the same place, never one from each.
      if (segmentName.equals(_segmentGeneratorConfig.getSegmentName())) {
        SegmentZKPropsConfig streamOffsets = _streamOffsetsSupplier != null ? _streamOffsetsSupplier.get() : null;
        String startOffset = streamOffsets != null ? streamOffsets.getStartOffset() : null;
        String endOffset = streamOffsets != null ? streamOffsets.getEndOffset() : null;
        if (startOffset == null || endOffset == null) {
          startOffset = segmentMetadata.getStartOffset();
          endOffset = segmentMetadata.getEndOffset();
        }
        if (startOffset != null && endOffset != null) {
          // Fail before the purged segment is uploaded if it would change the offsets in the segment ZK metadata
          SegmentMetadataUtils.checkStreamOffsetsPreserved(segmentName, startOffset, endOffset);
          SegmentZKPropsConfig segmentZKPropsConfig = new SegmentZKPropsConfig();
          segmentZKPropsConfig.setStartOffset(startOffset);
          segmentZKPropsConfig.setEndOffset(endOffset);
          _segmentGeneratorConfig.setSegmentZKPropsConfig(segmentZKPropsConfig);
        }
      }

      SegmentIndexCreationDriverImpl driver = new SegmentIndexCreationDriverImpl();
      purgeRecordReader.rewind();
      driver.init(_segmentGeneratorConfig, purgeRecordReader);
      driver.build();
    }

    LOGGER.info("Finish purging table: {}, segment: {}, purged {} records, modified {} records", tableNameWithType,
        segmentName, _numRecordsPurged, _numRecordsModified);

    return new File(_workingDir, _segmentGeneratorConfig.getSegmentName());
  }

  @VisibleForTesting
  void initSegmentGeneratorConfig(String segmentName) {
    _segmentGeneratorConfig = new SegmentGeneratorConfig(_tableConfig, _schema);
    _segmentGeneratorConfig.setInstanceType(InstanceType.MINION);
    _segmentGeneratorConfig.setOutDir(_workingDir.getPath());

    if (_segmentGeneratorCustomConfigs != null && StringUtils.isNotEmpty(
        _segmentGeneratorCustomConfigs.getSegmentName())) {
      _segmentGeneratorConfig.setSegmentName(_segmentGeneratorCustomConfigs.getSegmentName());
    } else {
      _segmentGeneratorConfig.setSegmentName(segmentName);
    }
  }

  public RecordPurger getRecordPurger() {
    return _recordPurger;
  }

  public RecordModifier getRecordModifier() {
    return _recordModifier;
  }

  public int getNumRecordsPurged() {
    return _numRecordsPurged;
  }

  public int getNumRecordsModified() {
    return _numRecordsModified;
  }

  public SegmentGeneratorConfig getSegmentGeneratorConfig() {
    return _segmentGeneratorConfig;
  }

  private class PurgeRecordReader implements RecordReader {
    final PinotSegmentRecordReader _pinotSegmentRecordReader;

    // Reusable generic row to store the next row to return
    GenericRow _nextRow = new GenericRow();
    // Flag to mark whether we need to fetch another row
    boolean _nextRowReturned = true;
    // Flag to mark whether all records have been iterated
    boolean _finished = false;

    PurgeRecordReader()
        throws Exception {
      _pinotSegmentRecordReader = new PinotSegmentRecordReader(_indexDir);
    }

    @Override
    public void init(File dataFile, Set<String> fieldsToRead, @Nullable RecordReaderConfig recordReaderConfig) {
    }

    @Override
    public boolean hasNext() {
      if (_recordPurger == null) {
        return _pinotSegmentRecordReader.hasNext();
      } else {
        // If all records have already been iterated, return false
        if (_finished) {
          return false;
        }

        // If next row has not been returned, return true
        if (!_nextRowReturned) {
          return true;
        }

        // Try to get the next row to return
        while (_pinotSegmentRecordReader.hasNext()) {
          _nextRow.clear();
          _nextRow = _pinotSegmentRecordReader.next(_nextRow);

          if (_recordPurger.shouldPurge(_nextRow)) {
            _numRecordsPurged++;
          } else {
            _nextRowReturned = false;
            return true;
          }
        }

        // Cannot find next row to return, return false
        _finished = true;
        return false;
      }
    }

    @Override
    public GenericRow next(GenericRow reuse) {
      if (_recordPurger == null) {
        reuse = _pinotSegmentRecordReader.next(reuse);
      } else {
        Preconditions.checkState(!_nextRowReturned);
        reuse.init(_nextRow);
        _nextRowReturned = true;
      }

      if (_recordModifier != null) {
        if (_recordModifier.modifyRecord(reuse)) {
          _numRecordsModified++;
        }
      }

      return reuse;
    }

    @Override
    public void rewind() {
      _pinotSegmentRecordReader.rewind();
      _nextRowReturned = true;
      _finished = false;

      _numRecordsPurged = 0;
      _numRecordsModified = 0;
    }

    @Override
    public void close()
        throws IOException {
      _pinotSegmentRecordReader.close();
    }
  }

  /// Factory for [RecordPurger]
  public interface RecordPurgerFactory {

    /// Get the [RecordPurger] for the given table.
    RecordPurger getRecordPurger(String rawTableName);

    /// Get the [RecordPurger] associated with the given taskConfig, tableConfig and tableSchema
    default RecordPurger getRecordPurger(PinotTaskConfig taskConfig, TableConfig tableConfig, Schema tableSchema) {
      return getRecordPurger(TableNameBuilder.extractRawTableName(tableConfig.getTableName()));
    }
  }

  /// Purger for each [GenericRow] record.
  public interface RecordPurger {

    /// Return `true` if the record should be purged.
    boolean shouldPurge(GenericRow row);
  }

  /// Factory for [RecordModifier]
  public interface RecordModifierFactory {

    /// Get the [RecordModifier] for the given table.
    RecordModifier getRecordModifier(String rawTableName);
  }

  /// Modifier for each [GenericRow] record.
  public interface RecordModifier {

    /// Modify the record inplace, and return `true` if the record get modified.
    boolean modifyRecord(GenericRow row);
  }
}
