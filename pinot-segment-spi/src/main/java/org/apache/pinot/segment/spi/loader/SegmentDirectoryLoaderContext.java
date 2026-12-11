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
package org.apache.pinot.segment.spi.loader;

import java.util.Map;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.utils.ReadMode;


/// Context for [SegmentDirectoryLoader]
public class SegmentDirectoryLoaderContext {
  private final ReadMode _readMode;
  private final TableConfig _tableConfig;
  private final Schema _schema;
  private final String _instanceId;
  private final String _tableDataDir;
  private final String _segmentName;
  private final long _segmentCrc;
  private final String _segmentTier;
  private final Map<String, Map<String, String>> _instanceTierConfigs;
  private final Map<String, String> _segmentCustomConfigs;
  private final boolean _mappedMetadataEnabled;
  private final boolean _syncSegmentOnLoad;

  private SegmentDirectoryLoaderContext(ReadMode readMode, TableConfig tableConfig, Schema schema, String instanceId,
      String tableDataDir, String segmentName, long segmentCrc, String segmentTier,
      Map<String, Map<String, String>> instanceTierConfigs, Map<String, String> segmentCustomConfigs,
      boolean mappedMetadataEnabled, boolean syncSegmentOnLoad) {
    _readMode = readMode;
    _tableConfig = tableConfig;
    _schema = schema;
    _instanceId = instanceId;
    _tableDataDir = tableDataDir;
    _segmentName = segmentName;
    _segmentCrc = segmentCrc;
    _segmentTier = segmentTier;
    _instanceTierConfigs = instanceTierConfigs;
    _segmentCustomConfigs = segmentCustomConfigs;
    _mappedMetadataEnabled = mappedMetadataEnabled;
    _syncSegmentOnLoad = syncSegmentOnLoad;
  }

  public ReadMode getReadMode() {
    return _readMode;
  }

  public TableConfig getTableConfig() {
    return _tableConfig;
  }

  public Schema getSchema() {
    return _schema;
  }

  public String getInstanceId() {
    return _instanceId;
  }

  public String getTableDataDir() {
    return _tableDataDir;
  }

  public String getSegmentName() {
    return _segmentName;
  }

  /// Returns the CRC of the segment being loaded, or `Long.MIN_VALUE` when the caller did not supply one.
  public long getSegmentCrc() {
    return _segmentCrc;
  }

  public String getSegmentTier() {
    return _segmentTier;
  }

  public Map<String, Map<String, String>> getInstanceTierConfigs() {
    return _instanceTierConfigs;
  }

  public Map<String, String> getSegmentCustomConfigs() {
    return _segmentCustomConfigs;
  }

  public boolean isMappedMetadataEnabled() {
    return _mappedMetadataEnabled;
  }

  /// Whether a loader that writes the segment to a new local location (e.g. a move to another tier) should sync it to
  /// durable storage. Defaults to false: only a caller that sets it, such as the server, turns it on.
  public boolean isSyncSegmentOnLoad() {
    return _syncSegmentOnLoad;
  }

  /// Requests a guarded eager snapshot for a local directory that may become the mapped serving view.
  public SegmentDirectoryLoaderContext withMappedMetadataEnabled() {
    return new SegmentDirectoryLoaderContext(_readMode, _tableConfig, _schema, _instanceId, _tableDataDir, _segmentName,
        _segmentCrc, _segmentTier, _instanceTierConfigs, _segmentCustomConfigs, true, _syncSegmentOnLoad);
  }

  public static class Builder {
    private ReadMode _readMode = ReadMode.DEFAULT_MODE;
    private TableConfig _tableConfig;
    private Schema _schema;
    private String _instanceId;
    private String _tableDataDir;
    private String _segmentName;
    private long _segmentCrc = Long.MIN_VALUE;
    private String _segmentTier;
    private Map<String, Map<String, String>> _instanceTierConfigs;
    private Map<String, String> _segmentCustomConfigs;
    private boolean _syncSegmentOnLoad = false;

    public Builder setReadMode(ReadMode readMode) {
      _readMode = readMode;
      return this;
    }

    public Builder setTableConfig(TableConfig tableConfig) {
      _tableConfig = tableConfig;
      return this;
    }

    public Builder setSchema(Schema schema) {
      _schema = schema;
      return this;
    }

    public Builder setInstanceId(String instanceId) {
      _instanceId = instanceId;
      return this;
    }

    public Builder setTableDataDir(String tableDataDir) {
      _tableDataDir = tableDataDir;
      return this;
    }

    public Builder setSegmentName(String segmentName) {
      _segmentName = segmentName;
      return this;
    }

    public Builder setSegmentCrc(long segmentCrc) {
      _segmentCrc = segmentCrc;
      return this;
    }

    public Builder setSegmentTier(String segmentTier) {
      _segmentTier = segmentTier;
      return this;
    }

    public Builder setInstanceTierConfigs(Map<String, Map<String, String>> instanceTierConfigs) {
      _instanceTierConfigs = instanceTierConfigs;
      return this;
    }

    public Builder setSegmentCustomConfigs(Map<String, String> segmentCustomConfigs) {
      _segmentCustomConfigs = segmentCustomConfigs;
      return this;
    }

    public Builder setSyncSegmentOnLoad(boolean syncSegmentOnLoad) {
      _syncSegmentOnLoad = syncSegmentOnLoad;
      return this;
    }

    public SegmentDirectoryLoaderContext build() {
      return new SegmentDirectoryLoaderContext(_readMode, _tableConfig, _schema, _instanceId, _tableDataDir,
          _segmentName, _segmentCrc, _segmentTier, _instanceTierConfigs, _segmentCustomConfigs, false,
          _syncSegmentOnLoad);
    }
  }
}
